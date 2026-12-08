"""DuckDB sobre o lake: views por dataset e carga do resultado no Postgres."""

from __future__ import annotations

import os
import re
import tempfile
from pathlib import Path
from typing import Any, LiteralString, cast

import psycopg
from psycopg import sql
from quantilica.core.lake import (
    DESCRIPTOR_FILENAME,
    DatasetDescriptor,
)
from quantilica.core.lake import (
    lake_root as _core_lake_root,
)

from quantilica_sql.config import get_settings


class LakeError(Exception):
    """Erro de operação no lake."""


def lake_root(lake: Path | None = None) -> Path:
    """Resolve a raiz do lake, aceitando sobrescrita explícita."""
    if lake is not None:
        return Path(lake).expanduser()
    return _core_lake_root()


def _lit(text: str) -> str:
    """Escapa literal SQL para DuckDB."""
    return "'" + str(text).replace("'", "''") + "'"


def normalize_name(name: str) -> str:
    """Normaliza nome de fonte ou dataset para identificador SQL."""
    return name.replace("-", "_")


_NULL = "\\N"

_SIMPLE_TYPES = {
    "TINYINT": "smallint",
    "SMALLINT": "smallint",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "HUGEINT": "numeric",
    "UTINYINT": "smallint",
    "USMALLINT": "integer",
    "UINTEGER": "bigint",
    "UBIGINT": "numeric(20,0)",
    "UHUGEINT": "numeric",
    "FLOAT": "real",
    "DOUBLE": "double precision",
    "VARCHAR": "text",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIME": "time",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP WITH TIME ZONE": "timestamptz",
    "BLOB": "bytea",
    "UUID": "uuid",
    "INTERVAL": "interval",
}
_DECIMAL = re.compile(r"^DECIMAL\((\d+),\s*(\d+)\)$")


def pg_type(duck_type: str) -> str:
    """Tipo do DuckDB → tipo do PostgreSQL (``text`` para o que não tem par direto)."""
    t = duck_type.upper()
    if t in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[t]
    m = _DECIMAL.match(t)
    if m:
        return f"numeric({m.group(1)},{m.group(2)})"
    return "text"


# Nomes de tipo de partição do descritor que o DuckDB não conhece (ou lê diferente).
_HIVE_TYPES = {
    "str": "VARCHAR",
    "string": "VARCHAR",
    "int": "BIGINT",
    "integer": "BIGINT",
    "float": "DOUBLE",
    "float64": "DOUBLE",
}


def _hive_types(
    partition_types: dict[str, str] | None,
    partition_keys: list[str] | None = None,
) -> str:
    """``hive_types = {...}`` a partir de ``partition_types`` e ``partition_keys``.

    Chaves não tipadas no descritor assumem VARCHAR por padrão para preservar
    zeros à esquerda e strings de particionamento.
    """
    types: dict[str, str] = {}
    if partition_keys:
        for k in partition_keys:
            types[k] = "VARCHAR"
    if partition_types:
        for key, t in partition_types.items():
            types[key] = _HIVE_TYPES.get(t.strip().lower(), t.strip().upper())
    items = ", ".join(f"{_lit(key)}: {_lit(t)}" for key, t in types.items())
    return f"hive_types = {{{items}}}"


def _load_descriptor(dataset_dir: Path) -> DatasetDescriptor | None:
    """Descritor do dataset, ou ``None`` se não há ``_dataset.json``."""
    if not (dataset_dir / DESCRIPTOR_FILENAME).is_file():
        return None
    try:
        return DatasetDescriptor.load(dataset_dir)
    except (OSError, ValueError) as exc:
        raise LakeError(f"{dataset_dir / DESCRIPTOR_FILENAME} inválido: {exc}") from exc


DUCKDB_MEMORY_ENV = "QUANTILICA_DUCKDB_MEMORY"
DUCKDB_THREADS_ENV = "QUANTILICA_DUCKDB_THREADS"
_MEMORY_RE = re.compile(
    r"^\d+(\.\d+)?\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB|%)$", re.IGNORECASE
)


def duckdb_env_settings(
    environ: os._Environ[str] | dict[str, str] | None = None,
) -> tuple[str | None, int | None]:
    """``(memory_limit, threads)`` a partir de ``QUANTILICA_DUCKDB_MEMORY/THREADS``.

    Variável ausente ou vazia vira ``None`` (o DuckDB mantém o padrão). Valor
    inválido levanta :class:`LakeError` (``64GB``, ``512MiB``, ``80%``; threads
    inteiro >= 1), em vez de deixar um ``ValueError``/erro cru do DuckDB subir.
    """
    env = os.environ if environ is None else environ
    memory = (env.get(DUCKDB_MEMORY_ENV) or "").strip() or None
    if memory is not None and not _MEMORY_RE.match(memory):
        raise LakeError(
            f"{DUCKDB_MEMORY_ENV}={memory!r} inválido: use tamanho com unidade "
            "(ex.: 64GB, 512MiB, 80%)"
        )
    raw_threads = (env.get(DUCKDB_THREADS_ENV) or "").strip()
    threads: int | None = None
    if raw_threads:
        if not raw_threads.isdigit() or int(raw_threads) < 1:
            raise LakeError(
                f"{DUCKDB_THREADS_ENV}={raw_threads!r} inválido: use inteiro >= 1"
            )
        threads = int(raw_threads)
    return memory, threads


def apply_env_settings(conn: Any) -> None:
    """Aplica ``memory_limit``/``threads`` das variáveis de ambiente à conexão.

    Sem as variáveis, não altera nada (defaults do DuckDB). Quem agenda os marts
    exporta ``QUANTILICA_DUCKDB_MEMORY`` e ``QUANTILICA_DUCKDB_THREADS`` para limitar
    memória e threads do processo; esta função é a leitora delas.
    """
    memory, threads = duckdb_env_settings()
    if memory is not None:
        conn.execute(f"SET memory_limit = {_lit(memory)}")
    if threads is not None:
        conn.execute(f"SET threads = {threads}")


def connect_lake(lake: Path | None = None):
    """Conexão DuckDB em memória com uma view por dataset: ``<fonte>.<dataset>``.

    O layout é Hive (``<fonte>/<dataset>/<chave>=<valor>/<arquivo>.parquet``). A fonte é
    normalizada (``rfb-cnpj`` → ``rfb_cnpj``); o nome da view é o ``alias`` do
    ``_dataset.json`` (``tesouro_direto.investidores``) ou, sem descritor, o nome do
    dataset normalizado. As partições viram colunas, com os tipos de
    ``partition_types``. Cada view expõe ``_arquivo`` (nome do Parquet de origem).
    """
    import duckdb

    root = lake_root(lake)
    conn = duckdb.connect()
    conn.execute("SET TimeZone = 'UTC'")
    tmp = root / ".tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    conn.execute(f"SET temp_directory = {_lit(str(tmp))}")
    apply_env_settings(conn)

    if not root.exists():
        return conn
    for source_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        if source_dir.name.startswith("."):
            continue
        schema = normalize_name(source_dir.name)
        for dataset_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
            if not any(dataset_dir.rglob("*.parquet")):
                continue
            descriptor = _load_descriptor(dataset_dir)
            view = (descriptor.alias if descriptor else None) or normalize_name(
                dataset_dir.name
            )
            options = [
                _lit(f"{dataset_dir}/**/*.parquet"),
                "hive_partitioning=true",
                "union_by_name=true",
                "filename=true",
            ]
            if descriptor and (descriptor.partition_types or descriptor.partition_keys):
                options.append(
                    _hive_types(
                        descriptor.partition_types,
                        descriptor.partition_keys,
                    )
                )
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            conn.execute(
                f'CREATE OR REPLACE VIEW "{schema}"."{view}" AS '
                f"SELECT * EXCLUDE (filename), regexp_extract(filename, '[^/]+$') "
                f"AS _arquivo FROM read_parquet({', '.join(options)})"
            )
    return conn


def load_query_into_table(
    duck: Any,
    query: str,
    cur: psycopg.Cursor,
    schema: str,
    table: str,
    tmp_dir: Path | None = None,
) -> int:
    """Executa ``query`` no DuckDB e cria ``schema.table`` no Postgres com o resultado.

    O resultado vai por um CSV temporário (NULL como ``\\N``, que distingue NULL de
    texto vazio) e é carregado por COPY. Não commita: roda na transação de quem chama.
    """
    query = query.strip().rstrip(";").rstrip()
    described = duck.execute(f"DESCRIBE {query}").fetchall()
    columns = [(row[0], pg_type(row[1])) for row in described]
    ddl = sql.SQL("CREATE TABLE {} ({})").format(
        sql.Identifier(schema, table),
        sql.SQL(", ").join(
            sql.SQL("{} {}").format(
                sql.Identifier(name), sql.SQL(cast("LiteralString", typ))
            )
            for name, typ in columns
        ),
    )
    cur.execute(ddl)

    base = tmp_dir or get_settings().lake_dir / ".tmp"
    base.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=base) as work:
        csv_path = Path(work) / "result.csv"
        duck.execute(
            f"COPY ({query}) TO {_lit(str(csv_path))} "
            f"(FORMAT csv, HEADER false, DELIMITER ',', NULLSTR {_lit(_NULL)})"
        )
        copy_sql = sql.SQL("COPY {} FROM STDIN WITH (FORMAT csv, NULL {})").format(
            sql.Identifier(schema, table), sql.Literal(_NULL)
        )
        with cur.copy(copy_sql) as copy:
            with open(csv_path, "rb") as f:
                while chunk := f.read(1 << 20):
                    copy.write(chunk)
        rows = cur.rowcount
    return rows if rows is not None and rows >= 0 else 0
