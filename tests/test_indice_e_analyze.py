"""Índice em ``_arquivo`` e ``ANALYZE`` ao fim da carga, em PostgreSQL real.

Exige ``QUANTILICA_TEST_DATABASE_URL`` (banco descartável); sem ela, os testes são
pulados. Cada teste usa um schema próprio, removido ao final.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from quantilica_sql.adapters.base import BaseSourceAdapter
from quantilica_sql.core.copy_stream import copy_from_file

URL = os.environ.get("QUANTILICA_TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="QUANTILICA_TEST_DATABASE_URL ausente")


class _Adapter(BaseSourceAdapter):
    def __init__(self, schema: str) -> None:
        self._schema = schema

    @property
    def domain(self) -> str:
        return "fonte"

    @property
    def schema(self) -> str:
        return self._schema

    def load(self, conn: Any, source_path: Path | None = None, **kwargs: Any) -> int:
        return 0

    def status(self, conn: Any) -> dict[str, Any]:
        return {}


@pytest.fixture(params=[False, True], ids=["tx", "autocommit"])
def env(request, tmp_path):
    schema = f"qsql_t_{uuid.uuid4().hex[:8]}"
    conn = psycopg.connect(URL, autocommit=request.param)
    adapter = _Adapter(schema)
    yield adapter, conn, tmp_path
    if not conn.autocommit:
        conn.rollback()
    conn.autocommit = True
    conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
    conn.close()


def _csv(path: Path, n: int, prefixo: str = "v") -> Path:
    path.write_text("".join(f"{i};{prefixo}{i}\n" for i in range(n)), encoding="utf-8")
    return path


def _carregar(
    adapter, conn, tabela: str, path: Path, force: bool = False
) -> int | None:
    adapter.ensure_table_with_schema_evolution(conn, tabela, ["a", "b"])
    ok, digest = adapter.should_load_file(conn, path, dataset="d", force=force)
    if not ok:
        return None
    with adapter.atomic_file(
        conn, table=tabela, filename=path.name, dataset="d", sha256=digest
    ):
        n = copy_from_file(
            conn, adapter.schema, tabela, path, columns=["a", "b"], delimiter=";"
        )
        adapter.record_and_commit(conn, path.name, dataset="d", rows_loaded=n)
    return n


def _indices(conn, schema: str, tabela: str) -> list[tuple[str, str]]:
    return conn.execute(
        "SELECT indexname, indexdef FROM pg_indexes "
        "WHERE schemaname = %s AND tablename = %s ORDER BY 1",
        (schema, tabela),
    ).fetchall()


def _indices_em_arquivo(conn, schema: str, tabela: str) -> list[str]:
    return [n for n, d in _indices(conn, schema, tabela) if "(_arquivo)" in d]


def _estatisticas(conn, schema: str, tabela: str) -> tuple[Any, float]:
    """``(last_analyze, reltuples)``; ``reltuples`` é -1 enquanto nunca analisada."""
    conn.execute("SELECT pg_stat_force_next_flush()")
    row = conn.execute(
        "SELECT s.last_analyze, c.reltuples FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid "
        "WHERE n.nspname = %s AND c.relname = %s",
        (schema, tabela),
    ).fetchone()
    return row[0], float(row[1])


def test_tabela_nova_nasce_com_indice_em_arquivo(env):
    adapter, conn, _ = env
    adapter.ensure_table_with_schema_evolution(conn, "dados", ["a", "b"])
    assert len(_indices_em_arquivo(conn, adapter.schema, "dados")) == 1


def test_tabela_existente_sem_indice_ganha_na_proxima_chamada(env):
    adapter, conn, _ = env
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(adapter.schema)))
    conn.execute(
        sql.SQL("CREATE TABLE {} (a TEXT, b TEXT, _arquivo TEXT)").format(
            sql.Identifier(adapter.schema, "antiga")
        )
    )
    if not conn.autocommit:
        conn.commit()
    assert _indices_em_arquivo(conn, adapter.schema, "antiga") == []
    adapter.ensure_table_with_schema_evolution(conn, "antiga", ["a", "b"])
    assert len(_indices_em_arquivo(conn, adapter.schema, "antiga")) == 1


def test_tabela_existente_sem_a_coluna_ganha_coluna_e_indice(env):
    adapter, conn, _ = env
    adapter.ensure_table_with_schema_evolution(
        conn, "sem_origem", ["a", "b"], add_source_col=False
    )
    assert _indices_em_arquivo(conn, adapter.schema, "sem_origem") == []
    adapter.ensure_table_with_schema_evolution(conn, "sem_origem", ["a", "b"])
    assert len(_indices_em_arquivo(conn, adapter.schema, "sem_origem")) == 1


def test_sem_coluna_de_origem_nao_cria_indice(env):
    adapter, conn, _ = env
    adapter.ensure_table_with_schema_evolution(
        conn, "sem_origem", ["a", "b"], add_source_col=False
    )
    assert _indices(conn, adapter.schema, "sem_origem") == []


def test_chamadas_repetidas_nao_duplicam_indice(env):
    adapter, conn, _ = env
    for _ in range(3):
        adapter.ensure_table_with_schema_evolution(conn, "dados", ["a", "b"])
    assert len(_indices(conn, adapter.schema, "dados")) == 1


def test_nome_de_tabela_longo_gera_indice_valido_e_distinto(env):
    adapter, conn, _ = env
    longa_a = "t" * 60 + "_a"
    longa_b = "t" * 60 + "_b"  # mesmo prefixo: o nome do índice não pode colidir
    for t in (longa_a, longa_b):
        adapter.ensure_table_with_schema_evolution(conn, t, ["a", "b"])
        adapter.ensure_table_with_schema_evolution(conn, t, ["a", "b"])
    nomes = []
    for t in (longa_a, longa_b):
        (nome,) = _indices_em_arquivo(conn, adapter.schema, t)
        assert len(nome.encode()) <= 63
        nomes.append(nome)
    assert nomes[0] != nomes[1]


def test_carga_analisa_a_tabela(env):
    adapter, conn, tmp = env
    adapter.ensure_table_with_schema_evolution(conn, "dados", ["a", "b"])
    antes = _estatisticas(conn, adapter.schema, "dados")
    assert antes[0] is None and antes[1] <= 0
    assert _carregar(adapter, conn, "dados", _csv(tmp / "x.csv", 500)) == 500
    last_analyze, reltuples = _estatisticas(conn, adapter.schema, "dados")
    assert last_analyze is not None
    assert reltuples == 500


def test_recarga_menor_atualiza_as_estatisticas(env):
    adapter, conn, tmp = env
    f = _csv(tmp / "x.csv", 500)
    _carregar(adapter, conn, "dados", f)
    _csv(f, 40, prefixo="w")
    assert _carregar(adapter, conn, "dados", f) == 40
    assert _estatisticas(conn, adapter.schema, "dados")[1] == 40


def test_carga_pulada_nao_roda_analyze(env):
    adapter, conn, tmp = env
    f = _csv(tmp / "x.csv", 50)
    _carregar(adapter, conn, "dados", f)
    primeira = _estatisticas(conn, adapter.schema, "dados")[0]
    assert primeira is not None
    assert _carregar(adapter, conn, "dados", f) is None  # mesmo hash: pulada
    assert _estatisticas(conn, adapter.schema, "dados")[0] == primeira


def test_carga_idempotente_nao_falha_nem_duplica_indice(env):
    adapter, conn, tmp = env
    f = _csv(tmp / "x.csv", 30)
    _carregar(adapter, conn, "dados", f)
    _carregar(adapter, conn, "dados", f, force=True)
    _carregar(adapter, conn, "dados", f, force=True)
    assert len(_indices(conn, adapter.schema, "dados")) == 1
    assert (
        conn.execute(
            sql.SQL("SELECT count(*) FROM {}").format(
                sql.Identifier(adapter.schema, "dados")
            )
        ).fetchone()[0]
        == 30
    )


def test_falha_na_carga_nao_analisa(env):
    adapter, conn, tmp = env
    f = _csv(tmp / "x.csv", 50)
    adapter.ensure_table_with_schema_evolution(conn, "dados", ["a", "b"])
    ok, digest = adapter.should_load_file(conn, f, dataset="d")
    with pytest.raises(RuntimeError, match="queda"):
        with adapter.atomic_file(
            conn, table="dados", filename=f.name, dataset="d", sha256=digest
        ):
            copy_from_file(
                conn, adapter.schema, "dados", f, columns=["a", "b"], delimiter=";"
            )
            raise RuntimeError("queda")
    assert _estatisticas(conn, adapter.schema, "dados")[0] is None
