"""CLI principal do motor quantilica-sql (montável em quantilica-cli)."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, cast

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from quantilica_sql import __version__
from quantilica_sql.adapters import get_adapter, list_supported_domains
from quantilica_sql.core.compare import compare_schemas
from quantilica_sql.core.tablespaces import list_tablespaces
from quantilica_sql.database import get_connection, inspect_schemas
from quantilica_sql.plugin_manager import PluginManager
from quantilica_sql.runner import run_pipeline
from quantilica_sql.scaffold import PipelineType, scaffold_catalog, scaffold_pipeline
from quantilica_sql.validator import PipelineValidator
from quantilica_sql.vigente import (
    ViewUnavailableError,
    converter_selects_versions,
    vigente_view,
)

app = typer.Typer(
    name="sql",
    help="Motor unificado de ingestão e pipelines analíticos no PostgreSQL.",
    no_args_is_help=True,
)

plugin_app = typer.Typer(help="Gerenciamento de repositórios de pipelines (plugins).")
app.add_typer(plugin_app, name="plugin")

lake_app = typer.Typer(help="Lake de Parquet para microdados (extra 'lake').")
app.add_typer(lake_app, name="lake")

maint_app = typer.Typer(help="Tarefas de manutenção, índices e tablespaces.")
app.add_typer(maint_app, name="maintenance")

console = Console()


@app.callback()
def main_callback(
    version: bool = typer.Option(
        False, "--version", "-V", help="Exibe versão do quantilica-sql e encerra."
    ),
) -> None:
    """Motor PostgreSQL da Quantilica."""
    if version:
        console.print(f"quantilica-sql v{__version__}")
        raise typer.Exit()


@app.command("status")
def cmd_status() -> None:
    """Exibe o raio-x consolidado de schemas, tamanhos e tabelas no PostgreSQL."""
    try:
        with get_connection() as conn:
            schemas = inspect_schemas(conn)
            table = Table(title="Schemas no PostgreSQL (Banco 'dados')")
            table.add_column("Schema", style="cyan", no_wrap=True)
            table.add_column("Tabelas", justify="right", style="green")
            table.add_column("Tamanho Total", justify="right", style="magenta")

            for s in schemas:
                table.add_row(s["schema"], str(s["table_count"]), s["size_pretty"])

            console.print(table)
    except Exception as exc:
        console.print(f"[red]Erro ao conectar ao PostgreSQL:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("load")
def cmd_load(
    domain: Annotated[
        str,
        typer.Argument(
            help=f"Domínio a carregar ({', '.join(list_supported_domains())})"
        ),
    ],
    source_path: Annotated[
        str | None,
        typer.Option(
            "--source-path", "-s", help="Caminho do arquivo ou diretório raiz"
        ),
    ] = None,
    competencia: Annotated[
        str | None,
        typer.Option(
            "--competencia",
            "-c",
            help="Competência (YYYY-MM ou lista por vírgula)",
        ),
    ] = None,
    all_partitions: Annotated[
        bool,
        typer.Option(
            "--all",
            "-a",
            help="Carrega todas as competências/partições disponíveis no diretório",
        ),
    ] = False,
    table: Annotated[
        str | None,
        typer.Option(
            "--table",
            "-t",
            help="Filtra por tabela/grupo específico (ex: empresas, estabelecimentos)",
        ),
    ] = None,
    tablespace: Annotated[
        str,
        typer.Option("--tablespace", help="Tablespace no PostgreSQL (ex: ts_rfb)"),
    ] = "",
    staging_dir: Annotated[
        str | None,
        typer.Option(
            "--staging-dir",
            help="Diretório SSD local para staging de arquivos grandes",
        ),
    ] = None,
    force: Annotated[
        bool,
        typer.Option(
            "--force",
            "-f",
            help="Força recarga mesmo se já registrado em arquivo_carregado",
        ),
    ] = False,
    historico: Annotated[
        bool,
        typer.Option(
            "--historico",
            help="SIDRA: com --all/--table, carrega todas as versões de cada "
            "consulta (não só a vigente), da mais antiga para a mais nova",
        ),
    ] = False,
    recriar: Annotated[
        bool,
        typer.Option(
            "--recriar",
            help="SIDRA: renomeia o esquema antigo (0.3.x) para dados_legado_v0 e "
            "cria o esquema novo (sem migração de dados)",
        ),
    ] = False,
) -> None:
    """Executa a rotina de carga para uma fonte de dados no PostgreSQL."""
    try:
        adapter = get_adapter(domain)
        console.print(
            f"[cyan]Iniciando carga do domínio:[/cyan] {adapter.domain} "
            f"[dim](schema: {adapter.schema})[/dim]"
        )
        path_obj = Path(source_path) if source_path else None
        staging_obj = Path(staging_dir) if staging_dir else None
        with get_connection(autocommit=True) as conn:
            rows = adapter.load(
                conn,
                path_obj,
                competencia=competencia,
                all_partitions=all_partitions,
                table=table,
                tablespace=tablespace,
                staging_dir=staging_obj,
                force=force,
                historico=historico,
                recriar=recriar,
            )
            console.print(
                f"[green]Carga concluída![/green] {rows:,} linhas processadas."
            )
            descartados = getattr(adapter, "descartados", 0)
            if descartados:
                console.print(
                    f"[yellow]{descartados:,} ponto(s) com data ou valor inválido "
                    "não foram carregados (detalhes nos avisos acima).[/yellow]"
                )
    except Exception as exc:
        console.print(f"[red]Falha na carga do domínio '{domain}':[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("run")
def cmd_run(
    pipeline: Annotated[
        str,
        typer.Argument(help="Id, nome ou caminho do pipeline (ex: macro/juros)"),
    ],
    raw_schema: Annotated[
        str | None,
        typer.Option(
            "--raw-schema",
            help="Schema raw no search_path (default: inferido do fetch.toml)",
        ),
    ] = None,
    target_schema: Annotated[
        str | None,
        typer.Option(
            "--target-schema",
            help="Schema de destino para tabelas/views (sobrescreve analytics)",
        ),
    ] = None,
) -> None:
    """Executa um pipeline de transformação SQL na camada analytics."""
    console.print(f"[cyan]Executando pipeline analítico:[/cyan] {pipeline}")
    try:
        res = run_pipeline(pipeline, raw_schema=raw_schema, target_schema=target_schema)
        console.print(
            f"[green]Pipeline '{pipeline}' executado com sucesso![/green] "
            f"Materializados: {', '.join(res['materialized'])}"
        )
    except Exception as exc:
        console.print(f"[red]Erro ao executar pipeline '{pipeline}':[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("validate")
def cmd_validate(
    catalog: Annotated[
        Path,
        typer.Argument(help="Raiz do catálogo (com manifest.toml) ou de um pipeline"),
    ] = Path("."),
    strict: Annotated[
        bool,
        typer.Option("--strict", help="Trata avisos como erros."),
    ] = False,
) -> None:
    """Valida manifest, fetch.toml e transform.toml de um catálogo, sem banco."""
    validator = PipelineValidator()
    if (catalog / "manifest.toml").exists():
        report = validator.validate_catalog(catalog)
    else:
        report = validator.validate_pipeline_dir(catalog)
    for issue in report.errors:
        console.print(f"[red]erro[/red] {issue}")
    for issue in report.warnings:
        console.print(f"[yellow]aviso[/yellow] {issue}")
    if report.errors or (strict and report.warnings):
        raise typer.Exit(code=1)
    console.print("[green]Catálogo válido.[/green]")


def _require_lake():
    try:
        import duckdb  # noqa: F401
    except ImportError as exc:
        console.print(
            "[red]O lake exige o extra 'lake':[/red] "
            "uv add 'quantilica-sql[lake]' (instala o duckdb)"
        )
        raise typer.Exit(code=2) from exc


def _convert_counts(result) -> tuple[int, int, int, list]:
    """``(convertidos, pulados, n_erros, mensagens)`` do retorno de um conversor.

    Os campos podem ser inteiros ou coleções (usa-se o tamanho nas contagens).
    """

    def count(value) -> int:
        if value is None:
            return 0
        return value if isinstance(value, int) else len(value)

    errors = getattr(result, "errors", None)
    items = [] if errors is None or isinstance(errors, int) else list(errors)
    return (
        count(getattr(result, "converted", None)),
        count(getattr(result, "skipped", None)),
        count(errors),
        items,
    )


@lake_app.command("convert")
def cmd_lake_convert(
    source: Annotated[
        str, typer.Argument(help="Fonte com conversor instalado (ex.: tesouro-direto)")
    ],
    source_dir: Annotated[
        Path | None,
        typer.Option(
            "--source-dir", "-s", help="Pasta da fonte (default: storage/<fonte>)"
        ),
    ] = None,
    dataset: Annotated[
        str | None, typer.Option("--dataset", help="Converte só este dataset")
    ] = None,
    lake: Annotated[
        Path | None, typer.Option("--lake", help="Raiz do lake (QUANTILICA_LAKE_DIR)")
    ] = None,
    force: Annotated[
        bool, typer.Option("--force", help="Reconverte mesmo com o mesmo hash")
    ] = False,
) -> None:
    """Converte os arquivos brutos de uma fonte em Parquet Hive (via o fetcher)."""
    from quantilica.core.lake import load_lake_converter

    from quantilica_sql.config import get_settings
    from quantilica_sql.lake import lake_root

    converter = load_lake_converter(source)
    if converter is None:
        console.print(
            f"[red]Fonte sem conversor instalado:[/red] {source}. "
            f"Instale com: quantilica install {source} --extra analysis"
        )
        raise typer.Exit(code=1)
    root = source_dir or get_settings().storage_root / source
    if not root.is_dir():
        console.print(f"[red]Pasta não encontrada:[/red] {root}")
        raise typer.Exit(code=1)
    target = lake_root(lake)
    try:
        # O conversor lê só a versão vigente de cada arquivo bruto, nunca todas
        # as versões carimbadas da pasta; quem escolhe a vigente por conta própria
        # (``selects_versions = True``) recebe a pasta original.
        with vigente_view(root, skip=converter_selects_versions(converter)) as (
            entrada,
            ignorados,
        ):
            if ignorados:
                console.print(
                    f"[dim]Bruto com versões antigas: {ignorados} arquivo(s) fora "
                    "da conversão (só a versão vigente é lida).[/dim]"
                )
            result = converter.convert(
                entrada,
                target,
                datasets=[dataset] if dataset else None,
                force=force,
            )
    except ViewUnavailableError as exc:
        console.print(f"[red]Erro:[/red] {escape(str(exc))}")
        raise typer.Exit(code=1) from None
    except ImportError as exc:
        console.print(
            f"[red]O conversor de {source} requer o extra 'analysis':[/red] "
            f"quantilica install {source} --extra analysis ({exc})"
        )
        raise typer.Exit(code=1) from exc
    converted, skipped, n_errors, messages = _convert_counts(result)
    summary = Table(show_header=False, box=None, pad_edge=False)
    summary.add_row("[green]convertidos[/green]", str(converted))
    summary.add_row("[dim]pulados[/dim]", str(skipped))
    summary.add_row(
        "[red]erros[/red]" if n_errors else "[dim]erros[/dim]", str(n_errors)
    )
    console.print(f"lake {target}")
    console.print(summary)
    for message in messages:
        console.print(f"  [red]✗[/red] {escape(str(message))}")
    if n_errors:
        raise typer.Exit(code=1)


@lake_app.command("status")
def cmd_lake_status(
    lake: Annotated[Path | None, typer.Option("--lake", help="Raiz do lake")] = None,
) -> None:
    """Mostra arquivos, linhas e tamanho de cada dataset do lake."""
    _require_lake()
    from quantilica_sql.lake import lake_root

    root = lake_root(lake)
    table = Table(title=f"Lake: {root}")
    for col in ("Fonte", "Dataset", "Arquivos", "MB"):
        table.add_column(col)
    for source_dir in sorted(p for p in root.glob("*") if p.is_dir()):
        if source_dir.name.startswith("."):
            continue
        for dataset_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
            files = list(dataset_dir.rglob("*.parquet"))
            size = sum(f.stat().st_size for f in files) / 1_048_576
            table.add_row(
                source_dir.name, dataset_dir.name, str(len(files)), f"{size:,.1f}"
            )
    console.print(table)


@app.command("compare")
def cmd_compare(
    schema_a: Annotated[str, typer.Argument(help="Schema de referência")],
    schema_b: Annotated[str, typer.Argument(help="Schema a conferir")],
    table: Annotated[
        list[str] | None,
        typer.Option("--table", "-t", help="Limita a estas tabelas (repetível)"),
    ] = None,
) -> None:
    """Compara tabela a tabela dois schemas (paridade antes de uma troca)."""
    with get_connection() as conn:
        report = compare_schemas(conn, schema_a, schema_b, table)
    out = Table(title=f"{schema_a} × {schema_b}")
    for col in ("Tabela", "Linhas A", "Linhas B", "Só em A", "Só em B", "Situação"):
        out.add_column(col)
    for d in report.diffs:
        out.add_row(
            d.table,
            "" if d.rows_a is None else f"{d.rows_a:,}",
            "" if d.rows_b is None else f"{d.rows_b:,}",
            str(d.only_a),
            str(d.only_b),
            "[green]igual[/green]" if d.ok else f"[red]{d.note or 'difere'}[/red]",
        )
    console.print(out)
    if not report.ok:
        raise typer.Exit(code=1)


@app.command("tablespaces")
def cmd_tablespaces() -> None:
    """Lista as tablespaces configuradas na instância PostgreSQL."""
    try:
        with get_connection() as conn:
            ts_list = list_tablespaces(conn)
            table = Table(title="Tablespaces PostgreSQL")
            table.add_column("Nome", style="cyan")
            table.add_column("Local Físico", style="yellow")
            table.add_column("Tamanho", justify="right", style="magenta")

            for ts in ts_list:
                table.add_row(ts["name"], ts["location"], ts["size_pretty"])

            console.print(table)
    except Exception as exc:
        console.print(f"[red]Erro ao consultar tablespaces:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@plugin_app.command("list")
def cmd_plugin_list() -> None:
    """Lista catálogos de pipelines declarativos instalados."""
    mgr = PluginManager()
    plugins = mgr.list_plugins()
    if not plugins:
        console.print("[dim]Nenhum plugin de pipeline instalado.[/dim]")
        return

    table = Table(title="Plugins de Pipelines Instalados")
    table.add_column("Alias", style="cyan")
    table.add_column("Caminho Local", style="dim")
    for p in plugins:
        table.add_row(p["alias"], p["path"])
    console.print(table)


@plugin_app.command("install")
def cmd_plugin_install(
    url: Annotated[str, typer.Argument(help="URL Git do repositório de pipelines")],
    alias: Annotated[
        str | None,
        typer.Option("--alias", "-a", help="Nome do alias para o catálogo"),
    ] = None,
) -> None:
    """Instala ou atualiza um catálogo de pipelines via Git."""
    mgr = PluginManager()
    try:
        target = mgr.install(url, alias)
        console.print(f"[green]Plugin instalado com sucesso em:[/green] {target}")
    except Exception as exc:
        console.print(f"[red]Erro ao instalar plugin:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@plugin_app.command("remove")
def cmd_plugin_remove(
    alias: Annotated[str, typer.Argument(help="Alias do plugin a remover")],
) -> None:
    """Remove um catálogo de pipelines instalado."""
    mgr = PluginManager()
    try:
        removed = mgr.remove(alias)
        if removed:
            console.print(f"[green]Plugin '{alias}' removido com sucesso.[/green]")
        else:
            console.print(f"[yellow]Plugin '{alias}' não encontrado.[/yellow]")
    except Exception as exc:
        console.print(f"[red]Erro ao remover plugin:[/red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command("scaffold")
def cmd_scaffold(
    name: Annotated[str, typer.Argument(help="Nome do pipeline ou catálogo")],
    type: Annotated[
        str,
        typer.Option(
            "--type",
            "-t",
            help="Tipo de pipeline: ibge, bcb, general (padrão: general)",
        ),
    ] = "general",
    output_dir: Annotated[
        Path | None,
        typer.Option("--output-dir", "-o", help="Diretório de saída (padrão: cwd)"),
    ] = None,
    catalog: Annotated[
        bool,
        typer.Option(
            "--catalog", help="Criar catálogo completo com manifest.toml e README.md"
        ),
    ] = False,
    description: Annotated[
        str,
        typer.Option(
            "--description", "-d", help="Descrição do catálogo (com --catalog)"
        ),
    ] = "",
) -> None:
    """Gera scaffold de pipeline ou catálogo declarativo.

    Exemplos:
      quantilica-sql scaffold meu_pipeline --type ibge
      quantilica-sql scaffold meu_catalogo --catalog --description "Meu catálogo"
    """
    target_dir = output_dir or Path.cwd()
    if catalog:
        console.print(f"[cyan]Criando catálogo:[/cyan] {name}")
        try:
            path = scaffold_catalog(target_dir, name, description)
            console.print(f"[green]Catálogo criado em:[/green] {path}")
        except Exception as exc:
            console.print(f"[red]Erro ao criar catálogo:[/red] {exc}")
            raise typer.Exit(code=1) from exc
    else:
        console.print(f"[cyan]Criando pipeline ({type}):[/cyan] {name}")
        try:
            path = scaffold_pipeline(target_dir, name, cast("PipelineType", type))
            console.print(f"[green]Pipeline criado em:[/green] {path}")
        except ValueError as exc:
            console.print(f"[red]Erro de validação:[/red] {exc}")
            raise typer.Exit(code=1) from exc
        except Exception as exc:
            console.print(f"[red]Erro ao criar pipeline:[/red] {exc}")
            raise typer.Exit(code=1) from exc


def main() -> None:
    """Entry point standalone para a CLI quantilica-sql."""
    app()


if __name__ == "__main__":
    main()
