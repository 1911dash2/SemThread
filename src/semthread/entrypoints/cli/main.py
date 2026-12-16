"""Typer CLI entrypoint for SemThread: init, check, sync, patrol, serve, ask, draft, flywheel, eval, mcp."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import typer
import uvicorn

from semthread.bootstrap import build_container
from semthread.domain.models import SqlDialect
from semthread.entrypoints.api.app import create_app
from semthread.entrypoints.mcp.server import SemThreadMCPServer
from semthread.infrastructure.config import SemThreadConfig
from semthread.orchestration.contracts import AskRequest

app = typer.Typer(name="semthread", help="SemThread Agentic Semantic Layer CLI")


@app.command()
def init(
    demo: bool = typer.Option(True, "--demo/--no-demo", help="Initialize demo config and DuckDB warehouse."),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Initialize SemThread configuration and optional built-in Power-Swap DuckDB demo."""
    if not config.exists():
        example = Path("semthread.example.yaml")
        if example.exists():
            config.write_text(example.read_text(encoding="utf-8"), encoding="utf-8")
        else:
            config.write_text(
                "catalog_dir: ./catalog\n"
                "runtime_dir: ./.semthread\n"
                "default_datasource: demo_warehouse\n"
                "datasources:\n"
                "  demo_warehouse:\n"
                "    dialect: duckdb\n"
                "    dsn: ./.semthread/demo.duckdb\n"
                "search:\n"
                "  provider: local\n"
                "llm:\n"
                "  provider: auto\n",
                encoding="utf-8",
            )
    if demo:
        ctr = build_container(config_path=config)
        sync_res = asyncio.run(ctr.initialize_runtime())
        typer.echo(f"Demo initialized: {json.dumps(sync_res, ensure_ascii=False)}")
    else:
        typer.echo(f"Config created at {config}")


@app.command()
def check(config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c")) -> None:
    """Validate YAML DAG, check EXPLAIN against warehouse, and sync search index."""
    ctr = build_container(config_path=config)
    sync_res = asyncio.run(ctr.initialize_runtime())
    snap = ctr.registry.snapshot
    broken: list[str] = []
    for table in list(snap.table_to_objects.keys()):
        if table.startswith("dim."):
            continue
        patrol = asyncio.run(ctr.sync_service.patrol_ddl_change(table, stage_fix_proposal=False))
        broken.extend(patrol["tripped"])

    typer.echo(
        json.dumps(
            {
                "dag_valid": True,
                "semantic_version_id": snap.version_id,
                "sync": sync_res,
                "explain_broken": broken,
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    if broken:
        raise typer.Exit(code=1)


@app.command()
def sync(
    force: bool = typer.Option(False, "--force"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Incrementally sync YAML catalog cards & business docs to search index."""
    ctr = build_container(config_path=config)
    res = asyncio.run(ctr.initialize_runtime() if force else ctr.sync_service.sync_catalog(force=force))
    typer.echo(json.dumps(res, indent=2, ensure_ascii=False))


@app.command()
def patrol(
    table: str = typer.Option(..., "--table", "-t", help="Physical table name to patrol."),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Run DDL change EXPLAIN patrol and trip circuit breakers on broken metrics."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    res = asyncio.run(ctr.sync_service.patrol_ddl_change(table))
    typer.echo(json.dumps(res, indent=2, ensure_ascii=False))


@app.command()
def serve(
    host: str = typer.Option("0.0.0.0", "--host"),
    port: int = typer.Option(8000, "--port"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Start SemThread FastAPI + Playground + HTTP MCP gateway."""
    cfg = SemThreadConfig.load(config)
    ctr = build_container(config=cfg)
    fastapi_app = create_app(ctr)
    uvicorn.run(fastapi_app, host=host, port=port)


@app.command()
def ask(
    question: str = typer.Argument(..., help="Natural language analytics question."),
    dialect: SqlDialect = typer.Option(SqlDialect.DUCKDB, "--dialect", "-d"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Ask a natural language question through the full SemThread orchestrator."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    resp = asyncio.run(ctr.orchestrator.handle_ask(AskRequest(question=question, dialect=dialect)))
    typer.echo(json.dumps(resp.model_dump(mode="json"), indent=2, ensure_ascii=False, default=str))


@app.command()
def draft(
    sql_file: Path = typer.Option(..., "--sql-file", help="File containing SQL queries separated by ';'."),
    tables: str = typer.Option("", "--tables", help="Comma-separated physical table names."),
    domain: str = typer.Option("default", "--domain"),
    dialect: str = typer.Option("trino", "--dialect"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Offline AST+LLM YAML Refinery: generate a candidate proposal into catalog/_proposals/."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    raw_sqls = [s.strip() for s in sql_file.read_text(encoding="utf-8").split(";") if s.strip()]
    tbl_list = [t.strip() for t in tables.split(",") if t.strip()]
    prop = asyncio.run(ctr.refinery.draft_from_sql(raw_sqls, tbl_list, domain=domain, dialect=dialect))
    typer.echo(json.dumps(prop.model_dump(mode="json"), indent=2, ensure_ascii=False))


@app.command()
def flywheel(
    min_users: int = typer.Option(2, "--min-users"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Cluster denoised Track-2 overflow queries and stage YAML proposals."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    props = asyncio.run(ctr.refinery.run_flywheel(min_distinct_users=min_users))
    typer.echo(json.dumps([p.model_dump(mode="json") for p in props], indent=2, ensure_ascii=False))


@app.command(name="eval")
def evaluate(
    dialect: SqlDialect = typer.Option(SqlDialect.DUCKDB, "--dialect"),
    config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c"),
) -> None:
    """Run golden verified_queries benchmark enforcing Recall@8 >= 96% and Silent Error Rate < 1%."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    report = asyncio.run(ctr.eval_runner.run(dialect=dialect))
    typer.echo(json.dumps(report.model_dump(mode="json"), indent=2, ensure_ascii=False))
    if not report.passed_gate:
        raise typer.Exit(code=1)


@app.command()
def mcp(config: Path = typer.Option(Path("semthread.yaml"), "--config", "-c")) -> None:
    """Run MCP JSON-RPC 2.0 Server over stdio."""
    ctr = build_container(config_path=config)
    asyncio.run(ctr.initialize_runtime())
    server = SemThreadMCPServer(ctr.semantic_service)
    asyncio.run(server.run_stdio())
