"""FastAPI REST Gateway, Playground, Webhooks, and MCP HTTP endpoint."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from semthread.bootstrap import SemThreadContainer, build_container
from semthread.domain.errors import SemanticLayerError
from semthread.domain.models import SemanticDSL, SqlDialect, TenantContext
from semthread.entrypoints.api.playground import PLAYGROUND_HTML
from semthread.entrypoints.mcp.server import SemThreadMCPServer
from semthread.orchestration.contracts import AskRequest


class DiscoverRequest(BaseModel):
    query: str
    top_k: int = 8
    domain: str | None = None
    only_valid: bool = True


class CompileOrExecuteRequest(BaseModel):
    dsl: SemanticDSL
    tenant: TenantContext = Field(default_factory=TenantContext)
    dry_run: bool = True
    explain_precheck: bool = False


class Track2ExecuteRequest(BaseModel):
    sql: str
    dialect: SqlDialect = SqlDialect.DUCKDB
    tenant: TenantContext = Field(default_factory=TenantContext)
    dry_run: bool = False


class DdlChangeWebhook(BaseModel):
    table_name: str


def create_app(container: SemThreadContainer | None = None) -> FastAPI:
    ctr = container or build_container()
    mcp_server = SemThreadMCPServer(ctr.semantic_service)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await ctr.initialize_runtime()
        yield

    app = FastAPI(
        title="SemThread Semantic Layer",
        version="0.1.0",
        description="Lightweight Agentic Semantic Layer with YAML SSOT, In-Memory DAG, Hybrid RRF Search & sqlglot Compiler.",
        lifespan=lifespan,
    )

    @app.exception_handler(SemanticLayerError)
    async def _semantic_error_handler(_req: Request, exc: SemanticLayerError) -> JSONResponse:
        return JSONResponse(status_code=422, content=exc.to_dict())

    @app.get("/health")
    async def health() -> dict[str, Any]:
        snap = ctr.registry.snapshot
        return {
            "status": "ok",
            "semantic_version_id": snap.version_id,
            "models": len(snap.models),
            "metrics": len(snap.metrics),
            "templates": len(snap.templates),
            "dialect": ctr.engine.dialect.value,
        }

    @app.get("/playground", response_class=HTMLResponse)
    async def playground() -> HTMLResponse:
        return HTMLResponse(PLAYGROUND_HTML)

    @app.post("/v1/ask")
    async def ask(req: AskRequest) -> dict[str, Any]:
        resp = await ctr.orchestrator.handle_ask(req)
        return resp.model_dump(mode="json")

    @app.post("/v1/semantic/discover")
    async def discover(req: DiscoverRequest) -> list[dict[str, Any]]:
        cards = await ctr.semantic_service.discover(
            query=req.query,
            top_k=req.top_k,
            domain=req.domain,
            only_valid=req.only_valid,
        )
        return [c.model_dump(mode="json") for c in cards]

    @app.get("/v1/semantic/inspect/{object_fqn:path}")
    async def inspect_object(object_fqn: str) -> dict[str, Any]:
        contract = await ctr.semantic_service.inspect(object_fqn)
        return contract.model_dump(mode="json")

    @app.post("/v1/semantic/compile")
    async def compile_dsl(req: CompileOrExecuteRequest) -> dict[str, Any]:
        compiled, res = await ctr.semantic_service.execute_dsl(
            dsl=req.dsl,
            tenant=req.tenant,
            dry_run=req.dry_run,
            explain_precheck=req.explain_precheck,
        )
        return {
            "compiled": compiled.model_dump(mode="json"),
            "result": res.model_dump(mode="json") if res else None,
        }

    @app.post("/v1/semantic/execute")
    async def execute_dsl(req: CompileOrExecuteRequest) -> dict[str, Any]:
        compiled, res = await ctr.semantic_service.execute_dsl(
            dsl=req.dsl,
            tenant=req.tenant,
            dry_run=False,
            explain_precheck=req.explain_precheck,
        )
        return {
            "compiled": compiled.model_dump(mode="json"),
            "result": res.model_dump(mode="json") if res else None,
        }

    @app.post("/v1/semantic/track2-execute")
    async def track2_execute(req: Track2ExecuteRequest) -> dict[str, Any]:
        res = await ctr.semantic_service.execute_guarded_track2(
            sql=req.sql,
            tenant=req.tenant,
            dialect=req.dialect,
            dry_run=req.dry_run,
        )
        return {
            "yellow_card_warning": "未命中官方认证口径，以下为基于物理表的受控探索 SQL 结果，请核对后使用。",
            "result": res.model_dump(mode="json") if res else None,
        }

    @app.get("/v1/artifacts/{artifact_id}")
    async def get_artifact(artifact_id: str) -> dict[str, Any]:
        data = await ctr.artifacts.load_artifact(artifact_id)
        if data is None:
            raise HTTPException(status_code=404, detail=f"Artifact '{artifact_id}' not found")
        return data

    @app.get("/v1/admin/proposals")
    async def list_proposals() -> list[dict[str, Any]]:
        return [p.model_dump(mode="json") for p in ctr.governance.list_proposals()]

    @app.post("/v1/admin/proposals/{proposal_id}/approve")
    async def approve_proposal(proposal_id: str) -> dict[str, Any]:
        out = await ctr.governance.approve_proposal(proposal_id)
        return {
            "proposal": out["proposal"].model_dump(mode="json"),  # type: ignore[union-attr]
            "sync": out["sync"],
        }

    @app.post("/v1/admin/proposals/{proposal_id}/reject")
    async def reject_proposal(proposal_id: str) -> dict[str, Any]:
        rec = ctr.governance.reject_proposal(proposal_id)
        return rec.model_dump(mode="json")

    @app.post("/v1/admin/sync")
    async def sync_catalog(force: bool = False) -> dict[str, Any]:
        return await ctr.sync_service.sync_catalog(force=force)

    @app.post("/v1/webhooks/ddl-change")
    async def webhook_ddl_change(payload: DdlChangeWebhook) -> dict[str, Any]:
        return await ctr.sync_service.patrol_ddl_change(payload.table_name)

    @app.post("/v1/webhooks/dim-refresh")
    async def webhook_dim_refresh() -> dict[str, Any]:
        loaded = await ctr.semantic_service.refresh_lookups()
        return {"refreshed_entries": loaded}

    @app.post("/v1/mcp")
    async def mcp_http(request: Request) -> dict[str, Any]:
        body = await request.json()
        return await mcp_server.handle_jsonrpc(body)

    return app
