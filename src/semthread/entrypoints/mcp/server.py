"""MCP JSON-RPC 2.0 Server (supporting both stdio loop and HTTP POST /v1/mcp)."""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any

from semthread.application.semantic_service import SemanticLayerService
from semthread.domain.errors import SemanticLayerError
from semthread.domain.models import SemanticDSL, SqlDialect, TenantContext


class SemThreadMCPServer:
    """Agent-Native MCP Server exposing progressive disclosure & deterministic compile/execute tools."""

    def __init__(self, semantic_service: SemanticLayerService) -> None:
        self.semantic_service = semantic_service

    def list_tools(self) -> list[dict[str, Any]]:
        return [
            {
                "name": "discover_semantic_cards",
                "description": "Stage 1 progressive disclosure: hybrid RRF search returning Top-8 enriched semantic cards (~150 chars each).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string"},
                        "top_k": {"type": "integer", "default": 8},
                        "domain": {"type": "string"},
                    },
                    "required": ["query"],
                },
            },
            {
                "name": "inspect_semantic_contract",
                "description": "Stage 2 progressive disclosure: expand full contract, allowed dimensions/quantiles, join edges, and lookup samples.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"object_fqn": {"type": "string"}},
                    "required": ["object_fqn"],
                },
            },
            {
                "name": "compile_semantic_dsl",
                "description": "Compile SemanticDSL deterministically via sqlglot AST (supports dry_run=true without executing).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "dsl": {"type": "object"},
                        "dry_run": {"type": "boolean", "default": True},
                    },
                    "required": ["dsl"],
                },
            },
            {
                "name": "execute_semantic_query",
                "description": "Stage 3: Compile SemanticDSL and execute deterministically with >50-row artifact isolation.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "dsl": {"type": "object"},
                        "tenant": {"type": "object"},
                    },
                    "required": ["dsl"],
                },
            },
            {
                "name": "execute_guarded_track2",
                "description": "Execute exploratory SQL guarded by 6 AST security rules + cross-CTE PII taint blocking.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "sql": {"type": "string"},
                        "dialect": {"type": "string", "default": "duckdb"},
                        "dry_run": {"type": "boolean", "default": False},
                    },
                    "required": ["sql"],
                },
            },
        ]

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            if name == "discover_semantic_cards":
                cards = await self.semantic_service.discover(
                    query=arguments["query"],
                    top_k=int(arguments.get("top_k", 8)),
                    domain=arguments.get("domain"),
                )
                return {"cards": [c.model_dump(mode="json") for c in cards]}

            if name == "inspect_semantic_contract":
                contract = await self.semantic_service.inspect(arguments["object_fqn"])
                return contract.model_dump(mode="json")

            if name == "compile_semantic_dsl":
                dsl = SemanticDSL.model_validate(arguments["dsl"])
                dry_run = bool(arguments.get("dry_run", True))
                compiled, res = await self.semantic_service.execute_dsl(
                    dsl=dsl,
                    dry_run=dry_run,
                )
                return {
                    "compiled": compiled.model_dump(mode="json"),
                    "result": res.model_dump(mode="json") if res else None,
                }

            if name == "execute_semantic_query":
                dsl = SemanticDSL.model_validate(arguments["dsl"])
                tenant = TenantContext.model_validate(arguments.get("tenant") or {})
                compiled, res = await self.semantic_service.execute_dsl(
                    dsl=dsl,
                    tenant=tenant,
                    dry_run=False,
                )
                return {
                    "compiled": compiled.model_dump(mode="json"),
                    "result": res.model_dump(mode="json") if res else None,
                }

            if name == "execute_guarded_track2":
                dialect = SqlDialect(arguments.get("dialect", "duckdb"))
                res = await self.semantic_service.execute_guarded_track2(
                    sql=arguments["sql"],
                    dialect=dialect,
                    dry_run=bool(arguments.get("dry_run", False)),
                )
                return {
                    "yellow_card": True,
                    "result": res.model_dump(mode="json") if res else None,
                }

            return {"error": f"Unknown tool: {name}"}
        except SemanticLayerError as err:
            return {"error_contract": err.to_dict()}

    async def handle_jsonrpc(self, req: dict[str, Any]) -> dict[str, Any]:
        req_id = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {"name": "semthread-mcp", "version": "0.1.0"},
                    "capabilities": {"tools": {}},
                },
            }
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": self.list_tools()}}
        if method == "tools/call":
            tool_name = params.get("name", "")
            args = params.get("arguments") or {}
            payload = await self.call_tool(tool_name, args)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, default=str)}]
                },
            }
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    async def run_stdio(self) -> None:
        while True:
            line = await asyncio.to_thread(sys.stdin.readline)
            if not line:
                break
            line = line.strip()
            if not line:
                continue
            req = json.loads(line)
            resp = await self.handle_jsonrpc(req)
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()
