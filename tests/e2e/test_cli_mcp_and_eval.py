"""End-to-end tests for MCP Server, CLI, Refinery Draft/Flywheel, Proposal Promotion, and Golden Eval."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from semthread.bootstrap import build_container
from semthread.entrypoints.api.app import create_app
from semthread.entrypoints.cli.main import app as cli_app
from semthread.infrastructure.config import DatasourceConfig, SemThreadConfig


@pytest.mark.asyncio
async def test_mcp_eval_draft_flywheel_and_promotion(tmp_path: Path) -> None:
    cat_dir = tmp_path / "catalog"
    shutil.copytree("catalog", cat_dir)
    cfg = SemThreadConfig(
        catalog_dir=str(cat_dir),
        runtime_dir=str(tmp_path / ".semthread"),
        datasources={"demo_warehouse": DatasourceConfig(dsn=":memory:")},
    )
    ctr = build_container(config=cfg)
    await ctr.initialize_runtime()

    # 1. Golden eval gate (Recall@8 >= 96% and Silent Error Rate < 1%)
    report = await ctr.eval_runner.run()
    assert report.total_cases >= 4
    assert report.recall_at_8 >= 0.96
    assert report.silent_error_rate < 0.01
    assert report.passed_gate is True

    # 2. Offline AST+LLM Refinery draft -> _proposals -> approve -> hot-swap DAG
    prop = await ctr.refinery.draft_from_sql(
        sql_list=["SELECT city_code, SUM(swap_order_cnt) FROM dws.dws_power_swap_order_1d GROUP BY city_code"],
        tables=["dws.dws_power_swap_order_1d"],
        domain="refinery_test",
    )
    assert prop.explain_valid is True
    assert len(ctr.governance.list_proposals()) == 1
    approved = await ctr.governance.approve_proposal(prop.proposal_id)
    assert approved["proposal"].status == "approved"
    assert "dws_power_swap_order_1d_cnt" in ctr.registry.snapshot.metrics

    # 3. Online Overflow Flywheel with dual-threshold denoiser (>= 2 distinct users)
    sql_ov = "SELECT city_code, COUNT(1) FROM dws.dws_power_swap_order_1d WHERE dt = '2026-11-12' GROUP BY city_code LIMIT 10"
    await ctr.audit_log.record_overflow_sql("u_alice", "统计城市订单行数", sql_ov, succeeded=True)
    await ctr.audit_log.record_overflow_sql("u_bob", "查各城市订单行数", sql_ov, succeeded=True)
    fly_props = await ctr.refinery.run_flywheel(min_distinct_users=2)
    assert len(fly_props) == 1

    # 4. MCP HTTP JSON-RPC tools/list & tools/call
    with TestClient(create_app(ctr)) as client:
        r_list = client.post("/v1/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert r_list.status_code == 200
        tools = [t["name"] for t in r_list.json()["result"]["tools"]]
        assert "discover_semantic_cards" in tools
        assert "execute_semantic_query" in tools

        r_call = client.post(
            "/v1/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "discover_semantic_cards", "arguments": {"query": "换电万单客诉率"}},
            },
        )
        assert r_call.status_code == 200
        assert "swap_complaint_rate" in r_call.json()["result"]["content"][0]["text"]


def test_cli_init_check_eval_and_ask(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    shutil.copytree(Path(__file__).resolve().parents[2] / "catalog", tmp_path / "catalog")
    runner = CliRunner()

    r_init = runner.invoke(cli_app, ["init", "--demo"])
    assert r_init.exit_code == 0, r_init.output

    r_check = runner.invoke(cli_app, ["check"])
    assert r_check.exit_code == 0, r_check.output

    r_eval = runner.invoke(cli_app, ["eval"])
    assert r_eval.exit_code == 0, r_eval.output
    assert '"passed_gate": true' in r_eval.output

    r_ask = runner.invoke(cli_app, ["ask", "查一下沪11月换电万单客诉率和习惯占比"])
    assert r_ask.exit_code == 0, r_ask.output
    assert '"zero_join_applied": true' in r_ask.output
