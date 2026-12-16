"""End-to-end tests for FastAPI REST, Playground, 5-way Orchestrator, RLS, PII, Self-Heal & Artifacts."""

from __future__ import annotations

import shutil
from pathlib import Path

from fastapi.testclient import TestClient

from semthread.bootstrap import build_container
from semthread.domain.models import SemanticDSL, TenantContext
from semthread.entrypoints.api.app import create_app
from semthread.infrastructure.config import DatasourceConfig, SemThreadConfig
from semthread.orchestration.contracts import Track2SqlDraft


class _SelfHealingMockLLM:
    """Wraps HeuristicOfflineLLMAdapter to test 2-round Track-2 Reflection self-healing."""

    def __init__(self) -> None:
        from semthread.infrastructure.llm.heuristic_adapter import HeuristicOfflineLLMAdapter

        self._inner = HeuristicOfflineLLMAdapter()
        self._track2_calls = 0

    async def complete_structured(self, system_prompt, user_prompt, response_model):
        if response_model is Track2SqlDraft:
            self._track2_calls += 1
            if self._track2_calls == 1:
                # Deliberately omit LIMIT and wrap bucket column in CAST -> triggers SELF_HEAL_REWRITE
                return Track2SqlDraft(
                    sql="SELECT order_id, wait_seconds FROM dwd.dwd_swap_order_detail WHERE dt = '2026-11-20' AND CAST(city_code AS VARCHAR) = '110000'"
                )
            if self._track2_calls == 2:
                # Fix CAST, still missing LIMIT -> triggers 2nd self-heal
                return Track2SqlDraft(
                    sql="SELECT order_id, wait_seconds FROM dwd.dwd_swap_order_detail WHERE dt = '2026-11-20' AND city_code = 110000"
                )
            # Round 2 fix: valid guarded SQL returning 60 rows -> triggers >50 artifact isolation!
            return Track2SqlDraft(
                sql="SELECT order_id, wait_seconds FROM dwd.dwd_swap_order_detail WHERE dt = '2026-11-20' AND city_code = 110000 LIMIT 100"
            )
        return await self._inner.complete_structured(system_prompt, user_prompt, response_model)

    async def complete_text(self, system_prompt, user_prompt):
        return await self._inner.complete_text(system_prompt, user_prompt)


def _make_test_client(tmp_path: Path, llm_override=None) -> TestClient:
    cat_dir = tmp_path / "catalog"
    shutil.copytree("catalog", cat_dir)
    cfg = SemThreadConfig(
        catalog_dir=str(cat_dir),
        runtime_dir=str(tmp_path / ".semthread"),
        datasources={"demo_warehouse": DatasourceConfig(dsn=":memory:")},
    )
    ctr = build_container(config=cfg, llm_override=llm_override)
    app = create_app(ctr)
    return TestClient(app)


def test_rest_ask_zero_join_clarify_and_playground(tmp_path: Path) -> None:
    with _make_test_client(tmp_path) as client:
        assert client.get("/health").status_code == 200
        pg = client.get("/playground")
        assert pg.status_code == 200 and "SemThread Playground" in pg.text

        # 1. Zero-Join multi-metric ask
        r1 = client.post("/v1/ask", json={"question": "查一下沪11月换电万单客诉率和习惯占比"})
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["status"] == "success"
        assert d1["track"] == "track1_semantic"
        assert d1["zero_join_applied"] is True
        assert d1["rows"][0]["swap_complaint_rate"] == 100.0
        assert d1["rows"][0]["swap_habit_ratio"] == 0.75

        # 2. Ambiguous "换电渗透率" -> stateless clarification card -> pick -> success + synonym proposal
        r2 = client.post("/v1/ask", json={"question": "11月换电渗透率是多少"})
        d2 = r2.json()
        assert d2["status"] == "clarify_required"
        assert d2["clarification_token"]
        chosen_fqn = d2["clarification_choices"][0]["object_fqn"]

        r3 = client.post(
            "/v1/ask",
            json={
                "question": "11月换电渗透率是多少",
                "clarification_token": d2["clarification_token"],
                "selected_fqn": chosen_fqn,
            },
        )
        assert r3.json()["status"] == "success"
        proposals = client.get("/v1/admin/proposals").json()
        assert any(p["proposal_type"] == "synonym_patch" for p in proposals)

        # 3. Dual-atom composition
        r4 = client.post("/v1/ask", json={"question": "11月各城市有效客诉单量除以换电次数的比值"})
        d4 = r4.json()
        assert d4["status"] == "success"
        assert "双原子安全组合" in d4["answer_summary"]

        # 4. Out-of-bounds dimension prompt
        r5 = client.post("/v1/ask", json={"question": "按车身颜色看换电习惯占比"})
        assert r5.json()["status"] == "clarify_required"


def test_rls_rbac_pii_and_self_heal_artifact_isolation(tmp_path: Path) -> None:
    mock_llm = _SelfHealingMockLLM()
    with _make_test_client(tmp_path, llm_override=mock_llm) as client:
        # 1. Track-2 self-heal (2 rounds) + >50 row artifact isolation
        r_t2 = client.post("/v1/ask", json={"question": "查一下备注乱码正则明细"})
        d_t2 = r_t2.json()
        assert d_t2["status"] == "success"
        assert d_t2["track"] == "track2_guarded_sql"
        assert d_t2["yellow_card_warning"] is not None
        assert d_t2["self_heal_attempts"] == 2
        assert d_t2["truncated_to_artifact"] is True
        assert d_t2["artifact_id"] is not None

        art = client.get(f"/v1/artifacts/{d_t2['artifact_id']}")
        assert art.status_code == 200
        assert art.json()["row_count"] == 60

        # 2. Row-Level Security (RLS) injection
        r_rls = client.post(
            "/v1/semantic/execute",
            json={
                "dsl": {
                    "metrics": ["swap_cnt"],
                    "dimensions": ["city"],
                    "time_range": {"start": "2026-11-01", "end": "2026-11-30"},
                },
                "tenant": {"user_id": "east_ops", "row_filters": {"city": "上海市"}},
            },
        )
        assert r_rls.status_code == 200
        rls_data = r_rls.json()
        assert [row["city"] for row in rls_data["result"]["rows"]] == ["上海市"]
        assert any("RLS:city=上海市" in b for b in rls_data["compiled"]["ui_filter_badges"])

        # 3. RBAC table deny
        r_rbac = client.post(
            "/v1/semantic/compile",
            json={
                "dsl": {"metrics": ["swap_cnt"], "time_range": {"start": "2026-11-01", "end": "2026-11-30"}},
                "tenant": {"user_id": "restricted", "allowed_tables": ["dim.dim_city_info"]},
            },
        )
        assert r_rbac.status_code == 422
        assert r_rbac.json()["violated_rule"] == "RBAC_ACCESS_DENIED"

        # 4. Cross-CTE PII taint block
        r_pii = client.post(
            "/v1/semantic/track2-execute",
            json={
                "sql": "WITH p AS (SELECT user_id, phone FROM dwd.dwd_user_contact_detail WHERE dt = '2026-11-20') SELECT user_id, phone FROM p LIMIT 10"
            },
        )
        assert r_pii.status_code == 422
        assert r_pii.json()["violated_rule"] == "PII_TAINT_LEAK_BLOCKED"
