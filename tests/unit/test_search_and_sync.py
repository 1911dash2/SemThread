"""Unit tests for Local RRF Hybrid Search, ES 8.x RRF payload, SHA256 sync, and DDL circuit breaker."""

from __future__ import annotations

import duckdb
import pytest

from semthread.application.semantic_service import SemanticLayerService
from semthread.application.sync_and_patrol import SyncAndPatrolService
from semthread.domain.dag import AtomicSemanticRegistry, SemanticDAGSnapshot
from semthread.domain.errors import SemanticLayerError
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import SemanticDSL
from semthread.infrastructure.catalog.yaml_repository import YamlCatalogRepository
from semthread.infrastructure.demo_seed import seed_power_swap_warehouse
from semthread.infrastructure.engines.duckdb_adapter import DuckDBEngineAdapter
from semthread.infrastructure.llm.heuristic_adapter import HashNgramEmbeddingAdapter
from semthread.infrastructure.metadata.harvester import MetadataHarvesterAdapter
from semthread.infrastructure.runtime.auth import PolicyAuthAdapter
from semthread.infrastructure.search.elasticsearch8 import build_es8_rrf_search_payload
from semthread.infrastructure.search.local_hybrid import LocalHybridSearchAdapter


@pytest.mark.asyncio
async def test_local_hybrid_search_and_doc_isolation(tmp_path) -> None:
    repo = YamlCatalogRepository("catalog")
    snap = SemanticDAGSnapshot(repo.load_bundle())
    reg = AtomicSemanticRegistry(snap)
    lookup = DimensionLookupRegistry()
    search = LocalHybridSearchAdapter()
    embed = HashNgramEmbeddingAdapter()
    engine = DuckDBEngineAdapter(":memory:")
    seed_power_swap_warehouse(engine.connection)
    meta = MetadataHarvesterAdapter(engine, cache_file=tmp_path / "meta.json")

    sync = SyncAndPatrolService(repo, reg, lookup, search, embed, engine, meta)
    res1 = await sync.sync_catalog()
    assert res1["upserted"] == res1["total_objects"]
    assert res1["business_docs"] >= 2

    # Second sync with zero changes -> 0 upserted!
    res2 = await sync.sync_catalog()
    assert res2["upserted"] == 0
    assert res2["unchanged"] == res1["total_objects"]

    svc = SemanticLayerService(reg, lookup, search, embed, engine, meta, PolicyAuthAdapter())
    cards = await svc.discover("11月各城市的换电万单客诉率", top_k=8)
    assert any(c.name == "swap_complaint_rate" for c in cards)
    # Business docs never leak into semantic object discovery
    assert all(c.kind != "business_doc" for c in cards)

    docs = await svc.discover_business_docs("11月高峰换电补贴")
    assert len(docs) >= 1


@pytest.mark.asyncio
async def test_ddl_change_explain_circuit_breaker(tmp_path) -> None:
    repo = YamlCatalogRepository(tmp_path / "catalog")
    # Copy built-in catalog into tmp_path
    src_repo = YamlCatalogRepository("catalog")
    for p in (src_repo.catalog_dir).rglob("*.yml"):
        rel = p.relative_to(src_repo.catalog_dir)
        dest = repo.catalog_dir / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(p.read_text(encoding="utf-8"), encoding="utf-8")

    snap = SemanticDAGSnapshot(repo.load_bundle())
    reg = AtomicSemanticRegistry(snap)
    lookup = DimensionLookupRegistry()
    search = LocalHybridSearchAdapter()
    embed = HashNgramEmbeddingAdapter()
    engine = DuckDBEngineAdapter(":memory:")
    seed_power_swap_warehouse(engine.connection)
    meta = MetadataHarvesterAdapter(engine, cache_file=tmp_path / "meta.json")

    sync = SyncAndPatrolService(repo, reg, lookup, search, embed, engine, meta)
    await sync.sync_catalog()
    svc = SemanticLayerService(reg, lookup, search, embed, engine, meta, PolicyAuthAdapter())

    # Drop critical column on upstream physical table -> patrol trips circuit breaker
    engine.connection.execute("ALTER TABLE dwd.dwd_power_swap_complaint_di DROP COLUMN is_valid;")
    patrol_res = await sync.patrol_ddl_change("dwd.dwd_power_swap_complaint_di")
    assert "power_swap.metric.swap_complaint_rate" in patrol_res["tripped"]
    assert patrol_res["staged_proposal_id"] is not None

    # Circuit-broken metric is filtered out of valid semantic search AND blocked on compile
    cards = await svc.discover("换电万单客诉率", top_k=8, only_valid=True)
    assert not any(c.name == "swap_complaint_rate" for c in cards)
    with pytest.raises(SemanticLayerError):
        await svc.compile_dsl(SemanticDSL(metrics=["swap_complaint_rate"]))


def test_es8_rrf_payload_structure() -> None:
    payload = build_es8_rrf_search_payload("换电渗透率", [0.1, 0.2], top_k=8, domain="power_swap")
    rrf = payload["retriever"]["rrf"]
    assert payload["size"] == 8
    assert rrf["rank_constant"] == 60
    assert "label^5" in rrf["retrievers"][0]["standard"]["query"]["bool"]["must"]["multi_match"]["fields"]
    assert rrf["retrievers"][1]["knn"]["field"] == "enriched_card_vector"
