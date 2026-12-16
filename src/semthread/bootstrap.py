"""Composition Root (bootstrap.py) wiring Domain Ports to Infrastructure Adapters."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path

from semthread.application.catalog_governance import CatalogGovernanceService
from semthread.application.semantic_service import SemanticLayerService
from semthread.application.sync_and_patrol import SyncAndPatrolService
from semthread.domain.dag import AtomicSemanticRegistry, SemanticDAGSnapshot
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import SqlDialect
from semthread.domain.ports import (
    ArtifactStorePort,
    AuditLogPort,
    AuthPort,
    CachePort,
    CatalogSourcePort,
    EmbeddingPort,
    LLMPort,
    MetadataPort,
    QueryEnginePort,
    SearchIndexPort,
)
from semthread.infrastructure.catalog.yaml_repository import YamlCatalogRepository
from semthread.infrastructure.config import SemThreadConfig
from semthread.infrastructure.demo_seed import seed_power_swap_warehouse
from semthread.infrastructure.engines.duckdb_adapter import DuckDBEngineAdapter
from semthread.infrastructure.engines.sqlalchemy_adapter import MultiDialectEngineAdapter
from semthread.infrastructure.llm.heuristic_adapter import (
    HashNgramEmbeddingAdapter,
    HeuristicOfflineLLMAdapter,
)
from semthread.infrastructure.llm.openai_adapter import (
    OpenAICompatibleEmbeddingAdapter,
    OpenAICompatibleLLMAdapter,
)
from semthread.infrastructure.metadata.harvester import MetadataHarvesterAdapter
from semthread.infrastructure.runtime.artifacts import FileArtifactStore
from semthread.infrastructure.runtime.audit import JsonlOverflowAuditLog
from semthread.infrastructure.runtime.auth import PolicyAuthAdapter
from semthread.infrastructure.runtime.cache import InMemoryTTLCache
from semthread.infrastructure.search.elasticsearch8 import Elasticsearch8SearchAdapter
from semthread.infrastructure.search.local_hybrid import LocalHybridSearchAdapter
from semthread.orchestration.ask_orchestrator import AskOrchestrator
from semthread.orchestration.eval_runner import GoldenEvalRunner
from semthread.orchestration.refinery_orchestrator import RefineryOrchestrator


@dataclass
class SemThreadContainer:
    config: SemThreadConfig
    catalog_repo: CatalogSourcePort
    registry: AtomicSemanticRegistry
    lookup_registry: DimensionLookupRegistry
    search: SearchIndexPort
    embeddings: EmbeddingPort
    llm: LLMPort
    engine: QueryEnginePort
    metadata: MetadataPort
    auth: AuthPort
    cache: CachePort
    artifacts: ArtifactStorePort
    audit_log: AuditLogPort
    semantic_service: SemanticLayerService
    sync_service: SyncAndPatrolService
    governance: CatalogGovernanceService
    orchestrator: AskOrchestrator
    refinery: RefineryOrchestrator
    eval_runner: GoldenEvalRunner

    async def initialize_runtime(self) -> dict:
        if isinstance(self.engine, DuckDBEngineAdapter):
            # Ensure demo warehouse exists when using local DuckDB and dim_city_info is absent
            try:
                self.engine.connection.execute("SELECT 1 FROM dim.dim_city_info LIMIT 1")
            except Exception:
                seed_power_swap_warehouse(self.engine.connection)
        await self.semantic_service.refresh_lookups()
        if isinstance(self.metadata, MetadataHarvesterAdapter):
            self.metadata.seed_from_catalog(self.registry.snapshot.bundle)
            for model in self.registry.snapshot.models.values():
                await self.metadata.introspect_table(
                    model.table,
                    storage_format=model.physical_hints.storage_engine,
                )
        return await self.sync_service.sync_catalog(force=True)


def build_container(
    config: SemThreadConfig | None = None,
    config_path: str | Path | None = None,
    engine_override: QueryEnginePort | None = None,
    llm_override: LLMPort | None = None,
    embedding_override: EmbeddingPort | None = None,
    search_override: SearchIndexPort | None = None,
) -> SemThreadContainer:
    cfg = config or SemThreadConfig.load(config_path)
    runtime_dir = Path(cfg.runtime_dir)
    runtime_dir.mkdir(parents=True, exist_ok=True)

    catalog_repo = YamlCatalogRepository(cfg.catalog_dir)
    bundle = catalog_repo.load_bundle()
    snapshot = SemanticDAGSnapshot(bundle)
    registry = AtomicSemanticRegistry(snapshot)
    lookup_registry = DimensionLookupRegistry()

    ds_cfg = cfg.datasources.get(cfg.default_datasource)
    if engine_override is not None:
        engine: QueryEnginePort = engine_override
    elif ds_cfg is None or ds_cfg.dialect == SqlDialect.DUCKDB:
        dsn = ds_cfg.dsn if ds_cfg else str(runtime_dir / "demo.duckdb")
        engine = DuckDBEngineAdapter(dsn=dsn)
    else:
        engine = MultiDialectEngineAdapter(dialect=ds_cfg.dialect, dsn=ds_cfg.dsn)

    metadata = MetadataHarvesterAdapter(
        engine=engine,
        cache_file=runtime_dir / "metadata_cache.json",
    )
    metadata.seed_from_catalog(bundle)

    if embedding_override is not None:
        embeddings: EmbeddingPort = embedding_override
    elif cfg.llm.provider == "openai" or (cfg.llm.provider == "auto" and cfg.llm.api_key):
        embeddings = OpenAICompatibleEmbeddingAdapter(
            base_url=cfg.llm.base_url,
            api_key=cfg.llm.api_key,
            model=cfg.llm.embedding_model,
        )
    else:
        embeddings = HashNgramEmbeddingAdapter(dim=cfg.llm.embedding_dim)

    if llm_override is not None:
        llm: LLMPort = llm_override
    elif cfg.llm.provider == "openai" or (cfg.llm.provider == "auto" and cfg.llm.api_key):
        llm = OpenAICompatibleLLMAdapter(
            base_url=cfg.llm.base_url,
            api_key=cfg.llm.api_key,
            model=cfg.llm.chat_model,
        )
    else:
        llm = HeuristicOfflineLLMAdapter()

    if search_override is not None:
        search: SearchIndexPort = search_override
    elif cfg.search.provider == "elasticsearch":
        search = Elasticsearch8SearchAdapter(
            es_url=cfg.search.es_url,
            index_name=cfg.search.es_index,
            docs_index_name=cfg.search.es_docs_index,
            api_key=cfg.search.es_api_key,
            username=cfg.search.es_username,
            password=cfg.search.es_password,
            embedding_dim=cfg.llm.embedding_dim,
        )
    else:
        search = LocalHybridSearchAdapter()

    auth = PolicyAuthAdapter()
    cache = InMemoryTTLCache()
    artifacts = FileArtifactStore(runtime_dir / "artifacts")
    audit_log = JsonlOverflowAuditLog(runtime_dir / "overflow_audit.jsonl")

    semantic_service = SemanticLayerService(
        registry=registry,
        lookup_registry=lookup_registry,
        search=search,
        embeddings=embeddings,
        engine=engine,
        metadata=metadata,
        auth=auth,
        cache=cache,
        artifacts=artifacts,
        artifact_row_threshold=cfg.artifact_row_threshold,
    )
    sync_service = SyncAndPatrolService(
        catalog_source=catalog_repo,
        registry=registry,
        lookup_registry=lookup_registry,
        search=search,
        embeddings=embeddings,
        engine=engine,
        metadata=metadata,
    )
    governance = CatalogGovernanceService(
        catalog_source=catalog_repo,
        engine=engine,
        sync_service=sync_service,
    )
    orchestrator = AskOrchestrator(
        semantic_service=semantic_service,
        llm=llm,
        governance=governance,
        audit_log=audit_log,
        token_secret=cfg.token_secret,
    )
    refinery = RefineryOrchestrator(
        llm=llm,
        metadata=metadata,
        governance=governance,
        audit_log=audit_log,
    )
    eval_runner = GoldenEvalRunner(
        semantic_service=semantic_service,
        orchestrator=orchestrator,
    )

    return SemThreadContainer(
        config=cfg,
        catalog_repo=catalog_repo,
        registry=registry,
        lookup_registry=lookup_registry,
        search=search,
        embeddings=embeddings,
        llm=llm,
        engine=engine,
        metadata=metadata,
        auth=auth,
        cache=cache,
        artifacts=artifacts,
        audit_log=audit_log,
        semantic_service=semantic_service,
        sync_service=sync_service,
        governance=governance,
        orchestrator=orchestrator,
        refinery=refinery,
        eval_runner=eval_runner,
    )


def initialize_sync(container: SemThreadContainer) -> dict:
    return asyncio.run(container.initialize_runtime())
