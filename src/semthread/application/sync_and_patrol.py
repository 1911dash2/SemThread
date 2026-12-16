"""Incremental SHA256+dependency sync and DDL change EXPLAIN circuit-breaker service."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from semthread.application.card_builder import build_business_doc_cards, build_enriched_cards
from semthread.domain.compiler import compile_semantic_dsl
from semthread.domain.dag import AtomicSemanticRegistry, SemanticDAGSnapshot
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import (
    ProposalRecord,
    SemanticDSL,
    TenantContext,
    TimeRangeSpec,
)
from semthread.domain.ports import (
    CatalogSourcePort,
    EmbeddingPort,
    MetadataPort,
    QueryEnginePort,
    SearchIndexPort,
)


class SyncAndPatrolService:
    """Handles SHA256-diff incremental search syncing and DDL change EXPLAIN circuit-breaking."""

    def __init__(
        self,
        catalog_source: CatalogSourcePort,
        registry: AtomicSemanticRegistry,
        lookup_registry: DimensionLookupRegistry,
        search: SearchIndexPort,
        embeddings: EmbeddingPort,
        engine: QueryEnginePort,
        metadata: MetadataPort,
    ) -> None:
        self.catalog_source = catalog_source
        self.registry = registry
        self.lookup_registry = lookup_registry
        self.search = search
        self.embeddings = embeddings
        self.engine = engine
        self.metadata = metadata
        self._last_hashes: dict[str, str] = {}

    async def sync_catalog(self, force: bool = False) -> dict[str, Any]:
        bundle = self.catalog_source.load_bundle()
        new_snap = SemanticDAGSnapshot(bundle)
        version_id = self.registry.swap_snapshot(new_snap)

        cards = build_enriched_cards(new_snap)
        current_hashes = {c.object_fqn: c.content_sha256 for c in cards}

        to_upsert = [
            c
            for c in cards
            if force or self._last_hashes.get(c.object_fqn) != c.content_sha256
        ]
        deleted_fqns = [fqn for fqn in self._last_hashes if fqn not in current_hashes]

        if to_upsert:
            vecs = await self.embeddings.embed_texts([c.enriched_text for c in to_upsert])
            await self.search.upsert_semantic_cards(to_upsert, vecs)
        if deleted_fqns:
            await self.search.delete_semantic_cards(deleted_fqns)

        docs = build_business_doc_cards(bundle.business_docs)
        if docs:
            doc_vecs = await self.embeddings.embed_texts([f"{d.title}\n{d.content}" for d in docs])
            await self.search.upsert_business_docs(docs, doc_vecs)

        self._last_hashes = current_hashes
        return {
            "semantic_version_id": version_id,
            "total_objects": len(cards),
            "upserted": len(to_upsert),
            "deleted": len(deleted_fqns),
            "unchanged": len(cards) - len(to_upsert),
            "business_docs": len(docs),
        }

    async def patrol_ddl_change(
        self,
        table_name: str,
        tenant: TenantContext | None = None,
        stage_fix_proposal: bool = True,
    ) -> dict[str, Any]:
        """Re-introspect physical table, probe dependent metrics via EXPLAIN, and trip circuit breakers on failure."""
        snap = self.registry.snapshot
        effective_tenant = tenant or TenantContext()
        # Refresh metadata snapshot if table exists in engine
        await self.metadata.introspect_table(table_name)

        impacted_fqns = snap.objects_for_table(table_name)
        tripped: list[str] = []
        healthy: list[str] = []
        failures: dict[str, str] = {}

        for fqn in impacted_fqns:
            obj = snap.fqn_to_object.get(fqn)
            if obj is None or fqn.split(".")[1] == "model":
                continue
            metric_name = obj.name
            probe_dsl = SemanticDSL(
                engine=self.engine.dialect,
                metrics=[metric_name],
                dimensions=[],
                time_range=TimeRangeSpec(start="2026-11-01", end="2026-11-30"),
            )
            try:
                compiled = compile_semantic_dsl(
                    snapshot=snap,
                    dsl=probe_dsl,
                    lookup_registry=self.lookup_registry,
                    tenant=effective_tenant,
                )
                ok = await self.engine.explain_query(compiled.sql, effective_tenant)
                if not ok:
                    raise RuntimeError("EXPLAIN returned False")
                snap.set_object_valid(fqn, True)
                await self.search.set_card_valid(fqn, True)
                healthy.append(fqn)
            except Exception as exc:
                snap.set_object_valid(fqn, False)
                await self.search.set_card_valid(fqn, False)
                tripped.append(fqn)
                failures[fqn] = str(exc)

        staged_proposal_id: str | None = None
        if tripped and stage_fix_proposal:
            phys = await self.metadata.introspect_table(table_name)
            cols_desc = ", ".join(c.name for c in phys.columns) if phys else "unknown"
            pid = f"ddl_fix_{uuid4().hex[:8]}"
            proposal = ProposalRecord(
                proposal_id=pid,
                proposal_type="ddl_fix",
                domain=tripped[0].split(".")[0],
                target_file=f"ddl_fix_{table_name.replace('.', '_')}.yml",
                summary=f"Auto DDL fix suggestion for {table_name}: broken={tripped}",
                yaml_content=(
                    f"# Auto-generated DDL circuit-breaker diagnostic\n"
                    f"# Table: {table_name}\n"
                    f"# Observed columns: {cols_desc}\n"
                    f"# Tripped objects: {tripped}\n"
                    f"# Errors: {failures}\n"
                ),
                created_at=datetime.now(timezone.utc).isoformat(),
                status="pending",
                explain_valid=False,
            )
            self.catalog_source.save_proposal(proposal)
            staged_proposal_id = pid

        return {
            "table_name": table_name,
            "impacted_objects": impacted_fqns,
            "tripped": tripped,
            "healthy": healthy,
            "failures": failures,
            "staged_proposal_id": staged_proposal_id,
        }
