"""Proposal staging, EXPLAIN validation, approval promotion, and hot-swap governance."""

from __future__ import annotations

from semthread.application.sync_and_patrol import SyncAndPatrolService
from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.models import ProposalRecord, TenantContext
from semthread.domain.ports import CatalogSourcePort, QueryEnginePort


class CatalogGovernanceService:
    """Manages _proposals/ staging -> EXPLAIN validation -> promotion -> atomic DAG swap."""

    def __init__(
        self,
        catalog_source: CatalogSourcePort,
        engine: QueryEnginePort,
        sync_service: SyncAndPatrolService,
    ) -> None:
        self.catalog_source = catalog_source
        self.engine = engine
        self.sync_service = sync_service

    def list_proposals(self) -> list[ProposalRecord]:
        return self.catalog_source.list_proposals()

    async def stage_proposal(
        self,
        proposal: ProposalRecord,
        probe_sql: str | None = None,
        tenant: TenantContext | None = None,
    ) -> ProposalRecord:
        if probe_sql:
            try:
                ok = await self.engine.explain_query(probe_sql, tenant or TenantContext())
                proposal = proposal.model_copy(update={"explain_valid": bool(ok)})
            except Exception:
                proposal = proposal.model_copy(update={"explain_valid": False})
        return self.catalog_source.save_proposal(proposal)

    async def approve_proposal(
        self,
        proposal_id: str,
        probe_sql: str | None = None,
        tenant: TenantContext | None = None,
    ) -> dict[str, object]:
        if probe_sql:
            ok = await self.engine.explain_query(probe_sql, tenant or TenantContext())
            if not ok:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "PROPOSAL_EXPLAIN_FAILED",
                    f"Proposal '{proposal_id}' failed engine EXPLAIN validation before merge.",
                    "Fix YAML expressions or underlying physical table columns before approving.",
                )
        promoted = self.catalog_source.promote_proposal(proposal_id)
        sync_report = await self.sync_service.sync_catalog(force=False)
        return {"proposal": promoted, "sync": sync_report}

    def reject_proposal(self, proposal_id: str) -> ProposalRecord:
        return self.catalog_source.reject_proposal(proposal_id)
