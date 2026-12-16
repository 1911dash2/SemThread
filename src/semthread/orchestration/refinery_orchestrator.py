"""Offline AST+LLM YAML Refinery & Online Overflow Flywheel Orchestrator."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field

from semthread.application.catalog_governance import CatalogGovernanceService
from semthread.domain.models import ProposalRecord
from semthread.domain.ports import AuditLogPort, LLMPort, MetadataPort
from semthread.domain.refinery_ast import mine_sql_patterns


class SynthesizedYamlDraft(BaseModel):
    domain: str = "default"
    summary: str
    yaml_content: str
    probe_sql: str | None = None


class OverflowTriageResult(BaseModel):
    triage_category: str = Field(
        description="ALIAS_GAP | QUERY_MODE_GAP | MODEL_OR_JOIN_GAP"
    )
    summary: str
    yaml_content: str
    target_file: str


class RefineryOrchestrator:
    """Extracts candidate YAML proposals from historical SQL + DDL and online Track-2 overflows."""

    def __init__(
        self,
        llm: LLMPort,
        metadata: MetadataPort,
        governance: CatalogGovernanceService,
        audit_log: AuditLogPort | None = None,
    ) -> None:
        self.llm = llm
        self.metadata = metadata
        self.governance = governance
        self.audit_log = audit_log

    async def draft_from_sql(
        self,
        sql_list: list[str],
        tables: list[str],
        domain: str = "default",
        dialect: str = "trino",
    ) -> ProposalRecord:
        mined = mine_sql_patterns(sql_list, dialect=dialect)
        table_schemas: list[dict[str, Any]] = []
        for tbl in tables:
            snap = await self.metadata.introspect_table(tbl)
            if snap is not None:
                table_schemas.append(snap.model_dump(mode="json"))

        prompt_payload = {
            "domain": domain,
            "ast_mined_patterns": mined,
            "table_schemas": table_schemas,
            "sample_sqls": sql_list[:5],
        }
        draft = await self.llm.complete_structured(
            system_prompt=(
                "Synthesize a clean SemThread candidate YAML file from AST-mined SQL skeletons "
                "and table DDL schemas. Mark metrics status: candidate."
            ),
            user_prompt=json.dumps(prompt_payload, ensure_ascii=False),
            response_model=SynthesizedYamlDraft,
        )
        proposal = ProposalRecord(
            proposal_id=f"draft_{uuid4().hex[:8]}",
            proposal_type="draft_model",
            domain=draft.domain or domain,
            target_file=f"{domain}_candidate_draft.yml",
            summary=draft.summary,
            yaml_content=draft.yaml_content,
            created_at=datetime.now(timezone.utc).isoformat(),
            status="pending",
            explain_valid=False,
        )
        return await self.governance.stage_proposal(proposal, probe_sql=draft.probe_sql)

    async def run_flywheel(self, min_distinct_users: int = 2) -> list[ProposalRecord]:
        if self.audit_log is None:
            return []
        clusters = await self.audit_log.list_denoised_overflows(
            min_distinct_users=min_distinct_users
        )
        proposals: list[ProposalRecord] = []
        for cl in clusters:
            triage = await self.llm.complete_structured(
                system_prompt=(
                    "Classify denoised Track-2 overflow cluster into ALIAS_GAP, QUERY_MODE_GAP, "
                    "or MODEL_OR_JOIN_GAP and produce a YAML patch proposal."
                ),
                user_prompt=json.dumps(cl, ensure_ascii=False),
                response_model=OverflowTriageResult,
            )
            prop = ProposalRecord(
                proposal_id=f"fly_{uuid4().hex[:8]}",
                proposal_type="flywheel_metric",
                domain="default",
                target_file=triage.target_file,
                summary=f"[{triage.triage_category}] {triage.summary}",
                yaml_content=triage.yaml_content,
                created_at=datetime.now(timezone.utc).isoformat(),
                status="pending",
                explain_valid=True,
            )
            saved = await self.governance.stage_proposal(prop)
            proposals.append(saved)
        return proposals
