"""YAML SSOT Catalog Repository & _proposals staging manager."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.models import (
    BusinessDocSpec,
    MetricSpec,
    ParameterizedMetricTemplateSpec,
    ProposalRecord,
    SemanticCatalogBundle,
    SemanticModelSpec,
)


class YamlCatalogRepository:
    """Reads YAML SSOT from catalog_dir and manages staged proposals in _proposals/."""

    def __init__(self, catalog_dir: str | Path) -> None:
        self.catalog_dir = Path(catalog_dir)
        self.proposals_dir = self.catalog_dir / "_proposals"
        self.docs_dir = self.catalog_dir / "docs"

    def load_bundle(self) -> SemanticCatalogBundle:
        if not self.catalog_dir.exists():
            return SemanticCatalogBundle()

        models: list[SemanticModelSpec] = []
        metrics: list[MetricSpec] = []
        templates: list[ParameterizedMetricTemplateSpec] = []
        docs: list[BusinessDocSpec] = []
        source_files: list[str] = []

        for path in sorted(self.catalog_dir.rglob("*.y*ml")):
            rel = path.relative_to(self.catalog_dir)
            if rel.parts and rel.parts[0] in {"_proposals", ".git"}:
                continue
            raw = yaml.safe_load(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                continue
            source_files.append(str(rel))
            domain = str(raw.get("domain", rel.parts[0] if len(rel.parts) > 1 else "default"))

            if "business_docs" in raw:
                for doc_raw in raw.get("business_docs", []):
                    d = dict(doc_raw)
                    d.setdefault("domain", domain)
                    docs.append(BusinessDocSpec.model_validate(d))
                continue

            for m_raw in raw.get("semantic_models", []):
                m = dict(m_raw)
                m.setdefault("domain", domain)
                models.append(SemanticModelSpec.model_validate(m))

            for met_raw in raw.get("metrics", []):
                met = dict(met_raw)
                met.setdefault("domain", domain)
                metrics.append(MetricSpec.model_validate(met))

            for t_raw in raw.get("parameterized_metric_templates", []):
                t = dict(t_raw)
                t.setdefault("domain", domain)
                templates.append(ParameterizedMetricTemplateSpec.model_validate(t))

        return SemanticCatalogBundle(
            domain="enterprise",
            semantic_models=models,
            metrics=metrics,
            parameterized_metric_templates=templates,
            business_docs=docs,
            source_files=source_files,
        )

    def list_proposals(self) -> list[ProposalRecord]:
        if not self.proposals_dir.exists():
            return []
        records: list[ProposalRecord] = []
        for p in sorted(self.proposals_dir.glob("*.json")):
            data = json.loads(p.read_text(encoding="utf-8"))
            records.append(ProposalRecord.model_validate(data))
        return records

    def save_proposal(self, proposal: ProposalRecord) -> ProposalRecord:
        self.proposals_dir.mkdir(parents=True, exist_ok=True)
        path = self.proposals_dir / f"{proposal.proposal_id}.json"
        path.write_text(
            json.dumps(proposal.model_dump(mode="json"), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        return proposal

    def promote_proposal(self, proposal_id: str) -> ProposalRecord:
        path = self.proposals_dir / f"{proposal_id}.json"
        if not path.exists():
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "PROPOSAL_NOT_FOUND",
                f"Proposal '{proposal_id}' not found in _proposals.",
                "List proposals first and choose an existing proposal_id.",
            )
        rec = ProposalRecord.model_validate(json.loads(path.read_text(encoding="utf-8")))
        if rec.proposal_type == "synonym_patch":
            self._apply_synonym_patch(rec)
        else:
            target_dir = self.catalog_dir / rec.domain
            target_dir.mkdir(parents=True, exist_ok=True)
            target_path = target_dir / rec.target_file
            target_path.write_text(rec.yaml_content, encoding="utf-8")

        updated = rec.model_copy(update={"status": "approved", "explain_valid": True})
        path.write_text(
            json.dumps(updated.model_dump(mode="json"), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        return updated

    def reject_proposal(self, proposal_id: str) -> ProposalRecord:
        path = self.proposals_dir / f"{proposal_id}.json"
        if not path.exists():
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "PROPOSAL_NOT_FOUND",
                f"Proposal '{proposal_id}' not found.",
                "List proposals first.",
            )
        rec = ProposalRecord.model_validate(json.loads(path.read_text(encoding="utf-8")))
        updated = rec.model_copy(update={"status": "rejected"})
        path.write_text(
            json.dumps(updated.model_dump(mode="json"), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        return updated

    def _apply_synonym_patch(self, rec: ProposalRecord) -> None:
        patch_data: dict[str, Any] = yaml.safe_load(rec.yaml_content) or {}
        metric_name = patch_data.get("target_metric")
        synonym = patch_data.get("suggested_synonym")
        if not metric_name or not synonym:
            return
        for yml_path in sorted(self.catalog_dir.rglob("*.y*ml")):
            rel = yml_path.relative_to(self.catalog_dir)
            if rel.parts and rel.parts[0] in {"_proposals", "docs"}:
                continue
            raw = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                continue
            modified = False
            for met in raw.get("metrics", []):
                if met.get("name") == metric_name:
                    syns = list(met.get("synonyms", []))
                    if synonym not in syns:
                        syns.append(synonym)
                        met["synonyms"] = syns
                        modified = True
            if modified:
                yml_path.write_text(
                    yaml.safe_dump(raw, allow_unicode=True, sort_keys=False),
                    encoding="utf-8",
                )
                return
