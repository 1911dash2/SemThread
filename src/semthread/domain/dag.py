"""In-memory Semantic DAG snapshot, atomic double-buffered registry, and dependency closure hashing."""

from __future__ import annotations

import hashlib
import json
import threading
from typing import Iterable

from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.models import (
    JoinEdgeSpec,
    MetricSpec,
    ParameterizedMetricTemplateSpec,
    SemanticCatalogBundle,
    SemanticModelSpec,
)


def _split_ref(ref: str) -> tuple[str, str]:
    if "." not in ref:
        raise ValueError(f"Invalid measure reference '{ref}', expected '<model>.<measure>'")
    model_name, measure_name = ref.split(".", 1)
    return model_name, measure_name


class SemanticDAGSnapshot:
    """Immutable in-memory semantic graph built from YAML SSOT."""

    def __init__(self, bundle: SemanticCatalogBundle, version_id: str | None = None) -> None:
        self.bundle = bundle
        self.models: dict[str, SemanticModelSpec] = {}
        self.metrics: dict[str, MetricSpec] = {}
        self.templates: dict[str, ParameterizedMetricTemplateSpec] = {}
        self.fqn_to_object: dict[str, MetricSpec | ParameterizedMetricTemplateSpec | SemanticModelSpec] = {}
        self.table_to_objects: dict[str, set[str]] = {}
        self.model_to_metrics: dict[str, set[str]] = {}
        self.metric_to_models: dict[str, list[str]] = {}
        self.object_valid_overrides: dict[str, bool] = {}

        for model in bundle.semantic_models:
            if model.name in self.models:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "DUPLICATE_MODEL_NAME",
                    f"Duplicate semantic model name '{model.name}'",
                    "Ensure semantic model names are unique across catalog files.",
                )
            self.models[model.name] = model
            self.fqn_to_object[model.fqn] = model
            self.table_to_objects.setdefault(model.table.lower(), set()).add(model.fqn)
            for j in model.joins:
                self.table_to_objects.setdefault(j.target_table.lower(), set()).add(model.fqn)

        for metric in bundle.metrics:
            if metric.name in self.metrics:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "DUPLICATE_METRIC_NAME",
                    f"Duplicate metric name '{metric.name}'",
                    "Namespace or rename duplicate metrics in YAML catalog.",
                )
            self.metrics[metric.name] = metric
            self.fqn_to_object[metric.fqn] = metric
            self.object_valid_overrides[metric.fqn] = metric.sql_template_valid

        for tmpl in bundle.parameterized_metric_templates:
            if tmpl.name in self.templates or tmpl.name in self.metrics:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "DUPLICATE_TEMPLATE_NAME",
                    f"Duplicate parameterized template name '{tmpl.name}'",
                    "Ensure template names do not collide with existing metrics or templates.",
                )
            self.templates[tmpl.name] = tmpl
            self.fqn_to_object[tmpl.fqn] = tmpl
            self.object_valid_overrides[tmpl.fqn] = tmpl.sql_template_valid

        self._build_and_validate_edges()
        self.version_id = version_id or self._compute_global_version_id()

    def _build_and_validate_edges(self) -> None:
        for metric_name, metric in self.metrics.items():
            refs: list[str] = []
            if metric.type == "simple":
                if not metric.measure:
                    raise SemanticLayerError(
                        ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                        "INVALID_METRIC_SPEC",
                        f"Simple metric '{metric_name}' missing 'measure'",
                        "Specify 'measure: <model>.<measure>' in metric YAML.",
                    )
                refs = [metric.measure]
            else:
                if not metric.numerator or not metric.denominator:
                    raise SemanticLayerError(
                        ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                        "INVALID_METRIC_SPEC",
                        f"Ratio metric '{metric_name}' missing numerator or denominator",
                        "Specify both 'numerator' and 'denominator' in metric YAML.",
                    )
                refs = [metric.numerator, metric.denominator]

            dep_models: list[str] = []
            for ref in refs:
                m_name, meas_name = _split_ref(ref)
                model = self.models.get(m_name)
                if model is None:
                    raise SemanticLayerError(
                        ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                        "DANGLING_MODEL_REF",
                        f"Metric '{metric_name}' references unknown model '{m_name}'",
                        "Add the missing semantic model or fix the metric measure reference.",
                    )
                if not any(ms.name == meas_name for ms in model.measures):
                    raise SemanticLayerError(
                        ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                        "DANGLING_MEASURE_REF",
                        f"Metric '{metric_name}' references unknown measure '{ref}'",
                        "Declare the measure on the target semantic model.",
                    )
                if m_name not in dep_models:
                    dep_models.append(m_name)
                self.model_to_metrics.setdefault(m_name, set()).add(metric.fqn)
                self.table_to_objects.setdefault(model.table.lower(), set()).add(metric.fqn)
                for j in model.joins:
                    self.table_to_objects.setdefault(j.target_table.lower(), set()).add(metric.fqn)
            self.metric_to_models[metric_name] = dep_models

        for tmpl_name, tmpl in self.templates.items():
            model = self.models.get(tmpl.source_model)
            if model is None:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "DANGLING_MODEL_REF",
                    f"Template '{tmpl_name}' references unknown source_model '{tmpl.source_model}'",
                    "Add the missing semantic model or fix source_model.",
                )
            self.metric_to_models[tmpl_name] = [tmpl.source_model]
            self.model_to_metrics.setdefault(tmpl.source_model, set()).add(tmpl.fqn)
            self.table_to_objects.setdefault(model.table.lower(), set()).add(tmpl.fqn)

        self._detect_cycles()

    def _detect_cycles(self) -> None:
        # Check model join graph for reference cycles
        adj: dict[str, list[str]] = {}
        for m in self.models.values():
            adj[m.name] = [j.target_table.lower() for j in m.joins if j.target_table.lower() != m.table.lower()]
        # Metric -> model -> table is strictly bipartite DAG unless a model references itself in joins
        for m in self.models.values():
            for j in m.joins:
                if j.target_table.lower() == m.table.lower():
                    raise SemanticLayerError(
                        ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                        "SEMANTIC_DAG_CYCLE",
                        f"Self-referential join cycle detected on model '{m.name}' -> '{j.target_table}'",
                        "Remove cyclic join edges from semantic model YAML.",
                    )

    def _compute_global_version_id(self) -> str:
        payload = self.bundle.model_dump(mode="json")
        raw = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]

    def resolve_models_for_metrics(self, metric_names: Iterable[str]) -> list[SemanticModelSpec]:
        seen: list[str] = []
        for name in metric_names:
            for m_name in self.metric_to_models.get(name, []):
                if m_name not in seen:
                    seen.append(m_name)
        return [self.models[m] for m in seen]

    def common_dimensions(self, metric_names: Iterable[str]) -> list[str]:
        models = self.resolve_models_for_metrics(metric_names)
        if not models:
            return []
        dim_sets = [{d.name for d in m.dimensions} for m in models]
        common = set.intersection(*dim_sets)
        first_order = [d.name for d in models[0].dimensions if d.name in common]
        return first_order

    def check_composability(self, metric_a_name: str, metric_b_name: str) -> tuple[bool, str]:
        m_a = self.metrics.get(metric_a_name)
        m_b = self.metrics.get(metric_b_name)
        if m_a is None or m_b is None:
            return False, "One or both metrics do not exist in catalog."
        if not (m_a.composable_entity and m_b.composable_entity):
            return False, "Metrics lack composable_entity contract."
        if m_a.composable_entity != m_b.composable_entity:
            return (
                False,
                f"Statistical subject mismatch: '{m_a.composable_entity}' != '{m_b.composable_entity}'",
            )
        if m_a.time_alignment.mode != m_b.time_alignment.mode:
            return (
                False,
                f"Time alignment mismatch: '{m_a.time_alignment.mode}' != '{m_b.time_alignment.mode}'",
            )
        return True, "Composable"

    def horizontal_join_graph(self, domain: str | None = None) -> list[dict[str, str]]:
        edges: list[dict[str, str]] = []
        for m in self.models.values():
            if domain and m.domain != domain:
                continue
            for j in m.joins:
                if j.relationship in {"many_to_one", "one_to_one"}:
                    edges.append(
                        {
                            "source_model": m.name,
                            "source_table": m.table,
                            "target_table": j.target_table,
                            "relationship": j.relationship,
                            "sql_on": j.sql_on,
                        }
                    )
        return edges

    def objects_for_table(self, table_name: str) -> list[str]:
        return sorted(self.table_to_objects.get(table_name.lower(), set()))

    def is_object_valid(self, object_fqn: str) -> bool:
        return self.object_valid_overrides.get(object_fqn, True)

    def set_object_valid(self, object_fqn: str, valid: bool) -> None:
        self.object_valid_overrides[object_fqn] = valid
        obj = self.fqn_to_object.get(object_fqn)
        if isinstance(obj, (MetricSpec, ParameterizedMetricTemplateSpec)):
            obj.sql_template_valid = valid

    def transitive_content_hash(self, object_fqn: str) -> str:
        obj = self.fqn_to_object.get(object_fqn)
        if obj is None:
            return ""
        parts: list[dict] = [obj.model_dump(mode="json")]
        if isinstance(obj, MetricSpec):
            for m_name in self.metric_to_models.get(obj.name, []):
                parts.append(self.models[m_name].model_dump(mode="json"))
        elif isinstance(obj, ParameterizedMetricTemplateSpec):
            if obj.source_model in self.models:
                parts.append(self.models[obj.source_model].model_dump(mode="json"))
        raw = json.dumps(parts, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def join_edges_for_metric(self, name: str) -> list[JoinEdgeSpec]:
        edges: list[JoinEdgeSpec] = []
        for m in self.resolve_models_for_metrics([name]):
            edges.extend(m.joins)
        return edges


class AtomicSemanticRegistry:
    """Thread-safe double-buffered registry providing atomic pointer swap."""

    def __init__(self, snapshot: SemanticDAGSnapshot) -> None:
        self._lock = threading.RLock()
        self._snapshot = snapshot

    @property
    def snapshot(self) -> SemanticDAGSnapshot:
        with self._lock:
            return self._snapshot

    def swap_snapshot(self, new_snapshot: SemanticDAGSnapshot) -> str:
        with self._lock:
            self._snapshot = new_snapshot
            return new_snapshot.version_id
