"""150-character Enriched Object Card builder for atomic hybrid retrieval."""

from __future__ import annotations

from semthread.domain.dag import SemanticDAGSnapshot
from semthread.domain.models import (
    BusinessDocSpec,
    EnrichedCard,
    MetricSpec,
    ParameterizedMetricTemplateSpec,
)


def _metric_formula_summary(snapshot: SemanticDAGSnapshot, metric: MetricSpec) -> str:
    if metric.type == "simple" and metric.measure:
        m_name, ms_name = metric.measure.split(".", 1)
        ms = next((x for x in snapshot.models[m_name].measures if x.name == ms_name), None)
        return f"聚合：{ms.label or ms_name}（{ms.agg if ms else 'sum'}）"
    assert metric.numerator and metric.denominator
    n_m, n_ms = metric.numerator.split(".", 1)
    d_m, d_ms = metric.denominator.split(".", 1)
    n_obj = next((x for x in snapshot.models[n_m].measures if x.name == n_ms), None)
    d_obj = next((x for x in snapshot.models[d_m].measures if x.name == d_ms), None)
    n_label = n_obj.label if n_obj and n_obj.label else n_ms
    d_label = d_obj.label if d_obj and d_obj.label else d_ms
    scale = f" × {int(metric.scale_factor)}" if metric.scale_factor != 1.0 else ""
    return f"分子：{n_label}；分母：{d_label}{scale}"


def build_enriched_cards(snapshot: SemanticDAGSnapshot) -> list[EnrichedCard]:
    """Build atomic, unchunked 150-char Enriched Object Cards with transitive dependency hashes."""
    cards: list[EnrichedCard] = []

    for metric in snapshot.metrics.values():
        allowed_dims = snapshot.common_dimensions([metric.name])
        formula = _metric_formula_summary(snapshot, metric)
        syns = "、".join(metric.synonyms) or "无"
        v_qs = [vq.question for vq in metric.verified_queries]
        q_hint = "；".join(v_qs[:2]) or "暂无"
        enriched_text = (
            f"[业务域] {metric.domain} | [指标名称] {metric.label} | [别名同义词] {syns}\n"
            f"[口径定义] {metric.description}\n"
            f"[计算逻辑] {formula}\n"
            f"[支持切片维度] {'、'.join(allowed_dims)} | [典型问法] {q_hint}"
        )
        cards.append(
            EnrichedCard(
                object_fqn=metric.fqn,
                kind="metric",
                name=metric.name,
                label=metric.label,
                domain=metric.domain,
                synonyms=list(metric.synonyms),
                description=metric.description,
                formula_summary=formula,
                allowed_dimensions=allowed_dims,
                verified_questions=v_qs,
                status=metric.status,
                confidence=metric.confidence,
                sql_template_valid=snapshot.is_object_valid(metric.fqn),
                composable_entity=metric.composable_entity,
                time_alignment_mode=metric.time_alignment.mode,
                enriched_text=enriched_text,
                content_sha256=snapshot.transitive_content_hash(metric.fqn),
            )
        )

    for tmpl in snapshot.templates.values():
        model = snapshot.models[tmpl.source_model]
        allowed_dims = [d.name for d in model.dimensions]
        formula = (
            f"基于明细 {model.table}({tmpl.raw_col}) 受控分位/聚合"
            f"；白名单过滤维度: {'、'.join(tmpl.allowed_filter_dims)}"
            f"；允许分位: {tmpl.allowed_quantiles}"
        )
        syns = "、".join(tmpl.synonyms) or "无"
        v_qs = [vq.question for vq in tmpl.verified_queries]
        enriched_text = (
            f"[业务域] {tmpl.domain} | [参数化模板] {tmpl.label} | [别名同义词] {syns}\n"
            f"[口径定义] {tmpl.description}\n"
            f"[计算逻辑] {formula}\n"
            f"[支持切片维度] {'、'.join(allowed_dims)}"
        )
        cards.append(
            EnrichedCard(
                object_fqn=tmpl.fqn,
                kind="parameterized_template",
                name=tmpl.name,
                label=tmpl.label,
                domain=tmpl.domain,
                synonyms=list(tmpl.synonyms),
                description=tmpl.description,
                formula_summary=formula,
                allowed_dimensions=allowed_dims,
                verified_questions=v_qs,
                status=tmpl.status,
                confidence=tmpl.confidence,
                sql_template_valid=snapshot.is_object_valid(tmpl.fqn),
                enriched_text=enriched_text,
                content_sha256=snapshot.transitive_content_hash(tmpl.fqn),
            )
        )

    return cards


def build_business_doc_cards(docs: list[BusinessDocSpec]) -> list[BusinessDocSpec]:
    return list(docs)
