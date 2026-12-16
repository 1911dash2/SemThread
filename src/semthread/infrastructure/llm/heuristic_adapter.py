"""Offline deterministic Heuristic LLM & Embedding adapters (zero API key required)."""

from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any, TypeVar

from pydantic import BaseModel

from semthread.domain.models import FilterSpec, OrderBySpec, SemanticDSL, TimeRangeSpec
from semthread.orchestration.contracts import (
    ClarificationChoice,
    RoutingAction,
    RoutingDecision,
    Track2SqlDraft,
)
from semthread.orchestration.refinery_orchestrator import (
    OverflowTriageResult,
    SynthesizedYamlDraft,
)

TModel = TypeVar("TModel", bound=BaseModel)

_CITY_TOKENS = ["上海市", "上海", "沪", "北京市", "北京", "京", "苏州市", "苏州", "苏", "杭州市", "杭州", "杭", "南京市", "南京", "宁", "成都市", "成都", "蓉"]
_BRAND_TOKENS = ["蔚来", "乐道", "onvo"]


class HashNgramEmbeddingAdapter:
    """Deterministic local character n-gram + domain-keyword hash embedder."""

    def __init__(self, dim: int = 128) -> None:
        self.dim = dim

    def _embed_one(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        low = text.lower()
        grams: list[str] = re.findall(r"[a-z0-9_]+", low)
        for seq in re.findall(r"[\u4e00-\u9fff]+", low):
            for i in range(len(seq)):
                grams.append(seq[i : i + 1])
                if i + 2 <= len(seq):
                    grams.append(seq[i : i + 2])
                if i + 3 <= len(seq):
                    grams.append(seq[i : i + 3])
        for g in grams:
            h = int(hashlib.md5(g.encode("utf-8")).hexdigest()[:8], 16)
            vec[h % self.dim] += 1.0
        norm = math.sqrt(sum(x * x for x in vec))
        if norm > 0:
            vec = [x / norm for x in vec]
        return vec

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        return [self._embed_one(t) for t in texts]


class HeuristicOfflineLLMAdapter:
    """Deterministic offline structured-output adapter for local demos, tests, and zero-key evaluation."""

    async def complete_structured(
        self,
        system_prompt: str,
        user_prompt: str,
        response_model: type[TModel],
    ) -> TModel:
        data = json.loads(user_prompt)

        if response_model is RoutingDecision:
            return response_model.model_validate(self._route(data))
        if response_model is SemanticDSL:
            return response_model.model_validate(self._heal_dsl(data))
        if response_model is Track2SqlDraft:
            return response_model.model_validate(self._draft_track2_sql(data))
        if response_model is SynthesizedYamlDraft:
            return response_model.model_validate(self._draft_yaml(data))
        if response_model is OverflowTriageResult:
            return response_model.model_validate(self._triage_overflow(data))
        raise ValueError(f"Unsupported structured response model: {response_model}")

    async def complete_text(self, system_prompt: str, user_prompt: str) -> str:
        return "离线启发式摘要：已完成确定性指标核对与口径溯源。"

    def _route(self, data: dict[str, Any]) -> dict[str, Any]:
        q: str = data["question"]
        dialect: str = data.get("dialect", "duckdb")
        forced: str | None = data.get("forced_metric")
        cards: list[dict[str, Any]] = data.get("top_k_cards", [])

        if not cards:
            return {"action": RoutingAction.REJECT_TO_TRACK2.value, "reason": "No semantic candidates retrieved."}

        # Check explicit Track-2 exploration signals (regex / raw detail / unknown domain)
        if any(kw in q for kw in ("正则", "备注", "乱码", "明细原始", "维修工单")):
            return {"action": RoutingAction.REJECT_TO_TRACK2.value, "reason": "Exploratory detail/regex query."}

        # Explicit dual-atom composition phrasing
        if "除以" in q or "比值" in q:
            matched_atoms = [c["name"] for c in cards if c["name"] in ("valid_complaint_cnt", "swap_cnt")]
            if len(matched_atoms) == 2:
                dsl = self._extract_dsl(q, matched_atoms, dialect, cards[0].get("allowed_dimensions", []))
                return {
                    "action": RoutingAction.COMPOSE_ATOMS.value,
                    "compose_pair": ["valid_complaint_cnt", "swap_cnt"],
                    "dsl": dsl.model_dump(mode="json"),
                    "reason": "Matched dual certified atoms.",
                }

        # Out-of-bounds dimension detection
        if any(dim_kw in q for dim_kw in ("车身颜色", "颜色", "天气")):
            top_metric = cards[0]["name"]
            return {
                "action": RoutingAction.DIMENSION_OUT_OF_BOUNDS.value,
                "suggested_metric": top_metric,
                "unsupported_dimension": "car_color" if "颜色" in q else "weather",
                "reason": "Requested dimension not in allowed_dimensions.",
            }

        if forced:
            chosen = next((c for c in cards if c["name"] == forced), cards[0])
            dsl = self._extract_dsl(q, [chosen["name"]], dialect, chosen.get("allowed_dimensions", []))
            return {
                "action": RoutingAction.FILL_DSL.value,
                "dsl": dsl.model_dump(mode="json"),
                "reason": f"Locked to user-selected metric {forced}.",
            }

        # Ambiguous term "换电渗透率" (collides between habit_ratio & owner_active_ratio or candidate)
        if "渗透率" in q:
            choices = [
                ClarificationChoice(
                    object_fqn=c["object_fqn"],
                    name=c["name"],
                    label=c["label"],
                    formula_summary=c["formula_summary"],
                    status=c["status"],
                    confidence=c["confidence"],
                )
                for c in cards[:3]
            ]
            return {
                "action": RoutingAction.ASK_CLARIFY.value,
                "clarify_question": "“换电渗透率”存在多个相近计算口径，请点选确认：",
                "candidates": [ch.model_dump(mode="json") for ch in choices],
                "reason": "Ambiguous business term collision.",
            }

        # Check multi-metric queries like "客诉率和习惯占比"
        mentioned_metrics: list[str] = []
        for c in cards:
            keys = [c["label"], *c.get("synonyms", [])]
            if any(k in q for k in keys if k):
                if c["name"] not in mentioned_metrics:
                    mentioned_metrics.append(c["name"])
            elif c["name"] == "swap_complaint_rate" and any(t in q for t in ("客诉率", "投诉率")):
                if c["name"] not in mentioned_metrics:
                    mentioned_metrics.append(c["name"])
            elif c["name"] == "swap_habit_ratio" and any(t in q for t in ("习惯占比", "换电比例")):
                if c["name"] not in mentioned_metrics:
                    mentioned_metrics.append(c["name"])

        if mentioned_metrics:
            chosen_names = mentioned_metrics[:2]
            top_card = next(c for c in cards if c["name"] == chosen_names[0])
            if top_card["status"] == "candidate" and len(chosen_names) == 1:
                return {
                    "action": RoutingAction.ASK_CLARIFY.value,
                    "clarify_question": f"命中未认证候选指标「{top_card['label']}」，请确认是否按此口径查询：",
                    "candidates": [
                        ClarificationChoice(
                            object_fqn=top_card["object_fqn"],
                            name=top_card["name"],
                            label=top_card["label"],
                            formula_summary=top_card["formula_summary"],
                            status=top_card["status"],
                            confidence=top_card["confidence"],
                        ).model_dump(mode="json")
                    ],
                }
            dsl = self._extract_dsl(q, chosen_names, dialect, top_card.get("allowed_dimensions", []))
            return {
                "action": RoutingAction.FILL_DSL.value,
                "dsl": dsl.model_dump(mode="json"),
                "reason": "Matched certified semantic metric(s).",
            }

        # Score cards by token overlap against label, synonyms, verified_questions
        best = self._best_matching_card(q, cards)
        if best is None:
            return {"action": RoutingAction.REJECT_TO_TRACK2.value, "reason": "All top candidates are false positives."}

        dsl = self._extract_dsl(q, [best["name"]], dialect, best.get("allowed_dimensions", []))
        return {
            "action": RoutingAction.FILL_DSL.value,
            "dsl": dsl.model_dump(mode="json"),
            "reason": "Matched best certified metric.",
        }

    def _best_matching_card(self, q: str, cards: list[dict[str, Any]]) -> dict[str, Any] | None:
        q_low = q.lower()
        best_score = 0.0
        best_card = None
        for idx, c in enumerate(cards):
            score = max(0.0, 0.5 - idx * 0.05)
            text_blob = " ".join([c["label"], *c.get("synonyms", []), c.get("formula_summary", "")]).lower()
            hits = sum(1 for ch in ("换电", "客诉", "投诉", "习惯", "加电", "等待", "排队", "中位数", "p90", "p50", "单量", "订单") if ch in q_low and ch in text_blob)
            score += hits * 1.5
            if hits == 0 and c["score"] < 0.015:
                continue
            if hits > 0 and score > best_score:
                best_score = score
                best_card = c
        return best_card if best_score >= 1.5 else None

    def _extract_dsl(
        self,
        q: str,
        metric_names: list[str],
        dialect: str,
        allowed_dims: list[str],
    ) -> SemanticDSL:
        dims: list[str] = []
        if any(k in q for k in ("各城市", "分城市", "按城市", "城市排名", "城市对比")) and "city" in allowed_dims:
            dims.append("city")
        if any(k in q for k in ("分品牌", "按品牌", "各品牌")) and "brand" in allowed_dims:
            dims.append("brand")
        if any(k in q for k in ("按天", "每日", "每天", "分日")) and "order_date" in allowed_dims:
            dims.append("order_date")

        filters: list[FilterSpec] = []
        filter_modifiers: list[FilterSpec] = []
        matched_cities = [c for c in _CITY_TOKENS if c in q]
        # Keep longest non-overlapping city tokens
        dedup_cities: list[str] = []
        for c in matched_cities:
            if not any(c != other and c in other for other in matched_cities):
                dedup_cities.append(c)
        if dedup_cities:
            if "swap_wait_duration_quantile" in metric_names:
                filter_modifiers.append(
                    FilterSpec(
                        dim="city",
                        op="in" if len(dedup_cities) > 1 else "=",
                        val=dedup_cities if len(dedup_cities) > 1 else dedup_cities[0],
                    )
                )
            else:
                filters.append(
                    FilterSpec(
                        dim="city",
                        op="in" if len(dedup_cities) > 1 else "=",
                        val=dedup_cities if len(dedup_cities) > 1 else dedup_cities[0],
                    )
                )

        if "高峰" in q and "swap_wait_duration_quantile" in metric_names:
            filter_modifiers.append(FilterSpec(dim="is_peak_hour", op="=", val=1))

        for b in _BRAND_TOKENS:
            if b in q.lower() and "brand" in allowed_dims:
                filters.append(FilterSpec(dim="brand", op="=", val=b))
                break

        quantile: float | None = None
        if "p90" in q.lower():
            quantile = 0.9
        elif "p95" in q.lower():
            quantile = 0.95
        elif "中位数" in q or "p50" in q.lower():
            quantile = 0.5

        time_range = TimeRangeSpec(start="2026-11-01", end="2026-11-30")
        rel_time: str | None = None
        if "近7天" in q or "最近7天" in q:
            time_range = None
            rel_time = "last_7_days"
        elif "上个月" in q or "上月" in q:
            time_range = TimeRangeSpec(start="2026-11-01", end="2026-11-30")

        order_by: list[OrderBySpec] = []
        limit: int | None = None
        m_lim = re.search(r"(?:前|top)\s*(\d+)", q, re.IGNORECASE)
        if m_lim:
            limit = int(m_lim.group(1))
            order_by = [OrderBySpec(field=metric_names[0], dir="desc")]

        return SemanticDSL(
            engine=dialect,  # type: ignore[arg-type]
            metrics=metric_names,
            dimensions=dims,
            time_range=time_range,
            relative_time=rel_time,
            filters=filters,
            filter_modifiers=filter_modifiers,
            quantile=quantile,
            order_by=order_by,
            limit=limit,
        )

    def _heal_dsl(self, data: dict[str, Any]) -> dict[str, Any]:
        return data.get("previous_dsl", {})

    def _draft_track2_sql(self, data: dict[str, Any]) -> dict[str, Any]:
        prev_sql = data.get("previous_sql")
        err = data.get("error", {})
        if prev_sql and err:
            rule = err.get("violated_rule", "")
            if rule == "MISSING_OUTER_LIMIT":
                return {"sql": prev_sql.rstrip(";") + " LIMIT 100", "rationale": "Added missing LIMIT 100"}
            if rule == "BUCKET_COL_WRAPPED_BY_FUNC":
                fixed = re.sub(r"CAST\s*\(\s*city_code\s+AS\s+\w+\s*\)", "city_code", prev_sql, flags=re.IGNORECASE)
                return {"sql": fixed, "rationale": "Removed CAST around bucket col city_code"}
            if rule == "MISSING_PARTITION_FILTER":
                fixed = prev_sql.replace("LIMIT", "WHERE dt >= '2026-11-01' AND dt <= '2026-11-30' LIMIT")
                return {"sql": fixed, "rationale": "Added partition filter"}

        tables = data.get("physical_tables", [])
        target = tables[0]["table"] if tables else "dws.dws_power_swap_order_1d"
        part_col = (tables[0].get("partition_cols") or ["dt"])[0] if tables else "dt"
        return {
            "sql": f"SELECT * FROM {target} WHERE {part_col} >= '2026-11-01' AND {part_col} <= '2026-11-30' LIMIT 50",
            "rationale": "Guarded exploratory Track-2 query with partition filter and LIMIT.",
        }

    def _draft_yaml(self, data: dict[str, Any]) -> dict[str, Any]:
        domain = data.get("domain", "default")
        mined = data.get("ast_mined_patterns", {})
        top_tables = [t[0] for t in mined.get("top_tables", [])] or ["dws.dws_power_swap_order_1d"]
        tbl = top_tables[0]
        short = tbl.split(".")[-1]
        yaml_text = (
            f"version: 1\n"
            f"domain: {domain}\n"
            f"semantic_models:\n"
            f"  - name: {short}_candidate\n"
            f"    label: \"{short} 候选模型\"\n"
            f"    table: {tbl}\n"
            f"    primary_entity: order_id\n"
            f"    physical_hints:\n"
            f"      partition_col: dt\n"
            f"    dimensions:\n"
            f"      - name: order_date\n"
            f"        label: \"日期\"\n"
            f"        type: time\n"
            f"        expr: \"{short}_candidate.dt\"\n"
            f"    measures:\n"
            f"      - name: row_cnt\n"
            f"        label: \"记录数\"\n"
            f"        agg: count\n"
            f"        expr: \"1\"\n"
            f"metrics:\n"
            f"  - name: {short}_cnt\n"
            f"    label: \"{short} 计数\"\n"
            f"    type: simple\n"
            f"    measure: {short}_candidate.row_cnt\n"
            f"    status: candidate\n"
            f"    confidence: 0.85\n"
        )
        return {
            "domain": domain,
            "summary": f"AST-mined candidate model for {tbl}",
            "yaml_content": yaml_text,
            "probe_sql": f"SELECT COUNT(1) FROM {tbl} LIMIT 1",
        }

    def _triage_overflow(self, data: dict[str, Any]) -> dict[str, Any]:
        sample_q = (data.get("questions") or ["新业务指标"])[0]
        sk = data.get("skeleton_hash", "overflow")
        return {
            "triage_category": "MODEL_OR_JOIN_GAP",
            "summary": f"Flywheel candidate from overflow cluster {sk} ({sample_q})",
            "target_file": f"flywheel_{sk}.yml",
            "yaml_content": (
                f"# Flywheel proposal for question: {sample_q}\n"
                f"# Normalized SQL: {data.get('normalized_sql', '')}\n"
                f"status: candidate\n"
            ),
        }
