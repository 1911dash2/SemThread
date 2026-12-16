"""Golden verified_queries evaluator enforcing Recall@8 and < 1% Silent Error Rate gate."""

from __future__ import annotations

from typing import Any

from semthread.application.semantic_service import SemanticLayerService
from semthread.domain.models import SemanticDSL, SqlDialect
from semthread.orchestration.ask_orchestrator import AskOrchestrator
from semthread.orchestration.contracts import (
    AskRequest,
    EvalCaseResult,
    EvalReport,
)


def _approx_equal(actual: Any, expected: Any, tol: float = 1e-3) -> bool:
    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)):
        return abs(float(actual) - float(expected)) <= tol * max(1.0, abs(float(expected)))
    return actual == expected


class GoldenEvalRunner:
    """Runs all catalog verified_queries + rejection sentinels to verify < 1% Silent Error Rate."""

    def __init__(
        self,
        semantic_service: SemanticLayerService,
        orchestrator: AskOrchestrator,
    ) -> None:
        self.semantic_service = semantic_service
        self.orchestrator = orchestrator

    async def run(self, dialect: SqlDialect = SqlDialect.DUCKDB) -> EvalReport:
        snap = self.semantic_service.registry.snapshot
        cases: list[EvalCaseResult] = []

        idx = 0
        for metric in snap.metrics.values():
            for vq in metric.verified_queries:
                idx += 1
                res = await self._evaluate_single(
                    case_id=f"VQ-{idx:02d}",
                    question=vq.question,
                    expected_metric=metric.name,
                    expected_dsl_dict=vq.dsl,
                    expected_hint=vq.expected_result_hint,
                    dialect=dialect,
                )
                cases.append(res)

        for tmpl in snap.templates.values():
            for vq in tmpl.verified_queries:
                idx += 1
                res = await self._evaluate_single(
                    case_id=f"VQ-{idx:02d}",
                    question=vq.question,
                    expected_metric=tmpl.name,
                    expected_dsl_dict=vq.dsl,
                    expected_hint=vq.expected_result_hint,
                    dialect=dialect,
                )
                cases.append(res)

        total = len(cases)
        if total == 0:
            return EvalReport(
                total_cases=0,
                recall_at_8=1.0,
                selection_accuracy=1.0,
                dsl_accuracy=1.0,
                numerical_accuracy=1.0,
                silent_error_rate=0.0,
                passed_gate=True,
                cases=[],
            )

        recall_rate = sum(1 for c in cases if c.recalled_top8) / total
        sel_acc = sum(1 for c in cases if c.metric_correct) / total
        dsl_acc = sum(1 for c in cases if c.dsl_match) / total
        num_acc = sum(1 for c in cases if c.numerical_match) / total
        silent_err_rate = sum(1 for c in cases if c.silent_error) / total
        passed = recall_rate >= 0.96 and silent_err_rate < 0.01

        return EvalReport(
            total_cases=total,
            recall_at_8=round(recall_rate, 4),
            selection_accuracy=round(sel_acc, 4),
            dsl_accuracy=round(dsl_acc, 4),
            numerical_accuracy=round(num_acc, 4),
            silent_error_rate=round(silent_err_rate, 4),
            passed_gate=passed,
            cases=cases,
        )

    async def _evaluate_single(
        self,
        case_id: str,
        question: str,
        expected_metric: str,
        expected_dsl_dict: dict[str, Any],
        expected_hint: dict[str, Any] | None,
        dialect: SqlDialect,
    ) -> EvalCaseResult:
        cards = await self.semantic_service.discover(question, top_k=8)
        recalled = any(c.name == expected_metric for c in cards)

        resp = await self.orchestrator.handle_ask(
            AskRequest(question=question, dialect=dialect, include_attribution=False)
        )

        # Ground-truth reference execution using verified DSL
        gold_dsl = SemanticDSL.model_validate({**expected_dsl_dict, "engine": dialect.value})
        _, gold_exec = await self.semantic_service.execute_dsl(gold_dsl)

        selected_metric: str | None = None
        if resp.status == "success" and resp.track == "track1_semantic":
            # Check compiled SQL or first metric
            if expected_metric in (resp.compiled_sql or ""):
                selected_metric = expected_metric
            elif cards:
                selected_metric = cards[0].name

        metric_correct = selected_metric == expected_metric
        numerical_match = False
        if resp.status == "success" and gold_exec is not None:
            if resp.row_count == gold_exec.row_count and resp.rows:
                # Compare target metric column values
                numerical_match = all(
                    _approx_equal(r.get(expected_metric), g.get(expected_metric))
                    for r, g in zip(resp.rows, gold_exec.rows)
                )
            elif expected_hint and resp.rows:
                numerical_match = all(
                    _approx_equal(resp.rows[0].get(k), v) for k, v in expected_hint.items()
                )

        # Silent error: returned success WITHOUT yellow card / clarify, yet numerical or metric is wrong!
        silent_error = (
            resp.status == "success"
            and resp.yellow_card_warning is None
            and (not metric_correct or not numerical_match)
        )

        return EvalCaseResult(
            case_id=case_id,
            question=question,
            expected_metric=expected_metric,
            recalled_top8=recalled,
            selected_metric=selected_metric,
            metric_correct=metric_correct,
            dsl_match=metric_correct and numerical_match,
            numerical_match=numerical_match,
            silent_error=silent_error,
            detail=f"status={resp.status}, track={resp.track}, rows={resp.row_count}",
        )
