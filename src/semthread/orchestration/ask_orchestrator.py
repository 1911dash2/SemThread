"""Ask Orchestrator FSM: 5-way disambiguation, stateless clarify, 2-round self-heal, Track-2 & attribution."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

from semthread.application.catalog_governance import CatalogGovernanceService
from semthread.application.semantic_service import SemanticLayerService
from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.models import EnrichedCard, ProposalRecord, SemanticDSL
from semthread.domain.ports import AuditLogPort, LLMPort
from semthread.orchestration.contracts import (
    AskRequest,
    AskResponse,
    ClarificationChoice,
    RoutingAction,
    RoutingDecision,
    Track2SqlDraft,
    sign_clarification_token,
    verify_clarification_token,
)

_ROUTER_SYSTEM_PROMPT = (
    "You are SemThread's Semantic Layer Router. Inspect the Top-8 retrieved semantic object cards "
    "(including their Chinese numerator/denominator formula_summary, status, and allowed_dimensions) "
    "and choose one of 5 deterministic actions: FILL_DSL, ASK_CLARIFY, COMPOSE_ATOMS, "
    "DIMENSION_OUT_OF_BOUNDS, or REJECT_TO_TRACK2. Never invent table names or raw SQL in SemanticDSL."
)

_TRACK2_SYSTEM_PROMPT = (
    "You are SemThread's guarded Track-2 exploratory SQL writer. Only emit a single read-only SELECT "
    "query with explicit partition predicates, bare bucket keys, CTE pre-aggregation before joining "
    "multiple fact tables, and an explicit outer LIMIT."
)


class AskOrchestrator:
    """Stateless multi-turn FSM connecting SemanticLayerService with LLMPort."""

    def __init__(
        self,
        semantic_service: SemanticLayerService,
        llm: LLMPort,
        governance: CatalogGovernanceService | None = None,
        audit_log: AuditLogPort | None = None,
        token_secret: str = "semthread-dev-secret",
    ) -> None:
        self.semantic_service = semantic_service
        self.llm = llm
        self.governance = governance
        self.audit_log = audit_log
        self.token_secret = token_secret

    async def handle_ask(self, req: AskRequest) -> AskResponse:
        question = req.question
        forced_metric: str | None = None

        # Handle stateless clarification continuation
        if req.clarification_token and req.selected_fqn:
            try:
                tok_data = verify_clarification_token(req.clarification_token, self.token_secret)
            except Exception as exc:
                return AskResponse(
                    status="error",
                    answer_summary=f"无效的澄清令牌: {exc}",
                    error_detail={"message": str(exc)},
                )
            question = tok_data.get("question", req.question)
            snap = self.semantic_service.registry.snapshot
            obj = snap.fqn_to_object.get(req.selected_fqn)
            if obj is not None:
                forced_metric = obj.name
                await self._record_synonym_feedback(question, obj.fqn, obj.name, obj.domain)

        # Stage 1: Discover Top-8 enriched cards
        cards = await self.semantic_service.discover(
            query=question,
            top_k=8,
            domain=req.domain,
            only_valid=True,
        )

        # If user already picked a metric via clarification card, lock routing to that metric
        if forced_metric is not None:
            cards = [c for c in cards if c.name == forced_metric] or cards

        decision = await self._route_top8(question, cards, req, forced_metric=forced_metric)

        if decision.action == RoutingAction.ASK_CLARIFY:
            choices = decision.candidates or [
                ClarificationChoice(
                    object_fqn=c.object_fqn,
                    name=c.name,
                    label=c.label,
                    formula_summary=c.formula_summary,
                    status=c.status.value,
                    confidence=c.confidence,
                )
                for c in cards[:3]
            ]
            token = sign_clarification_token(
                {"question": question, "domain": req.domain or ""},
                self.token_secret,
            )
            return AskResponse(
                status="clarify_required",
                answer_summary=decision.clarify_question
                or "检索到多个口径相近指标或候选指标，请点选确认您需要的计算口径：",
                clarification_token=token,
                clarification_choices=choices,
            )

        if decision.action == RoutingAction.DIMENSION_OUT_OF_BOUNDS:
            if not req.confirm_track2:
                return AskResponse(
                    status="clarify_required",
                    answer_summary=(
                        f"官方汇总指标 '{decision.suggested_metric or ''}' 不支持按维度 "
                        f"'{decision.unsupported_dimension or ''}' 拆解。"
                        "如需下钻底层明细表探索（将带非官方黄牌提示），请确认。"
                    ),
                    error_detail={
                        "error_category": ErrorCategory.ASK_USER_CLARIFY.value,
                        "violated_rule": "UNSUPPORTED_GROUP_DIMENSION",
                        "unsupported_dimension": decision.unsupported_dimension,
                    },
                )
            return await self._run_track2(question, cards, req)

        if decision.action == RoutingAction.COMPOSE_ATOMS:
            return await self._run_composed_atoms(question, decision, cards, req)

        if decision.action == RoutingAction.REJECT_TO_TRACK2:
            return await self._run_track2(question, cards, req)

        # RoutingAction.FILL_DSL -> Track 1 deterministic compile & execute with up to 2 self-heal attempts
        if decision.dsl is None:
            return await self._run_track2(question, cards, req)

        dsl = decision.dsl.model_copy(update={"engine": req.dialect, "workspace": req.workspace})
        return await self._run_track1_with_self_heal(question, dsl, cards, req)

    async def _route_top8(
        self,
        question: str,
        cards: list[EnrichedCard],
        req: AskRequest,
        forced_metric: str | None = None,
    ) -> RoutingDecision:
        card_payload = [
            {
                "object_fqn": c.object_fqn,
                "kind": c.kind,
                "name": c.name,
                "label": c.label,
                "synonyms": c.synonyms,
                "formula_summary": c.formula_summary,
                "allowed_dimensions": c.allowed_dimensions,
                "status": c.status.value,
                "confidence": c.confidence,
                "composable_entity": c.composable_entity,
                "time_alignment_mode": c.time_alignment_mode,
                "score": round(c.score, 4),
            }
            for c in cards
        ]
        user_prompt = json.dumps(
            {
                "question": question,
                "dialect": req.dialect.value,
                "forced_metric": forced_metric,
                "top_k_cards": card_payload,
            },
            ensure_ascii=False,
        )
        return await self.llm.complete_structured(
            system_prompt=_ROUTER_SYSTEM_PROMPT,
            user_prompt=user_prompt,
            response_model=RoutingDecision,
        )

    async def _run_composed_atoms(
        self,
        question: str,
        decision: RoutingDecision,
        cards: list[EnrichedCard],
        req: AskRequest,
    ) -> AskResponse:
        if len(decision.compose_pair) != 2:
            return await self._run_track2(question, cards, req)
        m_a, m_b = decision.compose_pair
        ok, reason = self.semantic_service.check_composability(m_a, m_b)
        if not ok:
            return AskResponse(
                status="blocked",
                answer_summary=f"双原子指标无法直接组合：{reason}。已拦截防止口径错算。",
                error_detail={
                    "error_category": ErrorCategory.ASK_USER_CLARIFY.value,
                    "violated_rule": "COMPOSABILITY_CONTRACT_MISMATCH",
                    "message": reason,
                },
            )
        base_dsl = decision.dsl or SemanticDSL(metrics=[m_a, m_b], engine=req.dialect)
        dsl = base_dsl.model_copy(update={"metrics": [m_a, m_b], "engine": req.dialect})
        resp = await self._run_track1_with_self_heal(question, dsl, cards, req)
        if resp.status == "success":
            # Compute deterministic derived ratio row-by-row
            for row in resp.rows:
                num = float(row.get(m_a) or 0.0)
                den = row.get(m_b)
                row[f"{m_a}_per_{m_b}"] = round(num / float(den), 6) if den not in (None, 0) else None
            if f"{m_a}_per_{m_b}" not in resp.columns:
                resp.columns.append(f"{m_a}_per_{m_b}")
            resp.answer_summary = f"[双原子安全组合: {m_a} / {m_b}] " + resp.answer_summary
        return resp

    async def _run_track1_with_self_heal(
        self,
        question: str,
        dsl: SemanticDSL,
        cards: list[EnrichedCard],
        req: AskRequest,
    ) -> AskResponse:
        current_dsl = dsl
        heals = 0
        while True:
            try:
                compiled, res = await self.semantic_service.execute_dsl(
                    dsl=current_dsl,
                    tenant=req.tenant,
                    dry_run=False,
                    explain_precheck=False,
                )
                assert res is not None
                attr_docs = await self._fetch_attribution_docs(question, req) if req.include_attribution else []
                summary = (
                    f"已按官方语义契约编译执行（指标: {', '.join(compiled.metrics_resolved)}，"
                    f"共返回 {res.row_count} 行"
                    + ("，触发 Zero-Join 维表消除" if compiled.zero_join_applied else "")
                    + "）。"
                )
                return AskResponse(
                    status="success",
                    track="track1_semantic",
                    answer_summary=summary,
                    compiled_sql=compiled.sql,
                    columns=res.columns,
                    rows=res.rows,
                    row_count=res.row_count,
                    truncated_to_artifact=res.truncated_to_artifact,
                    artifact_id=res.artifact_id,
                    ui_filter_badges=compiled.ui_filter_badges,
                    zero_join_applied=compiled.zero_join_applied,
                    semantic_version_id=compiled.semantic_version_id,
                    attribution_docs=attr_docs,
                    self_heal_attempts=heals,
                )
            except SemanticLayerError as err:
                if err.error_category == ErrorCategory.SELF_HEAL_REWRITE and heals < 2:
                    heals += 1
                    heal_prompt = json.dumps(
                        {
                            "question": question,
                            "previous_dsl": current_dsl.model_dump(mode="json"),
                            "error": err.to_dict(),
                            "instruction": "Fix technical DSL formatting only; NEVER delete user business filters.",
                        },
                        ensure_ascii=False,
                    )
                    current_dsl = await self.llm.complete_structured(
                        system_prompt="Repair SemanticDSL strictly preserving all business filters.",
                        user_prompt=heal_prompt,
                        response_model=SemanticDSL,
                    )
                    current_dsl = current_dsl.model_copy(update={"engine": req.dialect})
                    continue

                if err.error_category == ErrorCategory.FALLBACK_TRACK2_ALLOWED:
                    return await self._run_track2(question, cards, req)

                status = (
                    "clarify_required"
                    if err.error_category == ErrorCategory.ASK_USER_CLARIFY
                    else "blocked"
                )
                return AskResponse(
                    status=status,
                    answer_summary=err.message,
                    error_detail=err.to_dict(),
                    self_heal_attempts=heals,
                )

    async def _run_track2(
        self,
        question: str,
        cards: list[EnrichedCard],
        req: AskRequest,
    ) -> AskResponse:
        snap = self.semantic_service.registry.snapshot
        join_graph = snap.horizontal_join_graph(domain=req.domain)
        phys_tables = await self.semantic_service.metadata.search_physical_tables(question, top_k=5)
        if not phys_tables:
            phys_tables = await self.semantic_service.metadata.list_cached_tables()

        ctx_payload = {
            "question": question,
            "dialect": req.dialect.value,
            "reused_semantic_cards": [
                {"name": c.name, "formula": c.formula_summary} for c in cards[:3]
            ],
            "horizontal_join_graph": join_graph,
            "physical_tables": [
                {
                    "table": t.table_name,
                    "partition_cols": t.partition_cols,
                    "bucket_cols": t.bucket_cols,
                    "health_score": t.health_score,
                    "columns": [{"name": col.name, "type": col.data_type} for col in t.columns],
                }
                for t in phys_tables[:5]
            ],
        }
        draft = await self.llm.complete_structured(
            system_prompt=_TRACK2_SYSTEM_PROMPT,
            user_prompt=json.dumps(ctx_payload, ensure_ascii=False),
            response_model=Track2SqlDraft,
        )

        sql = draft.sql
        heals = 0
        while True:
            try:
                res = await self.semantic_service.execute_guarded_track2(
                    sql=sql,
                    tenant=req.tenant,
                    dialect=req.dialect,
                    dry_run=False,
                )
                assert res is not None
                if self.audit_log is not None:
                    await self.audit_log.record_overflow_sql(
                        user_id=req.tenant.user_id,
                        question=question,
                        sql=sql,
                        succeeded=True,
                    )
                attr_docs = await self._fetch_attribution_docs(question, req) if req.include_attribution else []
                return AskResponse(
                    status="success",
                    track="track2_guarded_sql",
                    yellow_card_warning="未命中官方认证口径，以下为基于物理表的受控探索 SQL 结果，请核对后使用。",
                    answer_summary=f"[黄牌探索] 已通过 AST 六道安检执行，返回 {res.row_count} 行。",
                    compiled_sql=sql,
                    columns=res.columns,
                    rows=res.rows,
                    row_count=res.row_count,
                    truncated_to_artifact=res.truncated_to_artifact,
                    artifact_id=res.artifact_id,
                    semantic_version_id=snap.version_id,
                    attribution_docs=attr_docs,
                    self_heal_attempts=heals,
                )
            except SemanticLayerError as err:
                if err.error_category == ErrorCategory.SELF_HEAL_REWRITE and heals < 2:
                    heals += 1
                    heal_draft = await self.llm.complete_structured(
                        system_prompt=_TRACK2_SYSTEM_PROMPT,
                        user_prompt=json.dumps(
                            {
                                "question": question,
                                "previous_sql": sql,
                                "error": err.to_dict(),
                                "instruction": "Apply recovery_hint strictly without dropping user business filters.",
                            },
                            ensure_ascii=False,
                        ),
                        response_model=Track2SqlDraft,
                    )
                    sql = heal_draft.sql
                    continue

                if self.audit_log is not None:
                    await self.audit_log.record_overflow_sql(
                        user_id=req.tenant.user_id,
                        question=question,
                        sql=sql,
                        succeeded=False,
                    )
                return AskResponse(
                    status="blocked",
                    track="track2_guarded_sql",
                    compiled_sql=sql,
                    answer_summary=f"Track-2 安全护栏拦截：{err.message}",
                    error_detail=err.to_dict(),
                    self_heal_attempts=heals,
                )
            except Exception as exc:
                if self.audit_log is not None:
                    await self.audit_log.record_overflow_sql(
                        user_id=req.tenant.user_id,
                        question=question,
                        sql=sql,
                        succeeded=False,
                    )
                return AskResponse(
                    status="error",
                    track="track2_guarded_sql",
                    compiled_sql=sql,
                    answer_summary=f"探索 SQL 执行失败: {exc}",
                    error_detail={"message": str(exc)},
                    self_heal_attempts=heals,
                )

    async def _fetch_attribution_docs(self, question: str, req: AskRequest) -> list[dict[str, str]]:
        docs = await self.semantic_service.discover_business_docs(
            query=question,
            top_k=2,
            domain=req.domain,
        )
        return [
            {
                "doc_id": d.doc_id,
                "title": d.title,
                "effective_date": d.effective_date,
                "content": d.content,
            }
            for d in docs
        ]

    async def _record_synonym_feedback(
        self,
        question: str,
        object_fqn: str,
        metric_name: str,
        domain: str,
    ) -> None:
        if self.governance is None:
            return
        proposal = ProposalRecord(
            proposal_id=f"syn_{uuid4().hex[:8]}",
            proposal_type="synonym_patch",
            domain=domain,
            target_file=f"synonym_patch_{metric_name}.yml",
            summary=f"User disambiguation click feedback for {object_fqn}",
            yaml_content=(
                f"target_metric: {metric_name}\n"
                f"object_fqn: {object_fqn}\n"
                f"suggested_synonym: \"{question}\"\n"
            ),
            created_at=datetime.now(timezone.utc).isoformat(),
            status="pending",
            explain_valid=True,
        )
        await self.governance.stage_proposal(proposal)
