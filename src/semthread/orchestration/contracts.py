"""Pydantic contracts for Ask Orchestrator FSM, stateless clarification, Refinery, and Eval."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field

from semthread.domain.models import SemanticDSL, SqlDialect, TenantContext


class RoutingAction(StrEnum):
    FILL_DSL = "FILL_DSL"
    ASK_CLARIFY = "ASK_CLARIFY"
    COMPOSE_ATOMS = "COMPOSE_ATOMS"
    DIMENSION_OUT_OF_BOUNDS = "DIMENSION_OUT_OF_BOUNDS"
    REJECT_TO_TRACK2 = "REJECT_TO_TRACK2"


class ClarificationChoice(BaseModel):
    object_fqn: str
    name: str
    label: str
    formula_summary: str
    status: str
    confidence: float


class RoutingDecision(BaseModel):
    action: RoutingAction
    reason: str = ""
    dsl: SemanticDSL | None = None
    clarify_question: str = ""
    candidates: list[ClarificationChoice] = Field(default_factory=list)
    compose_pair: list[str] = Field(default_factory=list)
    unsupported_dimension: str | None = None
    suggested_metric: str | None = None


class Track2SqlDraft(BaseModel):
    sql: str
    rationale: str = ""


class AskRequest(BaseModel):
    question: str
    workspace: str = "default"
    domain: str | None = None
    dialect: SqlDialect = SqlDialect.DUCKDB
    tenant: TenantContext = Field(default_factory=TenantContext)
    clarification_token: str | None = None
    selected_fqn: str | None = None
    confirm_track2: bool = False
    include_attribution: bool = True


class AskResponse(BaseModel):
    status: Literal["success", "clarify_required", "blocked", "error"]
    track: Literal["track1_semantic", "track2_guarded_sql", "none"] = "none"
    answer_summary: str
    yellow_card_warning: str | None = None
    compiled_sql: str | None = None
    columns: list[str] = Field(default_factory=list)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    row_count: int = 0
    truncated_to_artifact: bool = False
    artifact_id: str | None = None
    ui_filter_badges: list[str] = Field(default_factory=list)
    zero_join_applied: bool = False
    semantic_version_id: str | None = None
    clarification_token: str | None = None
    clarification_choices: list[ClarificationChoice] = Field(default_factory=list)
    attribution_docs: list[dict[str, str]] = Field(default_factory=list)
    error_detail: dict[str, Any] | None = None
    self_heal_attempts: int = 0


def sign_clarification_token(payload: dict[str, Any], secret: str) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    b64 = base64.urlsafe_b64encode(raw).decode("ascii")
    sig = hmac.new(secret.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).hexdigest()[:24]
    return f"{b64}.{sig}"


def verify_clarification_token(token: str, secret: str) -> dict[str, Any]:
    if "." not in token:
        raise ValueError("Invalid clarification token format")
    b64, sig = token.rsplit(".", 1)
    expected = hmac.new(secret.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).hexdigest()[:24]
    if not hmac.compare_digest(sig, expected):
        raise ValueError("Clarification token signature mismatch")
    raw = base64.urlsafe_b64decode(b64.encode("ascii")).decode("utf-8")
    return json.loads(raw)


class EvalCaseResult(BaseModel):
    case_id: str
    question: str
    expected_metric: str | None
    recalled_top8: bool
    selected_metric: str | None
    metric_correct: bool
    dsl_match: bool
    numerical_match: bool
    silent_error: bool
    detail: str = ""


class EvalReport(BaseModel):
    total_cases: int
    recall_at_8: float
    selection_accuracy: float
    dsl_accuracy: float
    numerical_accuracy: float
    silent_error_rate: float
    passed_gate: bool
    cases: list[EvalCaseResult] = Field(default_factory=list)
