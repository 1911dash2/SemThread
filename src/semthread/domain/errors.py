"""Actionable 4-state error contract for SemThread Domain Core."""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class ErrorCategory(StrEnum):
    """Four-state structured self-healing & escalation error categories."""

    SELF_HEAL_REWRITE = "SELF_HEAL_REWRITE"
    ASK_USER_CLARIFY = "ASK_USER_CLARIFY"
    FALLBACK_TRACK2_ALLOWED = "FALLBACK_TRACK2_ALLOWED"
    ESCALATE_HUMAN_APPROVAL = "ESCALATE_HUMAN_APPROVAL"


class SemanticLayerError(Exception):
    """Structured domain exception carrying machine-readable recovery hints."""

    def __init__(
        self,
        error_category: ErrorCategory,
        violated_rule: str,
        message: str,
        recovery_hint: str,
        allowed_whitelist: list[Any] | dict[str, Any] | None = None,
        max_reflection_retries: int = 2,
        candidates: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.error_category = error_category
        self.violated_rule = violated_rule
        self.message = message
        self.recovery_hint = recovery_hint
        self.allowed_whitelist = allowed_whitelist
        self.max_reflection_retries = max_reflection_retries
        self.candidates = candidates or []

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "error_category": self.error_category.value,
            "violated_rule": self.violated_rule,
            "message": self.message,
            "recovery_hint": self.recovery_hint,
            "max_reflection_retries": self.max_reflection_retries,
        }
        if self.allowed_whitelist is not None:
            payload["allowed_whitelist"] = self.allowed_whitelist
        if self.candidates:
            payload["candidates"] = self.candidates
        return payload
