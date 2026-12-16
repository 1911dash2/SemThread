"""Tenant RBAC & Row-Level Security (RLS) policy adapter."""

from __future__ import annotations

from semthread.domain.models import TenantContext


class PolicyAuthAdapter:
    """Evaluates table-level RBAC and role-based RLS filters."""

    def __init__(
        self,
        role_row_filters: dict[str, dict[str, str | list[str]]] | None = None,
    ) -> None:
        self.role_row_filters = role_row_filters or {}

    async def check_table_access(
        self,
        tenant: TenantContext,
        tables: list[str],
    ) -> tuple[bool, list[str]]:
        if tenant.allowed_tables is None:
            return True, []
        allowed_set = {t.lower() for t in tenant.allowed_tables}
        denied = [
            t
            for t in tables
            if t.lower() not in allowed_set and t.split(".")[-1].lower() not in allowed_set
        ]
        return len(denied) == 0, denied

    async def resolve_row_filters(
        self,
        tenant: TenantContext,
    ) -> dict[str, str | list[str]]:
        merged: dict[str, str | list[str]] = {}
        for role in tenant.roles:
            if role in self.role_row_filters:
                merged.update(self.role_row_filters[role])
        merged.update(tenant.row_filters)
        return merged
