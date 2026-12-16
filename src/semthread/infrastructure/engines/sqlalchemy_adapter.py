"""Unified SQLAlchemy 2.0 multi-engine adapter (Trino / Doris / StarRocks / Spark / Hive / Postgres)."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from semthread.domain.models import QueryExecutionResult, SqlDialect, TenantContext


class MultiDialectEngineAdapter:
    """SQLAlchemy-backed read-only connector supporting Trino, Doris, StarRocks, Spark, Hive, Postgres."""

    def __init__(self, dialect: SqlDialect, dsn: str) -> None:
        self._dialect = dialect
        self.dsn = dsn
        self._engine: Engine = create_engine(dsn, pool_pre_ping=True)

    @property
    def dialect(self) -> SqlDialect:
        return self._dialect

    def _exec_sync(self, sql: str, max_rows: int) -> tuple[list[str], list[dict[str, Any]], float]:
        t0 = time.perf_counter()
        with self._engine.connect() as conn:
            result = conn.execute(text(sql))
            cols = list(result.keys())
            raw_rows = result.fetchmany(max_rows)
            rows = [dict(zip(cols, r)) for r in raw_rows]
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return cols, rows, elapsed_ms

    async def execute_query(
        self,
        sql: str,
        tenant: TenantContext,
        timeout_seconds: float = 30.0,
        max_rows: int = 1000,
    ) -> QueryExecutionResult:
        cols, rows, elapsed = await asyncio.wait_for(
            asyncio.to_thread(self._exec_sync, sql, max_rows),
            timeout=timeout_seconds,
        )
        return QueryExecutionResult(
            columns=cols,
            rows=rows,
            row_count=len(rows),
            execution_ms=elapsed,
        )

    def _explain_sync(self, sql: str) -> bool:
        with self._engine.connect() as conn:
            conn.execute(text(f"EXPLAIN {sql}"))
        return True

    async def explain_query(self, sql: str, tenant: TenantContext) -> bool:
        try:
            return await asyncio.to_thread(self._explain_sync, sql)
        except Exception:
            return False

    def _fetch_lookup_sync(self, dim_table: str, cols: list[str]) -> list[tuple[Any, ...]]:
        col_sql = ", ".join(cols)
        with self._engine.connect() as conn:
            rows = conn.execute(text(f"SELECT {col_sql} FROM {dim_table}")).fetchall()
        return [tuple(r) for r in rows]

    async def fetch_lookup_rows(
        self, dim_table: str, cols: list[str]
    ) -> list[tuple[Any, ...]]:
        return await asyncio.to_thread(self._fetch_lookup_sync, dim_table, cols)
