"""Embedded / file-backed DuckDB query engine adapter."""

from __future__ import annotations

import asyncio
import math
import time
from pathlib import Path
from typing import Any

import duckdb

from semthread.domain.models import QueryExecutionResult, SqlDialect, TenantContext


def _clean_row(row_dict: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in row_dict.items():
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            out[k] = None
        else:
            out[k] = v
    return out


class DuckDBEngineAdapter:
    """Thread-safe DuckDB adapter implementing QueryEnginePort."""

    def __init__(self, dsn: str = ":memory:") -> None:
        self.dsn = dsn
        if dsn != ":memory:":
            Path(dsn).parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(dsn)

    @property
    def dialect(self) -> SqlDialect:
        return SqlDialect.DUCKDB

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        return self._conn

    def _exec_sync(self, sql: str, max_rows: int) -> tuple[list[str], list[dict[str, Any]], float]:
        t0 = time.perf_counter()
        cur = self._conn.execute(sql)
        cols = [d[0] for d in (cur.description or [])]
        raw_rows = cur.fetchmany(max_rows)
        rows = [_clean_row(dict(zip(cols, r))) for r in raw_rows]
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
        self._conn.execute(f"EXPLAIN {sql}")
        return True

    async def explain_query(self, sql: str, tenant: TenantContext) -> bool:
        try:
            return await asyncio.to_thread(self._explain_sync, sql)
        except Exception:
            return False

    def _fetch_lookup_sync(self, dim_table: str, cols: list[str]) -> list[tuple[Any, ...]]:
        col_sql = ", ".join(cols)
        return self._conn.execute(f"SELECT {col_sql} FROM {dim_table}").fetchall()

    async def fetch_lookup_rows(
        self, dim_table: str, cols: list[str]
    ) -> list[tuple[Any, ...]]:
        return await asyncio.to_thread(self._fetch_lookup_sync, dim_table, cols)

    def close(self) -> None:
        self._conn.close()
