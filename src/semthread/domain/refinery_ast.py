"""AST skeleton normalization & pattern mining for offline refinery and online flywheel."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

import sqlglot
from sqlglot import exp


@dataclass
class MinedSqlSkeleton:
    skeleton_hash: str
    normalized_sql: str
    tables: list[str] = field(default_factory=list)
    join_pairs: list[str] = field(default_factory=list)
    group_by_cols: list[str] = field(default_factory=list)
    agg_exprs: list[str] = field(default_factory=list)


def normalize_sql_skeleton(sql: str, dialect: str = "trino") -> MinedSqlSkeleton:
    """Strip literal values and extract deterministic AST skeleton, tables, joins, groups, and aggregations."""
    ast = sqlglot.parse_one(sql, read=dialect)
    tables: list[str] = []
    for tbl in ast.find_all(exp.Table):
        parts = [p for p in (tbl.catalog, tbl.db, tbl.name) if p]
        fq = ".".join(parts)
        if fq and fq not in tables:
            tables.append(fq)

    join_pairs: list[str] = []
    for j in ast.find_all(exp.Join):
        on_expr = j.args.get("on")
        if on_expr:
            join_pairs.append(on_expr.sql(dialect=dialect))

    group_by_cols: list[str] = []
    for g in ast.find_all(exp.Group):
        for expr_node in g.expressions:
            group_by_cols.append(expr_node.sql(dialect=dialect))

    agg_exprs: list[str] = []
    for agg in ast.find_all((exp.Sum, exp.Count, exp.Avg, exp.Min, exp.Max)):
        agg_exprs.append(agg.sql(dialect=dialect))

    # Strip literals for clustering
    cloned = ast.copy()
    for lit in cloned.find_all(exp.Literal):
        placeholder = "'?'" if lit.is_string else "0"
        lit.replace(exp.Literal.string("?") if lit.is_string else exp.Literal.number(0))

    norm_sql = cloned.sql(dialect="trino")
    sk_hash = hashlib.sha256(norm_sql.encode("utf-8")).hexdigest()[:16]
    return MinedSqlSkeleton(
        skeleton_hash=sk_hash,
        normalized_sql=norm_sql,
        tables=tables,
        join_pairs=join_pairs,
        group_by_cols=group_by_cols,
        agg_exprs=agg_exprs,
    )


def mine_sql_patterns(sql_list: list[str], dialect: str = "trino") -> dict[str, Any]:
    """Aggregate join edges, group-by dimensions, and repeated ratio/sum expressions across historical SQL."""
    join_counts: dict[str, int] = {}
    group_counts: dict[str, int] = {}
    agg_counts: dict[str, int] = {}
    table_counts: dict[str, int] = {}

    for sql in sql_list:
        try:
            sk = normalize_sql_skeleton(sql, dialect=dialect)
        except Exception:
            continue
        for t in sk.tables:
            table_counts[t] = table_counts.get(t, 0) + 1
        for j in sk.join_pairs:
            join_counts[j] = join_counts.get(j, 0) + 1
        for g in sk.group_by_cols:
            group_counts[g] = group_counts.get(g, 0) + 1
        for a in sk.agg_exprs:
            agg_counts[a] = agg_counts.get(a, 0) + 1

    return {
        "top_tables": sorted(table_counts.items(), key=lambda x: -x[1]),
        "top_joins": sorted(join_counts.items(), key=lambda x: -x[1]),
        "top_groups": sorted(group_counts.items(), key=lambda x: -x[1]),
        "top_aggs": sorted(agg_counts.items(), key=lambda x: -x[1]),
    }
