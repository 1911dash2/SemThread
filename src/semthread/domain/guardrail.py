"""Track-2 AST granularity-aware security inspector & cross-CTE PII taint tracker."""

from __future__ import annotations

import sqlglot
from sqlglot import exp

from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.models import SqlDialect

DEFAULT_PII_COLUMNS = {"phone", "mobile", "id_card", "email", "one_id_raw"}

_DIALECT_MAP = {
    "trino": "trino",
    "doris": "doris",
    "starrocks": "starrocks",
    "spark": "spark",
    "hive": "hive",
    "duckdb": "duckdb",
    "postgres": "postgres",
}


def _table_names(tbl: exp.Table) -> tuple[str, str]:
    short = tbl.name.lower()
    parts = [p.lower() for p in (tbl.catalog, tbl.db, tbl.name) if p]
    full = ".".join(parts) if parts else short
    return full, short


def _is_dim_table(t_full: str, t_short: str, dim_prefixes: tuple[str, ...]) -> bool:
    if t_short.startswith("dim_"):
        return True
    return any(t_full.startswith(pfx) or f".{pfx}" in t_full for pfx in dim_prefixes)


def _check_join_has_equi_col_pair(join_node: exp.Join) -> bool:
    on_expr = join_node.args.get("on")
    if join_node.args.get("using"):
        return True
    if not on_expr:
        return False
    for eq in on_expr.find_all(exp.EQ):
        l_cols = {
            (c.table.lower() or c.name.lower())
            for c in eq.left.find_all(exp.Column)
        }
        r_cols = {
            (c.table.lower() or c.name.lower())
            for c in eq.right.find_all(exp.Column)
        }
        if l_cols and r_cols and l_cols != r_cols:
            return True
    return False


def _expr_is_safe_agg(node: exp.Expression) -> bool:
    """Count/ApproxDistinct aggregations collapse individual PII values and do not leak raw PII."""
    if isinstance(node, exp.Alias):
        node = node.this
    return isinstance(node, (exp.Count,))


def _select_sources(sel: exp.Select) -> dict[str, str]:
    """Map table/CTE alias -> canonical lower table or CTE name for a SELECT block."""
    mapping: dict[str, str] = {}
    from_clause = sel.args.get("from_") or sel.args.get("from")
    if from_clause:
        for tbl in from_clause.find_all(exp.Table):
            if tbl.find_ancestor(exp.Select) is sel:
                full, short = _table_names(tbl)
                alias = (tbl.alias or tbl.name).lower()
                mapping[alias] = full
                mapping.setdefault(short, full)
    for j in sel.args.get("joins") or []:
        for tbl in j.find_all(exp.Table):
            if tbl.find_ancestor(exp.Select) is sel:
                full, short = _table_names(tbl)
                alias = (tbl.alias or tbl.name).lower()
                mapping[alias] = full
                mapping.setdefault(short, full)
    return mapping


def _collect_tainted_outputs_for_select(
    sel: exp.Select,
    tainted_sources: dict[str, set[str]],
    base_pii: set[str],
) -> set[str]:
    sources = _select_sources(sel)
    source_tainted_cols: set[str] = set()
    for _alias, target_name in sources.items():
        if target_name in tainted_sources:
            source_tainted_cols |= tainted_sources[target_name]
        else:
            short = target_name.split(".")[-1]
            if short in tainted_sources:
                source_tainted_cols |= tainted_sources[short]
            else:
                source_tainted_cols |= base_pii

    tainted_out: set[str] = set()
    for proj in sel.expressions:
        if isinstance(proj, exp.Star):
            tainted_out |= source_tainted_cols
            continue
        if isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star):
            tbl_ref = proj.table.lower()
            target = sources.get(tbl_ref, tbl_ref)
            tainted_out |= tainted_sources.get(target, base_pii)
            continue
        if _expr_is_safe_agg(proj):
            continue
        inner = proj.this if isinstance(proj, exp.Alias) else proj
        out_alias = (proj.alias_or_name or "").lower()
        referenced_cols = list(inner.find_all(exp.Column))
        for col in referenced_cols:
            c_name = col.name.lower()
            c_tbl = col.table.lower()
            if c_tbl and c_tbl in sources:
                src_name = sources[c_tbl]
                src_short = src_name.split(".")[-1]
                allowed_taint = tainted_sources.get(
                    src_name, tainted_sources.get(src_short, base_pii)
                )
            else:
                allowed_taint = source_tainted_cols
            if c_name in allowed_taint or c_name in base_pii:
                if out_alias:
                    tainted_out.add(out_alias)
                tainted_out.add(c_name)
    return tainted_out


def validate_track2_sql(
    raw_sql: str,
    table_partition_map: dict[str, str],
    bucket_cols: set[str],
    dialect: str | SqlDialect = SqlDialect.TRINO,
    max_physical_tables: int = 4,
    dim_prefixes: tuple[str, ...] = ("dim.", "dim_"),
    pii_columns: set[str] | None = None,
    allow_pii: bool = False,
) -> None:
    """Validate Track-2 LLM SQL against 6 AST security & performance rules + cross-CTE PII tainting."""
    d_key = dialect.value if isinstance(dialect, SqlDialect) else str(dialect).lower()
    sg_dialect = _DIALECT_MAP.get(d_key, "trino")

    try:
        parsed_list = sqlglot.parse(raw_sql, read=sg_dialect)
    except Exception as exc:
        raise SemanticLayerError(
            ErrorCategory.SELF_HEAL_REWRITE,
            "SQL_SYNTAX_ERROR",
            f"SQL syntax parse failed for dialect '{d_key}': {exc}",
            "Rewrite SQL using valid read-only SELECT syntax for the target dialect.",
        ) from exc

    if len(parsed_list) != 1 or parsed_list[0] is None:
        raise SemanticLayerError(
            ErrorCategory.ESCALATE_HUMAN_APPROVAL,
            "MULTI_STATEMENT_BLOCKED",
            "Security block: multiple SQL statements are forbidden.",
            "Submit exactly one read-only SELECT query.",
        )

    ast = parsed_list[0]
    if not isinstance(ast, (exp.Select, exp.Union)):
        raise SemanticLayerError(
            ErrorCategory.ESCALATE_HUMAN_APPROVAL,
            "NON_READONLY_AST_BLOCKED",
            "Security block: only read-only SELECT / WITH / UNION queries are allowed.",
            "Rewrite as a read-only SELECT query.",
        )
    if ast.find(exp.Insert, exp.Update, exp.Delete, exp.Drop, exp.Create, exp.Alter, exp.Command):
        raise SemanticLayerError(
            ErrorCategory.ESCALATE_HUMAN_APPROVAL,
            "DDL_DML_AST_BLOCKED",
            "Security block: DDL or write DML AST node detected.",
            "Remove all write/DDL operations.",
        )
    if ast.args.get("limit") is None:
        raise SemanticLayerError(
            ErrorCategory.SELF_HEAL_REWRITE,
            "MISSING_OUTER_LIMIT",
            "Safety block: exploratory Track-2 query must include an explicit outer LIMIT.",
            "Append an outer LIMIT clause (e.g. LIMIT 100) without modifying business filters.",
        )

    cte_names = {cte.alias_or_name.lower() for cte in ast.find_all(exp.CTE)}
    all_physical_tables: set[str] = set()
    lower_part_map = {k.lower(): v.lower() for k, v in table_partition_map.items()}
    lower_bucket_cols = {c.lower() for c in bucket_cols}

    for sel in ast.find_all(exp.Select):
        where_node = sel.args.get("where")
        where_cols = {c.name.lower() for c in where_node.find_all(exp.Column)} if where_node else set()
        from_clause = sel.args.get("from_") or sel.args.get("from")
        joins = sel.args.get("joins") or []
        from_tables = (
            [t for t in from_clause.find_all(exp.Table) if t.find_ancestor(exp.Select) is sel]
            if from_clause
            else []
        )
        join_pairs = [
            (j, t)
            for j in joins
            for t in j.find_all(exp.Table)
            if t.find_ancestor(exp.Select) is sel
        ]
        local_phys_facts: set[str] = set()

        for tbl in from_tables + [t for _, t in join_pairs]:
            t_full, t_short = _table_names(tbl)
            if t_full in cte_names or t_short in cte_names:
                continue
            all_physical_tables.add(t_full)
            if not _is_dim_table(t_full, t_short, dim_prefixes):
                local_phys_facts.add(t_full)
            req_part = lower_part_map.get(t_full) or lower_part_map.get(t_short)
            if req_part and req_part not in where_cols:
                raise SemanticLayerError(
                    ErrorCategory.SELF_HEAL_REWRITE,
                    "MISSING_PARTITION_FILTER",
                    f"Performance block: physical table '{t_full}' is missing partition filter '{req_part}'.",
                    f"Add a bare partition predicate on '{req_part}' in the WHERE clause for '{t_full}' without removing existing user filters.",
                )

        if len(local_phys_facts) >= 2:
            raise SemanticLayerError(
                ErrorCategory.SELF_HEAL_REWRITE,
                "RAW_MULTI_FACT_JOIN_BLOCKED",
                f"Fan-out block: multiple physical fact tables {sorted(local_phys_facts)} joined directly without CTE pre-aggregation.",
                "Pre-aggregate each physical fact table in its own CTE before joining on shared dimensions.",
            )
        if len(from_tables) > 1:
            raise SemanticLayerError(
                ErrorCategory.SELF_HEAL_REWRITE,
                "IMPLICIT_CARTESIAN_JOIN_BLOCKED",
                "Join risk block: implicit multi-table FROM comma join detected.",
                "Use explicit JOIN ... ON with equality keys.",
            )
        for j_node, tbl in join_pairs:
            t_full, t_short = _table_names(tbl)
            if t_full in cte_names or t_short in cte_names:
                continue
            if (j_node.kind or "").upper() == "CROSS" or not _check_join_has_equi_col_pair(j_node):
                raise SemanticLayerError(
                    ErrorCategory.SELF_HEAL_REWRITE,
                    "NON_EQUI_OR_CROSS_JOIN_BLOCKED",
                    f"Join risk block: physical table '{t_full}' lacks cross-table equi-join keys (CROSS JOIN / ON 1=1 forbidden).",
                    "Replace CROSS JOIN or constant condition with a valid equi-join column pair.",
                )

        if where_node and lower_bucket_cols:
            for eq in where_node.find_all((exp.EQ, exp.In)):
                used_cols = {c.name.lower() for c in eq.this.find_all(exp.Column)}
                if (used_cols & lower_bucket_cols) and not isinstance(eq.this, exp.Column):
                    raise SemanticLayerError(
                        ErrorCategory.SELF_HEAL_REWRITE,
                        "BUCKET_COL_WRAPPED_BY_FUNC",
                        f"Bucket pruning block: bucket column(s) {sorted(used_cols & lower_bucket_cols)} wrapped in function/CAST.",
                        "Keep the bucket column on the left side as a bare column comparison (e.g. city_code = 310000).",
                    )

    if len(all_physical_tables) > max_physical_tables:
        raise SemanticLayerError(
            ErrorCategory.ESCALATE_HUMAN_APPROVAL,
            "MAX_PHYSICAL_TABLES_EXCEEDED",
            f"Join limit block: Track-2 query references {len(all_physical_tables)} physical tables (max {max_physical_tables}).",
            "Split the analysis or register a semantic model in YAML.",
        )

    if not allow_pii:
        base_pii = {c.lower() for c in (pii_columns or set())} | DEFAULT_PII_COLUMNS
        tainted_sources: dict[str, set[str]] = {}
        with_node = ast.args.get("with_")
        if with_node:
            for cte in with_node.expressions:
                cte_alias = cte.alias_or_name.lower()
                if isinstance(cte.this, exp.Select):
                    t_cols = _collect_tainted_outputs_for_select(cte.this, tainted_sources, base_pii)
                    if t_cols:
                        tainted_sources[cte_alias] = t_cols

        outer_selects = [ast] if isinstance(ast, exp.Select) else list(ast.find_all(exp.Select))
        if isinstance(ast, exp.Union):
            outer_selects = [s for s in (ast.left, ast.right) if isinstance(s, exp.Select)]
        for osel in outer_selects:
            leaked = _collect_tainted_outputs_for_select(osel, tainted_sources, base_pii)
            if leaked:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "PII_TAINT_LEAK_BLOCKED",
                    f"PII security block: query outputs tainted PII column(s) {sorted(leaked)}.",
                    "Remove raw PII columns from SELECT output or aggregate via COUNT(DISTINCT ...).",
                )
