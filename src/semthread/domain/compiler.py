"""Five-pass sqlglot deterministic semantic compiler & 6 extended operators across 7 dialects."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import sqlglot
from sqlglot import exp

from semthread.domain.dag import SemanticDAGSnapshot
from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import (
    Additivity,
    CompiledQueryResult,
    DimensionSpec,
    FilterSpec,
    MeasureSpec,
    MetricSpec,
    ParameterizedMetricTemplateSpec,
    SemanticDSL,
    SemanticModelSpec,
    SqlDialect,
    TenantContext,
    TimeRangeSpec,
)
from semthread.domain.time_resolver import resolve_time_range, shift_calendar_months

_SQLGLOT_DIALECT: dict[SqlDialect, str] = {
    SqlDialect.TRINO: "trino",
    SqlDialect.DORIS: "doris",
    SqlDialect.STARROCKS: "starrocks",
    SqlDialect.SPARK: "spark",
    SqlDialect.HIVE: "hive",
    SqlDialect.DUCKDB: "duckdb",
    SqlDialect.POSTGRES: "postgres",
}


def to_sqlglot_dialect(dialect: SqlDialect | str) -> str:
    d = dialect if isinstance(dialect, SqlDialect) else SqlDialect(str(dialect).lower())
    sg_name = _SQLGLOT_DIALECT[d]
    if sqlglot.Dialect.get(sg_name) is not None:
        return sg_name
    if d == SqlDialect.STARROCKS and sqlglot.Dialect.get("doris") is not None:
        return "doris"
    return "trino"


def format_typed_literal(val: Any, col_type: str = "VARCHAR") -> str:
    if col_type.upper() in {"INT", "BIGINT", "INTEGER", "SMALLINT"}:
        return str(int(val))
    if col_type.upper() in {"DOUBLE", "FLOAT", "DECIMAL", "NUMERIC"}:
        return str(float(val))
    if col_type.upper() in {"BOOLEAN", "BOOL"}:
        if isinstance(val, bool):
            return "TRUE" if val else "FALSE"
        return "TRUE" if str(val).lower() in {"1", "true", "yes"} else "FALSE"
    return "'" + str(val).replace("'", "''") + "'"


def _measure_agg_sql(measure: MeasureSpec) -> str:
    expr_s = measure.expr.strip()
    upper = expr_s.upper()
    if any(upper.startswith(fn) for fn in ("SUM(", "COUNT(", "AVG(", "MIN(", "MAX(")):
        return expr_s
    if measure.agg == "count_distinct":
        return f"COUNT(DISTINCT {expr_s})"
    return f"{measure.agg.upper()}({expr_s})"


def _find_dim_spec(model: SemanticModelSpec, dim_name: str) -> DimensionSpec | None:
    for d in model.dimensions:
        if d.name == dim_name:
            return d
    return None


def _join_alias_for_dim(model: SemanticModelSpec, dim: DimensionSpec) -> str | None:
    if "." in dim.expr:
        prefix = dim.expr.split(".", 1)[0].strip()
        for j in model.joins:
            if j.name == prefix:
                return j.name
    return None


def _inject_rls_filters(
    dsl: SemanticDSL,
    models: list[SemanticModelSpec],
    tenant: TenantContext | None,
) -> tuple[list[FilterSpec], list[str]]:
    filters = [
        FilterSpec.model_validate(x) if isinstance(x, dict) else x
        for x in dsl.filters
    ]
    badges: list[str] = []
    if tenant is None or not tenant.row_filters:
        return filters, badges

    existing_dims = {f.dim for f in filters}
    for dim_name, val in tenant.row_filters.items():
        if all(_find_dim_spec(m, dim_name) is not None for m in models):
            op = "in" if isinstance(val, list) else "="
            if dim_name in existing_dims:
                # Enforce RLS intersection by adding an additional mandatory AND filter
                filters.append(FilterSpec(dim=dim_name, op=op, val=val))
            else:
                filters.append(FilterSpec(dim=dim_name, op=op, val=val))
            badges.append(f"RLS:{dim_name}={val}")
    return filters, badges


def _build_model_cte(
    model: SemanticModelSpec,
    needed_measures: list[MeasureSpec],
    group_dims: list[str],
    filters: list[FilterSpec],
    start_date: str,
    end_date: str,
    lookup_registry: DimensionLookupRegistry | None,
) -> tuple[exp.Select, bool, bool]:
    """Build single pre-aggregated CTE for a SemanticModel with Zero-Join & bare bucket pushdown."""
    sub_q = sqlglot.select().from_(f"{model.table} AS {model.name}")
    needed_joins: set[str] = set()
    zero_join_applied = False
    bucket_pushdown_applied = False

    for d_name in group_dims:
        dim = _find_dim_spec(model, d_name)
        assert dim is not None
        j_alias = _join_alias_for_dim(model, dim)
        if j_alias:
            needed_joins.add(j_alias)

    extra_wheres: list[str] = []
    for flt in filters:
        dim = _find_dim_spec(model, flt.dim)
        assert dim is not None
        f_op = flt.op.lower()
        pushed = False

        # Tier-2 dynamic lookup pushdown (Zero-Join when filter-only!)
        if dim.lookup_binding is not None and lookup_registry is not None and f_op in {"=", "in"}:
            l_key = f"{model.name}.{dim.name}"
            resolved = lookup_registry.resolve_values(l_key, flt.val)
            if resolved is None:
                resolved = lookup_registry.resolve_values(dim.name, flt.val)
            if resolved is not None:
                codes, k_type = resolved
                fk_col = f"{model.name}.{dim.lookup_binding.fact_foreign_key}"
                if f_op == "=" and len(codes) == 1:
                    extra_wheres.append(f"{fk_col} = {format_typed_literal(codes[0], k_type)}")
                else:
                    lits = ", ".join(format_typed_literal(c, k_type) for c in codes)
                    extra_wheres.append(f"{fk_col} IN ({lits})")
                pushed = True
                bucket_pushdown_applied = True
                if dim.name not in group_dims:
                    zero_join_applied = True

        # Tier-1 low-cardinality inline value_mappings pushdown
        if not pushed and dim.value_mappings:
            items = flt.val if isinstance(flt.val, list) else [flt.val]
            if all(str(item) in dim.value_mappings for item in items):
                mapped = [dim.value_mappings[str(item)] for item in items]
                target_col = (
                    f"{model.name}.{dim.bucket_col}"
                    if dim.bucket_col
                    else dim.expr
                )
                if f_op == "=" and len(mapped) == 1:
                    extra_wheres.append(f"{target_col} = {format_typed_literal(mapped[0], dim.value_type)}")
                else:
                    lits = ", ".join(format_typed_literal(v, dim.value_type) for v in mapped)
                    extra_wheres.append(f"{target_col} IN ({lits})")
                pushed = True
                if dim.bucket_col:
                    bucket_pushdown_applied = True
                if dim.name not in group_dims and _join_alias_for_dim(model, dim):
                    zero_join_applied = True

        # Safe fallback: attach dimension table LEFT JOIN if unmapped
        if not pushed:
            j_alias = _join_alias_for_dim(model, dim)
            if j_alias:
                needed_joins.add(j_alias)
            if f_op == "=":
                extra_wheres.append(f"{dim.expr} = {format_typed_literal(flt.val, dim.value_type)}")
            elif f_op == "in":
                vals = flt.val if isinstance(flt.val, list) else [flt.val]
                lits = ", ".join(format_typed_literal(v, dim.value_type) for v in vals)
                extra_wheres.append(f"{dim.expr} IN ({lits})")

    join_map = {j.name: j for j in model.joins}
    for j_alias in sorted(needed_joins):
        j_cfg = join_map[j_alias]
        sub_q = sub_q.join(f"{j_cfg.target_table} AS {j_alias}", on=j_cfg.sql_on, join_type="LEFT")

    for d_name in group_dims:
        dim = _find_dim_spec(model, d_name)
        assert dim is not None
        sub_q = sub_q.select(f"{dim.expr} AS {d_name}").group_by(dim.expr)

    for meas in needed_measures:
        sub_q = sub_q.select(f"{_measure_agg_sql(meas)} AS m_{meas.name}")

    p_col = f"{model.name}.{model.physical_hints.partition_col}"
    sub_q = sub_q.where(f"{p_col} >= '{start_date}' AND {p_col} <= '{end_date}'")
    for w in extra_wheres:
        sub_q = sub_q.where(w)

    return sub_q, zero_join_applied, bucket_pushdown_applied


def _split_measure_ref(ref: str) -> tuple[str, str]:
    m_name, meas_name = ref.split(".", 1)
    return m_name, meas_name


def _metric_select_expr(metric: MetricSpec, is_multi_model: bool) -> str:
    if metric.type == "simple":
        assert metric.measure
        m_name, meas_name = _split_measure_ref(metric.measure)
        return f"cte_{m_name}.m_{meas_name} AS {metric.name}"
    assert metric.numerator and metric.denominator
    n_model, n_meas = _split_measure_ref(metric.numerator)
    d_model, d_meas = _split_measure_ref(metric.denominator)
    num_ref = f"cte_{n_model}.m_{n_meas}"
    den_ref = f"cte_{d_model}.m_{d_meas}"
    num_expr = f"COALESCE({num_ref}, 0)" if is_multi_model and n_model != d_model else num_ref
    return (
        f"CAST({num_expr} * {metric.scale_factor} AS DOUBLE) / NULLIF({den_ref}, 0) "
        f"AS {metric.name}"
    )


def compile_period_over_period(
    table: str,
    part_col: str,
    dim_col: str,
    measure_sql: str,
    curr_start: str,
    curr_end: str,
    shift_mode: str = "days",
    shift_days: int = 30,
    shift_months: int = 1,
    dialect: SqlDialect | str = SqlDialect.TRINO,
) -> str:
    """Extended Operator 1: Period-over-Period CTE with pre-computed bare partition dates and 0-drop protection."""
    sg_dialect = to_sqlglot_dialect(dialect)
    if shift_mode == "calendar_month":
        prev_s = shift_calendar_months(curr_start, shift_months, align_month_end=False)
        prev_e = shift_calendar_months(curr_end, shift_months, align_month_end=True)
    else:
        prev_s = (date.fromisoformat(curr_start) - timedelta(days=shift_days)).isoformat()
        prev_e = (date.fromisoformat(curr_end) - timedelta(days=shift_days)).isoformat()

    def _period_cte(s_dt: str, e_dt: str) -> exp.Select:
        return (
            sqlglot.select(f"{dim_col} AS dim_key", f"{measure_sql} AS metric_val")
            .from_(table)
            .where(f"{part_col} >= '{s_dt}' AND {part_col} <= '{e_dt}'")
            .group_by(dim_col)
        )

    spine = (
        sqlglot.select("dim_key")
        .from_("cte_curr")
        .union(sqlglot.select("dim_key").from_("cte_prev"), distinct=True)
    )
    outer = (
        sqlglot.select(
            "cte_dim_spine.dim_key AS dim_key",
            "COALESCE(cte_curr.metric_val, 0) AS curr_val",
            "COALESCE(cte_prev.metric_val, 0) AS prev_val",
            "(COALESCE(cte_curr.metric_val, 0) - cte_prev.metric_val) * 1.0 "
            "/ NULLIF(cte_prev.metric_val, 0) AS pop_growth_rate",
        )
        .from_("cte_dim_spine")
        .with_("cte_curr", as_=_period_cte(curr_start, curr_end))
        .with_("cte_prev", as_=_period_cte(prev_s, prev_e))
        .with_("cte_dim_spine", as_=spine)
        .join("cte_curr", on="cte_dim_spine.dim_key = cte_curr.dim_key", join_type="LEFT")
        .join("cte_prev", on="cte_dim_spine.dim_key = cte_prev.dim_key", join_type="LEFT")
        .order_by("cte_dim_spine.dim_key ASC")
    )
    return outer.sql(dialect=sg_dialect, pretty=True)


def compile_semi_additive_snapshot(
    table: str,
    entity_col: str,
    part_col: str,
    group_dims: list[str],
    measure_col: str,
    start_dt: str,
    end_dt: str,
    agg_op: str = "SUM",
    alias: str = "period_end_val",
    dialect: SqlDialect | str = SqlDialect.TRINO,
) -> str:
    """Extended Operator 2A: Semi-additive latest snapshot per entity before cross-entity aggregation."""
    sg_dialect = to_sqlglot_dialect(dialect)
    inner_cols = list(dict.fromkeys([entity_col, *group_dims, part_col, measure_col]))
    cte_snap = (
        sqlglot.select(
            *inner_cols,
            f"ROW_NUMBER() OVER (PARTITION BY {entity_col} ORDER BY {part_col} DESC) AS rn",
        )
        .from_(table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
    )
    outer = (
        sqlglot.select(*group_dims, f"{agg_op.upper()}({measure_col}) AS {alias}")
        .from_("cte_snap")
        .with_("cte_snap", as_=cte_snap)
        .where("rn = 1")
    )
    if group_dims:
        outer = outer.group_by(*group_dims).order_by(*group_dims)
    return outer.sql(dialect=sg_dialect, pretty=True)


def compile_rolling_window(
    table: str,
    group_dims: list[str],
    dt_col: str,
    measure_col: str,
    start_dt: str,
    end_dt: str,
    window_days: int = 7,
    agg_op: str = "AVG",
    missing_fill: str = "zero",
    alias: str = "rolling_val",
    dialect: SqlDialect | str = SqlDialect.TRINO,
) -> str:
    """Extended Operator 2B: Continuous date spine + zero-filled N-day rolling window."""
    if window_days < 1:
        raise ValueError("window_days must be >= 1")
    sg_dialect = to_sqlglot_dialect(dialect)
    d_cur, d_end = date.fromisoformat(start_dt), date.fromisoformat(end_dt)
    all_dates: list[str] = []
    while d_cur <= d_end:
        all_dates.append(d_cur.isoformat())
        d_cur += timedelta(days=1)

    date_spine_q = sqlglot.select(f"'{all_dates[0]}' AS {dt_col}")
    for d_str in all_dates[1:]:
        date_spine_q = date_spine_q.union(sqlglot.select(f"'{d_str}' AS {dt_col}"), distinct=False)

    val_expr = "COALESCE(cte_daily.daily_val, 0)" if missing_fill == "zero" else "cte_daily.daily_val"
    preceding = window_days - 1
    op = agg_op.upper()

    if group_dims:
        cte_dim_entities = (
            sqlglot.select(*group_dims)
            .distinct()
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
        )
        cte_daily = (
            sqlglot.select(*group_dims, dt_col, f"SUM({measure_col}) AS daily_val")
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
            .group_by(*group_dims, dt_col)
        )
        dim_selects = [f"cte_dim_entities.{d} AS {d}" for d in group_dims]
        join_cond = " AND ".join(f"cte_dim_entities.{d} = cte_daily.{d}" for d in group_dims)
        cte_filled = (
            sqlglot.select(*dim_selects, f"cte_date_spine.{dt_col} AS {dt_col}", f"{val_expr} AS daily_val")
            .from_("cte_dim_entities")
            .join("cte_date_spine", join_type="CROSS")
            .join("cte_daily", on=f"{join_cond} AND cte_date_spine.{dt_col} = cte_daily.{dt_col}", join_type="LEFT")
        )
        part_clause = f"PARTITION BY {', '.join(group_dims)} "
        rolling_expr = (
            f"{op}(daily_val) OVER ({part_clause}ORDER BY {dt_col} "
            f"ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW) AS {alias}"
        )
        outer = (
            sqlglot.select(*group_dims, dt_col, "daily_val", rolling_expr)
            .from_("cte_filled")
            .with_("cte_date_spine", as_=date_spine_q)
            .with_("cte_dim_entities", as_=cte_dim_entities)
            .with_("cte_daily", as_=cte_daily)
            .with_("cte_filled", as_=cte_filled)
            .order_by(*(f"{d} ASC" for d in group_dims), f"{dt_col} ASC")
        )
    else:
        cte_daily = (
            sqlglot.select(dt_col, f"SUM({measure_col}) AS daily_val")
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
            .group_by(dt_col)
        )
        cte_filled = (
            sqlglot.select(f"cte_date_spine.{dt_col} AS {dt_col}", f"{val_expr} AS daily_val")
            .from_("cte_date_spine")
            .join("cte_daily", on=f"cte_date_spine.{dt_col} = cte_daily.{dt_col}", join_type="LEFT")
        )
        rolling_expr = (
            f"{op}(daily_val) OVER (ORDER BY {dt_col} "
            f"ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW) AS {alias}"
        )
        outer = (
            sqlglot.select(dt_col, "daily_val", rolling_expr)
            .from_("cte_filled")
            .with_("cte_date_spine", as_=date_spine_q)
            .with_("cte_daily", as_=cte_daily)
            .with_("cte_filled", as_=cte_filled)
            .order_by(f"{dt_col} ASC")
        )
    return outer.sql(dialect=sg_dialect, pretty=True)


def compile_funnel(
    event_table: str,
    entity_col: str,
    ts_col: str,
    ev_col: str,
    part_col: str,
    steps: list[str],
    window_sec: int,
    start_dt: str,
    end_dt: str,
    dialect: SqlDialect | str = SqlDialect.DORIS,
) -> str:
    """Extended Operator 3: Multi-engine adaptive ordered conversion funnel."""
    d_key = dialect.value if isinstance(dialect, SqlDialect) else str(dialect).lower()
    sg_dialect = to_sqlglot_dialect(d_key)
    step_list_sql = ", ".join(f"'{s}'" for s in steps)

    if d_key in {"doris", "starrocks"}:
        conds = ", ".join(f"{ev_col} = '{s}'" for s in steps)
        wf_expr = (
            f"window_funnel({window_sec}, 'default', {ts_col}, {conds}) AS max_reached_step"
            if d_key == "doris"
            else f"window_funnel({window_sec}, {ts_col}, 0, [{conds}]) AS max_reached_step"
        )
        cte_entity = (
            sqlglot.select(entity_col, wf_expr)
            .from_(event_table)
            .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
            .where(f"{ev_col} IN ({step_list_sql})")
            .group_by(entity_col)
        )
        agg_selects = [
            f"COUNT(CASE WHEN max_reached_step >= {idx} THEN 1 END) AS step_{idx}_entities"
            for idx in range(1, len(steps) + 1)
        ]
        return (
            sqlglot.select(*agg_selects)
            .from_("cte_funnel")
            .with_("cte_funnel", as_=cte_entity)
            .sql(dialect=sg_dialect, pretty=True)
        )

    base_events = (
        sqlglot.select(entity_col, ts_col, ev_col)
        .from_(event_table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
        .where(f"{ev_col} IN ({step_list_sql})")
    )
    chain_q = (
        sqlglot.select(f"e0.{entity_col} AS {entity_col}")
        .from_("cte_events AS e0")
        .where(f"e0.{ev_col} = '{steps[0]}'")
    )
    for idx in range(1, len(steps)):
        prev_a, curr_a = f"e{idx - 1}", f"e{idx}"
        on_clause = (
            f"{curr_a}.{entity_col} = e0.{entity_col} AND {curr_a}.{ev_col} = '{steps[idx]}' "
            f"AND {curr_a}.{ts_col} > {prev_a}.{ts_col} "
            f"AND {curr_a}.{ts_col} <= e0.{ts_col} + INTERVAL '{window_sec}' SECOND"
        )
        chain_q = chain_q.join(f"cte_events AS {curr_a}", on=on_clause, join_type="LEFT")

    max_cases = [
        "WHEN " + " AND ".join(f"e{i}.{ts_col} IS NOT NULL" for i in range(1, k)) + f" THEN {k}"
        for k in range(len(steps), 1, -1)
    ]
    chain_q = chain_q.select("MAX(CASE " + " ".join(max_cases) + " ELSE 1 END) AS max_reached_step").group_by(
        f"e0.{entity_col}"
    )
    agg_selects = [
        f"COUNT(CASE WHEN max_reached_step >= {idx} THEN 1 END) AS step_{idx}_entities"
        for idx in range(1, len(steps) + 1)
    ]
    return (
        sqlglot.select(*agg_selects)
        .from_("cte_funnel")
        .with_("cte_events", as_=base_events)
        .with_("cte_funnel", as_=chain_q)
        .sql(dialect=sg_dialect, pretty=True)
    )


def compile_two_stage_tier(
    table: str,
    entity_col: str,
    group_dims: list[str],
    measure_expr: str,
    part_col: str,
    start_dt: str,
    end_dt: str,
    tier_buckets: list[tuple[str, str]],
    default_tier: str,
    tier_col: str = "metric_tier",
    dialect: SqlDialect | str = SqlDialect.TRINO,
) -> str:
    """Extended Operator 4: Two-stage entity cohort bucketing & share ratio."""
    sg_dialect = to_sqlglot_dialect(dialect)
    cte_entity = (
        sqlglot.select(entity_col, *group_dims, f"{measure_expr} AS entity_metric_val")
        .from_(table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
        .group_by(entity_col, *group_dims)
    )
    when_clauses = " ".join(
        f"WHEN entity_metric_val {cond_sql} THEN '{label}'" for label, cond_sql in tier_buckets
    )
    tier_case = f"CASE {when_clauses} ELSE '{default_tier}' END"
    part_clause = f"PARTITION BY {', '.join(group_dims)}" if group_dims else ""
    outer = (
        sqlglot.select(
            *group_dims,
            f"{tier_case} AS {tier_col}",
            "COUNT(1) AS entity_cnt",
            f"COUNT(1) * 1.0 / NULLIF(SUM(COUNT(1)) OVER ({part_clause}), 0) AS tier_ratio",
        )
        .from_("cte_entity")
        .with_("cte_entity", as_=cte_entity)
        .group_by(*group_dims, tier_case)
    )
    if group_dims:
        outer = outer.order_by(*(f"{d} ASC" for d in group_dims), f"{tier_col} ASC")
    else:
        outer = outer.order_by(f"{tier_col} ASC")
    return outer.sql(dialect=sg_dialect, pretty=True)


def compile_parameterized_quantile(
    model: SemanticModelSpec,
    tmpl: ParameterizedMetricTemplateSpec,
    dsl: SemanticDSL,
    start_dt: str,
    end_dt: str,
    lookup_registry: DimensionLookupRegistry | None = None,
    dialect: SqlDialect | str = SqlDialect.TRINO,
) -> tuple[str, list[str], bool, bool]:
    """Extended Operator 5: Whitelist-guarded parameterized quantile / detail aggregation."""
    d_key = dialect.value if isinstance(dialect, SqlDialect) else str(dialect).lower()
    sg_dialect = to_sqlglot_dialect(d_key)
    ui_badges: list[str] = []
    zero_join = False
    bucket_pushdown = False

    if not tmpl.is_parameterized_template and (dsl.filter_modifiers or dsl.quantile is not None):
        raise SemanticLayerError(
            ErrorCategory.ESCALATE_HUMAN_APPROVAL,
            "IMMUTABLE_KPI_LOCKED",
            f"Governance block: certified KPI '{tmpl.name}' forbids dynamic filter modifiers or quantile overrides.",
            "Remove filter_modifiers and quantile overrides when querying immutable KPIs.",
        )

    if dsl.quantile is not None:
        q_val = float(dsl.quantile)
        allowed_q = [float(q) for q in tmpl.allowed_quantiles]
        if q_val not in allowed_q:
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "QUANTILE_NOT_IN_WHITELIST",
                f"Quantile {q_val} is not authorized for '{tmpl.name}'. Allowed: {allowed_q}",
                f"Ask user to choose from authorized quantiles: {allowed_q}.",
                allowed_whitelist=allowed_q,
            )
        if tmpl.grain_type != "detail" and not tmpl.sketch_type:
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "SUMMARY_TABLE_QUANTILE_FORBIDDEN",
                f"Math error block: summary table '{model.table}' lacks quantile sketch column for P{int(q_val * 100)}.",
                "Route to detail-grain model or use a model with QuantileState sketch.",
            )
        ui_badges.append(f"分位: P{int(round(q_val * 100))}")

    allowed_dims = set(tmpl.allowed_filter_dims)
    all_mods = [
        FilterSpec.model_validate(x) if isinstance(x, dict) else x
        for x in [*dsl.filters, *dsl.filter_modifiers]
    ]
    cond_parts: list[str] = []
    needed_joins: set[str] = set()
    for d_name in dsl.dimensions:
        dim = _find_dim_spec(model, d_name)
        if dim is None:
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "UNSUPPORTED_GROUP_DIMENSION",
                f"Model '{model.name}' does not support group-by dimension '{d_name}'.",
                "Choose a supported dimension from allowed_dimensions.",
                allowed_whitelist=[d.name for d in model.dimensions],
            )
        j_alias = _join_alias_for_dim(model, dim)
        if j_alias:
            needed_joins.add(j_alias)

    for mod in all_mods:
        if mod.dim not in allowed_dims:
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "FILTER_DIM_NOT_WHITELISTED",
                f"Filter dimension '{mod.dim}' is not in allowed_filter_dims {sorted(allowed_dims)}.",
                "Ask user whether to drop unauthorized filter or fall back to Track-2 detail exploration.",
                allowed_whitelist=sorted(allowed_dims),
            )
        dim = _find_dim_spec(model, mod.dim)
        assert dim is not None
        ui_badges.append(f"{mod.dim}={mod.val}")
        f_op = mod.op.lower()
        pushed = False
        if dim.lookup_binding is not None and lookup_registry is not None:
            resolved = lookup_registry.resolve_values(f"{model.name}.{dim.name}", mod.val)
            if resolved is None:
                resolved = lookup_registry.resolve_values(dim.name, mod.val)
            if resolved is not None:
                codes, k_type = resolved
                fk_col = f"{model.name}.{dim.lookup_binding.fact_foreign_key}"
                if f_op == "=" and len(codes) == 1:
                    cond_parts.append(f"{fk_col} = {format_typed_literal(codes[0], k_type)}")
                else:
                    lits = ", ".join(format_typed_literal(c, k_type) for c in codes)
                    cond_parts.append(f"{fk_col} IN ({lits})")
                pushed = True
                bucket_pushdown = True
                if dim.name not in dsl.dimensions and _join_alias_for_dim(model, dim):
                    zero_join = True
        if not pushed and dim.value_mappings and str(mod.val) in dim.value_mappings:
            mapped_v = dim.value_mappings[str(mod.val)]
            col_ref = f"{model.name}.{dim.bucket_col}" if dim.bucket_col else dim.expr
            cond_parts.append(f"{col_ref} = {format_typed_literal(mapped_v, dim.value_type)}")
            pushed = True
            if dim.bucket_col:
                bucket_pushdown = True
        if not pushed:
            j_alias = _join_alias_for_dim(model, dim)
            if j_alias:
                needed_joins.add(j_alias)
            cond_parts.append(f"{dim.expr} = {format_typed_literal(mod.val, dim.value_type)}")

    raw_ref = f"{model.name}.{tmpl.raw_col}"
    val_expr = f"CASE WHEN {' AND '.join(cond_parts)} THEN {raw_ref} ELSE NULL END" if cond_parts else raw_ref
    if dsl.quantile is not None:
        q_val = float(dsl.quantile)
        if tmpl.sketch_type == "quantile_state":
            agg_expr = f"PERCENTILE_APPROX(PERCENTILE_UNION({val_expr}), {q_val})"
        elif d_key in {"doris", "starrocks", "spark", "hive"}:
            agg_expr = f"PERCENTILE_APPROX({val_expr}, {q_val})"
        elif d_key in {"duckdb", "postgres"}:
            agg_expr = f"QUANTILE_CONT({val_expr}, {q_val})"
        else:
            agg_expr = f"APPROX_PERCENTILE({val_expr}, {q_val})"
    else:
        agg_expr = f"{tmpl.agg.upper()}({val_expr})"

    sub_q = sqlglot.select().from_(f"{model.table} AS {model.name}")
    join_map = {j.name: j for j in model.joins}
    for j_alias in sorted(needed_joins):
        j_cfg = join_map[j_alias]
        sub_q = sub_q.join(f"{j_cfg.target_table} AS {j_alias}", on=j_cfg.sql_on, join_type="LEFT")
    for d_name in dsl.dimensions:
        dim = _find_dim_spec(model, d_name)
        assert dim is not None
        sub_q = sub_q.select(f"{dim.expr} AS {d_name}").group_by(dim.expr)

    p_col = f"{model.name}.{model.physical_hints.partition_col}"
    sub_q = sub_q.select(f"{agg_expr} AS {tmpl.name}").where(
        f"{p_col} >= '{start_dt}' AND {p_col} <= '{end_dt}'"
    )
    for w in cond_parts:
        sub_q = sub_q.where(w)

    return sub_q.sql(dialect=sg_dialect, pretty=True), ui_badges, zero_join, bucket_pushdown


def apply_post_join_query_mode(
    base_sql: str,
    query_mode: dict[str, Any],
    dialect: SqlDialect | str = SqlDialect.TRINO,
    metric_additivity: Additivity | str | None = None,
) -> str:
    """Extended Operator 6: Flat-CTE hoisted post-join single-layer window transforms."""
    if "sub_mode" in query_mode and query_mode["sub_mode"]:
        raise SemanticLayerError(
            ErrorCategory.FALLBACK_TRACK2_ALLOWED,
            "NESTED_QUERY_MODE_BLOCKED",
            "Complexity boundary: query_mode only supports single-layer post-join window transforms.",
            "Route multi-level nested window pipelines to Track-2 guarded SQL.",
        )
    if "pipes" in query_mode and query_mode["pipes"]:
        raise SemanticLayerError(
            ErrorCategory.FALLBACK_TRACK2_ALLOWED,
            "NESTED_QUERY_MODE_BLOCKED",
            "Complexity boundary: piped multi-stage query_mode is forbidden in Track-1.",
            "Route multi-stage pipelines to Track-2 guarded SQL.",
        )

    mode = query_mode["mode"]
    metric_col = query_mode["metric"]
    add_val = (
        metric_additivity.value
        if isinstance(metric_additivity, Additivity)
        else (metric_additivity or query_mode.get("metric_additivity", "additive"))
    )
    if mode in {"share_of_total", "cumulative_pareto"} and add_val in {
        "non_additive",
        "semi_additive",
        "ratio",
        "derived_ratio",
        "quantile",
    }:
        raise SemanticLayerError(
            ErrorCategory.ASK_USER_CLARIFY,
            "NON_ADDITIVE_SHARE_BLOCKED",
            f"Math guard: non-additive metric (additivity={add_val}) cannot use '{mode}'.",
            "Use 'top_n_per_group' or 'rank' for ratio/non-additive metrics.",
        )

    sg_dialect = to_sqlglot_dialect(dialect)
    part_cols = query_mode.get("partition_by", [])
    part_sql = f"PARTITION BY {', '.join(part_cols)} " if part_cols else ""

    ast = sqlglot.parse_one(base_sql, read=sg_dialect)
    existing_ctes = list(ast.args["with_"].expressions) if ast.args.get("with_") else []
    ast.set("with_", None)
    ast.set("order", None)
    ast.set("limit", None)
    all_ctes = [
        *existing_ctes,
        exp.CTE(this=ast, alias=exp.TableAlias(this=exp.to_identifier("cte_semantic_base"))),
    ]

    if mode == "top_n_per_group":
        top_k = int(query_mode["top_k"])
        ranked_q = sqlglot.select(
            "*",
            f"ROW_NUMBER() OVER ({part_sql}ORDER BY {metric_col} DESC NULLS LAST) AS _rn",
        ).from_("cte_semantic_base")
        all_ctes.append(exp.CTE(this=ranked_q, alias=exp.TableAlias(this=exp.to_identifier("cte_ranked"))))
        order_expr = f"{', '.join(part_cols)}, _rn ASC" if part_cols else "_rn ASC"
        outer = sqlglot.select("*").from_("cte_ranked").where(f"_rn <= {top_k}").order_by(order_expr)
    elif mode == "share_of_total":
        outer = sqlglot.select(
            "*",
            f"{metric_col} * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS share_ratio",
        ).from_("cte_semantic_base")
    elif mode == "cumulative_pareto":
        base_cols = [c.alias_or_name for c in ast.expressions]
        tie_col = base_cols[0] if base_cols else metric_col
        pareto_q = sqlglot.select(
            "*",
            f"{metric_col} * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS share_ratio",
            f"SUM({metric_col}) OVER ({part_sql}ORDER BY {metric_col} DESC, {tie_col} ASC "
            f"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS cumulative_share",
        ).from_("cte_semantic_base")
        all_ctes.append(exp.CTE(this=pareto_q, alias=exp.TableAlias(this=exp.to_identifier("cte_pareto"))))
        outer = sqlglot.select("*").from_("cte_pareto").order_by("cumulative_share ASC")
    elif mode == "rank":
        outer = sqlglot.select(
            "*",
            f"DENSE_RANK() OVER ({part_sql}ORDER BY {metric_col} DESC NULLS LAST) AS metric_rank",
        ).from_("cte_semantic_base")
    else:
        raise SemanticLayerError(
            ErrorCategory.ASK_USER_CLARIFY,
            "UNSUPPORTED_QUERY_MODE",
            f"Unsupported post-join query_mode '{mode}'.",
            "Use one of: top_n_per_group, share_of_total, cumulative_pareto, rank.",
        )

    outer.set("with_", exp.With(expressions=all_ctes))
    return outer.sql(dialect=sg_dialect, pretty=True)


def compile_semantic_dsl(
    snapshot: SemanticDAGSnapshot,
    dsl: SemanticDSL,
    lookup_registry: DimensionLookupRegistry | None = None,
    tenant: TenantContext | None = None,
    partition_watermark: str | None = None,
) -> CompiledQueryResult:
    """Master 5-pass deterministic compiler dispatching core multi-table CTEs and extended operators."""
    sg_dialect = to_sqlglot_dialect(dsl.engine)
    tr = resolve_time_range(
        explicit_range=dsl.time_range,
        relative_time=dsl.relative_time,
        partition_watermark=partition_watermark,
    )

    # Dispatch standalone structural operators first
    if dsl.funnel is not None:
        sql = compile_funnel(
            event_table=dsl.funnel.event_table,
            entity_col=dsl.funnel.entity_col,
            ts_col=dsl.funnel.ts_col,
            ev_col=dsl.funnel.ev_col,
            part_col=dsl.funnel.part_col,
            steps=dsl.funnel.steps,
            window_sec=dsl.funnel.window_sec,
            start_dt=tr.start,
            end_dt=tr.end,
            dialect=dsl.engine,
        )
        return CompiledQueryResult(
            sql=sql,
            dialect=dsl.engine,
            semantic_version_id=snapshot.version_id,
            metrics_resolved=["funnel"],
            tables_used=[dsl.funnel.event_table],
            resolved_time_range=tr,
            partition_watermark=partition_watermark,
        )

    if dsl.tier_bucketing is not None:
        tb = dsl.tier_bucketing
        sql = compile_two_stage_tier(
            table=tb.table,
            entity_col=tb.entity_col,
            group_dims=dsl.dimensions,
            measure_expr=tb.measure_expr,
            part_col=tb.part_col,
            start_dt=tr.start,
            end_dt=tr.end,
            tier_buckets=[(b.label, b.cond_sql) for b in tb.tier_buckets],
            default_tier=tb.default_tier,
            tier_col=tb.tier_col,
            dialect=dsl.engine,
        )
        return CompiledQueryResult(
            sql=sql,
            dialect=dsl.engine,
            semantic_version_id=snapshot.version_id,
            metrics_resolved=["tier_bucketing"],
            tables_used=[tb.table],
            resolved_time_range=tr,
            partition_watermark=partition_watermark,
        )

    if not dsl.metrics:
        raise SemanticLayerError(
            ErrorCategory.ASK_USER_CLARIFY,
            "NO_METRICS_SPECIFIED",
            "Semantic DSL must specify at least one metric.",
            "Specify a certified metric or parameterized template name.",
        )

    # Check parameterized template execution
    if len(dsl.metrics) == 1 and dsl.metrics[0] in snapshot.templates:
        tmpl = snapshot.templates[dsl.metrics[0]]
        if not snapshot.is_object_valid(tmpl.fqn):
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "CIRCUIT_BREAKER_TRIPPED",
                f"Template '{tmpl.name}' is circuit-broken due to upstream physical schema changes.",
                "Run DDL patrol/fix PR before querying this template.",
            )
        model = snapshot.models[tmpl.source_model]
        sql, ui_badges, zj, bp_push = compile_parameterized_quantile(
            model=model,
            tmpl=tmpl,
            dsl=dsl,
            start_dt=tr.start,
            end_dt=tr.end,
            lookup_registry=lookup_registry,
            dialect=dsl.engine,
        )
        if dsl.query_mode is not None:
            sql = apply_post_join_query_mode(
                sql,
                dsl.query_mode.model_dump(mode="json"),
                dialect=dsl.engine,
                metric_additivity=tmpl.additivity,
            )
        return CompiledQueryResult(
            sql=sql,
            dialect=dsl.engine,
            semantic_version_id=snapshot.version_id,
            metrics_resolved=[tmpl.name],
            tables_used=[model.table],
            zero_join_applied=zj,
            bucket_pushdown_applied=bp_push,
            ui_filter_badges=ui_badges,
            resolved_time_range=tr,
            partition_watermark=partition_watermark,
        )

    # Standard MetricSpec path
    resolved_metrics: list[MetricSpec] = []
    for m_name in dsl.metrics:
        m_spec = snapshot.metrics.get(m_name)
        if m_spec is None:
            raise SemanticLayerError(
                ErrorCategory.FALLBACK_TRACK2_ALLOWED,
                "UNKNOWN_METRIC",
                f"Metric '{m_name}' does not exist in semantic catalog.",
                "Discover available metrics or escalate to Track-2 exploration.",
            )
        if not snapshot.is_object_valid(m_spec.fqn):
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "CIRCUIT_BREAKER_TRIPPED",
                f"Metric '{m_name}' is circuit-broken (sql_template_valid=false).",
                "Fix underlying YAML schema mismatch and re-sync.",
            )
        if m_spec.immutable and (dsl.filter_modifiers or dsl.quantile is not None):
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "IMMUTABLE_KPI_LOCKED",
                f"Core KPI '{m_name}' is immutable and rejects filter_modifiers or quantile overrides.",
                "Remove filter_modifiers/quantile or query a parameterized analysis template.",
            )
        resolved_metrics.append(m_spec)

    models = snapshot.resolve_models_for_metrics(dsl.metrics)
    filters, rls_badges = _inject_rls_filters(dsl, models, tenant)

    # Pre-flight contract validation: zero silent filter dropping
    for flt in filters:
        f_op = flt.op.lower()
        if f_op not in {"=", "in"}:
            raise SemanticLayerError(
                ErrorCategory.FALLBACK_TRACK2_ALLOWED,
                "UNSUPPORTED_FILTER_OPERATOR",
                f"Filter operator '{flt.op}' is not supported by Track-1 compiler (only '=' and 'in').",
                "Route complex pattern/range filters to Track-2 guarded SQL.",
            )
        for model in models:
            if _find_dim_spec(model, flt.dim) is None:
                raise SemanticLayerError(
                    ErrorCategory.ASK_USER_CLARIFY,
                    "UNSUPPORTED_FILTER_DIMENSION",
                    f"Model '{model.name}' does not support filter dimension '{flt.dim}'.",
                    "Ask user whether to drop filter or explore detail table via Track-2.",
                    allowed_whitelist=snapshot.common_dimensions(dsl.metrics),
                )

    for d_name in dsl.dimensions:
        for model in models:
            if _find_dim_spec(model, d_name) is None:
                raise SemanticLayerError(
                    ErrorCategory.ASK_USER_CLARIFY,
                    "UNSUPPORTED_GROUP_DIMENSION",
                    f"Model '{model.name}' does not support group-by dimension '{d_name}'.",
                    "Choose from common supported dimensions.",
                    allowed_whitelist=snapshot.common_dimensions(dsl.metrics),
                )

    # PoP single-model dispatch when dsl.pop is set
    if dsl.pop is not None and len(models) == 1 and len(resolved_metrics) == 1:
        model = models[0]
        metric = resolved_metrics[0]
        if metric.type == "simple" and metric.measure and len(dsl.dimensions) == 1:
            _, meas_name = _split_measure_ref(metric.measure)
            meas_spec = next(ms for ms in model.measures if ms.name == meas_name)
            dim_spec = _find_dim_spec(model, dsl.dimensions[0])
            assert dim_spec is not None
            sql = compile_period_over_period(
                table=model.table,
                part_col=model.physical_hints.partition_col,
                dim_col=dim_spec.expr.split(".")[-1],
                measure_sql=_measure_agg_sql(meas_spec),
                curr_start=tr.start,
                curr_end=tr.end,
                shift_mode=dsl.pop.shift_mode,
                shift_days=dsl.pop.shift_days,
                shift_months=dsl.pop.shift_months,
                dialect=dsl.engine,
            )
            return CompiledQueryResult(
                sql=sql,
                dialect=dsl.engine,
                semantic_version_id=snapshot.version_id,
                metrics_resolved=dsl.metrics,
                tables_used=[model.table],
                ui_filter_badges=rls_badges,
                resolved_time_range=tr,
                partition_watermark=partition_watermark,
            )

    # Semi-additive / Rolling single-model dispatch
    if dsl.semi_additive is not None and len(models) == 1:
        sa = dsl.semi_additive
        model = models[0]
        sql = compile_semi_additive_snapshot(
            table=model.table,
            entity_col=sa.entity_col,
            part_col=model.physical_hints.partition_col,
            group_dims=dsl.dimensions,
            measure_col=sa.measure_col,
            start_dt=tr.start,
            end_dt=tr.end,
            agg_op=sa.agg_op,
            alias=sa.alias,
            dialect=dsl.engine,
        )
        return CompiledQueryResult(
            sql=sql,
            dialect=dsl.engine,
            semantic_version_id=snapshot.version_id,
            metrics_resolved=dsl.metrics,
            tables_used=[model.table],
            ui_filter_badges=rls_badges,
            resolved_time_range=tr,
            partition_watermark=partition_watermark,
        )

    if dsl.rolling is not None and len(models) == 1:
        rw = dsl.rolling
        model = models[0]
        sql = compile_rolling_window(
            table=model.table,
            group_dims=dsl.dimensions,
            dt_col=model.physical_hints.partition_col,
            measure_col=rw.measure_col,
            start_dt=tr.start,
            end_dt=tr.end,
            window_days=rw.window_days,
            agg_op=rw.agg_op,
            missing_fill=rw.missing_fill,
            alias=rw.alias,
            dialect=dsl.engine,
        )
        return CompiledQueryResult(
            sql=sql,
            dialect=dsl.engine,
            semantic_version_id=snapshot.version_id,
            metrics_resolved=dsl.metrics,
            tables_used=[model.table],
            ui_filter_badges=rls_badges,
            resolved_time_range=tr,
            partition_watermark=partition_watermark,
        )

    # Collect required measures per model
    model_measures: dict[str, list[MeasureSpec]] = {m.name: [] for m in models}
    seen_meas: dict[str, set[str]] = {m.name: set() for m in models}
    for metric in resolved_metrics:
        refs = [metric.measure] if metric.type == "simple" else [metric.numerator, metric.denominator]
        for ref in refs:
            assert ref is not None
            m_name, meas_name = _split_measure_ref(ref)
            if meas_name not in seen_meas[m_name]:
                seen_meas[m_name].add(meas_name)
                m_obj = snapshot.models[m_name]
                ms_obj = next(ms for ms in m_obj.measures if ms.name == meas_name)
                model_measures[m_name].append(ms_obj)

    cte_names: list[str] = []
    cte_queries: dict[str, exp.Select] = {}
    any_zero_join = False
    any_bucket_push = False
    tables_used: list[str] = []

    for model in models:
        tables_used.append(model.table)
        cte_alias = f"cte_{model.name}"
        cte_names.append(cte_alias)
        m_end = tr.end
        # Cohort observation window adjustment if applicable
        for metric in resolved_metrics:
            if (
                metric.time_alignment.mode == "order_cohort"
                and metric.time_alignment.observation_window_days
                and model.name in (metric.numerator or "")
            ):
                m_end = (
                    date.fromisoformat(tr.end)
                    + timedelta(days=metric.time_alignment.observation_window_days)
                ).isoformat()

        sub_q, zj, bp = _build_model_cte(
            model=model,
            needed_measures=model_measures[model.name],
            group_dims=dsl.dimensions,
            filters=filters,
            start_date=tr.start,
            end_date=m_end,
            lookup_registry=lookup_registry,
        )
        cte_queries[cte_alias] = sub_q
        any_zero_join = any_zero_join or zj
        any_bucket_push = any_bucket_push or bp

    first_cte = cte_names[0]
    dims = dsl.dimensions
    is_multi_model = len(cte_names) > 1

    if len(cte_names) == 1:
        outer_q = sqlglot.select().from_(first_cte).with_(first_cte, as_=cte_queries[first_cte])
        for d in dims:
            outer_q = outer_q.select(f"{first_cte}.{d} AS {d}")
    elif dims:
        spine_q = sqlglot.select(*dims).from_(first_cte)
        for other_cte in cte_names[1:]:
            spine_q = spine_q.union(sqlglot.select(*dims).from_(other_cte), distinct=True)
        outer_q = sqlglot.select().from_("cte_dim_spine")
        for cte_alias, sub_q in cte_queries.items():
            outer_q = outer_q.with_(cte_alias, as_=sub_q)
        outer_q = outer_q.with_("cte_dim_spine", as_=spine_q)
        for cte_alias in cte_names:
            join_cond = " AND ".join(f"cte_dim_spine.{d} = {cte_alias}.{d}" for d in dims)
            outer_q = outer_q.join(cte_alias, on=join_cond, join_type="LEFT")
        for d in dims:
            outer_q = outer_q.select(f"cte_dim_spine.{d} AS {d}")
    else:
        outer_q = sqlglot.select().from_(first_cte)
        for cte_alias, sub_q in cte_queries.items():
            outer_q = outer_q.with_(cte_alias, as_=sub_q)
        for other_cte in cte_names[1:]:
            outer_q = outer_q.join(other_cte, join_type="CROSS")

    for metric in resolved_metrics:
        outer_q = outer_q.select(_metric_select_expr(metric, is_multi_model=is_multi_model))

    if dsl.order_by and dsl.query_mode is None:
        order_clauses = [f"{ob.field} {ob.dir.upper()}" for ob in dsl.order_by]
        outer_q = outer_q.order_by(*order_clauses)
    if dsl.limit is not None and dsl.query_mode is None:
        outer_q = outer_q.limit(dsl.limit)

    sql = outer_q.sql(dialect=sg_dialect, pretty=True)
    if dsl.query_mode is not None:
        target_metric = next(
            (m for m in resolved_metrics if m.name == dsl.query_mode.metric),
            resolved_metrics[0],
        )
        sql = apply_post_join_query_mode(
            base_sql=sql,
            query_mode=dsl.query_mode.model_dump(mode="json"),
            dialect=dsl.engine,
            metric_additivity=target_metric.additivity,
        )

    badges = [*rls_badges]
    for flt in filters:
        if f"RLS:{flt.dim}={flt.val}" not in badges:
            badges.append(f"{flt.dim}={flt.val}")

    return CompiledQueryResult(
        sql=sql,
        dialect=dsl.engine,
        semantic_version_id=snapshot.version_id,
        metrics_resolved=[m.name for m in resolved_metrics],
        tables_used=tables_used,
        zero_join_applied=any_zero_join,
        bucket_pushdown_applied=any_bucket_push,
        ui_filter_badges=badges,
        resolved_time_range=tr,
        partition_watermark=partition_watermark,
    )
