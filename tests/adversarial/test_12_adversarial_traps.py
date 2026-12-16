"""All 12 Chapter 5.4 Adversarial Trap Scenarios (L1 7-dialect AST + L2 DuckDB execution)."""

from __future__ import annotations

import duckdb
import pytest
import sqlglot

from semthread.domain.compiler import (
    apply_post_join_query_mode,
    compile_funnel,
    compile_period_over_period,
    compile_rolling_window,
    compile_semantic_dsl,
    compile_semi_additive_snapshot,
    compile_two_stage_tier,
    to_sqlglot_dialect,
)
from semthread.domain.dag import SemanticDAGSnapshot
from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.guardrail import validate_track2_sql
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import SemanticDSL, SqlDialect
from semthread.infrastructure.catalog.yaml_repository import YamlCatalogRepository
from semthread.infrastructure.demo_seed import seed_power_swap_warehouse

ALL_SEVEN_DIALECTS = [
    SqlDialect.TRINO,
    SqlDialect.DORIS,
    SqlDialect.STARROCKS,
    SqlDialect.SPARK,
    SqlDialect.HIVE,
    SqlDialect.DUCKDB,
    SqlDialect.POSTGRES,
]


@pytest.fixture
def env():
    conn = duckdb.connect(":memory:")
    seed_power_swap_warehouse(conn)
    repo = YamlCatalogRepository("catalog")
    snap = SemanticDAGSnapshot(repo.load_bundle())
    lookup = DimensionLookupRegistry()
    rows = conn.execute("SELECT city_code, city_std_name, city_short_name FROM dim.dim_city_info").fetchall()
    lookup.load_from_rows("city", rows, key_type="INT", strip_suffixes=("市", "省"))
    return conn, snap, lookup


def _assert_parses_7_dialects(sql_builder) -> None:
    for d in ALL_SEVEN_DIALECTS:
        sql = sql_builder(d)
        parsed = sqlglot.parse(sql, read=to_sqlglot_dialect(d))
        assert len(parsed) == 1 and parsed[0] is not None


def test_exp1_chasm_trap_fanout_and_dim_pruning(env) -> None:
    conn, snap, lookup = env
    dsl = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate", "swap_habit_ratio"],
        dimensions=["city"],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    compiled = compile_semantic_dsl(snap, dsl, lookup_registry=lookup)
    rows = conn.execute(compiled.sql).fetchall()
    by_city = {r[0]: (r[1], r[2]) for r in rows}

    assert pytest.approx(by_city["上海市"][0], rel=1e-4) == 100.0
    assert pytest.approx(by_city["上海市"][1], rel=1e-4) == 0.75
    assert pytest.approx(by_city["北京市"][0], rel=1e-4) == 0.0
    assert by_city["苏州市"][0] is None  # 0 orders -> NULLIF protects division by zero
    assert "dim_station_info" not in compiled.sql


def test_exp2_dynamic_lookup_and_bare_int_bucket_pushdown(env) -> None:
    conn, snap, lookup = env
    # Single alias '沪' -> city_code = 310000
    dsl1 = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate"],
        dimensions=[],
        filters=[{"dim": "city", "op": "=", "val": "沪"}],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    c1 = compile_semantic_dsl(snap, dsl1, lookup_registry=lookup)
    assert "city_code = 310000" in c1.sql
    assert "CAST(swap_order.city_code" not in c1.sql
    assert conn.execute(c1.sql).fetchone()[0] == pytest.approx(100.0)

    # IN list ['沪', '北京市'] -> IN (310000, 110000)
    dsl2 = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_cnt"],
        dimensions=[],
        filters=[{"dim": "city", "op": "in", "val": ["沪", "北京市"]}],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    c2 = compile_semantic_dsl(snap, dsl2, lookup_registry=lookup)
    assert "city_code IN (310000, 110000)" in c2.sql
    assert conn.execute(c2.sql).fetchone()[0] == 500


def test_exp3_non_additive_ratio_cross_day(env) -> None:
    conn, snap, lookup = env
    conn.execute("DELETE FROM dws.dws_power_swap_order_1d")
    conn.execute("DELETE FROM dwd.dwd_power_swap_complaint_di")
    conn.execute("INSERT INTO dws.dws_power_swap_order_1d VALUES ('d1','2026-11-01',310000,'nio',10,0),('d2','2026-11-02',310000,'nio',990,0)")
    for i in range(5):
        conn.execute(f"INSERT INTO dwd.dwd_power_swap_complaint_di VALUES ('c1_{i}','d1','2026-11-01',310000,1,'x')")
    for i in range(95):
        conn.execute(f"INSERT INTO dwd.dwd_power_swap_complaint_di VALUES ('c2_{i}','d2','2026-11-02',310000,1,'x')")

    dsl = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate"],
        dimensions=[],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    c = compile_semantic_dsl(snap, dsl, lookup_registry=lookup)
    val = conn.execute(c.sql).fetchone()[0]
    # (5 + 95) / (10 + 990) * 10000 = 1000.0 (i.e. 10.0%, NOT AVG(50%, 9.6%) = 29.8%)
    assert val == pytest.approx(1000.0)


def test_exp4_period_over_period_zero_drop_and_new_city(env) -> None:
    conn, _, _ = env
    conn.execute("CREATE TEMP TABLE pop_orders (dt VARCHAR, city VARCHAR, cnt BIGINT)")
    conn.execute("INSERT INTO pop_orders VALUES ('2026-10-15','上海',200),('2026-11-15','上海',250),('2026-10-15','杭州',100),('2026-11-15','成都',80)")

    sql = compile_period_over_period(
        table="pop_orders",
        part_col="dt",
        dim_col="city",
        measure_sql="SUM(cnt)",
        curr_start="2026-11-01",
        curr_end="2026-11-30",
        shift_mode="calendar_month",
        shift_months=1,
        dialect=SqlDialect.DUCKDB,
    )
    res = {r[0]: r[3] for r in conn.execute(sql).fetchall()}
    assert res["上海"] == pytest.approx(0.25)
    assert res["杭州"] == pytest.approx(-1.0)  # zero-drop protected via COALESCE(curr, 0)
    assert res["成都"] is None  # new city has NULL prev_val

    _assert_parses_7_dialects(
        lambda d: compile_period_over_period(
            "pop_orders", "dt", "city", "SUM(cnt)", "2026-11-01", "2026-11-30", shift_mode="calendar_month", dialect=d
        )
    )


def test_exp5_semi_additive_snapshot_and_rolling_window(env) -> None:
    conn, _, _ = env
    snap_sql = compile_semi_additive_snapshot(
        table="dws.dws_station_battery_snap",
        entity_col="station_id",
        part_col="dt",
        group_dims=[],
        measure_col="battery_cnt",
        start_dt="2026-11-28",
        end_dt="2026-11-30",
        dialect=SqlDialect.DUCKDB,
    )
    assert conn.execute(snap_sql).fetchone()[0] == 35  # 20 + 15, NOT 89

    conn.execute("CREATE TEMP TABLE daily_sparse (dt VARCHAR, cnt BIGINT)")
    conn.execute("INSERT INTO daily_sparse VALUES ('2026-11-01', 7), ('2026-11-07', 7)")
    roll_sql = compile_rolling_window(
        table="daily_sparse",
        group_dims=[],
        dt_col="dt",
        measure_col="cnt",
        start_dt="2026-11-01",
        end_dt="2026-11-07",
        window_days=7,
        agg_op="AVG",
        missing_fill="zero",
        dialect=SqlDialect.DUCKDB,
    )
    rows = conn.execute(roll_sql).fetchall()
    assert len(rows) == 7
    assert rows[-1][2] == pytest.approx(2.0)  # (7 + 0*5 + 7)/7 = 2.0


def test_exp6_ordered_funnel_multi_attempt_and_dialects(env) -> None:
    conn, _, _ = env
    duck_sql = compile_funnel(
        event_table="dwd.dwd_power_swap_events",
        entity_col="user_id",
        ts_col="event_ts",
        ev_col="event_name",
        part_col="dt",
        steps=["view_station", "place_order", "complete_swap"],
        window_sec=1800,
        start_dt="2026-11-20",
        end_dt="2026-11-20",
        dialect=SqlDialect.DUCKDB,
    )
    assert conn.execute(duck_sql).fetchone() == (4, 2, 2)

    doris_sql = compile_funnel(
        "dwd.dwd_power_swap_events", "user_id", "event_ts", "event_name", "dt",
        ["view_station", "place_order", "complete_swap"], 1800, "2026-11-20", "2026-11-20",
        dialect=SqlDialect.DORIS,
    )
    assert "window_funnel( 1800, 'default'" in " ".join(doris_sql.split()).lower().replace("( ", "( ") or "window_funnel(1800, 'default'" in " ".join(doris_sql.replace("\n", " ").split()).replace("( ", "(").lower()

    sr_sql = compile_funnel(
        "dwd.dwd_power_swap_events", "user_id", "event_ts", "event_name", "dt",
        ["view_station", "place_order", "complete_swap"], 1800, "2026-11-20", "2026-11-20",
        dialect=SqlDialect.STARROCKS,
    )
    assert "window_funnel(1800, event_ts, 0, [" in " ".join(sr_sql.replace("\n", " ").split()).replace("( ", "(").lower()


def test_exp7_two_stage_cohort_tier_bucketing(env) -> None:
    conn, _, _ = env
    conn.execute("CREATE TEMP TABLE user_swaps (user_id VARCHAR, dt VARCHAR, cnt BIGINT)")
    conn.execute("INSERT INTO user_swaps VALUES ('u1','2026-11-01',1),('u2','2026-11-01',1),('u3','2026-11-01',2),('u3','2026-11-02',2),('u4','2026-11-01',6)")
    sql = compile_two_stage_tier(
        table="user_swaps",
        entity_col="user_id",
        group_dims=[],
        measure_expr="SUM(cnt)",
        part_col="dt",
        start_dt="2026-11-01",
        end_dt="2026-11-30",
        tier_buckets=[("1次", "= 1"), ("2-5次", "BETWEEN 2 AND 5")],
        default_tier="5次+",
        dialect=SqlDialect.DUCKDB,
    )
    res = {r[0]: (r[1], r[2]) for r in conn.execute(sql).fetchall()}
    assert res["1次"][1] == pytest.approx(0.5)
    assert res["2-5次"][1] == pytest.approx(0.25)
    assert res["5次+"][1] == pytest.approx(0.25)


def test_exp8_track2_ast_guardrail_and_pii_taint() -> None:
    part_map = {"dws.dws_power_swap_order_1d": "dt", "dwd.dwd_power_swap_complaint_di": "create_dt", "dwd.dwd_user_contact_detail": "dt"}
    bucket_cols = {"city_code"}

    # Safe pre-aggregated CTE join passes
    safe_sql = """
    WITH a AS (SELECT city_code, SUM(swap_order_cnt) s FROM dws.dws_power_swap_order_1d WHERE dt >= '2026-11-01' GROUP BY city_code),
         b AS (SELECT city_code, COUNT(1) c FROM dwd.dwd_power_swap_complaint_di WHERE create_dt >= '2026-11-01' GROUP BY city_code)
    SELECT a.city_code, a.s, b.c FROM a LEFT JOIN b ON a.city_code = b.city_code LIMIT 10
    """
    validate_track2_sql(safe_sql, part_map, bucket_cols, dialect=SqlDialect.DUCKDB)

    bad_queries = [
        "DROP TABLE dws.dws_power_swap_order_1d",
        "SELECT * FROM dws.dws_power_swap_order_1d WHERE dt >= '2026-11-01'",  # missing LIMIT
        "SELECT * FROM dws.dws_power_swap_order_1d LIMIT 10",  # missing partition filter
        "SELECT * FROM dws.dws_power_swap_order_1d WHERE dt >= '2026-11-01' AND CAST(city_code AS VARCHAR) = '310000' LIMIT 10",  # wrapped bucket
        "SELECT * FROM dws.dws_power_swap_order_1d a JOIN dwd.dwd_power_swap_complaint_di b ON a.city_code = b.city_code WHERE a.dt >= '2026-11-01' AND b.create_dt >= '2026-11-01' LIMIT 10",  # raw multi-fact join
        "SELECT * FROM dws.dws_power_swap_order_1d a CROSS JOIN dim.dim_city_info b WHERE a.dt >= '2026-11-01' LIMIT 10",  # CROSS JOIN
        "SELECT * FROM dws.dws_power_swap_order_1d a JOIN dim.dim_city_info b ON 1=1 WHERE a.dt >= '2026-11-01' LIMIT 10",  # ON 1=1
        "WITH t AS (SELECT user_id, SUBSTR(phone, 1, 3) AS masked_p FROM dwd.dwd_user_contact_detail WHERE dt = '2026-11-20') SELECT user_id, masked_p FROM t LIMIT 10",  # cross-CTE PII taint
    ]
    for bad in bad_queries:
        with pytest.raises(SemanticLayerError):
            validate_track2_sql(bad, part_map, bucket_cols, dialect=SqlDialect.DUCKDB)


def test_exp9_zero_join_elimination_and_unknown_alias_fallback(env) -> None:
    conn, snap, lookup = env
    dsl_hit = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate", "swap_habit_ratio"],
        dimensions=[],
        filters=[{"dim": "city", "op": "=", "val": "沪"}],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    compiled_hit = compile_semantic_dsl(snap, dsl_hit, lookup_registry=lookup)
    assert compiled_hit.zero_join_applied is True
    assert "dim_city_info" not in compiled_hit.sql
    assert "CROSS JOIN" in compiled_hit.sql.upper()
    row = conn.execute(compiled_hit.sql).fetchone()
    assert row[0] == pytest.approx(100.0)
    assert row[1] == pytest.approx(0.75)

    # Unknown alias '申城' safely falls back to LEFT JOIN dim.dim_city_info
    dsl_miss = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate"],
        dimensions=[],
        filters=[{"dim": "city", "op": "=", "val": "申城"}],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    compiled_miss = compile_semantic_dsl(snap, dsl_miss, lookup_registry=lookup)
    assert compiled_miss.zero_join_applied is False
    assert "dim_city_info" in compiled_miss.sql

    _assert_parses_7_dialects(
        lambda d: compile_semantic_dsl(snap, dsl_hit.model_copy(update={"engine": d}), lookup_registry=lookup).sql
    )


def test_exp10_immutable_kpi_lock_and_whitelisted_quantile(env) -> None:
    conn, snap, lookup = env
    dsl_ok = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_wait_duration_quantile"],
        dimensions=[],
        quantile=0.5,
        filter_modifiers=[
            {"dim": "city", "op": "=", "val": "上海"},
            {"dim": "is_peak_hour", "op": "=", "val": 1},
        ],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    comp = compile_semantic_dsl(snap, dsl_ok, lookup_registry=lookup)
    assert conn.execute(comp.sql).fetchone()[0] == pytest.approx(180.0)
    assert "分位: P50" in comp.ui_filter_badges

    # Trino & Doris dialect outputs
    trino_sql = compile_semantic_dsl(snap, dsl_ok.model_copy(update={"engine": SqlDialect.TRINO}), lookup_registry=lookup).sql
    doris_sql = compile_semantic_dsl(snap, dsl_ok.model_copy(update={"engine": SqlDialect.DORIS}), lookup_registry=lookup).sql
    assert "APPROX_PERCENTILE" in trino_sql.upper()
    assert "PERCENTILE_APPROX" in doris_sql.upper()

    # Forbidden: immutable KPI with filter_modifiers
    with pytest.raises(SemanticLayerError) as e_kpi:
        compile_semantic_dsl(
            snap,
            SemanticDSL(
                metrics=["swap_complaint_rate"],
                filter_modifiers=[{"dim": "city", "op": "=", "val": "上海"}],
                time_range={"start": "2026-11-01", "end": "2026-11-30"},
            ),
            lookup_registry=lookup,
        )
    assert e_kpi.value.error_category == ErrorCategory.ESCALATE_HUMAN_APPROVAL

    # Forbidden: unwhitelisted filter_modifier 'station_type' & unwhitelisted quantile 0.75
    with pytest.raises(SemanticLayerError):
        compile_semantic_dsl(
            snap,
            dsl_ok.model_copy(update={"filter_modifiers": [{"dim": "station_type", "op": "=", "val": "gen3"}]}),
            lookup_registry=lookup,
        )
    with pytest.raises(SemanticLayerError):
        compile_semantic_dsl(snap, dsl_ok.model_copy(update={"quantile": 0.75}), lookup_registry=lookup)


def test_exp11_flat_cte_post_join_query_mode(env) -> None:
    conn, snap, lookup = env
    dsl = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_complaint_rate"],
        dimensions=["region", "city"],
        filters=[{"dim": "region", "op": "=", "val": "华东"}],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
        query_mode={
            "mode": "top_n_per_group",
            "metric": "swap_complaint_rate",
            "partition_by": ["region"],
            "top_k": 2,
        },
    )
    comp = compile_semantic_dsl(snap, dsl, lookup_registry=lookup)
    rows = conn.execute(comp.sql).fetchall()
    # Small-order Nanjing (200.0) and Shanghai (100.0) beat Hangzhou (10.0)
    assert [(r[1], pytest.approx(r[2])) for r in rows] == [("南京市", 200.0), ("上海市", 100.0)]

    # Pareto on additive swap_cnt ends at 1.0
    pareto_dsl = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_cnt"],
        dimensions=["city"],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
        query_mode={"mode": "cumulative_pareto", "metric": "swap_cnt"},
    )
    p_comp = compile_semantic_dsl(snap, pareto_dsl, lookup_registry=lookup)
    p_rows = conn.execute(p_comp.sql).fetchall()
    assert p_rows[-1][-1] == pytest.approx(1.0)

    # Nested sub_mode rejected
    with pytest.raises(SemanticLayerError):
        apply_post_join_query_mode(
            comp.sql,
            {"mode": "rank", "metric": "swap_cnt", "sub_mode": {"mode": "rank"}},
            dialect=SqlDialect.DUCKDB,
        )


def test_exp12_three_fact_spine_no_split_and_guard_checks(env) -> None:
    conn, snap, lookup = env
    dsl = SemanticDSL(
        engine=SqlDialect.DUCKDB,
        metrics=["swap_cnt", "valid_complaint_cnt", "low_score_cnt"],
        dimensions=["city"],
        time_range={"start": "2026-11-01", "end": "2026-11-30"},
    )
    comp = compile_semantic_dsl(snap, dsl, lookup_registry=lookup)
    rows = {r[0]: (r[1], r[2], r[3]) for r in conn.execute(comp.sql).fetchall()}
    # Suzhou only has complaint=1; Hangzhou has orders=1000, complaint=1, low_score=3 merged in 1 row!
    assert rows["杭州市"] == (1000, 1, 3)
    assert rows["苏州市"] == (None, 1, None)

    # Unsupported operator 'LIKE' rejected (no silent skip)
    with pytest.raises(SemanticLayerError):
        compile_semantic_dsl(
            snap,
            dsl.model_copy(update={"filters": [{"dim": "city", "op": "like", "val": "%海%"}]}),
            lookup_registry=lookup,
        )

    # Unsupported filter dim 'station_type' rejected across all tables
    with pytest.raises(SemanticLayerError):
        compile_semantic_dsl(
            snap,
            dsl.model_copy(update={"filters": [{"dim": "station_type", "op": "=", "val": "gen3"}]}),
            lookup_registry=lookup,
        )

    # Non-additive ratio blocked from share_of_total
    with pytest.raises(SemanticLayerError):
        compile_semantic_dsl(
            snap,
            SemanticDSL(
                engine=SqlDialect.DUCKDB,
                metrics=["swap_complaint_rate"],
                dimensions=["city"],
                time_range={"start": "2026-11-01", "end": "2026-11-30"},
                query_mode={"mode": "share_of_total", "metric": "swap_complaint_rate"},
            ),
            lookup_registry=lookup,
        )
