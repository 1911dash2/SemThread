"""Built-in Power-Swap DuckDB demo warehouse seeder."""

from __future__ import annotations

from datetime import datetime, timedelta

import duckdb


def seed_power_swap_warehouse(conn: duckdb.DuckDBPyConnection) -> None:
    """Create schemas and multi-table Power-Swap dataset in DuckDB for zero-dependency demos & testing."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS dim;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS dws;")
    conn.execute("CREATE SCHEMA IF NOT EXISTS dwd;")

    # 1. Dimension table: dim.dim_city_info (supports aliases 沪/京/苏/杭/宁/蓉 and regions)
    conn.execute("DROP TABLE IF EXISTS dim.dim_city_info;")
    conn.execute(
        """
        CREATE TABLE dim.dim_city_info (
            city_code INT PRIMARY KEY,
            city_std_name VARCHAR,
            city_short_name VARCHAR,
            region_name VARCHAR
        );
        INSERT INTO dim.dim_city_info VALUES
            (310000, '上海市', '沪', '华东'),
            (110000, '北京市', '京', '华北'),
            (320500, '苏州市', '苏', '华东'),
            (330100, '杭州市', '杭', '华东'),
            (320100, '南京市', '宁', '华东'),
            (510100, '成都市', '蓉', '西南');
        """
    )

    # 2. Fact table 1: dws.dws_power_swap_order_1d
    conn.execute("DROP TABLE IF EXISTS dws.dws_power_swap_order_1d;")
    conn.execute(
        """
        CREATE TABLE dws.dws_power_swap_order_1d (
            order_id VARCHAR,
            dt VARCHAR,
            city_code INT,
            brand_code VARCHAR,
            swap_order_cnt BIGINT,
            public_charge_cnt BIGINT
        );
        INSERT INTO dws.dws_power_swap_order_1d VALUES
            ('o_sh_1', '2026-11-05', 310000, 'nio', 180, 60),
            ('o_sh_2', '2026-11-12', 310000, 'alps', 120, 40),
            ('o_bj_1', '2026-11-08', 110000, 'nio', 200, 100),
            ('o_hz_1', '2026-11-10', 330100, 'nio', 800, 200),
            ('o_hz_2', '2026-11-18', 330100, 'alps', 200, 50),
            ('o_nj_1', '2026-11-11', 320100, 'nio', 50, 10),
            ('o_cd_1', '2026-11-20', 510100, 'nio', 100, 25),
            -- October out-of-range partition rows (to test partition pruning)
            ('o_sh_oct', '2026-10-15', 310000, 'nio', 500, 100),
            ('o_hz_oct', '2026-10-15', 330100, 'nio', 100, 20);
        """
    )

    # 3. Fact table 2: dwd.dwd_power_swap_complaint_di (1:N complaints with duplicates & invalid rows)
    conn.execute("DROP TABLE IF EXISTS dwd.dwd_power_swap_complaint_di;")
    conn.execute(
        """
        CREATE TABLE dwd.dwd_power_swap_complaint_di (
            complaint_id VARCHAR,
            order_id VARCHAR,
            create_dt VARCHAR,
            city_code INT,
            is_valid INT,
            remark VARCHAR
        );
        INSERT INTO dwd.dwd_power_swap_complaint_di VALUES
            -- Shanghai: 3 distinct valid complaints (+ duplicate & 1 invalid) -> 3 / 300 * 10000 = 100.0
            ('c_sh_1', 'o_sh_1', '2026-11-06', 310000, 1, '排队时间略长'),
            ('c_sh_1', 'o_sh_1', '2026-11-06', 310000, 1, '排队时间略长'),
            ('c_sh_2', 'o_sh_1', '2026-11-09', 310000, 1, '电池电量异常'),
            ('c_sh_3', 'o_sh_2', '2026-11-14', 310000, 1, '引导标识不清'),
            ('c_sh_bad', 'o_sh_2', '2026-11-15', 310000, 0, '误触工单'),
            -- Suzhou: 1 valid complaint, 0 orders -> NULL rate
            ('c_sz_1', 'o_sz_x', '2026-11-11', 320500, 1, '跨区测试单'),
            -- Hangzhou: 1 valid complaint / 1000 orders * 10000 = 10.0
            ('c_hz_1', 'o_hz_1', '2026-11-15', 330100, 1, '站内信号弱'),
            -- Nanjing: 1 valid complaint / 50 orders * 10000 = 200.0
            ('c_nj_1', 'o_nj_1', '2026-11-12', 320100, 1, '等待超时'),
            -- October out-of-range
            ('c_sh_oct', 'o_sh_oct', '2026-10-18', 310000, 1, '上月遗留');
        """
    )

    # 4. Fact table 3: dwd.dwd_power_swap_rating_di (for 3-fact-table spine testing)
    conn.execute("DROP TABLE IF EXISTS dwd.dwd_power_swap_rating_di;")
    conn.execute(
        """
        CREATE TABLE dwd.dwd_power_swap_rating_di (
            rating_id VARCHAR,
            dt VARCHAR,
            city_code INT,
            low_score_cnt BIGINT
        );
        INSERT INTO dwd.dwd_power_swap_rating_di VALUES
            ('r_sh_1', '2026-11-10', 310000, 2),
            ('r_hz_1', '2026-11-16', 330100, 3);
        """
    )

    # 5. Detail table for parameterized quantiles & >50 row artifact isolation
    conn.execute("DROP TABLE IF EXISTS dwd.dwd_swap_order_detail;")
    conn.execute(
        """
        CREATE TABLE dwd.dwd_swap_order_detail (
            order_id VARCHAR,
            dt VARCHAR,
            city_code INT,
            is_peak_hour INT,
            station_type VARCHAR,
            wait_seconds DOUBLE
        );
        """
    )
    detail_rows = [
        ("d_sh_1", "2026-11-10", 310000, 1, "gen3", 120.0),
        ("d_sh_2", "2026-11-11", 310000, 1, "gen3", 150.0),
        ("d_sh_3", "2026-11-12", 310000, 1, "gen2", 180.0),
        ("d_sh_4", "2026-11-13", 310000, 1, "gen3", 210.0),
        ("d_sh_5", "2026-11-14", 310000, 1, "gen2", 600.0),
        ("d_sh_6", "2026-11-15", 310000, 0, "gen3", 30.0),
        ("d_sh_7", "2026-11-16", 310000, 0, "gen3", 40.0),
        ("d_sh_8", "2026-11-17", 310000, 0, "gen2", 50.0),
    ]
    # Add 60 non-peak Beijing rows so SELECT * LIMIT 100 triggers >50 artifact isolation
    for idx in range(60):
        detail_rows.append((f"d_bj_{idx}", "2026-11-20", 110000, 0, "gen3", 45.0 + (idx % 10)))
    conn.executemany(
        "INSERT INTO dwd.dwd_swap_order_detail VALUES (?, ?, ?, ?, ?, ?);",
        detail_rows,
    )

    # 6. Semi-additive station battery snapshot table
    conn.execute("DROP TABLE IF EXISTS dws.dws_station_battery_snap;")
    conn.execute(
        """
        CREATE TABLE dws.dws_station_battery_snap (
            station_id VARCHAR,
            city_code INT,
            dt VARCHAR,
            battery_cnt BIGINT
        );
        INSERT INTO dws.dws_station_battery_snap VALUES
            ('st_01', 310000, '2026-11-28', 18),
            ('st_01', 310000, '2026-11-29', 16),
            ('st_01', 310000, '2026-11-30', 20),
            ('st_02', 310000, '2026-11-28', 10),
            ('st_02', 310000, '2026-11-29', 10),
            ('st_02', 310000, '2026-11-30', 15);
        """
    )

    # 7. Ordered funnel events table
    conn.execute("DROP TABLE IF EXISTS dwd.dwd_power_swap_events;")
    conn.execute(
        """
        CREATE TABLE dwd.dwd_power_swap_events (
            user_id VARCHAR,
            dt VARCHAR,
            event_ts TIMESTAMP,
            event_name VARCHAR
        );
        """
    )
    base_dt = datetime(2026, 11, 20, 9, 0, 0)
    ev_rows = [
        ("u1", "2026-11-20", base_dt, "view_station"),
        ("u1", "2026-11-20", base_dt + timedelta(minutes=10), "place_order"),
        ("u1", "2026-11-20", base_dt + timedelta(minutes=20), "complete_swap"),
        ("u2", "2026-11-20", base_dt, "view_station"),
        ("u2", "2026-11-20", base_dt + timedelta(minutes=45), "place_order"),
        ("u3", "2026-11-20", base_dt + timedelta(minutes=5), "place_order"),
        ("u3", "2026-11-20", base_dt + timedelta(minutes=10), "view_station"),
        # u4: failed morning attempt, succeeded afternoon attempt
        ("u4", "2026-11-20", base_dt, "view_station"),
        ("u4", "2026-11-20", datetime(2026, 11, 20, 14, 0, 0), "view_station"),
        ("u4", "2026-11-20", datetime(2026, 11, 20, 14, 6, 0), "place_order"),
        ("u4", "2026-11-20", datetime(2026, 11, 20, 14, 12, 0), "complete_swap"),
    ]
    conn.executemany("INSERT INTO dwd.dwd_power_swap_events VALUES (?, ?, ?, ?);", ev_rows)

    # 8. PII-bearing detail table for Track-2 taint testing
    conn.execute("DROP TABLE IF EXISTS dwd.dwd_user_contact_detail;")
    conn.execute(
        """
        CREATE TABLE dwd.dwd_user_contact_detail (
            user_id VARCHAR,
            dt VARCHAR,
            city_code INT,
            phone VARCHAR,
            one_id_raw VARCHAR
        );
        INSERT INTO dwd.dwd_user_contact_detail VALUES
            ('u1', '2026-11-20', 310000, '13800138000', 'OID_001'),
            ('u2', '2026-11-20', 110000, '13900139000', 'OID_002');
        """
    )
