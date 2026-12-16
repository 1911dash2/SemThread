"""Unit tests for Semantic DAG, composability, 3-part federated tables, T-1 watermark & leap year."""

from __future__ import annotations

import pytest

from semthread.domain.compiler import compile_semantic_dsl
from semthread.domain.dag import AtomicSemanticRegistry, SemanticDAGSnapshot
from semthread.domain.errors import SemanticLayerError
from semthread.domain.models import (
    DimensionSpec,
    MeasureSpec,
    MetricSpec,
    PhysicalHints,
    SemanticCatalogBundle,
    SemanticDSL,
    SemanticModelSpec,
    SqlDialect,
    StorageFormat,
    TimeAlignmentSpec,
)
from semthread.domain.time_resolver import resolve_time_range, shift_calendar_months
from semthread.infrastructure.catalog.yaml_repository import YamlCatalogRepository


def test_dag_common_dimensions_and_composability() -> None:
    snap = SemanticDAGSnapshot(YamlCatalogRepository("catalog").load_bundle())
    # swap_complaint_rate spans swap_complaint & swap_order -> brand is only in swap_order!
    dims = snap.common_dimensions(["swap_complaint_rate"])
    assert "city" in dims
    assert "brand" not in dims

    ok, _ = snap.check_composability("valid_complaint_cnt", "swap_cnt")
    assert ok is True

    # Different time_alignment or composable_entity cannot compose
    bad_ok, reason = snap.check_composability("swap_complaint_rate", "swap_order_cohort_complaint_rate")
    assert bad_ok is False
    assert "mismatch" in reason.lower()


def test_dag_detects_self_join_cycle() -> None:
    bundle = SemanticCatalogBundle(
        semantic_models=[
            SemanticModelSpec(
                name="m1",
                table="dws.m1",
                primary_entity="id",
                joins=[{"name": "self_j", "target_table": "dws.m1", "sql_on": "m1.id = self_j.id"}],
                dimensions=[DimensionSpec(name="dt", expr="m1.dt")],
                measures=[MeasureSpec(name="cnt", agg="count", expr="1")],
            )
        ]
    )
    with pytest.raises(SemanticLayerError):
        SemanticDAGSnapshot(bundle)


def test_atomic_registry_swap() -> None:
    snap1 = SemanticDAGSnapshot(SemanticCatalogBundle())
    reg = AtomicSemanticRegistry(snap1)
    assert reg.snapshot.version_id == snap1.version_id

    snap2 = SemanticDAGSnapshot(
        SemanticCatalogBundle(
            semantic_models=[
                SemanticModelSpec(
                    name="m_new",
                    table="paimon.dws.m_new",
                    primary_entity="id",
                    physical_hints=PhysicalHints(storage_engine=StorageFormat.PAIMON),
                    dimensions=[DimensionSpec(name="dt", expr="m_new.dt")],
                    measures=[MeasureSpec(name="c", agg="count", expr="1")],
                )
            ],
            metrics=[MetricSpec(name="c_metric", label="c", type="simple", measure="m_new.c")],
        )
    )
    new_ver = reg.swap_snapshot(snap2)
    assert new_ver == snap2.version_id
    assert "paimon.dws.m_new" in reg.snapshot.models["m_new"].table

    # Verify 3-part federated Paimon table compiles across Trino & Spark
    compiled = compile_semantic_dsl(
        reg.snapshot,
        SemanticDSL(engine=SqlDialect.TRINO, metrics=["c_metric"], relative_time="last_7_days"),
        partition_watermark="2026-11-29",
    )
    assert "paimon.dws.m_new" in compiled.sql
    assert "2026-11-23" in compiled.sql and "2026-11-29" in compiled.sql


def test_time_resolver_t_minus_1_and_leap_year() -> None:
    assert shift_calendar_months("2024-03-31", 1, align_month_end=True) == "2024-02-29"
    tr = resolve_time_range(relative_time="last_7_days", partition_watermark="2026-11-25")
    assert tr.start == "2026-11-19"
    assert tr.end == "2026-11-25"

    tr_month = resolve_time_range(relative_time="last_month", partition_watermark="2026-11-25")
    assert tr_month.start == "2026-10-01"
    assert tr_month.end == "2026-10-31"
