"""Strong-typed Pydantic v2 Domain Contracts for SemThread."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator


class SqlDialect(StrEnum):
    TRINO = "trino"
    DORIS = "doris"
    STARROCKS = "starrocks"
    SPARK = "spark"
    HIVE = "hive"
    DUCKDB = "duckdb"
    POSTGRES = "postgres"


class StorageFormat(StrEnum):
    NATIVE = "native"
    HIVE = "hive"
    ICEBERG = "iceberg"
    PAIMON = "paimon"


class ObjectStatus(StrEnum):
    DRAFT = "draft"
    CANDIDATE = "candidate"
    CERTIFIED = "certified"
    DEPRECATED = "deprecated"


class Additivity(StrEnum):
    ADDITIVE = "additive"
    SEMI_ADDITIVE = "semi_additive"
    NON_ADDITIVE = "non_additive"


class BucketColSpec(BaseModel):
    col: str
    type: str = "INT"


class PhysicalHints(BaseModel):
    storage_engine: StorageFormat = StorageFormat.NATIVE
    partition_col: str = "dt"
    bucket_cols: list[BucketColSpec] = Field(default_factory=list)
    sort_keys: list[str] = Field(default_factory=list)
    pii_columns: list[str] = Field(default_factory=list)


class JoinEdgeSpec(BaseModel):
    name: str
    target_table: str
    relationship: Literal["many_to_one", "one_to_one", "one_to_many"] = "many_to_one"
    sql_on: str


class LookupBindingSpec(BaseModel):
    dim_table: str
    key_col: str
    key_type: str = "INT"
    label_col: str
    alias_cols: list[str] = Field(default_factory=list)
    strip_suffixes: list[str] = Field(default_factory=lambda: ["市", "省"])
    fact_foreign_key: str


class DimensionSpec(BaseModel):
    name: str
    label: str = ""
    synonyms: list[str] = Field(default_factory=list)
    type: Literal["time", "categorical", "boolean"] = "categorical"
    expr: str
    grains: list[str] = Field(default_factory=list)
    lookup_binding: LookupBindingSpec | None = None
    value_mappings: dict[str, Any] = Field(default_factory=dict)
    value_type: str = "VARCHAR"
    bucket_col: str | None = None


class NonAdditiveDimSpec(BaseModel):
    name: str
    window_choice: Literal["last", "first", "max"] = "last"


class MeasureSpec(BaseModel):
    name: str
    label: str = ""
    agg: Literal["sum", "count", "count_distinct", "avg", "min", "max"] = "sum"
    expr: str
    additivity: Additivity = Additivity.ADDITIVE
    non_additive_dimension: NonAdditiveDimSpec | None = None


class SemanticModelSpec(BaseModel):
    name: str
    label: str = ""
    description: str = ""
    domain: str = "default"
    table: str
    primary_entity: str
    time_dimension: str = "order_date"
    grain_type: Literal["summary", "detail"] = "summary"
    physical_hints: PhysicalHints = Field(default_factory=PhysicalHints)
    joins: list[JoinEdgeSpec] = Field(default_factory=list)
    dimensions: list[DimensionSpec] = Field(default_factory=list)
    measures: list[MeasureSpec] = Field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.domain}.model.{self.name}"


class TimeAlignmentSpec(BaseModel):
    mode: str = "period_occurrence"
    complaint_time_col: str | None = None
    order_time_col: str | None = None
    cohort_anchor_col: str | None = None
    observation_window_days: int | None = None


class TimeRangeSpec(BaseModel):
    start: str
    end: str


class OrderBySpec(BaseModel):
    field: str
    dir: Literal["asc", "desc", "ASC", "DESC"] = "desc"


class FilterSpec(BaseModel):
    dim: str
    op: str = "="
    val: Any


class PeriodOverPeriodSpec(BaseModel):
    shift_mode: Literal["days", "calendar_month"] = "calendar_month"
    shift_days: int = 30
    shift_months: int = 1


class SemiAdditiveSpec(BaseModel):
    entity_col: str
    measure_col: str
    agg_op: Literal["SUM", "AVG", "MIN", "MAX"] = "SUM"
    alias: str = "period_end_val"


class RollingWindowSpec(BaseModel):
    measure_col: str
    window_days: int = 7
    agg_op: Literal["AVG", "SUM"] = "AVG"
    missing_fill: Literal["zero", "null"] = "zero"
    alias: str = "rolling_val"


class FunnelSpec(BaseModel):
    event_table: str
    entity_col: str
    ts_col: str
    ev_col: str
    part_col: str = "dt"
    steps: list[str]
    window_sec: int = 1800


class TierBucketSpec(BaseModel):
    label: str
    cond_sql: str


class TierBucketingSpec(BaseModel):
    table: str
    entity_col: str
    measure_expr: str
    part_col: str = "dt"
    tier_buckets: list[TierBucketSpec]
    default_tier: str = "5次+"
    tier_col: str = "metric_tier"


class PostJoinQueryModeSpec(BaseModel):
    mode: str
    metric: str
    partition_by: list[str] = Field(default_factory=list)
    top_k: int | None = None
    sub_mode: dict[str, Any] | None = None
    pipes: list[Any] | None = None


class SemanticDSL(BaseModel):
    workspace: str = "default"
    engine: SqlDialect = SqlDialect.DUCKDB
    metrics: list[str] = Field(default_factory=list)
    dimensions: list[str] = Field(default_factory=list)
    time_range: TimeRangeSpec | None = None
    relative_time: str | None = None
    filters: list[FilterSpec] = Field(default_factory=list)
    filter_modifiers: list[FilterSpec] = Field(default_factory=list)
    quantile: float | None = None
    order_by: list[OrderBySpec] = Field(default_factory=list)
    limit: int | None = None
    pop: PeriodOverPeriodSpec | None = None
    semi_additive: SemiAdditiveSpec | None = None
    rolling: RollingWindowSpec | None = None
    funnel: FunnelSpec | None = None
    tier_bucketing: TierBucketingSpec | None = None
    query_mode: PostJoinQueryModeSpec | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_external_dsl(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        norm = dict(data)
        if "group_by_dims" in norm and "dimensions" not in norm:
            norm["dimensions"] = norm.pop("group_by_dims")
        if "start_date" in norm and "end_date" in norm and "time_range" not in norm:
            norm["time_range"] = {"start": norm.pop("start_date"), "end": norm.pop("end_date")}
        if isinstance(norm.get("order_by"), str):
            parsed: list[dict[str, str]] = []
            for part in norm["order_by"].split(","):
                tokens = part.strip().split()
                if tokens:
                    parsed.append(
                        {"field": tokens[0], "dir": tokens[1].lower() if len(tokens) > 1 else "asc"}
                    )
            norm["order_by"] = parsed
        return norm


class VerifiedQuerySpec(BaseModel):
    question: str
    dsl: dict[str, Any]
    expected_result_hint: dict[str, Any] | None = None


class MetricSpec(BaseModel):
    name: str
    label: str
    synonyms: list[str] = Field(default_factory=list)
    description: str = ""
    domain: str = "default"
    type: Literal["simple", "ratio", "derived_ratio"] = "simple"
    additivity: Additivity = Additivity.ADDITIVE
    time_alignment: TimeAlignmentSpec = Field(default_factory=TimeAlignmentSpec)
    composable_entity: str | None = None
    immutable: bool = True
    measure: str | None = None
    numerator: str | None = None
    denominator: str | None = None
    scale_factor: float = 1.0
    status: ObjectStatus = ObjectStatus.CERTIFIED
    confidence: float = 1.0
    sql_template_valid: bool = True
    owner: str = "data_platform"
    verified_queries: list[VerifiedQuerySpec] = Field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.domain}.metric.{self.name}"


class ParameterizedMetricTemplateSpec(BaseModel):
    name: str
    label: str
    synonyms: list[str] = Field(default_factory=list)
    description: str = ""
    domain: str = "default"
    source_model: str
    grain_type: Literal["detail", "summary"] = "detail"
    additivity: Additivity = Additivity.NON_ADDITIVE
    raw_col: str
    agg: str = "sum"
    sketch_type: Literal["quantile_state"] | None = None
    is_parameterized_template: bool = True
    allowed_filter_dims: list[str] = Field(default_factory=list)
    allowed_quantiles: list[float] = Field(default_factory=list)
    status: ObjectStatus = ObjectStatus.CERTIFIED
    confidence: float = 0.99
    sql_template_valid: bool = True
    owner: str = "data_platform"
    verified_queries: list[VerifiedQuerySpec] = Field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.domain}.template.{self.name}"


class BusinessDocSpec(BaseModel):
    doc_id: str
    title: str
    domain: str = "default"
    effective_date: str = ""
    tags: list[str] = Field(default_factory=list)
    content: str


class SemanticCatalogBundle(BaseModel):
    version: int = 1
    domain: str = "default"
    semantic_models: list[SemanticModelSpec] = Field(default_factory=list)
    metrics: list[MetricSpec] = Field(default_factory=list)
    parameterized_metric_templates: list[ParameterizedMetricTemplateSpec] = Field(default_factory=list)
    business_docs: list[BusinessDocSpec] = Field(default_factory=list)
    source_files: list[str] = Field(default_factory=list)


class TenantContext(BaseModel):
    tenant_id: str = "default"
    user_id: str = "anonymous"
    roles: list[str] = Field(default_factory=lambda: ["analyst"])
    allowed_tables: list[str] | None = None
    row_filters: dict[str, str | list[str]] = Field(default_factory=dict)
    allow_pii: bool = False


class EnrichedCard(BaseModel):
    object_fqn: str
    kind: Literal["metric", "parameterized_template", "semantic_model", "business_doc"]
    name: str
    label: str
    domain: str
    synonyms: list[str] = Field(default_factory=list)
    description: str = ""
    formula_summary: str = ""
    allowed_dimensions: list[str] = Field(default_factory=list)
    verified_questions: list[str] = Field(default_factory=list)
    status: ObjectStatus = ObjectStatus.CERTIFIED
    confidence: float = 1.0
    sql_template_valid: bool = True
    composable_entity: str | None = None
    time_alignment_mode: str | None = None
    enriched_text: str = ""
    content_sha256: str = ""
    score: float = 0.0


class InspectedContract(BaseModel):
    object_fqn: str
    kind: Literal["metric", "parameterized_template", "semantic_model"]
    name: str
    label: str
    domain: str
    status: ObjectStatus
    immutable: bool
    additivity: Additivity
    formula_summary: str
    allowed_dimensions: list[str]
    allowed_filter_dims: list[str] = Field(default_factory=list)
    allowed_quantiles: list[float] = Field(default_factory=list)
    composable_entity: str | None = None
    time_alignment_mode: str | None = None
    dependent_tables: list[str] = Field(default_factory=list)
    join_edges: list[JoinEdgeSpec] = Field(default_factory=list)
    dictionary_samples: dict[str, list[str]] = Field(default_factory=dict)


class CompiledQueryResult(BaseModel):
    sql: str
    dialect: SqlDialect
    semantic_version_id: str
    metrics_resolved: list[str]
    tables_used: list[str]
    zero_join_applied: bool = False
    bucket_pushdown_applied: bool = False
    ui_filter_badges: list[str] = Field(default_factory=list)
    resolved_time_range: TimeRangeSpec | None = None
    partition_watermark: str | None = None


class PhysicalColumnInfo(BaseModel):
    name: str
    data_type: str
    comment: str = ""
    is_partition: bool = False
    is_bucket: bool = False
    is_pii: bool = False


class PhysicalTableSnapshot(BaseModel):
    table_name: str
    datasource: str = "default"
    storage_format: StorageFormat = StorageFormat.NATIVE
    columns: list[PhysicalColumnInfo] = Field(default_factory=list)
    partition_cols: list[str] = Field(default_factory=list)
    bucket_cols: list[str] = Field(default_factory=list)
    latest_partition: str | None = None
    health_score: float = 1.0
    schema_hash: str = ""


class QueryExecutionResult(BaseModel):
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated_to_artifact: bool = False
    artifact_id: str | None = None
    execution_ms: float = 0.0
    from_cache: bool = False


class ProposalRecord(BaseModel):
    proposal_id: str
    proposal_type: Literal["draft_model", "flywheel_metric", "synonym_patch", "ddl_fix"]
    domain: str
    target_file: str
    summary: str
    yaml_content: str
    created_at: str
    status: Literal["pending", "approved", "rejected"] = "pending"
    explain_valid: bool = False
