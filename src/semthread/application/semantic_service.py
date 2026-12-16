"""Zero-LLM deterministic Semantic Layer application service."""

from __future__ import annotations

import hashlib
import json
from typing import Any

import sqlglot
from sqlglot import exp

from semthread.domain.compiler import compile_semantic_dsl, to_sqlglot_dialect
from semthread.domain.dag import AtomicSemanticRegistry
from semthread.domain.errors import ErrorCategory, SemanticLayerError
from semthread.domain.guardrail import validate_track2_sql
from semthread.domain.lookup import DimensionLookupRegistry
from semthread.domain.models import (
    BusinessDocSpec,
    CompiledQueryResult,
    EnrichedCard,
    InspectedContract,
    MetricSpec,
    ParameterizedMetricTemplateSpec,
    QueryExecutionResult,
    SemanticDSL,
    SqlDialect,
    TenantContext,
)
from semthread.domain.ports import (
    ArtifactStorePort,
    AuthPort,
    CachePort,
    EmbeddingPort,
    MetadataPort,
    QueryEnginePort,
    SearchIndexPort,
)


class SemanticLayerService:
    """Deterministic Stage 1/2/3 primitives: Discover, Inspect, Compile, DryRun, Execute, Track-2 Guard."""

    def __init__(
        self,
        registry: AtomicSemanticRegistry,
        lookup_registry: DimensionLookupRegistry,
        search: SearchIndexPort,
        embeddings: EmbeddingPort,
        engine: QueryEnginePort,
        metadata: MetadataPort,
        auth: AuthPort,
        cache: CachePort | None = None,
        artifacts: ArtifactStorePort | None = None,
        artifact_row_threshold: int = 50,
    ) -> None:
        self.registry = registry
        self.lookup_registry = lookup_registry
        self.search = search
        self.embeddings = embeddings
        self.engine = engine
        self.metadata = metadata
        self.auth = auth
        self.cache = cache
        self.artifacts = artifacts
        self.artifact_row_threshold = artifact_row_threshold

    async def discover(
        self,
        query: str,
        top_k: int = 8,
        domain: str | None = None,
        only_valid: bool = True,
    ) -> list[EnrichedCard]:
        vecs = await self.embeddings.embed_texts([query])
        return await self.search.search_semantic_cards(
            query=query,
            query_vector=vecs[0],
            top_k=top_k,
            domain=domain,
            only_valid=only_valid,
        )

    async def discover_business_docs(
        self,
        query: str,
        top_k: int = 3,
        domain: str | None = None,
    ) -> list[BusinessDocSpec]:
        vecs = await self.embeddings.embed_texts([query])
        return await self.search.search_business_docs(
            query=query,
            query_vector=vecs[0],
            top_k=top_k,
            domain=domain,
        )

    async def inspect(self, object_fqn_or_name: str) -> InspectedContract:
        snap = self.registry.snapshot
        obj = snap.fqn_to_object.get(object_fqn_or_name)
        if obj is None:
            if object_fqn_or_name in snap.metrics:
                obj = snap.metrics[object_fqn_or_name]
            elif object_fqn_or_name in snap.templates:
                obj = snap.templates[object_fqn_or_name]
            elif object_fqn_or_name in snap.models:
                obj = snap.models[object_fqn_or_name]
        if obj is None:
            raise SemanticLayerError(
                ErrorCategory.ASK_USER_CLARIFY,
                "SEMANTIC_OBJECT_NOT_FOUND",
                f"Semantic object '{object_fqn_or_name}' not found.",
                "Run discover first to pick a valid semantic object FQN or name.",
            )

        if isinstance(obj, MetricSpec):
            models = snap.resolve_models_for_metrics([obj.name])
            allowed_dims = snap.common_dimensions([obj.name])
            samples: dict[str, list[str]] = {}
            for m in models:
                for d in m.dimensions:
                    if d.name in allowed_dims:
                        s = self.lookup_registry.get_samples(f"{m.name}.{d.name}") or list(d.value_mappings.keys())
                        if s:
                            samples[d.name] = s[:8]
            formula = obj.measure or f"{obj.numerator} / {obj.denominator} (* {obj.scale_factor})"
            return InspectedContract(
                object_fqn=obj.fqn,
                kind="metric",
                name=obj.name,
                label=obj.label,
                domain=obj.domain,
                status=obj.status,
                immutable=obj.immutable,
                additivity=obj.additivity,
                formula_summary=formula,
                allowed_dimensions=allowed_dims,
                composable_entity=obj.composable_entity,
                time_alignment_mode=obj.time_alignment.mode,
                dependent_tables=[m.table for m in models],
                join_edges=snap.join_edges_for_metric(obj.name),
                dictionary_samples=samples,
            )

        if isinstance(obj, ParameterizedMetricTemplateSpec):
            model = snap.models[obj.source_model]
            samples = {}
            for d in model.dimensions:
                s = self.lookup_registry.get_samples(f"{model.name}.{d.name}") or list(d.value_mappings.keys())
                if s:
                    samples[d.name] = s[:8]
            return InspectedContract(
                object_fqn=obj.fqn,
                kind="parameterized_template",
                name=obj.name,
                label=obj.label,
                domain=obj.domain,
                status=obj.status,
                immutable=not obj.is_parameterized_template,
                additivity=obj.additivity,
                formula_summary=f"{obj.agg}({model.table}.{obj.raw_col})",
                allowed_dimensions=[d.name for d in model.dimensions],
                allowed_filter_dims=list(obj.allowed_filter_dims),
                allowed_quantiles=list(obj.allowed_quantiles),
                dependent_tables=[model.table],
                join_edges=list(model.joins),
                dictionary_samples=samples,
            )

        # SemanticModelSpec
        return InspectedContract(
            object_fqn=obj.fqn,
            kind="semantic_model",
            name=obj.name,
            label=obj.label or obj.name,
            domain=obj.domain,
            status="certified",
            immutable=False,
            additivity="additive",
            formula_summary=f"Model bound to {obj.table} (entity={obj.primary_entity})",
            allowed_dimensions=[d.name for d in obj.dimensions],
            dependent_tables=[obj.table],
            join_edges=list(obj.joins),
        )

    def check_composability(self, metric_a: str, metric_b: str) -> tuple[bool, str]:
        return self.registry.snapshot.check_composability(metric_a, metric_b)

    async def refresh_lookups(self) -> int:
        snap = self.registry.snapshot
        total = 0
        for model in snap.models.values():
            for dim in model.dimensions:
                if dim.lookup_binding is None:
                    continue
                lb = dim.lookup_binding
                cols = [lb.key_col, lb.label_col, *lb.alias_cols]
                try:
                    rows = await self.engine.fetch_lookup_rows(lb.dim_table, cols)
                except Exception:
                    continue
                if rows:
                    cnt = self.lookup_registry.load_from_rows(
                        dim_key=f"{model.name}.{dim.name}",
                        rows=rows,
                        key_type=lb.key_type,
                        strip_suffixes=tuple(lb.strip_suffixes),
                    )
                    self.lookup_registry.load_from_rows(
                        dim_key=dim.name,
                        rows=rows,
                        key_type=lb.key_type,
                        strip_suffixes=tuple(lb.strip_suffixes),
                    )
                    total += cnt
        return total

    async def _resolve_watermark(self, dsl: SemanticDSL) -> str | None:
        snap = self.registry.snapshot
        if not dsl.metrics:
            return None
        models = snap.resolve_models_for_metrics(dsl.metrics)
        if not models:
            return None
        watermarks: list[str] = []
        for m in models:
            try:
                wm = await self.metadata.get_latest_partition(
                    m.table,
                    m.physical_hints.partition_col,
                    m.physical_hints.storage_engine,
                )
            except Exception:
                wm = None
            if wm:
                watermarks.append(wm)
        return min(watermarks) if watermarks else None

    async def compile_dsl(
        self,
        dsl: SemanticDSL,
        tenant: TenantContext | None = None,
    ) -> CompiledQueryResult:
        snap = self.registry.snapshot
        effective_tenant = tenant or TenantContext()
        rls_filters = await self.auth.resolve_row_filters(effective_tenant)
        merged_rls = {**rls_filters, **effective_tenant.row_filters}
        effective_tenant = effective_tenant.model_copy(update={"row_filters": merged_rls})

        watermark = await self._resolve_watermark(dsl)
        compiled = compile_semantic_dsl(
            snapshot=snap,
            dsl=dsl,
            lookup_registry=self.lookup_registry,
            tenant=effective_tenant,
            partition_watermark=watermark,
        )

        # RBAC check over physical tables + joined dim tables referenced in compiled SQL
        tables_to_check = self._extract_tables_from_sql(compiled.sql, dsl.engine)
        allowed, denied = await self.auth.check_table_access(effective_tenant, tables_to_check)
        if not allowed:
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "RBAC_ACCESS_DENIED",
                f"User '{effective_tenant.user_id}' lacks read permission for table(s): {denied}",
                "Request table read permission or switch to an authorized workspace.",
            )
        return compiled

    async def execute_dsl(
        self,
        dsl: SemanticDSL,
        tenant: TenantContext | None = None,
        dry_run: bool = False,
        explain_precheck: bool = False,
        timeout_seconds: float = 30.0,
        isolate_large_rows: bool = True,
    ) -> tuple[CompiledQueryResult, QueryExecutionResult | None]:
        effective_tenant = tenant or TenantContext()
        compiled = await self.compile_dsl(dsl=dsl, tenant=effective_tenant)

        if dry_run:
            if explain_precheck:
                await self.engine.explain_query(compiled.sql, effective_tenant)
            return compiled, None

        cache_key = self._build_cache_key(dsl, compiled, effective_tenant)
        if self.cache is not None:
            cached = await self.cache.get(cache_key)
            if cached is not None:
                res = QueryExecutionResult.model_validate(cached)
                return compiled, res.model_copy(update={"from_cache": True})

        if explain_precheck:
            ok = await self.engine.explain_query(compiled.sql, effective_tenant)
            if not ok:
                raise SemanticLayerError(
                    ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                    "EXPLAIN_PRECHECK_FAILED",
                    "Query failed engine EXPLAIN pre-check.",
                    "Inspect compiled SQL and underlying table schema.",
                )

        res = await self.engine.execute_query(
            compiled.sql,
            tenant=effective_tenant,
            timeout_seconds=timeout_seconds,
        )
        res = await self._maybe_isolate_artifact(res, isolate_large_rows=isolate_large_rows)

        if self.cache is not None:
            await self.cache.set(cache_key, res.model_dump(mode="json"), ttl_seconds=300)
        return compiled, res

    async def execute_guarded_track2(
        self,
        sql: str,
        tenant: TenantContext | None = None,
        dialect: SqlDialect | None = None,
        dry_run: bool = False,
        timeout_seconds: float = 30.0,
        isolate_large_rows: bool = True,
    ) -> QueryExecutionResult | None:
        effective_tenant = tenant or TenantContext()
        target_dialect = dialect or self.engine.dialect
        snap = self.registry.snapshot

        table_partition_map: dict[str, str] = {}
        bucket_cols: set[str] = set()
        pii_cols: set[str] = set()

        for m in snap.models.values():
            table_partition_map[m.table.lower()] = m.physical_hints.partition_col
            table_partition_map[m.table.split(".")[-1].lower()] = m.physical_hints.partition_col
            for bc in m.physical_hints.bucket_cols:
                bucket_cols.add(bc.col.lower())
            for pcol in m.physical_hints.pii_columns:
                pii_cols.add(pcol.lower())

        for phys in await self.metadata.list_cached_tables():
            if phys.partition_cols:
                table_partition_map.setdefault(phys.table_name.lower(), phys.partition_cols[0])
                table_partition_map.setdefault(phys.table_name.split(".")[-1].lower(), phys.partition_cols[0])
            for bc in phys.bucket_cols:
                bucket_cols.add(bc.lower())
            for c in phys.columns:
                if c.is_pii:
                    pii_cols.add(c.name.lower())

        validate_track2_sql(
            raw_sql=sql,
            table_partition_map=table_partition_map,
            bucket_cols=bucket_cols,
            dialect=target_dialect,
            pii_columns=pii_cols,
            allow_pii=effective_tenant.allow_pii,
        )

        tables = self._extract_tables_from_sql(sql, target_dialect)
        allowed, denied = await self.auth.check_table_access(effective_tenant, tables)
        if not allowed:
            raise SemanticLayerError(
                ErrorCategory.ESCALATE_HUMAN_APPROVAL,
                "RBAC_ACCESS_DENIED",
                f"User '{effective_tenant.user_id}' lacks read permission for table(s): {denied}",
                "Request read permission before querying these tables.",
            )

        if dry_run:
            await self.engine.explain_query(sql, effective_tenant)
            return None

        res = await self.engine.execute_query(
            sql,
            tenant=effective_tenant,
            timeout_seconds=timeout_seconds,
        )
        return await self._maybe_isolate_artifact(res, isolate_large_rows=isolate_large_rows)

    async def _maybe_isolate_artifact(
        self, res: QueryExecutionResult, isolate_large_rows: bool
    ) -> QueryExecutionResult:
        if (
            isolate_large_rows
            and self.artifacts is not None
            and res.row_count > self.artifact_row_threshold
        ):
            art_id = await self.artifacts.save_rows(res.columns, res.rows)
            return QueryExecutionResult(
                columns=res.columns,
                rows=res.rows[:20],
                row_count=res.row_count,
                truncated_to_artifact=True,
                artifact_id=art_id,
                execution_ms=res.execution_ms,
                from_cache=res.from_cache,
            )
        return res

    @staticmethod
    def _extract_tables_from_sql(sql: str, dialect: SqlDialect) -> list[str]:
        sg_d = to_sqlglot_dialect(dialect)
        try:
            ast = sqlglot.parse_one(sql, read=sg_d)
        except Exception:
            return []
        cte_names = {c.alias_or_name.lower() for c in ast.find_all(exp.CTE)}
        tables: list[str] = []
        for tbl in ast.find_all(exp.Table):
            parts = [p for p in (tbl.catalog, tbl.db, tbl.name) if p]
            full = ".".join(parts)
            if full.lower() in cte_names or tbl.name.lower() in cte_names:
                continue
            if full and full not in tables:
                tables.append(full)
        return tables

    @staticmethod
    def _build_cache_key(
        dsl: SemanticDSL,
        compiled: CompiledQueryResult,
        tenant: TenantContext,
    ) -> str:
        payload = {
            "dsl": dsl.model_dump(mode="json"),
            "version": compiled.semantic_version_id,
            "watermark": compiled.partition_watermark,
            "rls": tenant.row_filters,
            "tenant_id": tenant.tenant_id,
        }
        raw = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
