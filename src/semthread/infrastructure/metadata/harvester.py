"""Format-aware physical metadata harvester (Native / Hive / Iceberg / Paimon) + snapshot cache."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from semthread.domain.models import (
    PhysicalColumnInfo,
    PhysicalTableSnapshot,
    SemanticCatalogBundle,
    StorageFormat,
    TenantContext,
)
from semthread.domain.ports import QueryEnginePort


class MetadataHarvesterAdapter:
    """Actively introspects engine schemas & latest partition watermarks, caching locally."""

    def __init__(
        self,
        engine: QueryEnginePort,
        cache_file: str | Path = ".semthread/metadata_cache.json",
    ) -> None:
        self.engine = engine
        self.cache_file = Path(cache_file)
        self._cache: dict[str, PhysicalTableSnapshot] = {}
        self._load_cache_file()

    def _load_cache_file(self) -> None:
        if not self.cache_file.exists():
            return
        try:
            raw = json.loads(self.cache_file.read_text(encoding="utf-8"))
            for k, v in raw.items():
                self._cache[k] = PhysicalTableSnapshot.model_validate(v)
        except Exception:
            self._cache = {}

    def _save_cache_file(self) -> None:
        self.cache_file.parent.mkdir(parents=True, exist_ok=True)
        payload = {k: v.model_dump(mode="json") for k, v in self._cache.items()}
        self.cache_file.write_text(
            json.dumps(payload, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

    def seed_from_catalog(self, bundle: SemanticCatalogBundle) -> None:
        """Seed known partition, bucket, and PII metadata hints from YAML catalog."""
        for m in bundle.semantic_models:
            key = m.table.lower()
            existing = self._cache.get(key)
            if existing is None:
                self._cache[key] = PhysicalTableSnapshot(
                    table_name=m.table,
                    storage_format=m.physical_hints.storage_engine,
                    partition_cols=[m.physical_hints.partition_col],
                    bucket_cols=[b.col for b in m.physical_hints.bucket_cols],
                    health_score=0.95,
                )
            else:
                existing.storage_format = m.physical_hints.storage_engine
                if m.physical_hints.partition_col not in existing.partition_cols:
                    existing.partition_cols = [m.physical_hints.partition_col, *existing.partition_cols]
                existing.bucket_cols = list(
                    dict.fromkeys([*existing.bucket_cols, *(b.col for b in m.physical_hints.bucket_cols)])
                )

    async def introspect_table(
        self,
        table_name: str,
        storage_format: StorageFormat = StorageFormat.NATIVE,
    ) -> PhysicalTableSnapshot | None:
        tenant = TenantContext(user_id="metadata_harvester")
        cols: list[PhysicalColumnInfo] = []
        existing = self._cache.get(table_name.lower())
        part_cols = list(existing.partition_cols) if existing else ["dt"]
        bucket_cols = list(existing.bucket_cols) if existing else []

        parts = table_name.split(".")
        short_tbl = parts[-1]
        schema_name = parts[-2] if len(parts) >= 2 else None

        info_sql = (
            f"SELECT column_name, data_type FROM information_schema.columns "
            f"WHERE lower(table_name) = '{short_tbl.lower()}'"
        )
        if schema_name:
            info_sql += f" AND lower(table_schema) = '{schema_name.lower()}'"

        try:
            res = await self.engine.execute_query(info_sql, tenant=tenant, max_rows=500)
            for row in res.rows:
                cname = str(row.get("column_name") or row.get("COLUMN_NAME") or "")
                dtype = str(row.get("data_type") or row.get("DATA_TYPE") or "VARCHAR")
                if cname:
                    cols.append(
                        PhysicalColumnInfo(
                            name=cname,
                            data_type=dtype,
                            is_partition=cname.lower() in {p.lower() for p in part_cols},
                            is_bucket=cname.lower() in {b.lower() for b in bucket_cols},
                        )
                    )
        except Exception:
            try:
                res = await self.engine.execute_query(f"DESCRIBE {table_name}", tenant=tenant, max_rows=500)
                for row in res.rows:
                    vals = list(row.values())
                    if vals:
                        cols.append(
                            PhysicalColumnInfo(
                                name=str(vals[0]),
                                data_type=str(vals[1]) if len(vals) > 1 else "VARCHAR",
                            )
                        )
            except Exception:
                return existing

        if not cols and existing is not None:
            return existing
        if not cols:
            return None

        watermark = await self.get_latest_partition(
            table_name,
            part_cols[0] if part_cols else "dt",
            storage_format=storage_format,
        )
        schema_raw = "|".join(f"{c.name}:{c.data_type}" for c in cols)
        schema_hash = hashlib.sha256(schema_raw.encode("utf-8")).hexdigest()[:16]

        snap = PhysicalTableSnapshot(
            table_name=table_name,
            storage_format=storage_format,
            columns=cols,
            partition_cols=part_cols,
            bucket_cols=bucket_cols,
            latest_partition=watermark,
            health_score=existing.health_score if existing else 0.95,
            schema_hash=schema_hash,
        )
        self._cache[table_name.lower()] = snap
        self._save_cache_file()
        return snap

    async def get_latest_partition(
        self,
        table_name: str,
        partition_col: str,
        storage_format: StorageFormat = StorageFormat.NATIVE,
    ) -> str | None:
        tenant = TenantContext(user_id="metadata_harvester")
        queries: list[str] = []
        if storage_format in {StorageFormat.ICEBERG, StorageFormat.PAIMON}:
            queries.append(f'SELECT MAX(partition) AS wm FROM "{table_name}$partitions"')
        if storage_format == StorageFormat.HIVE:
            queries.append(f"SHOW PARTITIONS {table_name}")
        queries.append(f"SELECT CAST(MAX({partition_col}) AS VARCHAR) AS wm FROM {table_name}")

        for q in queries:
            try:
                res = await self.engine.execute_query(q, tenant=tenant, max_rows=10)
                if res.rows:
                    first_val = next(iter(res.rows[0].values()))
                    if first_val is not None:
                        s_val = str(first_val)
                        if "=" in s_val:
                            s_val = s_val.split("=")[-1].strip("{}")
                        return s_val[:10]
            except Exception:
                continue
        cached = self._cache.get(table_name.lower())
        return cached.latest_partition if cached else None

    async def search_physical_tables(
        self,
        query: str,
        top_k: int = 5,
    ) -> list[PhysicalTableSnapshot]:
        q_low = query.lower()
        scored: list[tuple[float, PhysicalTableSnapshot]] = []
        for snap in self._cache.values():
            score = snap.health_score
            if any(tok in snap.table_name.lower() for tok in q_low.split()):
                score += 1.0
            for col in snap.columns:
                if col.name.lower() in q_low:
                    score += 0.3
            scored.append((score, snap))
        scored.sort(key=lambda x: -x[0])
        return [s for _, s in scored[:top_k]]

    async def list_cached_tables(self) -> list[PhysicalTableSnapshot]:
        return list(self._cache.values())
