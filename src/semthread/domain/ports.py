"""Southbound Ports (typing.Protocol) enforcing Dependency Inversion Principle."""

from __future__ import annotations

from typing import Any, Protocol, TypeVar

from pydantic import BaseModel

from semthread.domain.models import (
    BusinessDocSpec,
    EnrichedCard,
    PhysicalTableSnapshot,
    ProposalRecord,
    QueryExecutionResult,
    SemanticCatalogBundle,
    SqlDialect,
    StorageFormat,
    TenantContext,
)

TModel = TypeVar("TModel", bound=BaseModel)


class CatalogSourcePort(Protocol):
    def load_bundle(self) -> SemanticCatalogBundle: ...
    def list_proposals(self) -> list[ProposalRecord]: ...
    def save_proposal(self, proposal: ProposalRecord) -> ProposalRecord: ...
    def promote_proposal(self, proposal_id: str) -> ProposalRecord: ...
    def reject_proposal(self, proposal_id: str) -> ProposalRecord: ...


class EmbeddingPort(Protocol):
    async def embed_texts(self, texts: list[str]) -> list[list[float]]: ...


class LLMPort(Protocol):
    async def complete_structured(
        self,
        system_prompt: str,
        user_prompt: str,
        response_model: type[TModel],
    ) -> TModel: ...

    async def complete_text(self, system_prompt: str, user_prompt: str) -> str: ...


class SearchIndexPort(Protocol):
    async def upsert_semantic_cards(
        self, cards: list[EnrichedCard], vectors: list[list[float]]
    ) -> None: ...

    async def delete_semantic_cards(self, object_fqns: list[str]) -> None: ...

    async def set_card_valid(self, object_fqn: str, valid: bool) -> None: ...

    async def search_semantic_cards(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 8,
        domain: str | None = None,
        only_valid: bool = True,
    ) -> list[EnrichedCard]: ...

    async def upsert_business_docs(
        self, docs: list[BusinessDocSpec], vectors: list[list[float]]
    ) -> None: ...

    async def search_business_docs(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 3,
        domain: str | None = None,
    ) -> list[BusinessDocSpec]: ...


class QueryEnginePort(Protocol):
    @property
    def dialect(self) -> SqlDialect: ...

    async def execute_query(
        self,
        sql: str,
        tenant: TenantContext,
        timeout_seconds: float = 30.0,
        max_rows: int = 1000,
    ) -> QueryExecutionResult: ...

    async def explain_query(self, sql: str, tenant: TenantContext) -> bool: ...

    async def fetch_lookup_rows(
        self, dim_table: str, cols: list[str]
    ) -> list[tuple[Any, ...]]: ...


class MetadataPort(Protocol):
    async def introspect_table(
        self,
        table_name: str,
        storage_format: StorageFormat = StorageFormat.NATIVE,
    ) -> PhysicalTableSnapshot | None: ...

    async def search_physical_tables(
        self,
        query: str,
        top_k: int = 5,
    ) -> list[PhysicalTableSnapshot]: ...

    async def get_latest_partition(
        self,
        table_name: str,
        partition_col: str,
        storage_format: StorageFormat = StorageFormat.NATIVE,
    ) -> str | None: ...

    async def list_cached_tables(self) -> list[PhysicalTableSnapshot]: ...


class AuthPort(Protocol):
    async def check_table_access(
        self,
        tenant: TenantContext,
        tables: list[str],
    ) -> tuple[bool, list[str]]: ...

    async def resolve_row_filters(
        self,
        tenant: TenantContext,
    ) -> dict[str, str | list[str]]: ...


class CachePort(Protocol):
    async def get(self, key: str) -> Any | None: ...
    async def set(self, key: str, value: Any, ttl_seconds: int = 300) -> None: ...


class ArtifactStorePort(Protocol):
    async def save_rows(self, columns: list[str], rows: list[dict[str, Any]]) -> str: ...
    async def load_artifact(self, artifact_id: str) -> dict[str, Any] | None: ...


class AuditLogPort(Protocol):
    async def record_overflow_sql(
        self,
        user_id: str,
        question: str,
        sql: str,
        succeeded: bool,
        negative_feedback: bool = False,
    ) -> None: ...

    async def list_denoised_overflows(
        self,
        min_distinct_users: int = 2,
    ) -> list[dict[str, Any]]: ...
