"""Elasticsearch 8.x+ atomic hybrid RRF search adapter."""

from __future__ import annotations

from typing import Any

import httpx

from semthread.domain.models import BusinessDocSpec, EnrichedCard


def build_es8_rrf_search_payload(
    query: str,
    query_vector: list[float],
    top_k: int = 8,
    domain: str | None = None,
    only_valid: bool = True,
) -> dict[str, Any]:
    """Construct native ES 8.x+ RRF payload matching Chapter 4.1 specification."""
    filters: list[dict[str, Any]] = []
    if only_valid:
        filters.append({"term": {"sql_template_valid": True}})
    if domain:
        filters.append({"term": {"domain": domain}})

    knn_filter: dict[str, Any] = {"bool": {"filter": filters}} if filters else {"match_all": {}}

    return {
        "retriever": {
            "rrf": {
                "retrievers": [
                    {
                        "standard": {
                            "query": {
                                "bool": {
                                    "filter": filters,
                                    "must": {
                                        "multi_match": {
                                            "query": query,
                                            "type": "best_fields",
                                            "fields": [
                                                "label^5",
                                                "synonyms^4",
                                                "verified_questions^3",
                                                "domain^2",
                                                "description^1",
                                            ],
                                        }
                                    },
                                }
                            }
                        }
                    },
                    {
                        "knn": {
                            "field": "enriched_card_vector",
                            "query_vector": query_vector,
                            "k": max(10, top_k),
                            "num_candidates": 50,
                            "filter": knn_filter,
                        }
                    },
                ],
                "rank_window_size": 20,
                "rank_constant": 60,
            }
        },
        "size": top_k,
    }


class Elasticsearch8SearchAdapter:
    """Async REST adapter for Elasticsearch 8.x+ native RRF & isolated business docs index."""

    def __init__(
        self,
        es_url: str,
        index_name: str = "semthread_semantic_objects",
        docs_index_name: str = "semthread_business_docs",
        api_key: str = "",
        username: str = "",
        password: str = "",
        embedding_dim: int = 128,
    ) -> None:
        self.es_url = es_url.rstrip("/")
        self.index_name = index_name
        self.docs_index_name = docs_index_name
        self.embedding_dim = embedding_dim
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"ApiKey {api_key}"
        auth = (username, password) if username and password and not api_key else None
        self._client = httpx.AsyncClient(base_url=self.es_url, headers=headers, auth=auth, timeout=15.0)
        self._indices_ensured = False

    async def ensure_indices(self) -> None:
        if self._indices_ensured:
            return
        semantic_mapping = {
            "mappings": {
                "properties": {
                    "object_fqn": {"type": "keyword"},
                    "kind": {"type": "keyword"},
                    "name": {"type": "keyword"},
                    "label": {"type": "text"},
                    "domain": {"type": "keyword"},
                    "synonyms": {"type": "text"},
                    "description": {"type": "text"},
                    "formula_summary": {"type": "text"},
                    "allowed_dimensions": {"type": "keyword"},
                    "verified_questions": {"type": "text"},
                    "status": {"type": "keyword"},
                    "confidence": {"type": "float"},
                    "sql_template_valid": {"type": "boolean"},
                    "composable_entity": {"type": "keyword"},
                    "time_alignment_mode": {"type": "keyword"},
                    "enriched_text": {"type": "text"},
                    "content_sha256": {"type": "keyword"},
                    "enriched_card_vector": {
                        "type": "dense_vector",
                        "dims": self.embedding_dim,
                        "index": True,
                        "similarity": "cosine",
                    },
                }
            }
        }
        docs_mapping = {
            "mappings": {
                "properties": {
                    "doc_id": {"type": "keyword"},
                    "title": {"type": "text"},
                    "domain": {"type": "keyword"},
                    "effective_date": {"type": "keyword"},
                    "tags": {"type": "keyword"},
                    "content": {"type": "text"},
                    "doc_vector": {
                        "type": "dense_vector",
                        "dims": self.embedding_dim,
                        "index": True,
                        "similarity": "cosine",
                    },
                }
            }
        }
        for idx_name, mapping in (
            (self.index_name, semantic_mapping),
            (self.docs_index_name, docs_mapping),
        ):
            r = await self._client.head(f"/{idx_name}")
            if r.status_code == 404:
                await self._client.put(f"/{idx_name}", json=mapping)
        self._indices_ensured = True

    async def upsert_semantic_cards(
        self, cards: list[EnrichedCard], vectors: list[list[float]]
    ) -> None:
        await self.ensure_indices()
        for card, vec in zip(cards, vectors):
            doc = card.model_dump(mode="json")
            doc["enriched_card_vector"] = vec
            resp = await self._client.put(f"/{self.index_name}/_doc/{card.object_fqn}", json=doc)
            resp.raise_for_status()

    async def delete_semantic_cards(self, object_fqns: list[str]) -> None:
        await self.ensure_indices()
        for fqn in object_fqns:
            await self._client.delete(f"/{self.index_name}/_doc/{fqn}")

    async def set_card_valid(self, object_fqn: str, valid: bool) -> None:
        await self.ensure_indices()
        resp = await self._client.post(
            f"/{self.index_name}/_update/{object_fqn}",
            json={"doc": {"sql_template_valid": valid}},
        )
        if resp.status_code != 404:
            resp.raise_for_status()

    async def search_semantic_cards(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 8,
        domain: str | None = None,
        only_valid: bool = True,
    ) -> list[EnrichedCard]:
        await self.ensure_indices()
        payload = build_es8_rrf_search_payload(
            query=query,
            query_vector=query_vector,
            top_k=top_k,
            domain=domain,
            only_valid=only_valid,
        )
        resp = await self._client.post(f"/{self.index_name}/_search", json=payload)
        resp.raise_for_status()
        hits = resp.json().get("hits", {}).get("hits", [])
        results: list[EnrichedCard] = []
        for h in hits:
            src = dict(h["_source"])
            src.pop("enriched_card_vector", None)
            src["score"] = float(h.get("_score") or 0.0)
            results.append(EnrichedCard.model_validate(src))
        return results

    async def upsert_business_docs(
        self, docs: list[BusinessDocSpec], vectors: list[list[float]]
    ) -> None:
        await self.ensure_indices()
        for doc, vec in zip(docs, vectors):
            body = doc.model_dump(mode="json")
            body["doc_vector"] = vec
            resp = await self._client.put(f"/{self.docs_index_name}/_doc/{doc.doc_id}", json=body)
            resp.raise_for_status()

    async def search_business_docs(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 3,
        domain: str | None = None,
    ) -> list[BusinessDocSpec]:
        await self.ensure_indices()
        filters = [{"term": {"domain": domain}}] if domain else []
        payload = {
            "query": {
                "bool": {
                    "filter": filters,
                    "must": {
                        "multi_match": {
                            "query": query,
                            "fields": ["title^3", "tags^2", "content^1"],
                        }
                    },
                }
            },
            "size": top_k,
        }
        resp = await self._client.post(f"/{self.docs_index_name}/_search", json=payload)
        resp.raise_for_status()
        hits = resp.json().get("hits", {}).get("hits", [])
        docs: list[BusinessDocSpec] = []
        for h in hits:
            src = dict(h["_source"])
            src.pop("doc_vector", None)
            docs.append(BusinessDocSpec.model_validate(src))
        return docs
