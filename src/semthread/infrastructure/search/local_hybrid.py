"""Zero-dependency local hybrid search adapter: custom domain-dict BM25 + Cosine kNN + RRF."""

from __future__ import annotations

import math
import re
from collections import Counter

from semthread.domain.models import BusinessDocSpec, EnrichedCard

_BASE_DOMAIN_TERMS = {
    "换电", "客诉", "客诉率", "万单客诉率", "渗透率", "习惯占比", "加电",
    "等待时长", "排队", "分位", "中位数", "p50", "p90", "p95", "库存",
    "电池", "电池包", "漏斗", "转化", "归因", "履约", "订单", "城市", "品牌",
    "蔚来", "乐道", "上海", "沪", "北京", "京", "苏州", "杭州", "南京", "成都",
    "同比", "环比", "分档", "排名", "帕累托", "占比", "补贴", "高峰",
}


class LocalHybridSearchAdapter:
    """In-process hybrid index implementing SearchIndexPort with strict semantic/doc isolation."""

    def __init__(self, extra_terms: set[str] | None = None, rrf_k: int = 60) -> None:
        self._cards: dict[str, EnrichedCard] = {}
        self._card_vectors: dict[str, list[float]] = {}
        self._docs: dict[str, BusinessDocSpec] = {}
        self._doc_vectors: dict[str, list[float]] = {}
        self._domain_terms = set(_BASE_DOMAIN_TERMS) | (extra_terms or set())
        self._rrf_k = rrf_k

    def register_terms(self, terms: list[str]) -> None:
        for t in terms:
            cleaned = t.strip().lower()
            if len(cleaned) >= 2:
                self._domain_terms.add(cleaned)

    def _tokenize(self, text: str) -> list[str]:
        low = text.lower()
        tokens: list[str] = []
        # 1. Domain dictionary exact phrase hits (biz_ik_analyzer analog)
        for term in self._domain_terms:
            if term in low:
                tokens.append(term)
        # 2. Alphanumeric words
        tokens.extend(re.findall(r"[a-z0-9_]+", low))
        # 3. CJK character bigrams & unigrams
        for seq in re.findall(r"[\u4e00-\u9fff]+", low):
            if len(seq) == 1:
                tokens.append(seq)
            else:
                for i in range(len(seq) - 1):
                    tokens.append(seq[i : i + 2])
                for ch in seq:
                    tokens.append(ch)
        return tokens

    def _bm25_card_score(
        self,
        query_tokens: list[str],
        card: EnrichedCard,
        doc_freq: dict[str, int],
        num_docs: int,
    ) -> float:
        if not query_tokens or num_docs == 0:
            return 0.0
        fields: list[tuple[str, float]] = [
            (card.label, 5.0),
            (" ".join(card.synonyms), 4.0),
            (" ".join(card.verified_questions), 3.0),
            (card.domain, 2.0),
            (card.description, 1.0),
            (card.enriched_text, 1.0),
        ]
        total_score = 0.0
        q_counts = Counter(query_tokens)
        for f_text, boost in fields:
            if not f_text:
                continue
            f_tokens = self._tokenize(f_text)
            if not f_tokens:
                continue
            tf_map = Counter(f_tokens)
            dl = len(f_tokens)
            avgdl = 18.0
            k1, b = 1.2, 0.75
            f_score = 0.0
            for qt, _ in q_counts.items():
                tf = tf_map.get(qt, 0)
                if tf == 0:
                    continue
                df = doc_freq.get(qt, 0)
                idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
                denom = tf + k1 * (1.0 - b + b * dl / avgdl)
                f_score += idf * (tf * (k1 + 1.0)) / denom
            total_score += boost * f_score
        return total_score

    @staticmethod
    def _cosine(v1: list[float], v2: list[float]) -> float:
        if not v1 or not v2 or len(v1) != len(v2):
            return 0.0
        dot = sum(a * b for a, b in zip(v1, v2))
        n1 = math.sqrt(sum(a * a for a in v1))
        n2 = math.sqrt(sum(b * b for b in v2))
        if n1 == 0.0 or n2 == 0.0:
            return 0.0
        return dot / (n1 * n2)

    async def upsert_semantic_cards(
        self, cards: list[EnrichedCard], vectors: list[list[float]]
    ) -> None:
        for card, vec in zip(cards, vectors):
            self._cards[card.object_fqn] = card
            self._card_vectors[card.object_fqn] = vec
            self.register_terms([card.label, *card.synonyms])

    async def delete_semantic_cards(self, object_fqns: list[str]) -> None:
        for fqn in object_fqns:
            self._cards.pop(fqn, None)
            self._card_vectors.pop(fqn, None)

    async def set_card_valid(self, object_fqn: str, valid: bool) -> None:
        if object_fqn in self._cards:
            self._cards[object_fqn] = self._cards[object_fqn].model_copy(
                update={"sql_template_valid": valid}
            )

    async def search_semantic_cards(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 8,
        domain: str | None = None,
        only_valid: bool = True,
    ) -> list[EnrichedCard]:
        candidates = [
            c
            for c in self._cards.values()
            if (not only_valid or c.sql_template_valid)
            and (domain is None or c.domain == domain)
        ]
        if not candidates:
            return []

        q_tokens = self._tokenize(query)
        df: dict[str, int] = {}
        for c in candidates:
            seen = set(self._tokenize(c.enriched_text + " " + c.label + " " + " ".join(c.synonyms)))
            for tok in seen:
                df[tok] = df.get(tok, 0) + 1

        bm25_ranked = sorted(
            candidates,
            key=lambda c: self._bm25_card_score(q_tokens, c, df, len(candidates)),
            reverse=True,
        )
        vec_ranked = sorted(
            candidates,
            key=lambda c: self._cosine(query_vector, self._card_vectors.get(c.object_fqn, [])),
            reverse=True,
        )

        rrf_scores: dict[str, float] = {c.object_fqn: 0.0 for c in candidates}
        for rank, c in enumerate(bm25_ranked, start=1):
            if self._bm25_card_score(q_tokens, c, df, len(candidates)) > 0:
                rrf_scores[c.object_fqn] += 1.0 / (self._rrf_k + rank)
        for rank, c in enumerate(vec_ranked, start=1):
            rrf_scores[c.object_fqn] += 1.0 / (self._rrf_k + rank)

        ordered = sorted(candidates, key=lambda c: rrf_scores[c.object_fqn], reverse=True)
        return [
            c.model_copy(update={"score": round(rrf_scores[c.object_fqn], 6)})
            for c in ordered[:top_k]
        ]

    async def upsert_business_docs(
        self, docs: list[BusinessDocSpec], vectors: list[list[float]]
    ) -> None:
        for doc, vec in zip(docs, vectors):
            self._docs[doc.doc_id] = doc
            self._doc_vectors[doc.doc_id] = vec

    async def search_business_docs(
        self,
        query: str,
        query_vector: list[float],
        top_k: int = 3,
        domain: str | None = None,
    ) -> list[BusinessDocSpec]:
        candidates = [
            d for d in self._docs.values() if domain is None or d.domain == domain
        ]
        if not candidates:
            return []
        q_tokens = set(self._tokenize(query))

        def _score(d: BusinessDocSpec) -> float:
            d_toks = set(self._tokenize(f"{d.title} {' '.join(d.tags)} {d.content}"))
            overlap = len(q_tokens & d_toks) / max(1, len(q_tokens))
            cos = self._cosine(query_vector, self._doc_vectors.get(d.doc_id, []))
            return 0.6 * overlap + 0.4 * cos

        ranked = sorted(candidates, key=_score, reverse=True)
        return ranked[:top_k]
