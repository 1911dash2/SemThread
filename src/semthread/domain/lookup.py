"""Three-tier dynamic dimension lookup registry (zero-hardcoded full lists)."""

from __future__ import annotations

from typing import Any


class DimensionLookupRegistry:
    """In-memory bidirectional mapping for Tier-2 dimension lookups and alias suffix stripping."""

    def __init__(self) -> None:
        self._dim_maps: dict[str, dict[str, Any]] = {}
        self._dim_types: dict[str, str] = {}
        self._dim_strip_suffixes: dict[str, tuple[str, ...]] = {}
        self._dim_samples: dict[str, list[str]] = {}

    def load_mapping(
        self,
        dim_key: str,
        mapping: dict[str, Any],
        key_type: str = "INT",
        strip_suffixes: tuple[str, ...] = ("市", "省"),
        samples: list[str] | None = None,
    ) -> int:
        normalized: dict[str, Any] = {}
        for label, code_val in mapping.items():
            norm = str(label).strip()
            if not norm:
                continue
            normalized[norm] = code_val
            for suf in strip_suffixes:
                if norm.endswith(suf) and len(norm) > len(suf):
                    normalized[norm[: -len(suf)]] = code_val
        self._dim_maps[dim_key] = normalized
        self._dim_types[dim_key] = key_type
        self._dim_strip_suffixes[dim_key] = strip_suffixes
        if samples is not None:
            self._dim_samples[dim_key] = samples[:10]
        else:
            self._dim_samples[dim_key] = list(mapping.keys())[:10]
        return len(normalized)

    def load_from_rows(
        self,
        dim_key: str,
        rows: list[tuple[Any, ...]],
        key_type: str = "INT",
        strip_suffixes: tuple[str, ...] = ("市", "省"),
    ) -> int:
        raw_map: dict[str, Any] = {}
        samples: list[str] = []
        for row in rows:
            if not row:
                continue
            code_val = row[0]
            if len(row) > 1 and row[1] is not None:
                samples.append(str(row[1]).strip())
            for txt in row[1:]:
                if txt is not None:
                    raw_map[str(txt).strip()] = code_val
        return self.load_mapping(
            dim_key=dim_key,
            mapping=raw_map,
            key_type=key_type,
            strip_suffixes=strip_suffixes,
            samples=samples[:10],
        )

    def resolve_values(
        self,
        dim_key: str,
        raw_val_or_list: Any,
    ) -> tuple[list[Any], str] | None:
        mapping = self._dim_maps.get(dim_key)
        if not mapping:
            return None
        strip_suffixes = self._dim_strip_suffixes.get(dim_key, ())
        items = raw_val_or_list if isinstance(raw_val_or_list, (list, tuple)) else [raw_val_or_list]
        resolved: list[Any] = []
        for item in items:
            norm = str(item).strip()
            if norm in mapping:
                resolved.append(mapping[norm])
                continue
            matched = False
            for suf in strip_suffixes:
                if norm.endswith(suf) and len(norm) > len(suf):
                    trimmed = norm[: -len(suf)]
                    if trimmed in mapping:
                        resolved.append(mapping[trimmed])
                        matched = True
                        break
            if not matched:
                return None
        return resolved, self._dim_types[dim_key]

    def get_samples(self, dim_key: str) -> list[str]:
        return list(self._dim_samples.get(dim_key, []))

    def snapshot_copy(self) -> DimensionLookupRegistry:
        clone = DimensionLookupRegistry()
        clone._dim_maps = {k: dict(v) for k, v in self._dim_maps.items()}
        clone._dim_types = dict(self._dim_types)
        clone._dim_strip_suffixes = dict(self._dim_strip_suffixes)
        clone._dim_samples = {k: list(v) for k, v in self._dim_samples.items()}
        return clone
