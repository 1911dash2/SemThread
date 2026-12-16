"""Configuration loader supporting semthread.yaml + ${ENV_VAR} interpolation."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field

from semthread.domain.models import SqlDialect

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def _expand_env(obj: Any) -> Any:
    if isinstance(obj, str):
        def _repl(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default = match.group(2) if match.group(2) is not None else ""
            return os.environ.get(var_name, default)

        return _ENV_RE.sub(_repl, obj)
    if isinstance(obj, dict):
        return {k: _expand_env(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_expand_env(v) for v in obj]
    return obj


class DatasourceConfig(BaseModel):
    dialect: SqlDialect = SqlDialect.DUCKDB
    dsn: str = ".semthread/demo.duckdb"
    timeout_seconds: float = 30.0


class SearchConfig(BaseModel):
    provider: Literal["local", "elasticsearch"] = "local"
    es_url: str = "http://localhost:9200"
    es_index: str = "semthread_semantic_objects"
    es_docs_index: str = "semthread_business_docs"
    es_api_key: str = ""
    es_username: str = ""
    es_password: str = ""


class LLMConfig(BaseModel):
    provider: Literal["auto", "openai", "heuristic"] = "auto"
    base_url: str = "https://api.openai.com/v1"
    api_key: str = ""
    chat_model: str = "gpt-4o-mini"
    embedding_model: str = "text-embedding-3-small"
    embedding_dim: int = 128


class SemThreadConfig(BaseModel):
    catalog_dir: str = "./catalog"
    runtime_dir: str = "./.semthread"
    default_datasource: str = "demo_warehouse"
    datasources: dict[str, DatasourceConfig] = Field(
        default_factory=lambda: {"demo_warehouse": DatasourceConfig()}
    )
    search: SearchConfig = Field(default_factory=SearchConfig)
    llm: LLMConfig = Field(default_factory=LLMConfig)
    token_secret: str = "semthread-stateless-secret"
    artifact_row_threshold: int = 50
    host: str = "0.0.0.0"
    port: int = 8000

    @classmethod
    def load(cls, config_path: str | Path | None = None) -> SemThreadConfig:
        target = Path(config_path) if config_path else Path("semthread.yaml")
        if not target.exists():
            cfg = cls()
            # Also check standard env overrides
            if os.environ.get("SEMTHREAD_LLM_API_KEY"):
                cfg.llm.api_key = os.environ["SEMTHREAD_LLM_API_KEY"]
            if os.environ.get("SEMTHREAD_LLM_BASE_URL"):
                cfg.llm.base_url = os.environ["SEMTHREAD_LLM_BASE_URL"]
            if os.environ.get("SEMTHREAD_ES_URL"):
                cfg.search.es_url = os.environ["SEMTHREAD_ES_URL"]
            return cfg
        raw = yaml.safe_load(target.read_text(encoding="utf-8")) or {}
        expanded = _expand_env(raw)
        return cls.model_validate(expanded)
