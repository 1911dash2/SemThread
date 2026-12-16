"""JSONL Track-2 overflow audit logger & dual-threshold AST-cluster denoiser."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from semthread.domain.refinery_ast import normalize_sql_skeleton


class JsonlOverflowAuditLog:
    """Records Track-2 executions and yields denoised clusters (succeeded & >=N distinct users & no negative feedback)."""

    def __init__(self, log_path: str | Path = ".semthread/overflow_audit.jsonl") -> None:
        self.log_path = Path(log_path)

    async def record_overflow_sql(
        self,
        user_id: str,
        question: str,
        sql: str,
        succeeded: bool,
        negative_feedback: bool = False,
    ) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            sk = normalize_sql_skeleton(sql)
            sk_hash = sk.skeleton_hash
            norm_sql = sk.normalized_sql
        except Exception:
            sk_hash = "unparsed"
            norm_sql = sql
        rec = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "user_id": user_id,
            "question": question,
            "sql": sql,
            "skeleton_hash": sk_hash,
            "normalized_sql": norm_sql,
            "succeeded": succeeded,
            "negative_feedback": negative_feedback,
        }
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    async def list_denoised_overflows(
        self,
        min_distinct_users: int = 2,
    ) -> list[dict[str, Any]]:
        if not self.log_path.exists():
            return []
        clusters: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"users": set(), "questions": [], "sqls": [], "normalized_sql": ""}
        )
        for line in self.log_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            if not row.get("succeeded") or row.get("negative_feedback"):
                continue
            sk_hash = row.get("skeleton_hash", "unknown")
            c = clusters[sk_hash]
            c["users"].add(row["user_id"])
            if row["question"] not in c["questions"]:
                c["questions"].append(row["question"])
            c["sqls"].append(row["sql"])
            c["normalized_sql"] = row.get("normalized_sql", "")

        out: list[dict[str, Any]] = []
        for sk_hash, c in clusters.items():
            if len(c["users"]) >= min_distinct_users:
                out.append(
                    {
                        "skeleton_hash": sk_hash,
                        "distinct_user_count": len(c["users"]),
                        "questions": c["questions"],
                        "normalized_sql": c["normalized_sql"],
                        "sample_sql": c["sqls"][0],
                    }
                )
        return out
