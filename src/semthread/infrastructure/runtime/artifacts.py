"""File-backed artifact pointer store isolating >50-row detail results from LLM context."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4


class FileArtifactStore:
    def __init__(self, artifacts_dir: str | Path = ".semthread/artifacts") -> None:
        self.artifacts_dir = Path(artifacts_dir)

    async def save_rows(self, columns: list[str], rows: list[dict[str, Any]]) -> str:
        self.artifacts_dir.mkdir(parents=True, exist_ok=True)
        art_id = f"D_{uuid4().hex[:10]}"
        path = self.artifacts_dir / f"{art_id}.json"
        payload = {"artifact_id": art_id, "columns": columns, "row_count": len(rows), "rows": rows}
        path.write_text(
            json.dumps(payload, indent=2, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        return art_id

    async def load_artifact(self, artifact_id: str) -> dict[str, Any] | None:
        path = self.artifacts_dir / f"{artifact_id}.json"
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding="utf-8"))
