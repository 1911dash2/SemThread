"""AST static boundary check enforcing Hexagonal Architecture & Dependency Inversion Principle."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

SRC_ROOT = Path(__file__).resolve().parents[2] / "src" / "semthread"
STDLIB_NAMES = set(sys.stdlib_module_names) | {"typing_extensions"}


def _imported_top_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    mods: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_domain_layer_zero_infrastructure_dependencies() -> None:
    allowed_third_party = {"pydantic", "sqlglot"}
    violations: list[str] = []
    for py_file in (SRC_ROOT / "domain").rglob("*.py"):
        for mod in _imported_top_modules(py_file):
            root = mod.split(".")[0]
            if root in STDLIB_NAMES or root in allowed_third_party:
                continue
            if mod.startswith("semthread.domain"):
                continue
            violations.append(f"{py_file.name}: forbidden import '{mod}'")
    assert not violations, f"Domain DIP violations: {violations}"


def test_application_layer_depends_only_on_domain() -> None:
    allowed_third_party = {"pydantic", "sqlglot"}
    violations: list[str] = []
    for py_file in (SRC_ROOT / "application").rglob("*.py"):
        for mod in _imported_top_modules(py_file):
            root = mod.split(".")[0]
            if root in STDLIB_NAMES or root in allowed_third_party:
                continue
            if mod.startswith(("semthread.domain", "semthread.application")):
                continue
            violations.append(f"{py_file.name}: forbidden import '{mod}'")
    assert not violations, f"Application DIP violations: {violations}"


def test_orchestration_layer_depends_only_on_domain_and_application() -> None:
    allowed_third_party = {"pydantic"}
    violations: list[str] = []
    for py_file in (SRC_ROOT / "orchestration").rglob("*.py"):
        for mod in _imported_top_modules(py_file):
            root = mod.split(".")[0]
            if root in STDLIB_NAMES or root in allowed_third_party:
                continue
            if mod.startswith(("semthread.domain", "semthread.application", "semthread.orchestration")):
                continue
            violations.append(f"{py_file.name}: forbidden import '{mod}'")
    assert not violations, f"Orchestration DIP violations: {violations}"
