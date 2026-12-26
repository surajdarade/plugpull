"""AST-based discovery of literal PlugPull failpoint call sites."""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True, order=True)
class DynamicFailpointReference:
    path: str
    line: int


@dataclass(frozen=True, slots=True)
class FailpointCatalog:
    """Discovered failpoint names and call sites for a source tree."""

    points: tuple[str, ...]
    files_scanned: tuple[str, ...]
    dynamic_references: tuple[DynamicFailpointReference, ...]

    @classmethod
    def scan(cls, root: str | Path) -> FailpointCatalog:
        root_path = Path(root)
        if not root_path.exists():
            raise FileNotFoundError(root_path)
        paths = [root_path] if root_path.is_file() else sorted(root_path.rglob("*.py"))
        names: set[str] = set()
        scanned: list[str] = []
        dynamic: list[DynamicFailpointReference] = []

        for path in paths:
            if any(part in {"__pycache__", ".venv", "venv", ".tox"} for part in path.parts):
                continue
            try:
                source = path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                raise RuntimeError(f"Cannot read Python source {path}: {exc}") from exc
            tree = ast.parse(source, filename=str(path))
            scanned.append(str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call) or not _is_fp_call(node.func):
                    continue
                if not node.args:
                    dynamic.append(DynamicFailpointReference(str(path), node.lineno))
                    continue
                first = node.args[0]
                if isinstance(first, ast.Constant) and isinstance(first.value, str):
                    names.add(first.value)
                else:
                    dynamic.append(DynamicFailpointReference(str(path), node.lineno))

        return cls(
            points=tuple(sorted(names)),
            files_scanned=tuple(scanned),
            dynamic_references=tuple(sorted(dynamic)),
        )

    def missing_from(self, configured_points: set[str] | frozenset[str]) -> tuple[str, ...]:
        """Return source points not represented by exact or wildcard plan names."""
        missing: list[str] = []
        for point in self.points:
            if point in configured_points:
                continue
            if any(_wildcard_covers(pattern, point) for pattern in configured_points):
                continue
            missing.append(point)
        return tuple(missing)


def _is_fp_call(function: ast.expr) -> bool:
    if isinstance(function, ast.Name):
        return function.id == "fp"
    if isinstance(function, ast.Attribute):
        return function.attr == "fp"
    return False


def _wildcard_covers(pattern: str, point: str) -> bool:
    if not pattern.endswith(".*"):
        return False
    prefix = pattern[:-1]
    return point.startswith(prefix) and len(point) > len(prefix)
