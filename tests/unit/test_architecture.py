"""Layering rules: the pure engine (de_agent.agent) must not depend on the web layer."""

import ast
from pathlib import Path

import de_agent.agent

FORBIDDEN = ("fastapi", "starlette", "de_agent.api", "de_agent.storage", "de_agent.main")


def _imports(path: Path) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module)
    return names


def test_agent_has_no_web_layer_imports() -> None:
    agent_dir = Path(de_agent.agent.__file__).parent
    files = list(agent_dir.rglob("*.py"))
    assert files
    offenders = {
        f"{path.relative_to(agent_dir)}: {name}"
        for path in files
        for name in _imports(path)
        if any(name == bad or name.startswith(bad + ".") for bad in FORBIDDEN)
    }
    assert not offenders, sorted(offenders)
