import ast
from pathlib import Path

import pytest

from src.core.config.config import BASE_DIR, TOML_SETTINGS_PATH


@pytest.mark.case(id="ARCH-LAYOUT-001")
def test_config_lives_in_core_and_loads_toml_from_repository_root() -> None:
    root = Path(__file__).resolve().parents[3]
    assert root == BASE_DIR
    assert root / "config.toml" == TOML_SETTINGS_PATH
    assert (root / "src/core/config/__init__.py").is_file()
    assert not list((root / "src/config").glob("*.py"))
    assert not (root / "src/config.py").exists()
    for folder in ("src", "tests", "alembic"):
        for path in (root / folder).rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.ImportFrom):
                    assert not (node.module or "").startswith("src.config"), path
                elif isinstance(node, ast.Import):
                    assert not any(alias.name.startswith("src.config") for alias in node.names), (
                        path
                    )
