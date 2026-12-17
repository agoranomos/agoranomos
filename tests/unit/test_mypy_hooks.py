"""The hooks mypy of .pre-commit-config.yaml (ADR-0012): four runs of the settings of mypy in
pyproject.toml, in an environment of their own with the mypy and the pytest that the project
pins."""

import tomllib
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]


def mypy_hooks() -> list[dict]:
    config = yaml.safe_load((REPO_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8"))
    return [
        hook
        for repo in config["repos"]
        if repo["repo"] == "local"
        for hook in repo["hooks"]
        if hook["id"] == "mypy"
    ]


def test_the_hooks_install_the_mypy_and_the_pytest_that_the_project_pins():
    dev = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
        "dependency-groups"
    ]["dev"]
    pinned = sorted(item for item in dev if item.startswith(("mypy==", "pytest==")))
    assert len(pinned) == 2
    hooks = mypy_hooks()
    assert hooks
    for hook in hooks:
        assert sorted(hook["additional_dependencies"]) == pinned, hook.get("alias", hook["id"])


def test_the_hooks_check_the_code_and_the_three_folders_of_tests():
    entries = sorted(hook["entry"] for hook in mypy_hooks())
    assert entries == [
        "mypy",
        "mypy --no-check-untyped-defs --cache-dir .mypy_cache/smoke tests/smoke",
        "mypy --no-check-untyped-defs --cache-dir .mypy_cache/stack tests/stack",
        "mypy --no-check-untyped-defs --cache-dir .mypy_cache/unit tests/unit",
    ]
    settings = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert settings["tool"]["mypy"]["files"] == [
        "airflow/dags",
        "airflow/plugins",
        "metabase",
        "scripts",
    ]
