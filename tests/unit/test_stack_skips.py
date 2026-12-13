"""The skips of the stack tests (tests/stack/skips.py, #529): each names a condition, and each job
of the Stack workflow lists in AGORANOMOS_STACK_CONDITIONS the conditions that hold in it, those
that CONDITIONS gives it. While the variable is set, a skip for another condition, or for none,
fails; without it, as on a stack of a contributor, a skip is a skip. The runs of pytest below use
the module on tests of their own, with no stack."""

import ast
import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
STACK = REPO_ROOT / "tests" / "stack"
WORKFLOW = (REPO_ROOT / ".github/workflows/stack.yml").read_text(encoding="utf-8")


def load(name: str):
    spec = importlib.util.spec_from_file_location(f"stack_{name}", STACK / f"{name}.py")
    assert spec
    assert spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


skips = load("skips")
helpers = load("stack_helpers")


def job(name: str) -> str:
    """The lines of a job of the workflow, up to the next job."""
    block = WORKFLOW.split(f"\n  {name}:\n", 1)[1]
    return re.split(r"^  [a-z][a-z-]*:$", block, maxsplit=1, flags=re.MULTILINE)[0]


def steps(block: str) -> list[str]:
    """The steps of a job, each from its dash."""
    return block.split("\n      - ")[1:]


def listed_in_workflow() -> dict[str, set[str]]:
    """The conditions that each job of the workflow lists, with the expression of the variant of
    the job local worked out for each variant. The job ai-setting lists them on each step that runs
    the tests, a job for each level of AI access that the name of the step gives."""
    found: dict[str, set[str]] = {}
    for step in steps(job("ai-setting")):
        values = re.findall(r"^          AGORANOMOS_STACK_CONDITIONS: (.*)$", step, re.MULTILINE)
        if not values:
            continue
        [value] = values
        [level] = re.findall(r"^name: .* the level (\w+)$", step, re.MULTILINE)
        names = set(value.split())
        name = f"ai-setting ({level})"
        assert found.setdefault(name, names) == names, f"the steps of {name} list other conditions"
    assert "AGORANOMOS_STACK_CONDITIONS" not in job("ai-setting").split("steps:", 1)[0]
    for name in ("local", "no-demo", "server", "server-no-demo"):
        [value] = re.findall(r"^      AGORANOMOS_STACK_CONDITIONS: (.*)$", job(name), re.MULTILINE)
        expressions = re.findall(
            r"\$\{\{ matrix\.variant == '(\w+)' && '([\w-]+)' \|\| '' }}", value
        )
        plain = set(re.sub(r"\$\{\{.*?}}", "", value).split())
        if name == "local":
            for variant in ("local", "celery"):
                extra = {words for when, words in expressions if when == variant}
                found[f"local ({variant})"] = plain | extra
        else:
            assert not expressions, name
            found[name] = plain
    return found


def test_each_job_lists_the_conditions_that_skips_gives_it() -> None:
    listed = listed_in_workflow()
    assert set(listed) == set(skips.JOBS)
    for name, names in listed.items():
        given = {c for c, condition in skips.CONDITIONS.items() if name in condition.jobs}
        assert names == given, name
    for condition in skips.CONDITIONS.values():
        assert set(condition.jobs) <= set(skips.JOBS)


# The .env of each job, after ./agoranomos init and the steps of the job before the stack starts:
# the profiles, the variant and the switches of the MCP servers. init --server takes out the
# profile ai and turns both switches off.
EXAMPLE = helpers.read_env(REPO_ROOT / ".env.example")
PROFILES = set(EXAMPLE["COMPOSE_PROFILES"].split(","))
SERVER_SETTINGS = EXAMPLE | {"WAREHOUSE_MCP": "false", "AIRFLOW_MCP": "false"}
# The job ai-setting sets the level off and the switch of the warehouse off with ./agoranomos ai
# before its first start, and then the level answers, which takes the default level down to it, the
# switch of the warehouse on and that of Airflow off; the ai profile stays in both.
AI_OFF_SETTINGS = EXAMPLE | {"METABASE_AI_LEVEL": "off", "METABASE_MCP": "false"}
AI_OFF_SETTINGS |= {"WAREHOUSE_MCP": "false"}
AI_ANSWERS_SETTINGS = EXAMPLE | {"METABASE_AI_LEVEL": "answers"}
AI_ANSWERS_SETTINGS |= {"METABASE_AI_DEFAULT_LEVEL": "answers", "AIRFLOW_MCP": "false"}
ENVS = {
    "local (local)": (PROFILES, "local", EXAMPLE),
    "local (celery)": (PROFILES, "celery", EXAMPLE),
    "no-demo": ({"core"}, "local", EXAMPLE),
    "server": ((PROFILES - {"ai"}) | {"server", "ops"}, "local", SERVER_SETTINGS),
    "server-no-demo": ({"core", "server", "ops"}, "local", SERVER_SETTINGS),
    "ai-setting (off)": (PROFILES, "local", AI_OFF_SETTINGS),
    "ai-setting (answers)": (PROFILES, "local", AI_ANSWERS_SETTINGS),
}


@pytest.mark.parametrize("name", skips.JOBS)
def test_the_conditions_of_a_job_are_those_that_its_env_shows(name) -> None:
    profiles, variant, settings = ENVS[name]
    shown = skips.of_env(profiles, variant, settings, settings["METABASE_AI_LEVEL"])
    names = listed_in_workflow()[name]
    skips.check_env(names, shown)
    assert names & skips.FROM_ENV == shown


def test_a_list_that_differs_from_env_stops_the_run() -> None:
    shown = skips.of_env({"core", "demo"}, "local", {}, "off")
    with pytest.raises(pytest.UsageError, match=r"leaves out \['ai-access-off'"):
        skips.check_env(shown - {"ai-access-off"}, shown)
    with pytest.raises(pytest.UsageError, match=r"lists \['no-demo'\], which .env does not"):
        skips.check_env(shown | {"no-demo", "opt-in"}, shown)
    skips.check_env(shown | {"opt-in", "own-data"}, shown)


def test_an_unknown_condition_is_refused() -> None:
    with pytest.raises(ValueError, match="no condition"):
        skips.reason("no-such-condition", "a reason")
    with pytest.raises(pytest.UsageError, match="no-such-condition"):
        skips.listed({skips.VARIABLE: "no-ops no-such-condition"})
    assert skips.listed({}) is None
    assert skips.listed({skips.VARIABLE: ""}) == frozenset()


SKIPPING = {
    ("pytest", "skip"),
    ("pytest", "importorskip"),
    ("mark", "skip"),
    ("mark", "skipif"),
}


def test_every_skip_of_the_stack_tests_names_a_condition() -> None:
    """Each skip goes through skips.skip or skips.skipif with a condition of CONDITIONS, written
    where the skip is, and none through pytest itself."""
    used = set()
    for path in sorted(STACK.glob("*.py")):
        if path.name == "skips.py":
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name | ast.Attribute):
                owner = node.value.id if isinstance(node.value, ast.Name) else node.value.attr
                assert (owner, node.attr) not in SKIPPING, f"{path.name}:{node.lineno}"
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "skips"
                and node.func.attr in {"skip", "skipif"}
            ):
                position = {"skip": 0, "skipif": 1}[node.func.attr]
                condition = node.args[position]
                assert isinstance(condition, ast.Constant), f"{path.name}:{node.lineno}"
                assert condition.value in skips.CONDITIONS, f"{path.name}:{node.lineno}"
                used.add(condition.value)
    # Every condition explains a skip of the tests.
    assert used == set(skips.CONDITIONS)


CONFTEST = f"""
import sys

sys.path.insert(0, {str(STACK)!r})
import skips


def pytest_configure(config):
    skips.register(config)


def pytest_runtest_logreport(report):
    with open("outcomes.txt", "a", encoding="utf-8") as out:
        out.write(f"{{report.nodeid.split('::')[-1]}} {{report.outcome}}\\n")
"""

TESTS = """
import pytest
import skips


@pytest.fixture
def ops():
    skips.skip("no-ops", "the ops profile is off")


def test_passes():
    pass


def test_skips_for_a_listed_condition():
    skips.skip("no-ops", "the ops profile is off")


@skips.skipif(True, "no-ops", "the ops profile is off")
def test_is_marked_to_skip_for_a_listed_condition():
    pass


@skips.skipif(False, "no-demo", "the demo is off")
def test_is_marked_to_skip_for_a_condition_that_does_not_hold():
    pass


def test_needs_a_fixture_that_skips_for_a_listed_condition(ops):
    pass


def test_skips_for_a_condition_that_the_run_does_not_list():
    skips.skip("no-transform-yet", "no run of the transform built the tables")


@skips.skipif(True, "no-demo", "the demo is off")
def test_is_marked_to_skip_for_a_condition_that_the_run_does_not_list():
    pass


def test_skips_with_no_condition():
    pytest.skip("for no reason that a job gives")


@pytest.mark.parametrize("value", [])
def test_has_no_parameters(value):
    pass


@pytest.mark.xfail(reason="an expected failure", strict=True)
def test_fails_as_expected():
    raise AssertionError
"""


def run(tmp_path: Path, conditions: str | None) -> tuple[subprocess.CompletedProcess, dict]:
    """A run of pytest on TESTS, and the outcome of each test: failed when a phase failed, or else
    skipped when one skipped."""
    (tmp_path / "conftest.py").write_text(CONFTEST, encoding="utf-8")
    (tmp_path / "test_skips.py").write_text(TESTS, encoding="utf-8")
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    env = {
        k: v for k, v in os.environ.items() if k != skips.VARIABLE and not k.startswith("PYTEST")
    }
    if conditions is not None:
        env[skips.VARIABLE] = conditions
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-p", "no:xdist", "-rA"],
        cwd=tmp_path,
        env=env | {"PYTHONDONTWRITEBYTECODE": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    phases: dict[str, set[str]] = {}
    path = tmp_path / "outcomes.txt"
    for line in path.read_text(encoding="utf-8").splitlines() if path.exists() else []:
        name, outcome = line.split()
        phases.setdefault(name.split("[")[0], set()).add(outcome)
    outcomes = {
        name: next(o for o in ("failed", "skipped", "passed") if o in found)
        for name, found in phases.items()
    }
    return result, outcomes


def test_a_run_with_the_conditions_of_a_job_fails_a_skip_that_they_do_not_explain(tmp_path):
    result, outcomes = run(tmp_path, "no-ops opt-in")
    assert outcomes == {
        "test_passes": "passed",
        "test_skips_for_a_listed_condition": "skipped",
        "test_is_marked_to_skip_for_a_listed_condition": "skipped",
        "test_is_marked_to_skip_for_a_condition_that_does_not_hold": "passed",
        "test_needs_a_fixture_that_skips_for_a_listed_condition": "skipped",
        "test_skips_for_a_condition_that_the_run_does_not_list": "failed",
        "test_is_marked_to_skip_for_a_condition_that_the_run_does_not_list": "failed",
        "test_skips_with_no_condition": "failed",
        "test_has_no_parameters": "failed",
        # An expected failure reports as a skip, and stays one.
        "test_fails_as_expected": "skipped",
    }, result.stdout
    assert result.returncode == 1
    assert "AGORANOMOS_STACK_CONDITIONS: a skip passes only for no-ops opt-in" in result.stdout
    assert "an unexpected skip: [no-transform-yet] no run of the transform" in result.stdout
    jobs = "['no-demo', 'server-no-demo']"
    assert f"its condition no-demo is not one of them: the jobs {jobs} list it" in result.stdout
    assert "it names no condition" in result.stdout


def test_a_run_without_the_variable_keeps_every_skip(tmp_path):
    result, outcomes = run(tmp_path, None)
    assert "failed" not in outcomes.values(), result.stdout
    assert outcomes["test_skips_with_no_condition"] == "skipped"
    assert outcomes["test_skips_for_a_condition_that_the_run_does_not_list"] == "skipped"
    assert result.returncode == 0, result.stdout
    assert skips.VARIABLE not in result.stdout


def test_a_run_whose_variable_lists_an_unknown_condition_stops(tmp_path):
    result, outcomes = run(tmp_path, "no-ops not-a-condition")
    assert outcomes == {}
    assert result.returncode == pytest.ExitCode.USAGE_ERROR
    assert "not-a-condition" in result.stderr
