"""The skips of the stack tests, and the conditions of the jobs of the Stack workflow that allow
them (#529).

A stack test skips when what it checks is not there: the demo, server mode, a profile, a setting
or the tables of a run of the transform. A regression can make it skip as well, such as a run of
the transform that no longer builds the tables of ops that a test reads. So each skip names the
condition that explains it, one of CONDITIONS, through skip() or skipif() of this module, never
through pytest.skip or the marks skip and skipif themselves (tests/unit/test_stack_skips.py
checks). Each condition lists the jobs of the Stack workflow in which it holds, which may skip its
tests, and each of those jobs lists its conditions in the variable AGORANOMOS_STACK_CONDITIONS.

While that variable is set, a skip whose condition it does not list fails, and so does a skip that
names no condition, such as one that pytest makes itself; conftest.py also checks that the
conditions that .env shows are those that the variable lists (of_env). Without it, as in a run of
a contributor, a skip is a skip. A job that changes its setting between two runs of the tests,
such as the job with another AI setting, which runs them at the level off and then at answers,
counts as a job for each setting here, and sets the variable on each step that runs the tests. The
conditions that a new skip needs go here.
"""

import os
import re
from collections.abc import Mapping, Set
from dataclasses import dataclass
from typing import NoReturn

import pytest

VARIABLE = "AGORANOMOS_STACK_CONDITIONS"

# The jobs of the Stack workflow, by the job and, in local mode with the demo, the variant of
# Airflow: the architecture and the part of a job change none of its conditions. The job
# server-no-demo runs server mode without the demo (#532). The job ai-setting
# runs the tests at two settings of AI access, and counts as a job for each, by the level of AI
# access in Metabase: off, with the MCP server of the warehouse off, then answers, with that of
# Airflow off.
LOCAL = "local (local)"
CELERY = "local (celery)"
NO_DEMO = "no-demo"
SERVER = "server"
SERVER_NO_DEMO = "server-no-demo"
AI_OFF = "ai-setting (off)"
AI_ANSWERS = "ai-setting (answers)"
# The jobs that run the tests in the common AI setting, that of .env.example in local mode.
COMMON = (LOCAL, CELERY, NO_DEMO, SERVER, SERVER_NO_DEMO)
JOBS = (*COMMON, AI_OFF, AI_ANSWERS)


@dataclass(frozen=True)
class Condition:
    """What holds in a stack and explains a skip, and the jobs of the Stack workflow in which it
    holds, which list it in AGORANOMOS_STACK_CONDITIONS. A condition that no job lists explains a
    skip only in a run without the variable, as on a stack of a contributor."""

    description: str
    jobs: tuple[str, ...]


CONDITIONS: dict[str, Condition] = {
    "no-demo": Condition(
        "COMPOSE_PROFILES in .env does not list demo: no data of the fictional platforms",
        (NO_DEMO, SERVER_NO_DEMO),
    ),
    "local-mode": Condition(
        "COMPOSE_PROFILES in .env does not list server: no proxy",
        (LOCAL, CELERY, NO_DEMO, AI_OFF, AI_ANSWERS),
    ),
    "local-executor": Condition(
        "COMPOSE_FILE in .env does not list compose.celery.yaml: no broker and no worker",
        (LOCAL, NO_DEMO, SERVER, SERVER_NO_DEMO, AI_OFF, AI_ANSWERS),
    ),
    "no-ops": Condition(
        "COMPOSE_PROFILES in .env does not list ops: no backup service",
        (LOCAL, CELERY, NO_DEMO, AI_OFF, AI_ANSWERS),
    ),
    "no-ai-profile": Condition(
        "COMPOSE_PROFILES in .env does not list ai: no container of the MCP servers",
        (NO_DEMO, SERVER, SERVER_NO_DEMO),
    ),
    "warehouse-mcp-off": Condition(
        "WAREHOUSE_MCP in .env is not true: the role ai_reader cannot sign in",
        (SERVER, SERVER_NO_DEMO, AI_OFF),
    ),
    "airflow-mcp-on": Condition(
        "AIRFLOW_MCP in .env is true: the Airflow user ai exists", (LOCAL, CELERY, NO_DEMO, AI_OFF)
    ),
    "airflow-mcp-off": Condition(
        "AIRFLOW_MCP in .env is not true: no Airflow user ai",
        (SERVER, SERVER_NO_DEMO, AI_ANSWERS),
    ),
    "ai-access-on": Condition(
        "METABASE_AI_LEVEL in .env is not off: the MCP server of Metabase is on",
        (*COMMON, AI_ANSWERS),
    ),
    "ai-access-off": Condition(
        "METABASE_AI_LEVEL in .env is off or unset: the MCP server of Metabase is off", (AI_OFF,)
    ),
    "opt-in": Condition(
        "the test runs only when a variable of the command asks for it (AGORANOMOS_PROFILE, "
        "AGORANOMOS_UPGRADE, AGORANOMOS_ROUNDTRIP, AGORANOMOS_RESTORE_TESTS or "
        "AGORANOMOS_AI_LEVELS), and this run of pytest does not",
        COMMON,
    ),
    "no-transform-yet": Condition(
        "no load and run of the transform has built the model and the tables of ops yet, as on a "
        "stack with core alone before its first load: every job has such a run before its tests",
        (),
    ),
    "own-settings": Condition(
        "a setting in .env differs from what the jobs set: the alerts, the short cycle of the "
        "demo, the rules of passwords, IPv6 or the reporting currency",
        (),
    ),
    "own-data": Condition(
        "the stack holds what a new stack of a job does not: an overrides file of the metadata, "
        "backups from before its start, or a raw table of a real bank",
        (),
    ),
    "previous-release": Condition(
        "the previous release, before an upgrade, has nothing of what the test checks", ()
    ),
}

# The conditions that .env shows: of_env gives them, and conftest.py checks that a job lists those
# that hold in it and no other of them.
FROM_ENV = frozenset(
    {
        "no-demo",
        "local-mode",
        "local-executor",
        "no-ops",
        "no-ai-profile",
        "warehouse-mcp-off",
        "airflow-mcp-on",
        "airflow-mcp-off",
        "ai-access-on",
        "ai-access-off",
    }
)

# The condition at the start of the reason of a skip, as reason() writes it.
TAGGED = re.compile(r"^\[([a-z0-9-]+)\] ")


def reason(condition: str, text: str) -> str:
    """The reason of a skip: its condition in brackets, then the text."""
    if condition not in CONDITIONS:
        raise ValueError(f"{condition!r} is no condition of tests/stack/skips.py")
    return f"[{condition}] {text}"


def skip(condition: str, text: str) -> NoReturn:
    """Skip a test, in its body or in a fixture, for a condition of CONDITIONS."""
    pytest.skip(reason(condition, text))


def skipif(when: bool, condition: str, text: str) -> pytest.MarkDecorator:
    """The mark that skips a test while when is true, for a condition of CONDITIONS."""
    return pytest.mark.skipif(when, reason=reason(condition, text))


def of_env(
    profiles: Set[str], variant: str, settings: Mapping[str, str], ai_level: str
) -> set[str]:
    """The conditions of FROM_ENV that hold on a stack: the profiles of COMPOSE_PROFILES, the
    variant of Airflow, the settings of .env and the level of AI access in Metabase."""
    airflow_mcp = settings.get("AIRFLOW_MCP") == "true"
    holds = {
        "no-demo": "demo" not in profiles,
        "local-mode": "server" not in profiles,
        "local-executor": variant != "celery",
        "no-ops": "ops" not in profiles,
        "no-ai-profile": "ai" not in profiles,
        "warehouse-mcp-off": settings.get("WAREHOUSE_MCP") != "true",
        "airflow-mcp-on": airflow_mcp,
        "airflow-mcp-off": not airflow_mcp,
        "ai-access-on": ai_level != "off",
        "ai-access-off": ai_level == "off",
    }
    assert set(holds) == FROM_ENV
    return {name for name, held in holds.items() if held}


def listed(environ: Mapping[str, str] = os.environ) -> frozenset[str] | None:
    """The conditions that AGORANOMOS_STACK_CONDITIONS lists, or None when it is not set."""
    value = environ.get(VARIABLE)
    if value is None:
        return None
    names = frozenset(value.split())
    unknown = sorted(names - CONDITIONS.keys())
    if unknown:
        raise pytest.UsageError(
            f"{VARIABLE} lists {unknown}: no conditions of tests/stack/skips.py"
        )
    return names


def check_env(names: Set[str], shown: Set[str]) -> None:
    """Stop when the conditions that a job lists differ from those that .env shows."""
    missing, extra = sorted(shown - names), sorted((names & FROM_ENV) - shown)
    problems = [f"leaves out {missing}, which .env shows"] if missing else []
    problems += [f"lists {extra}, which .env does not show"] if extra else []
    if problems:
        raise pytest.UsageError(f"{VARIABLE} does not match .env: it {', and '.join(problems)}")


def unexpected(report: pytest.TestReport | pytest.CollectReport, names: Set[str]) -> str | None:
    """Why a skip fails a run that lists the conditions names, or None when the report is no
    skip, an expected failure, or a skip for one of them."""
    if not report.skipped or hasattr(report, "wasxfail"):
        return None
    longrepr = report.longrepr
    text = (longrepr[2] if isinstance(longrepr, tuple) else str(longrepr)).removeprefix("Skipped: ")
    found = TAGGED.match(text)
    if found and found[1] in names:
        return None
    if found:
        jobs = CONDITIONS[found[1]].jobs if found[1] in CONDITIONS else ()
        why = f"its condition {found[1]} is not one of them: the jobs {list(jobs)} list it"
    else:
        why = "it names no condition"
    return (
        f"an unexpected skip: {text}\n{VARIABLE} lists the conditions {sorted(names)} of the job, "
        f"and {why} (tests/stack/skips.py)"
    )


class Check:
    """The plugin that fails an unexpected skip, while AGORANOMOS_STACK_CONDITIONS is set."""

    def __init__(self, names: Set[str]) -> None:
        self.names = frozenset(names)

    def fail(self, report: pytest.TestReport | pytest.CollectReport) -> None:
        problem = unexpected(report, self.names)
        if problem:
            report.outcome = "failed"
            report.longrepr = problem

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item: pytest.Item, call: pytest.CallInfo[None]):
        report = yield
        self.fail(report)
        return report

    @pytest.hookimpl(wrapper=True)
    def pytest_make_collect_report(self, collector: pytest.Collector):
        report = yield
        self.fail(report)
        return report

    def pytest_report_header(self) -> str:
        names = " ".join(sorted(self.names)) or "no condition"
        return f"{VARIABLE}: a skip passes only for {names}"


def register(
    config: pytest.Config, environ: Mapping[str, str] = os.environ
) -> frozenset[str] | None:
    """Fail the unexpected skips of the run while AGORANOMOS_STACK_CONDITIONS is set, and return
    the conditions that it lists, or None."""
    names = listed(environ)
    if names is not None:
        config.pluginmanager.register(Check(names), "agoranomos-skips")
    return names
