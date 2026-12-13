import platform
from pathlib import Path

import pytest
import skips
import stack_helpers
from airflow_api import is_busy, is_paused, pause, unpause, wait_for_dag
from parts import EVERY_JOB, GROUPS, PARTS, files_of_a_part
from services import DEMO, SERVER
from stack_helpers import (
    NamesOnly,
    Secret,
    SecretHeaders,
    active_profiles,
    active_variant,
    ai_level,
    http_json,
    load_env,
    read_env,
    wait_for,
)

# The daily load of the demo and its short cycle of the current day, which the first start
# unpauses (ADR-0051).
DAILY = "agoranomos_demo_daily"
INTRADAY = "agoranomos_demo_intraday"


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--part",
        type=int,
        choices=range(len(PARTS) + 1),
        metavar="N",
        help="run the files of part N of the stack tests and test_compose.py (parts.py), as each "
        "job of the Stack workflow on main does, or with 0 what the job of a pull request runs "
        "for the combination of this stack",
    )


def pytest_configure(config: pytest.Config) -> None:
    """While AGORANOMOS_STACK_CONDITIONS is set, as each job of the Stack workflow sets it, fail a
    skip whose condition it does not list (skips.py), after a check that it lists the conditions
    that .env shows. Without it, as on a stack of a contributor, a skip is a skip."""
    names = skips.register(config)
    path = stack_helpers.REPO_ROOT / ".env"
    if names is not None and path.exists():
        shown = skips.of_env(active_profiles(), active_variant(), read_env(path), ai_level())
        skips.check_env(names, shown)


def selected_part(config: pytest.Config) -> int | None:
    # None also when this file is not a conftest.py that pytest reads before the command line, as
    # when pytest collects tests/stack from a directory above it, and so has no --part.
    return config.getoption("part", default=None)


# The names that platform.machine() gives the two architectures of the stack (ADR-0010): Linux
# says x86_64 and aarch64, macOS x86_64 and arm64.
ARCHITECTURES = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}


def combination() -> tuple[str, str, str]:
    """The mode, the architecture and the variant of the stack of the checkout, as
    parts.PULL_REQUEST names them: the mode and the variant from .env, the architecture of this
    machine, which the images of the stack are built for."""
    machine = platform.machine()
    if machine.lower() not in ARCHITECTURES:
        raise pytest.UsageError(f"--part 0: the stack has no images for the architecture {machine}")
    return ("server" if SERVER else "local", ARCHITECTURES[machine.lower()], active_variant())


@pytest.fixture(scope="session")
def env() -> dict[str, str]:
    # pytest prints the arguments of a failed test, and this is one of them: load_env makes the
    # dict print its names only, and its secrets Secret values that print nothing.
    path = stack_helpers.REPO_ROOT / ".env"
    if not path.exists():
        pytest.fail("there is no .env: start the stack with ./agoranomos up first")
    return load_env(path)


@pytest.fixture(scope="session")
def airflow_url(env):
    return f"http://127.0.0.1:{env.get('AIRFLOW_PORT') or '8080'}"


@pytest.fixture(scope="session")
def token(env, airflow_url):
    status, body = http_json(
        "POST",
        f"{airflow_url}/auth/token",
        {"username": "admin", "password": env["AIRFLOW_ADMIN_PASSWORD"]},
    )
    assert status in (200, 201), body
    # pytest prints the arguments of a failed test and of the function that failed: see Secret.
    return Secret(body["access_token"])


@pytest.fixture(scope="session")
def daily_load_paused(airflow_url, token):
    """The daily load of the demo and its short cycle of the current day, paused from the first
    module that asks for them, in its pytestmark, to the end of the tests, and then as they were.
    Their schedules could start a run, and the transform after it, in the middle of a test that
    counts runs or compares the warehouse with the demo generator: the tests of the daily load
    and of the short cycle run them themselves. A run that is queued or running ends first, as a
    paused DAG starts none. Not autouse: test_helpers.py runs this file with tests of its own,
    which have a token of their own and no stack. With --part, a_part_pauses_the_daily_load asks
    for it before the first test."""
    if not DEMO:
        yield
        return
    paused = {}
    for dag_id in (DAILY, INTRADAY):
        wait_for_dag(airflow_url, token, dag_id)
        paused[dag_id] = is_paused(airflow_url, token, dag_id)
        if not paused[dag_id]:
            wait_for(
                lambda dag_id=dag_id: not is_busy(airflow_url, token, dag_id),
                900,
                interval=5,
                message=f"the runs of {dag_id} did not end",
            )
            pause(airflow_url, token, dag_id)
    yield
    for dag_id, was_paused in paused.items():
        if not was_paused:
            unpause(airflow_url, token, dag_id)


@pytest.fixture(scope="session", autouse=True)
def a_part_pauses_the_daily_load(request):
    """With --part, as the jobs of the Stack workflow run the tests, the daily load of the demo is
    paused from the first test of the part. A run of every file has it paused from its first test
    too, as its first module, test_advertising.py, asks for it, so the modules after that one that
    do not ask for it run with it paused as well; in a part, such a module can come first. Without
    --part, as in test_helpers.py, this does nothing."""
    if selected_part(request.config) is not None:
        request.getfixturevalue("daily_load_paused")


@pytest.fixture(scope="session")
def metabase_url(env):
    return f"http://127.0.0.1:{env.get('METABASE_PORT') or '3000'}"


@pytest.fixture(scope="session")
def session(env, metabase_url):
    """The headers that sign a request to Metabase in as the admin."""
    # The password goes in the body of the request and nowhere else; a failure prints the status.
    status, body = http_json(
        "POST",
        f"{metabase_url}/api/session",
        {
            "username": env.get("AGORANOMOS_ADMIN_EMAIL") or "admin@example.com",
            "password": env["METABASE_ADMIN_PASSWORD"],
        },
    )
    assert status == 200, f"the admin could not sign in: HTTP {status}"
    return SecretHeaders({"X-Metabase-Session": Secret(body["id"])})


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """With --part, keep the tests of the files that it selects (parts.py), and stop when a test
    file of tests/stack is in no group, which would run in no job of the Stack workflow.

    Skip the tests of the mark demo while .env does not list the demo profile (pyproject.toml):
    they read the data of the fictional platforms or the content of the demo in Metabase, which the
    first start makes with the profile. The job of CI without the demo leaves them out with
    -m "not demo"."""
    part = selected_part(config)
    if part is not None:
        here = Path(__file__).parent
        listed = {name for files in (*GROUPS, EVERY_JOB) for name in files}
        unlisted = sorted({i.path.name for i in items if i.path.parent == here} - listed)
        if unlisted:
            raise pytest.UsageError(f"tests/stack/parts.py puts {unlisted} in no group")
        chosen = files_of_a_part(part, combination() if part == 0 else None)
        others = [i for i in items if i.path.parent == here and i.path.name not in chosen]
        if others:
            config.hook.pytest_deselected(items=others)
            left_out = set(map(id, others))
            items[:] = [i for i in items if id(i) not in left_out]
    if DEMO:
        return
    skip = skips.skipif(
        True, "no-demo", "the demo is off: COMPOSE_PROFILES in .env does not list demo"
    )
    for item in items:
        if item.get_closest_marker("demo"):
            item.add_marker(skip)


def pytest_assertrepr_compare(op: str, left: object, right: object) -> list[str] | None:
    """Explain a failed comparison that holds a Secret or a NamesOnly dict without showing a value.

    For two strings, pytest prints a diff of their contents, and for "not in" the text that holds
    the term: with a Secret on one side that would put its value into the report. For == of two
    dicts it prints the items that differ, values included, so a comparison with a NamesOnly dict,
    such as a rendered service or its environment, names the keys that differ, never their values.
    Every other comparison with a NamesOnly dict prints it with its repr, which holds names only.
    """
    if isinstance(left, Secret) or isinstance(right, Secret):
        return [f"a comparison with a Secret ({op}) failed: pytest does not show its value"]
    if op == "==" and (isinstance(left, NamesOnly) or isinstance(right, NamesOnly)):
        explanation = [f"a comparison with names only ({op}) failed: pytest does not show values"]
        if isinstance(left, dict) and isinstance(right, dict):
            differ = [key for key in left.keys() & right.keys() if left[key] != right[key]]
            explanation += [
                f"keys on the left only: {sorted(map(str, left.keys() - right.keys()))}",
                f"keys on the right only: {sorted(map(str, right.keys() - left.keys()))}",
                f"keys whose values differ: {sorted(map(str, differ))}",
            ]
        return explanation
    return None
