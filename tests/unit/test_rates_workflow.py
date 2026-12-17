"""The workflow Rates (.github/workflows/rates.yml) runs the smoke test of the three sources of the
rates against their real APIs, tests/smoke/test_rates_apis.py, every week, by hand and on a pull
request that changes what it watches. A path that a rename leaves out would never start it on a
pull request again, so every path that it watches exists, and every source of the rates is among
them."""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (REPO_ROOT / ".github/workflows/rates.yml").read_text(encoding="utf-8")
SOURCES = ("ecb.py", "bank_of_italy.py", "nbk.py")


def test_the_smoke_test_runs_on_a_schedule_by_hand_and_on_a_pull_request() -> None:
    triggers = WORKFLOW.split("\non:\n", 1)[1].split("\n\n", 1)[0]
    assert re.findall(r"^  ([a-z_]+):", triggers, re.MULTILINE) == [
        "pull_request",
        "schedule",
        "workflow_dispatch",
    ]


def test_every_path_that_the_workflow_watches_exists() -> None:
    paths = re.findall(r"^      - (\S+)$", WORKFLOW.split("\n  schedule:", 1)[0], re.MULTILINE)
    assert paths
    missing = [path for path in paths if not (REPO_ROOT / path.removesuffix("/**")).exists()]
    assert missing == []
    watched = {Path(path).name for path in paths}
    assert set(SOURCES) <= watched
    assert all(
        (REPO_ROOT / "airflow/dags/agoranomos_pipelines" / name).is_file() for name in SOURCES
    )


def test_only_a_scheduled_run_opens_an_issue() -> None:
    report = WORKFLOW.split("\n  report:\n", 1)[1]
    assert "if: ${{ failure() && github.event_name == 'schedule' }}" in report
    assert "tests/smoke" in WORKFLOW
    assert (REPO_ROOT / "tests/smoke/test_rates_apis.py").is_file()
