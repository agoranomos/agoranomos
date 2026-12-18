"""./agoranomos update (#504): it stops the services that run the files of the checkout, moves the
checkout to a release, or a branch to its remote branch, and runs the init and the up of the new
release, so that no service of the old release runs the files of the new one.

The checkout of the cli fixture becomes a git clone of a repository of three releases: v0.9.0 and
v1.0.0 with the script of this checkout, and v1.1.0 with a stand-in for the script of a new
release, which logs its calls into the log of the docker stand-in, adds a line to .env in its init
when FAKE_NEW_INIT_ADDS is set, and exits with FAKE_NEW_INIT_EXIT and FAKE_NEW_UP_EXIT. The clone
starts at v1.0.0, whose script runs update.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]

NEW_SCRIPT = r"""#!/bin/sh
printf 'new release: %s\n' "$*" >> "$FAKE_LOG"
root=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
case "$1" in
  init)
    [ -z "${FAKE_NEW_INIT_ADDS:-}" ] || printf '%s\n' "$FAKE_NEW_INIT_ADDS" >> "$root/.env"
    exit "${FAKE_NEW_INIT_EXIT:-0}"
    ;;
  up) exit "${FAKE_NEW_UP_EXIT:-0}" ;;
esac
"""

# The services of a stack in local mode with the demo, as docker compose config --services lists
# them, and those that the other profiles and the CeleryExecutor add.
LOCAL = (
    "warehouse-db platform-db db-init airflow-init airflow-apiserver airflow-scheduler "
    "airflow-dag-processor airflow-triggerer metabase metadata-export marts-init metabase-init "
    "demo-init"
)
EVERY = f"{LOCAL} broker airflow-worker ai proxy backup"
STOPPED_IN_LOCAL_MODE = (
    "compose stop airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer"
)
RUNNING = "warehouse-db|running|healthy|\nplatform-db|running|healthy|\nmetabase|running|healthy|\n"


def git(root: Path, *args: str) -> str:
    """git in root, without the configuration of the person who runs the tests."""
    return subprocess.run(
        ["git", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *args],
        cwd=root,
        env={
            "PATH": os.environ["PATH"],
            "HOME": str(root),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def commit(root: Path, tag: str | None, files: dict[str, str]) -> None:
    for name, text in files.items():
        (root / name).write_text(text, encoding="utf-8")
        if name == "agoranomos":
            (root / name).chmod(0o755)
    git(root, "add", "--all")
    git(root, "commit", "--quiet", "-m", tag or "a commit")
    if tag:
        git(root, "tag", tag)


@pytest.fixture
def upstream(cli, tmp_path: Path) -> Path:
    """The repository that the clone fetches from, with the releases v0.9.0, v1.0.0 and v1.1.0."""
    root = tmp_path / "upstream"
    root.mkdir()
    git(root, "init", "--quiet", "--initial-branch=main")
    script = (cli.root / "agoranomos").read_text(encoding="utf-8")
    example = (cli.root / ".env.example").read_text(encoding="utf-8")
    commit(root, "v0.9.0", {"agoranomos": script, ".env.example": example})
    commit(root, "v1.0.0", {"README.md": "v1.0.0\n"})
    commit(root, "v1.1.0", {"agoranomos": NEW_SCRIPT, "added.txt": "new\n"})
    return root


@pytest.fixture
def clone(cli, upstream: Path) -> Path:
    """The checkout of the cli fixture as a clone of upstream at v1.0.0, with the .env of its init,
    and its branch main at v1.0.0, behind origin/main."""
    root = cli.root
    git(root, "init", "--quiet", "--initial-branch=main")
    git(root, "remote", "add", "origin", str(upstream))
    git(root, "fetch", "--quiet", "--tags", "origin")
    git(root, "checkout", "--quiet", "--force", "-B", "main", "v1.0.0")
    git(root, "branch", "--quiet", "--set-upstream-to=origin/main", "main")
    git(root, "checkout", "--quiet", "--detach", "v1.0.0")
    assert cli.run("init").returncode == 0
    return root


def head(root: Path) -> str:
    return git(root, "rev-parse", "HEAD")


def commit_of(root: Path, ref: str) -> str:
    return git(root, "rev-parse", f"{ref}^{{commit}}")


def calls(cli) -> list[str]:
    return [line for line in cli.docker_calls() if "compose stop" in line or "new release" in line]


def update(cli, *args: str, **fake: str):
    fake = {"FAKE_SERVICES": LOCAL, "FAKE_PS_FILE": str(cli.root.parent / "ps.txt"), **fake}
    Path(fake["FAKE_PS_FILE"]).write_text(fake.pop("PS", RUNNING), encoding="utf-8")
    return cli.run("update", *args, **fake)


def test_update_stops_the_services_moves_to_the_tag_and_runs_init_and_up_of_it(cli, clone):
    result = update(cli, "v1.1.0")
    assert result.returncode == 0, result.stderr
    assert head(clone) == commit_of(clone, "v1.1.0")
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init", "new release: up"]
    assert "The databases and Metabase keep running." in result.stdout
    assert "The checkout is at v1.1.0" in result.stdout
    # A tag leaves the checkout at it, on no branch, as git checkout <tag> does.
    assert git(clone, "status", "--short", "--branch").startswith("## HEAD (no branch)")


def test_update_stops_every_service_that_mounts_the_checkout_and_no_other(cli, clone):
    result = update(cli, "v1.1.0", FAKE_SERVICES=EVERY)
    assert result.returncode == 0, result.stderr
    assert calls(cli)[0] == (f"{STOPPED_IN_LOCAL_MODE} airflow-worker ai backup")


def test_update_passes_force_to_up_and_the_exit_code_of_up_on(cli, clone):
    result = update(cli, "v1.1.0", "--force", FAKE_NEW_UP_EXIT="5")
    assert result.returncode == 5
    assert calls(cli)[-1] == "new release: up --force"


def test_update_leaves_the_start_to_up_when_init_changes_the_env(cli, clone):
    before = cli.env_path.read_text(encoding="utf-8")
    result = update(cli, "v1.1.0", FAKE_NEW_INIT_ADDS="NEW_SETTING=1")
    assert result.returncode == 10, result.stderr
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init"]
    assert head(clone) == commit_of(clone, "v1.1.0")
    assert cli.env_path.read_text(encoding="utf-8") == before + "NEW_SETTING=1\n"
    assert "init changed .env" in result.stdout
    last = result.stdout.rstrip()
    assert last.endswith("Then run ./agoranomos up, which starts the new release.")


def test_update_with_yes_goes_on_to_up_when_init_changes_the_env(cli, clone):
    result = update(cli, "v1.1.0", "--yes", "--force", FAKE_NEW_INIT_ADDS="NEW_SETTING=1")
    assert result.returncode == 0, result.stderr
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init", "new release: up --force"]


def test_update_stops_when_the_init_of_the_new_release_fails(cli, clone):
    result = update(cli, "v1.1.0", FAKE_NEW_INIT_EXIT="1")
    assert result.returncode == 1
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init"]
    assert "run ./agoranomos up" in result.stderr.splitlines()[-1]


def test_update_fetches_a_release_that_the_clone_lacks(cli, clone, upstream):
    commit(upstream, "v1.2.0", {"later.txt": "later\n"})
    assert git(clone, "tag", "--list", "v1.2.0") == ""
    result = update(cli, "v1.2.0")
    assert result.returncode == 0, result.stderr
    assert head(clone) == commit_of(upstream, "v1.2.0")


def test_update_at_the_tag_already_stops_the_services_and_runs_up(cli, clone):
    git(clone, "tag", "v1.0.0-again", "v1.0.0")
    # The up of the checkout runs, and its preflight stops on a Docker that does not answer.
    result = update(cli, "v1.0.0-again", FAKE_DOCKER_DOWN="1")
    assert "The checkout is at v1.0.0-again already." in result.stdout
    assert head(clone) == commit_of(clone, "v1.0.0")
    docker = cli.docker_calls()
    first_info = next(n for n, line in enumerate(docker) if line.startswith("info "))
    assert docker.index(STOPPED_IN_LOCAL_MODE) < first_info
    # update passes on the code of that up: 3, as its preflight stopped (ADR-0063).
    assert result.returncode == 3


def test_update_without_a_tag_moves_the_branch_to_its_remote_branch(cli, clone):
    git(clone, "checkout", "--quiet", "main")
    result = update(cli)
    assert result.returncode == 0, result.stderr
    assert head(clone) == commit_of(clone, "origin/main")
    assert git(clone, "symbolic-ref", "--short", "HEAD") == "main"
    assert "The checkout is at origin/main" in result.stdout
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init", "new release: up"]


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--now"], "unknown option of update: --now"),
        (["v1.1.0", "v1.2.0"], "update takes one release tag"),
        (["v2.0.0"], "v2.0.0 is no tag of this checkout, also after git fetch --tags"),
        (["v0.9.0"], "v0.9.0 is not ahead of the checkout, and update only goes forward"),
        (
            [],
            "the checkout is at a release or a commit, not on a branch: name the release to "
            "update to, such as ./agoranomos update v1.1.0",
        ),
    ],
)
def test_update_refuses_before_it_changes_anything(cli, clone, args, message):
    env = cli.env_path.read_text(encoding="utf-8")
    result = update(cli, *args)
    assert result.returncode == 1
    assert message in result.stderr
    assert calls(cli) == []
    assert head(clone) == commit_of(clone, "v1.0.0")
    assert cli.env_path.read_text(encoding="utf-8") == env


def test_update_refuses_a_checkout_with_changes_to_tracked_files(cli, clone):
    (clone / "README.md").write_text("changed\n", encoding="utf-8")
    result = update(cli, "v1.1.0")
    assert result.returncode == 1
    assert "the checkout has changes to tracked files" in result.stderr
    assert calls(cli) == []
    assert head(clone) == commit_of(clone, "v1.0.0")


def test_update_refuses_an_untracked_file_in_the_place_of_one_of_the_release(cli, clone):
    (clone / "added.txt").write_text("mine\n", encoding="utf-8")
    result = update(cli, "v1.1.0")
    assert result.returncode == 1
    assert "added.txt" in result.stderr
    assert "move the files that it names out of the checkout" in result.stderr
    assert calls(cli) == []
    assert (clone / "added.txt").read_text(encoding="utf-8") == "mine\n"


def test_update_refuses_a_branch_without_a_remote_branch(cli, clone):
    git(clone, "checkout", "--quiet", "-b", "mine")
    result = update(cli)
    assert result.returncode == 1
    assert "the branch mine follows no remote branch" in result.stderr
    assert calls(cli) == []


def test_update_refuses_a_branch_with_commits_of_its_own(cli, clone):
    git(clone, "checkout", "--quiet", "main")
    commit(clone, None, {"mine.txt": "mine\n"})
    result = update(cli)
    assert result.returncode == 1
    assert "the branch main has commits that origin/main lacks" in result.stderr
    assert calls(cli) == []


def test_update_refuses_without_an_env(cli, clone):
    cli.env_path.unlink()
    result = update(cli, "v1.1.0")
    assert result.returncode == 1
    assert "there is no .env" in result.stderr
    assert calls(cli) == []


def test_update_refuses_a_checkout_that_is_not_a_git_clone(cli):
    assert cli.run("init").returncode == 0
    result = update(cli, "v1.1.0")
    assert result.returncode == 1
    assert "is not the root of a git clone" in result.stderr
    assert calls(cli) == []


def test_update_waits_for_the_dag_runs_that_run_or_are_queued(cli, clone):
    runs = "\n".join(
        f"dag_{n}\x1fscheduled__2026-12-14T0{n}:00:00+00:00\x1f{state}"
        for n, state in enumerate(["running", "queued", "running", "running", "queued", "queued"])
    )
    result = update(cli, "v1.1.0", FAKE_DAG_RUNS_OUTPUT=runs)
    assert result.returncode == 1
    assert "6 DAG runs are running or queued in Airflow: dag_0 " in result.stderr
    assert "(running), dag_1 scheduled__" in result.stderr
    assert "and 1 more" in result.stderr
    assert "or with --stop-runs to stop them" in result.stderr
    assert calls(cli) == []
    assert head(clone) == commit_of(clone, "v1.0.0")


def test_update_with_stop_runs_names_the_runs_that_it_stops(cli, clone):
    run = "agoranomos_transform\x1fasset_triggered__2026-12-14\x1frunning"
    result = update(cli, "v1.1.0", "--stop-runs", FAKE_DAG_RUNS_OUTPUT=run)
    assert result.returncode == 0, result.stderr
    warning = "1 DAG run is running or queued in Airflow, and --stop-runs stops the tasks"
    assert warning in result.stderr
    assert "agoranomos_transform asset_triggered__2026-12-14 (running)" in result.stderr
    assert calls(cli)[0] == STOPPED_IN_LOCAL_MODE


def test_update_stops_when_it_cannot_read_the_dag_runs(cli, clone):
    result = update(cli, "v1.1.0", "--stop-runs", FAKE_DAG_RUNS_EXIT="1")
    assert result.returncode == 1
    assert "could not read from the database of Airflow" in result.stderr
    assert calls(cli) == []


def test_update_asks_airflow_nothing_while_its_database_does_not_run(cli, clone):
    result = update(cli, "v1.1.0", PS="", FAKE_DAG_RUNS_EXIT="1")
    assert result.returncode == 0, result.stderr
    assert not [line for line in cli.docker_calls() if "psql" in line]


def test_update_reads_the_runs_from_the_database_of_airflow_on_platform_db(cli, clone):
    result = update(cli, "v1.1.0", FAKE_READ_STDIN="1")
    assert result.returncode == 0, result.stderr
    [(call, sql)] = [read for read in cli.stdin_reads() if "dag_run" in read[1]]
    assert call.startswith("exec -T platform-db psql --username=postgres --dbname=airflow ")
    assert "r.state = 'running' OR (r.state = 'queued' AND NOT coalesce(d.is_paused, false))" in sql


def test_update_leaves_the_checkout_as_it_was_when_the_stop_fails(cli, clone):
    result = update(cli, "v1.1.0", FAKE_COMPOSE_FAIL="stop")
    assert result.returncode == 1
    assert "so update did not move the checkout" in result.stderr
    assert head(clone) == commit_of(clone, "v1.0.0")
    assert [line for line in calls(cli) if "new release" in line] == []


def test_help_lists_update(cli):
    assert re.search(r"^  update  +update \[<tag>\]", cli.run("help").stdout, re.MULTILINE)


class Loader(yaml.SafeLoader):
    """Reads the Compose files, whose !reset of compose.celery.yaml takes a value away."""


Loader.add_constructor("!reset", lambda loader, node: None)


def services(name: str) -> dict[str, dict]:
    # Loader is a SafeLoader with one more tag, which builds no object.
    text = (REPO_ROOT / name).read_text(encoding="utf-8")
    return yaml.load(text, Loader)["services"]  # noqa: S506


def mounts_the_checkout(service: dict) -> bool:
    """Whether a service mounts a folder of the checkout or the extensions folder."""
    sources = [
        (volume.split(":", 1)[0] if isinstance(volume, str) else volume.get("source", ""))
        for volume in service.get("volumes", [])
    ]
    return any(s.startswith("./") or s.startswith("${AGORANOMOS_EXTENSIONS_DIR") for s in sources)


def test_update_stops_the_services_that_run_all_the_time_and_mount_the_checkout():
    base = services("compose.yaml")
    celery = services("compose.celery.yaml")
    # The worker extends the scheduler of compose.yaml, and so mounts what it mounts.
    worker = celery["airflow-worker"]
    assert worker["extends"] == {"file": "compose.yaml", "service": "airflow-scheduler"}
    every = {**base, "airflow-worker": {**base["airflow-scheduler"], **worker}}
    every.update({k: v for k, v in celery.items() if k not in every})
    expected = {
        name
        for name, service in every.items()
        if service.get("restart", "no") != "no" and mounts_the_checkout(service)
    }
    script = (REPO_ROOT / "agoranomos").read_text(encoding="utf-8")
    listed = re.search(r'^UPDATE_SERVICES="([^"]*)"', script, re.MULTILINE).group(1).split()
    assert sorted(listed) == sorted(expected)
    # The databases, Metabase, the broker and the proxy stay up, so the dashboards do.
    assert {"warehouse-db", "platform-db", "metabase", "broker", "proxy"}.isdisjoint(listed)


def test_the_update_of_a_release_runs_from_a_file_of_its_own_in_the_checkout(cli, clone):
    # A checkout whose script has no update, v0.7.0 and older, runs the update of the release that
    # it updates to from an untracked file in its root, as the guide says.
    (clone / "agoranomos-update").write_text(
        (REPO_ROOT / "agoranomos").read_text(encoding="utf-8"), encoding="utf-8"
    )
    ps = cli.root.parent / "ps.txt"
    ps.write_text(RUNNING, encoding="utf-8")
    result = subprocess.run(
        ["sh", "agoranomos-update", "update", "v1.1.0"],
        cwd=clone,
        env=cli.environment({"FAKE_SERVICES": LOCAL, "FAKE_PS_FILE": str(ps)}),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert head(clone) == commit_of(clone, "v1.1.0")
    assert calls(cli) == [STOPPED_IN_LOCAL_MODE, "new release: init", "new release: up"]
    assert (clone / "agoranomos-update").exists()
