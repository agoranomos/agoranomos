"""Stack tests of the one-shot job marts-init (metabase/marts_init.py, ADR-0039, ADR-0044): every
start loads the seeds and builds the views of marts again from them, before metabase-init, as
transformer; a view keeps its grants and its comment; the job, and db-init before it, wait for a
node of the transform that writes, through the lock of dbt/macros/marts_init.sql; and, once a run
of the transform has made the tables of elementary, it builds the views of ops too. They need no
demo: the views exist over an empty core too."""

from __future__ import annotations

import os
import subprocess
import time

import marts_init
import pytest
from stack_helpers import (
    REPO_ROOT,
    compose,
    job_failed,
    seed_platforms,
    shown_platforms,
    wait_for,
    warehouse_output,
)

# The views of marts, as the dbt project has them.
MARTS = sorted(path.stem for path in (REPO_ROOT / "dbt" / "models" / "marts").glob("*.sql"))
# The views of marts in the catalog, with their oids and whether each has a comment.
VIEWS = (
    "SELECT c.relname || '|' || c.oid || '|' || (obj_description(c.oid, 'pg_class') IS NOT NULL) "
    "FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
    "WHERE n.nspname = 'marts' AND c.relkind = 'v' ORDER BY c.relname"
)
# The requests of the lock of marts-init, granted or waiting: a key below 2^32 is objid.
LOCKS = (
    "SELECT count(*) FILTER (WHERE granted) || '|' || count(*) FILTER (WHERE NOT granted) "  # noqa: S608
    f"FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND objid = {marts_init.LOCK}"
)
# How long the stand-in of a node of the transform holds the lock, in seconds.
HOLD = 20

# The views and tables of ops of the dbt project, and those of them that the warehouse holds.
OPS = sorted(path.stem for path in (REPO_ROOT / "dbt" / "models" / "ops").glob("*.sql"))
IN_OPS = (
    "SELECT c.relname FROM pg_catalog.pg_class AS c "
    "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
    "WHERE n.nspname = 'ops' AND c.relkind IN ('r', 'p', 'v') ORDER BY c.relname"
)


def views(env) -> dict[str, tuple[str, bool]]:
    """The oid of each view of marts and whether it has a comment, by name."""
    found = {}
    for line in warehouse_output(env, VIEWS).splitlines():
        name, oid, described = line.split("|")
        # A boolean joined to a text is true or false.
        found[name] = (oid, described == "true")
    return found


def locks(env) -> tuple[int, int]:
    """How many requests of the lock of marts-init are granted, and how many wait."""
    granted, waiting = warehouse_output(env, LOCKS).split("|")
    return int(granted), int(waiting)


def test_the_start_built_every_view_of_marts(env):
    found = views(env)
    assert sorted(found) == MARTS
    assert all(described for _, described in found.values())
    logs = compose("logs", "--no-log-prefix", "--no-color", "marts-init").stdout
    assert "marts-init: done" in logs


def test_a_start_builds_the_views_again_with_their_grants_and_comments(env):
    before = views(env)
    result = compose("run", "--rm", "--no-deps", "-T", "marts-init", check=False)
    assert result.returncode == 0, job_failed("marts-init", result)
    # After the first start the snapshots of the core exist, so only the seeds and the views are
    # built.
    assert "marts-init: building the views of marts again" in result.stdout
    after = views(env)
    assert sorted(after) == MARTS
    assert [name for name in MARTS if after[name][0] == before[name][0]] == []
    assert all(described for _, described in after.values())
    # The readers keep their grants on views that were built again: the default privileges of
    # transformer on marts give them.
    for name in MARTS:
        warehouse_output(env, f"SELECT FROM marts.{name} LIMIT 0", role="metabase_reader")


def test_a_start_loads_the_seeds_before_it_builds_the_views(env):
    # A platform that the seed table lacks, as after an upgrade from a release whose seed did not
    # have it: the job loads the seed of the checkout first, so the view shows every platform.
    columns, rows = seed_platforms()
    platform = max(rows).split("|", 1)[0]
    warehouse_output(env, f"DELETE FROM staging.seed_ad_platforms WHERE platform = '{platform}'")  # noqa: S608 (a code of the seed)
    result = compose("run", "--rm", "--no-deps", "-T", "marts-init", check=False)
    assert result.returncode == 0, job_failed("marts-init", result)
    assert "marts-init: building the views of marts again from the seeds" in result.stdout
    assert shown_platforms(env, columns) == rows


def test_a_start_builds_the_views_of_ops_once_a_transform_has_made_elementary(env):
    # A view of ops that the warehouse lacks, as after an upgrade to a release that adds it, such
    # as ops.ops_restatements of v0.6: the job builds it, so the question of the Ops collection on
    # it answers from the start. Without a run of the transform, as on a stack without the demo
    # that has loaded nothing, the tables of elementary that the views of ops read do not exist,
    # and the job leaves the views of ops to that run.
    found = set(warehouse_output(env, IN_OPS).split())
    made = set(marts_init.ELEMENTARY) <= found
    if made:
        warehouse_output(env, "DROP VIEW IF EXISTS ops.ops_restatements")
    result = compose("run", "--rm", "--no-deps", "-T", "marts-init", check=False)
    assert result.returncode == 0, job_failed("marts-init", result)
    built = "marts-init: building the views of ops of the base package" in result.stdout
    assert built == made
    assert "marts-init: warning:" not in result.stdout
    if made:
        found = set(warehouse_output(env, IN_OPS).split())
        assert [name for name in OPS if name not in found] == []
        for name in OPS:
            warehouse_output(env, f"SELECT FROM ops.{name} LIMIT 0", role="metabase_reader")


@pytest.mark.parametrize(
    ("job", "done"),
    [
        ("marts-init", "marts-init: done"),
        ("db-init", "db-init: the platform and warehouse instances are up to date"),
    ],
)
def test_the_job_waits_for_a_node_of_the_transform_that_writes(env, job, done):
    # A node of a run of the transform holds the lock, shared, in the transaction in which it
    # writes; a stand-in holds it for HOLD seconds. The job asks for it, exclusive, waits, and goes
    # on once the node is done: marts-init builds the views, and db-init gives its grants on all the
    # tables of a schema, which fail when a node renames one of them at the same moment.
    holder = subprocess.Popen(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "warehouse-db",
            "psql",
            "--no-psqlrc",
            "-h",
            "127.0.0.1",
            "-U",
            "postgres",
            "-d",
            "warehouse",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f"BEGIN; SELECT pg_advisory_xact_lock_shared({marts_init.LOCK}); "
            f"SELECT pg_sleep({HOLD}); COMMIT;",
        ],
        cwd=REPO_ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "PGPASSWORD": env["WAREHOUSE_POSTGRES_PASSWORD"]},
    )
    process = None
    try:
        wait_for(lambda: locks(env) == (1, 0), 30, 0.5, "the stand-in did not take the lock")
        started = time.monotonic()
        process = subprocess.Popen(
            ["docker", "compose", "run", "--rm", "--no-deps", "-T", job],
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        wait_for(lambda: locks(env) == (1, 1), 60, 0.5, f"{job} did not wait for the lock")
        assert holder.wait(timeout=HOLD + 30) == 0
        output, _ = process.communicate(timeout=600)
        waited = time.monotonic() - started
    finally:
        for running in (holder, process):
            if running is not None and running.poll() is None:
                running.kill()
                running.wait()
    assert process.returncode == 0, f"{job} exited with {process.returncode}"
    assert f"{job}: waiting for the run of the transform that writes now" in output
    assert done in output
    assert waited >= HOLD / 2
    assert locks(env) == (0, 0)


def test_every_view_of_marts_belongs_to_transformer(env):
    # The job builds them as transformer, as a run of the transform does: their owner reads the
    # core with its rights (ADR-0037).
    owners = warehouse_output(
        env,
        "SELECT c.relname || '|' || pg_get_userbyid(c.relowner) FROM pg_catalog.pg_class AS c "
        "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'marts' AND c.relkind = 'v' ORDER BY c.relname",
    )
    assert dict(line.split("|") for line in owners.splitlines()) == dict.fromkeys(
        MARTS, "transformer"
    )
