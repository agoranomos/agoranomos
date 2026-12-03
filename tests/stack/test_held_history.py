"""A load of the history that the checks of quarantine hold (ADR-0035, ADR-0038, ADR-0046): it stays
pinned and holds its account in quarantine with every later load of it, and as no daily window
reads its days again, the plan of the history takes those days once more, once
(agoranomos_pipelines/history.py, held_again). The long-running stand found the case on 27
November 2026: a portion of September 2024 of five Meta accounts, held for G0a, behind which the
later loads of those accounts waited for good.

The real platforms take no load here, so the test makes the case with the one account of
demo_video and the planner that the four real sources share, run in the container of the tasks
against the warehouse. It makes a load of the kind history of the last days of the account, as of
the newest load of demo_video, so that it holds the rows of the demo for those days, and breaks it
as loader, the owner of raw, with a row of a campaign that the demo does not have and a spend below
zero; then a later load of the kind window, which waits behind it. The run of the transform holds
the account with both loads, and the plan takes the days of the held load once more. The test
loads them once more, broken again, as a plan whose second load the checks hold too: the run holds
it, and the plan takes them no more and says that the account waits for a person. A third load of
the same days, whole, as a person makes it with the parameters of a run, takes the account out of
quarantine with all its loads, the held ones and the later one among them.

Its finally deletes the broken rows and, when a load of the account is still pinned, loads the days
again whole and runs the transform, so the demo is as before. If it is killed before that, delete
the rows of raw_demo_video.report_campaign_daily whose _dlt_id starts with stack-test-held as the
superuser of the warehouse, trigger agoranomos_demo_daily or make a load as load_platform does, and
run the transform.

The assertions print codes, IDs, days, counts and states, never a secret.
"""

import json
from datetime import date, timedelta

import pytest
from agoranomos_pipelines.demo import world
from airflow_api import is_busy, trigger, unpause, wait_for_dag, wait_for_run
from raw_loads import NEWEST_LOAD, last_moment, run_in_tasks
from stack_helpers import wait_for, warehouse_output

pytestmark = [
    pytest.mark.demo,
    pytest.mark.usefixtures("daily_load_paused"),
    pytest.mark.transform,
]

TRANSFORM = "agoranomos_demo_transform"
ASSETS = 5
CODE = "demo_video"
[VIDEO] = [account for account in world.ACCOUNTS if account.platform == CODE]
# A load of demo_video as of a moment, from a first day to yesterday of each account, of the kind
# history for the accounts after the first day, and of the kind window without them, as a portion
# of the history and a daily load write it. dlt reads the password of loader from the environment
# of the container, and the script prints nothing.
LOAD = """
import sys
from datetime import date, datetime

from agoranomos_pipelines.demo import sources

now = datetime.fromisoformat(sys.argv[1])
first = date.fromisoformat(sys.argv[2])
sources.load(sys.argv[3], now, first=lambda account: first, history=frozenset(sys.argv[4:]))
"""
# The plan of the history of the account, back to a first day, as the DAG of the history of a real
# source plans it (history.planned), from the journal of demo_video and core.loads as loader and
# from core.loads and core.account_quarantine as transformer, whose passwords are in the
# environment of the container. It prints the parameters of the portion, or null, and the log of
# the plan goes to the standard error.
PLAN = """
import json
import logging
import sys
from datetime import date

from agoranomos_pipelines import history
from agoranomos_pipelines.demo import sources

logging.basicConfig(level=logging.INFO)
code, account_id, limit = sys.argv[1], sys.argv[2], date.fromisoformat(sys.argv[3])
with sources.open_pipeline(code) as pipeline:
    portion = history.planned(pipeline, code, code, [account_id], limit)
print(json.dumps(None if portion is None else portion.conf()))
"""
# A row of the statistics of a campaign that the demo does not have, with a spend below zero, on
# the first day of the window of a load, {load}, so that staging reads it in that load.
BROKEN = (
    "INSERT INTO raw_demo_video.report_campaign_daily (advertiser_id, dimensions__campaign_id, "  # noqa: S608 (constants of the demo)
    "dimensions__stat_time_day, metrics__campaign_name, metrics__spend, metrics__impressions, "
    "metrics__clicks, metrics__conversion, metrics__complete_payment, "
    "metrics__total_complete_payment_rate, _dlt_load_id, _dlt_id) "
    f"SELECT '{VIDEO.account_id}', '1799999999999999997', j.window_from::text || ' 00:00:00', "
    "'Broken by a test', '-1.00', '10', '1', '0', '0', '0', j._dlt_load_id, "
    "'stack-test-held-' || j._dlt_load_id "
    "FROM raw_demo_video._agoranomos_loads AS j "
    f"WHERE j.account_id = '{VIDEO.account_id}' AND j._dlt_load_id = '{{load}}'"
)
UNBREAK = "DELETE FROM raw_demo_video.report_campaign_daily WHERE _dlt_id LIKE 'stack-test-held-%'"
# The loads of the account in core.loads that no run has accepted, with their kind and window.
PINNED = (
    "SELECT load_id || '|' || kind || '|' || window_from || '|' || window_to FROM core.loads "  # noqa: S608 (an ID of the demo)
    f"WHERE source = '{CODE}' AND account_id = '{VIDEO.account_id}' AND status = 'pinned' "
    "ORDER BY load_id::numeric"
)
# The reasons of the account in the journal of quarantine for a load.
NAMED = (
    "SELECT string_agg(reason, ',' ORDER BY reason) FROM core.account_quarantine "  # noqa: S608 (an ID of the demo)
    f"WHERE source = '{CODE}' AND account_id = '{VIDEO.account_id}' AND load_id = '{{load}}'"
)
# The reasons of the account that the last run held, as Ops shows them to metabase_reader.
QUARANTINED = (
    "SELECT string_agg(reason, ',' ORDER BY reason) FROM ops.ops_quarantine "  # noqa: S608 (an ID of the demo)
    f"WHERE platform = '{CODE}' AND account_id = '{VIDEO.account_id}'"
)


def transform(airflow_url, token):
    unpause(airflow_url, token, TRANSFORM)
    run = trigger(airflow_url, token, TRANSFORM)
    return wait_for_run(airflow_url, token, TRANSFORM, run["dag_run_id"], timeout=1200)


def rows(env, sql, role="postgres"):
    return warehouse_output(env, sql, role).splitlines()


def load(env, now, first: date, *history: str) -> str:
    """Load demo_video as LOAD says, and return the id of the load."""
    run_in_tasks(env, LOAD, now.isoformat(), first.isoformat(), CODE, *history)
    return warehouse_output(env, NEWEST_LOAD.format(dataset="raw_demo_video"))


def plan(env, limit: date) -> tuple[dict | None, str]:
    """The portion that the plan of the history starts, and its log."""
    result = run_in_tasks(env, PLAN, CODE, VIDEO.account_id, limit.isoformat())
    return json.loads(result.stdout.strip().splitlines()[-1]), result.stderr


@pytest.fixture(scope="module")
def idle(env, airflow_url, token):
    """No run of the transform is queued or running, and no load of the account waits."""
    wait_for_dag(airflow_url, token, TRANSFORM)
    wait_for(
        lambda: not is_busy(airflow_url, token, TRANSFORM, assets=ASSETS),
        1200,
        interval=5,
        message="the runs of the transform that earlier tests started did not end",
    )
    warehouse_output(env, UNBREAK, "loader")  # left behind by a test that was stopped
    assert rows(env, PINNED) == [], "a load of demo_video is pinned already"


def test_a_held_load_of_the_history_is_taken_once_more_and_then_left_to_a_person(
    env, airflow_url, token, idle
):
    now = last_moment(env, CODE)
    first = (now - timedelta(days=10)).date()
    account = VIDEO.account_id
    try:
        # A portion of the history of the last ten days, broken, and a daily load of the last
        # four after it, whole: the run holds the account with both.
        held = load(env, now, first, account)
        warehouse_output(env, BROKEN.format(load=held), "loader")
        later = load(env, now, (now - timedelta(days=4)).date())
        run = transform(airflow_url, token)
        assert run["state"] == "success", run["state"]
        pinned = rows(env, PINNED)
        assert [line.split("|")[:2] for line in pinned] == [[held, "history"], [later, "window"]]
        _, _, window_from, window_to = pinned[0].split("|")
        assert window_from == first.isoformat()
        assert warehouse_output(env, NAMED.format(load=held)) == "negative_measure"
        # The stop of demo_video, whose one account is in quarantine, names the newest load that
        # the run read of it, which the plan does not take for a check of its data.
        assert warehouse_output(env, NAMED.format(load=later)) == "source_stopped"
        assert warehouse_output(env, QUARANTINED, "metabase_reader") == (
            "negative_measure,source_stopped"
        )
        # The plan takes the days of the held load once more, before anything else.
        portion, said = plan(env, first)
        days = {"window_from": window_from, "window_to": window_to}
        assert portion == {"accounts": [account], **days}
        assert "the history takes those days once more" in said

        # The load of those days once more, broken again: the run holds the account, and the plan
        # takes them no more and says what a person can do.
        again = load(env, now, date.fromisoformat(window_from), account)
        warehouse_output(env, BROKEN.format(load=again), "loader")
        run = transform(airflow_url, token)
        assert run["state"] == "success", run["state"]
        assert [line.split("|")[0] for line in rows(env, PINNED)] == [held, later, again]
        named = warehouse_output(env, NAMED.format(load=again)).split(",")
        assert "negative_measure" in named, named
        portion, said = plan(env, first)
        assert portion is None
        assert f"hold the load {again} of the history of the account {account}" in said
        assert "until a person acts" in said
        assert "platform_totals_tolerance" in said

        # The same days whole, as a person loads them with the parameters of a run: the account
        # leaves the quarantine, and every load of it is accepted, the held ones and the later one.
        whole = load(env, now, date.fromisoformat(window_from), account)
        run = transform(airflow_url, token)
        assert run["state"] == "success", run["state"]
        assert rows(env, PINNED) == []
        assert warehouse_output(env, QUARANTINED, "metabase_reader") == ""
        accepted = rows(
            env,
            "SELECT load_id || '|' || status FROM core.loads "  # noqa: S608 (IDs of the demo and of its loads)
            f"WHERE source = '{CODE}' AND account_id = '{account}' "
            f"AND load_id IN ('{held}', '{later}', '{again}', '{whole}') ORDER BY load_id::numeric",
        )
        assert accepted == [f"{load_id}|accepted" for load_id in (held, later, again, whole)]
        # The core holds no broken row, and the plan has nothing more to take.
        broken = warehouse_output(
            env,
            "SELECT count(*) FROM marts.ad_stats_campaign_daily "  # noqa: S608 (an ID of the demo)
            f"WHERE platform = '{CODE}' AND account_id = '{account}' AND spend < 0",
        )
        assert broken == "0"
        assert plan(env, first)[0] is None
    finally:
        warehouse_output(env, UNBREAK, "loader")
        if rows(env, PINNED):
            load(env, now, first)
            transform(airflow_url, token)
    assert rows(env, PINNED) == []
