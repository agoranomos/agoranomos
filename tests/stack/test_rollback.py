"""The rollback of a bad load from the journals of restatements (ADR-0035, ADR-0036), with the
statements of the guide Roll back a bad load, docs/how-to/roll-back-a-load.md, as a person runs
them: psql as transformer in the container of the warehouse, with the source, the load and the
account in variables, and COMMIT after them.

The test makes a load of the last ten days of demo_search as of its newest load, in the container
of the tasks and outside Airflow, as raw_loads.py does, which gives the rows that the core holds.
Before the run of the transform that reads it, it makes the load bad, as loader, the owner of raw:
on one day of one account, one campaign gets more impressions, clicks and spend, another campaign
is gone, and one ad group and one ad get more clicks. The run accepts the load, and the journals
of the three facts of statistics hold the rows that it changed or removed. The statements then roll
the load back for the account, and the three facts hold on each day of its window what they held
before the load, so the core is as the demo has it again and no later test sees the bad numbers.
A second run of the statements changes nothing.

If the test is killed between the run and the rollback, run the statements of the guide by hand
with the load of the test, which the log of the test names, or the next daily load of the demo
writes the days again. The assertions print IDs, days, counts and sums, never a secret.
"""

import re
import subprocess
from datetime import date, timedelta

import pytest
from airflow_api import is_busy, trigger, unpause, wait_for_dag, wait_for_run
from raw_loads import last_moment, load_platform
from stack_helpers import REPO_ROOT, wait_for, warehouse_output

pytestmark = [
    pytest.mark.demo,
    pytest.mark.usefixtures("daily_load_paused"),
    pytest.mark.transform,
]

TRANSFORM = "agoranomos_transform"
ASSETS = 5
SOURCE = "demo_search"
ACCOUNT = "4170000011"
GUIDE = REPO_ROOT / "docs" / "how-to" / "roll-back-a-load.md"
# The statements of the guide: its block of SQL with the title rollback.sql.
STATEMENTS = re.compile(r'^```sql title="rollback\.sql"\n(.*?)^```$', re.MULTILINE | re.DOTALL)
# The three facts of statistics, with the columns of the key of a row between the account and the
# day, and the columns that a rollback puts back.
FACTS = {
    "ad_stats_campaign_daily": "campaign_id",
    "ad_stats_ad_group_daily": "ad_group_id",
    "ad_stats_ad_daily": "ad_group_id, ad_id",
}
VALUES = (
    "impressions, clicks, spend, conversions, all_conversions, conversion_value, "
    "all_conversion_value, currency"
)
ROWS = (
    "SELECT {key}, report_date, {values}, load_sk FROM core.{fact} "
    "WHERE account_sk = {sk} AND report_date BETWEEN DATE '{first}' AND DATE '{last}'"
)
SK = (
    "SELECT account_sk FROM core.dim_account "  # noqa: S608 (constants of this file)
    f"WHERE platform = '{SOURCE}' AND account_id = '{ACCOUNT}'"
)
# The window of the account in the journal of the load in raw, as loader, the owner of raw.
WINDOW = (
    "SELECT window_from, window_to FROM raw_demo_search._agoranomos_loads "  # noqa: S608
    f"WHERE _dlt_load_id = '{{load}}' AND account_id = '{ACCOUNT}' AND status = 'loaded'"
)
# The rows of a table of raw_demo_search of the account on a day of the load, by spend or by ID.
RAW = (
    "SELECT {key}, _dlt_id FROM raw_demo_search.{table} "  # noqa: S608 (constants of this file)
    f"WHERE _dlt_load_id = '{{load}}' AND customer__id = '{ACCOUNT}' "
    "AND segments__date = DATE '{day}' ORDER BY {order}"
)
RAISE = (
    "UPDATE raw_demo_search.{table} SET "
    "metrics__impressions = (metrics__impressions::bigint + 70)::text, "
    "metrics__clicks = (metrics__clicks::bigint + 7)::text, "
    "metrics__cost_micros = (metrics__cost_micros::bigint + {micros})::text "
    "WHERE _dlt_id = '{row}'"
)
# The rows that a load wrote into the journal of a fact for the account, as key, day and whether
# the row vanished.
JOURNAL = (
    "SELECT {key}, report_date, is_vanished FROM core.{fact}_restatements "
    "WHERE new_load_sk = {load} AND account_sk = {sk}"
)


def rows(env, sql, role="postgres"):
    return [tuple(line.split("|")) for line in warehouse_output(env, sql, role).splitlines()]


def transform(airflow_url, token):
    unpause(airflow_url, token, TRANSFORM)
    run = trigger(airflow_url, token, TRANSFORM)
    return wait_for_run(airflow_url, token, TRANSFORM, run["dag_run_id"], timeout=1800)


def idle(airflow_url, token):
    wait_for(
        lambda: not is_busy(airflow_url, token, TRANSFORM, assets=ASSETS),
        1200,
        interval=5,
        message="the runs of the transform that earlier tests started did not end",
    )


def facts(env, sk, first, last):
    """The rows of the three facts of the account on the days, by fact and by key and day: the
    values that a rollback puts back, and the load of the row."""
    found = {}
    for fact, key in FACTS.items():
        width = len(key.split(", ")) + 1
        found[fact] = {
            row[:width]: row[width:]
            for row in rows(
                env, ROWS.format(key=key, values=VALUES, fact=fact, sk=sk, first=first, last=last)
            )
        }
    return found


def values(found):
    """The rows without their load."""
    return {fact: {k: v[:-1] for k, v in held.items()} for fact, held in found.items()}


def statements() -> str:
    """The statements of the guide, as a person pastes them."""
    [found] = STATEMENTS.findall(GUIDE.read_text(encoding="utf-8"))
    return found


def roll_back(load: str) -> subprocess.CompletedProcess[str]:
    """The statements of the guide and COMMIT, as the guide runs them: psql as transformer in the
    container of the warehouse, which lets it in on its socket without a password."""
    return subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "warehouse-db",
            "psql",
            "--no-psqlrc",
            "--username=transformer",
            "--dbname=warehouse",
            "--set=ON_ERROR_STOP=1",
            f"--set=source={SOURCE}",
            f"--set=load_id={load}",
            f"--set=account_id={ACCOUNT}",
            "--file=-",
        ],
        cwd=REPO_ROOT,
        input=f"{statements()}COMMIT;\n",
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )


def counts(output: str) -> list[str]:
    """The tags of the deletes and inserts that psql printed, in order."""
    return re.findall(r"^(?:DELETE \d+|INSERT 0 \d+)$", output, re.MULTILINE)


@pytest.fixture(scope="module")
def rolled_back(env, airflow_url, token):
    """A load of the last ten days of demo_search, made bad on one day of the account, the run of
    the transform that accepted it, and the rollback of it for the account, twice: the facts before
    the load, after the run and after the rollback, the journals after the run, and what each
    rollback printed."""
    wait_for_dag(airflow_url, token, TRANSFORM)
    idle(airflow_url, token)
    # A load that no run has accepted yet would go in with the run of this test: a run first.
    pinned = f"SELECT count(*) FROM core.loads WHERE source = '{SOURCE}' AND status = 'pinned'"  # noqa: S608 (a constant)
    if warehouse_output(env, pinned) != "0":
        assert transform(airflow_url, token)["state"] == "success"
    now = last_moment(env, SOURCE)
    load = load_platform(env, SOURCE, now, (now - timedelta(days=10)).date())
    [(first, last)] = rows(env, WINDOW.format(load=load), "loader")
    sk = warehouse_output(env, SK)
    partial = {
        day
        for (day,) in rows(
            env,
            "SELECT DISTINCT report_date FROM core.ad_stats_campaign_daily "  # noqa: S608 (values of this test)
            f"WHERE account_sk = {sk} AND is_partial_day",
        )
    }
    before = facts(env, sk, first, last)
    # The day of the bad numbers: the middle of the window, with two campaigns or more.
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    day = start + timedelta(days=(end - start).days // 2)
    campaigns = rows(
        env,
        RAW.format(
            key="campaign__id",
            table="campaign_stats",
            load=load,
            day=day,
            order="metrics__cost_micros::bigint DESC, campaign__id",
        ),
        "loader",
    )
    assert len(campaigns) >= 2, "the account has fewer than two campaigns on the day"
    (changed, changed_row), (gone, gone_row) = campaigns[0], campaigns[-1]
    [(ad_group, ad_group_row)] = rows(
        env,
        RAW.format(key="ad_group__id", table="ad_group_stats", load=load, day=day, order="_dlt_id")
        + " LIMIT 1",
        "loader",
    )
    [(ad_group_of_ad, ad, ad_row)] = rows(
        env,
        RAW.format(
            key="ad_group__id, ad_group_ad__ad__id",
            table="ad_stats",
            load=load,
            day=day,
            order="_dlt_id",
        )
        + " LIMIT 1",
        "loader",
    )
    warehouse_output(
        env, RAISE.format(table="campaign_stats", micros=5_000_000, row=changed_row), "loader"
    )
    warehouse_output(
        env,
        f"DELETE FROM raw_demo_search.campaign_stats WHERE _dlt_id = '{gone_row}'",  # noqa: S608
        "loader",
    )
    warehouse_output(
        env, RAISE.format(table="ad_group_stats", micros=0, row=ad_group_row), "loader"
    )
    warehouse_output(env, RAISE.format(table="ad_stats", micros=0, row=ad_row), "loader")
    run = transform(airflow_url, token)
    first_rollback = second_rollback = None
    try:
        assert run["state"] == "success", run["state"]
        [(new, status)] = rows(
            env,
            f"SELECT load_sk, status FROM core.loads WHERE source = '{SOURCE}' "  # noqa: S608 (values of this test)
            f"AND load_id = '{load}' AND account_id = '{ACCOUNT}'",
        )
        assert status == "accepted", status
        after_the_run = facts(env, sk, first, last)
        journals = {
            fact: sorted(rows(env, JOURNAL.format(key=key, fact=fact, load=new, sk=sk)))
            for fact, key in FACTS.items()
        }
        idle(airflow_url, token)
        first_rollback = roll_back(load)
        assert first_rollback.returncode == 0, first_rollback.stderr[-2000:]
        after_the_rollback = facts(env, sk, first, last)
        left = {
            fact: rows(env, JOURNAL.format(key=key, fact=fact, load=new, sk=sk))
            for fact, key in FACTS.items()
        }
        second_rollback = roll_back(load)
        assert second_rollback.returncode == 0, second_rollback.stderr[-2000:]
        after_the_second = facts(env, sk, first, last)
    finally:
        if run["state"] == "success" and first_rollback is None:
            roll_back(load)
    return {
        "day": str(day),
        "partial": partial,
        "load_sk": new,
        "changed": changed,
        "gone": gone,
        "ad_group": ad_group,
        "ad": (ad_group_of_ad, ad),
        "before": before,
        "after_the_run": after_the_run,
        "journals": journals,
        "after_the_rollback": after_the_rollback,
        "left": left,
        "after_the_second": after_the_second,
        "first": first_rollback.stdout,
        "second": second_rollback.stdout,
    }


def test_the_bad_load_changed_the_core_and_the_journals_hold_the_rows_it_replaced(rolled_back):
    day, before, after = rolled_back["day"], rolled_back["before"], rolled_back["after_the_run"]
    campaigns = "ad_stats_campaign_daily"
    changed, gone = (rolled_back["changed"], day), (rolled_back["gone"], day)
    # values: impressions, clicks, spend, ..., currency, load
    assert int(after[campaigns][changed][1]) == int(before[campaigns][changed][1]) + 7
    assert gone in before[campaigns]
    assert gone not in after[campaigns]
    assert rolled_back["journals"] == {
        campaigns: sorted([(rolled_back["changed"], day, "f"), (rolled_back["gone"], day, "t")]),
        "ad_stats_ad_group_daily": [(rolled_back["ad_group"], day, "f")],
        "ad_stats_ad_daily": [(*rolled_back["ad"], day, "f")],
    }


def test_the_rollback_puts_back_what_the_facts_held_before_the_load(rolled_back):
    # On every day of the window of the load but a partial one, which the journal never holds.
    def whole(found):
        return {
            fact: {k: v for k, v in held.items() if k[-1] not in rolled_back["partial"]}
            for fact, held in found.items()
        }

    assert whole(values(rolled_back["after_the_rollback"])) == whole(values(rolled_back["before"]))
    # The rows that came back carry the load that had written them; the others keep the load
    # that brought them back unchanged, as the guide says.
    day = rolled_back["day"]
    restored = {
        "ad_stats_campaign_daily": {(rolled_back["changed"], day), (rolled_back["gone"], day)},
        "ad_stats_ad_group_daily": {(rolled_back["ad_group"], day)},
        "ad_stats_ad_daily": {(*rolled_back["ad"], day)},
    }
    for fact, keys in restored.items():
        for key in keys:
            assert (
                rolled_back["after_the_rollback"][fact][key][-1]
                == (rolled_back["before"][fact][key][-1])
            ), (fact, key)
    assert rolled_back["left"] == {fact: [] for fact in FACTS}


def test_the_rollback_says_what_it_changed_and_a_second_one_changes_nothing(rolled_back):
    # For each fact: the rows of the load that went, the old rows that came back, and the rows
    # that left the journal.
    assert counts(rolled_back["first"]) == [
        "DELETE 1",
        "INSERT 0 2",
        "DELETE 2",
        "DELETE 1",
        "INSERT 0 1",
        "DELETE 1",
        "DELETE 1",
        "INSERT 0 1",
        "DELETE 1",
    ]
    assert counts(rolled_back["second"]) == ["DELETE 0", "INSERT 0 0", "DELETE 0"] * 3
    assert rolled_back["after_the_second"] == rolled_back["after_the_rollback"]
