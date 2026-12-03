"""Tests of the watcher (airflow/dags/agoranomos_pipelines/watcher.py, ADR-0045): what each check
finds, what a run does with the rows of ops.alert_state, the message, and a whole run against a
stand-in of the warehouse, without Airflow and Apprise. The plugin that sends is imported with
stand-ins for Airflow, as in test_alerts_plugin.py; the sending itself is a stand-in here.
"""

import ast
import importlib.util
import re
import sqlite3
import sys
import types
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from agoranomos_pipelines import watcher

ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / "airflow" / "plugins" / "agoranomos_alerts.py"
DAG_FILE = ROOT / "airflow" / "dags" / "agoranomos_watcher.py"
MACRO = ROOT / "dbt" / "macros" / "quarantine.sql"
OPS_MODELS = ROOT / "dbt" / "models" / "ops" / "_ops__models.yml"
NOW = datetime(2026, 11, 7, 9, 34, 5, tzinfo=UTC)
EARLY = datetime(2026, 11, 7, 5, 0, tzinfo=UTC)
DAY = timedelta(days=1)


@pytest.fixture(autouse=True)
def alerts(monkeypatch):
    """The plugin, as the task of the watcher imports it, with stand-ins for Airflow."""
    listeners = types.ModuleType("airflow.listeners")
    listeners.hookimpl = lambda function: function
    plugins_manager = types.ModuleType("airflow.plugins_manager")
    plugins_manager.AirflowPlugin = object
    monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
    monkeypatch.setitem(sys.modules, "airflow.listeners", listeners)
    monkeypatch.setitem(sys.modules, "airflow.plugins_manager", plugins_manager)
    spec = importlib.util.spec_from_file_location("agoranomos_alerts", PLUGIN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, "agoranomos_alerts", module)
    return module


def test_the_reasons_of_quarantine_are_those_of_the_dbt_project():
    text = MACRO.read_text(encoding="utf-8")
    [listed] = re.findall(r"macro quarantine_reasons\(\).*?return\(\[(.*?)\]\)", text, re.S)
    assert set(re.findall(r"'([a-z_]+)'", listed)) == watcher.QUARANTINE_REASONS


def test_an_account_in_quarantine_is_a_problem_of_its_code_and_ids():
    since = NOW - 3 * DAY
    found = watcher.quarantine_problems(
        [
            ("demo_search", "4170000012", "unknown_currency", since),
            ("demo_video", "1799999999", "a code from elsewhere", None),
            ("google_ads", "drop table; --", "spend_fall", since),
        ],
        NOW,
    )
    assert found == [
        watcher.Problem("quarantine", "demo_search 4170000012", "unknown_currency", since),
        watcher.Problem("quarantine", "demo_video 1799999999", "quarantine", NOW),
        watcher.Problem("quarantine", "google_ads (an ID that is not shown)", "spend_fall", since),
    ]


@pytest.mark.parametrize(
    ("now", "zone", "last_day", "late"),
    [
        # In Berlin, at 10:34 on 7 November, the core is to hold 5 November.
        (NOW, "Europe/Berlin", date(2026, 11, 5), False),
        (NOW, "Europe/Berlin", date(2026, 11, 4), True),
        # At 05:00 UTC it is 7 November in Berlin and still 6 November in Los Angeles, where 4
        # November is enough.
        (EARLY, "Europe/Berlin", date(2026, 11, 4), True),
        (EARLY, "America/Los_Angeles", date(2026, 11, 4), False),
        (EARLY, "America/Los_Angeles", date(2026, 11, 3), True),
        # An account without a time zone, or one that zoneinfo does not know, counts in UTC.
        (NOW, None, date(2026, 11, 5), False),
        (NOW, "Not/AZone", date(2026, 11, 4), True),
    ],
)
def test_an_account_is_late_when_the_core_lacks_the_day_that_its_lag_expects(
    now, zone, last_day, late
):
    found = watcher.late_problems([("google_ads", "1234567890", last_day, zone)], now)
    assert bool(found) is late
    if late:
        [problem] = found
        assert (problem.kind, problem.subject, problem.reason) == (
            "late",
            "google_ads 1234567890",
            "late",
        )
        assert problem.detail.startswith(f"last day {last_day.isoformat()}, expected ")


def test_the_late_check_counts_the_whole_loads_and_not_those_of_the_current_day():
    # ADR-0051: the core accepted the whole days of an account in Berlin up to 30 June, and the
    # daily load stopped; a load of the kind intraday of 7 November does not make the account
    # fresh. The query runs as it is on the tables of the core in SQLite.
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH DATABASE ':memory:' AS core")
    db.execute(
        "CREATE TABLE core.loads (source, account_id, window_from, window_to, outcome, kind)"
    )
    db.execute("CREATE TABLE core.dim_account (platform, account_id, time_zone, is_active)")
    db.executemany(
        "INSERT INTO core.loads VALUES ('google_ads', '1234567890', ?, ?, 'loaded', ?)",
        [
            ("2026-04-02", "2026-06-30", "window"),
            ("2026-11-06", "2026-11-07", "intraday"),
        ],
    )
    db.execute(
        "INSERT INTO core.dim_account VALUES ('google_ads', '1234567890', 'Europe/Berlin', 1)"
    )
    rows = [
        (source, account_id, date.fromisoformat(last), zone)
        for source, account_id, last, zone in db.execute(watcher.LATE_SQL).fetchall()
    ]
    assert rows == [("google_ads", "1234567890", date(2026, 6, 30), "Europe/Berlin")]
    [problem] = watcher.late_problems(rows, NOW)
    assert problem.detail == "last day 2026-06-30, expected 2026-11-05"
    assert "l.kind <> 'intraday'" in watcher.LATE_SQL


def test_the_late_check_leaves_out_an_account_that_the_settings_do_not_name():
    # The maintainer's decision of 26 November 2026: an account taken out of the settings, which
    # its platform no longer loads, is not late; an account of the settings and a source of the
    # rates, which the registry of accounts does not hold, are. The card Late accounts counts the
    # same accounts (tests/unit/test_ops.py).
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH DATABASE ':memory:' AS core")
    db.execute(
        "CREATE TABLE core.loads (source, account_id, window_from, window_to, outcome, kind)"
    )
    db.execute("CREATE TABLE core.dim_account (platform, account_id, time_zone, is_active)")
    db.executemany(
        "INSERT INTO core.loads VALUES (?, ?, '2026-06-01', '2026-06-30', 'loaded', 'window')",
        [("google_ads", "1234567890"), ("google_ads", "1234567891"), ("ecb", "EUR")],
    )
    db.executemany(
        "INSERT INTO core.dim_account VALUES ('google_ads', ?, 'Europe/Berlin', ?)",
        [("1234567890", 1), ("1234567891", 0)],
    )
    rows = [
        (source, account_id, date.fromisoformat(last), zone)
        for source, account_id, last, zone in db.execute(watcher.LATE_SQL).fetchall()
    ]
    found = {problem.subject for problem in watcher.late_problems(rows, NOW)}
    assert found == {"google_ads 1234567890", "ecb EUR"}


def test_an_alert_of_an_account_that_leaves_the_settings_goes_away():
    # The account was late and its alert went out. Once a run of the transform marks it as no
    # longer active, the late check no longer finds it: the next message names it as gone, which
    # deletes its row once it has gone out, and a recovery that could not go out in a day is
    # dropped.
    held = watcher.Row("late", "google_ads 1234567891", "late", NOW - 3 * DAY, NOW - DAY, None)
    result = watcher.plan([], [held], {"late"}, NOW)
    assert (result.recover, result.recovered, result.forget) == ([held], [held], [])
    gone = watcher.Row(held.kind, held.subject, held.reason, held.since, NOW, NOW - DAY)
    assert watcher.plan([], [gone], {"late"}, NOW).forget == [gone]


def test_every_source_of_the_base_package_has_a_lag():
    sources = {path.stem for path in (ROOT / "dbt" / "models" / "staging").iterdir()}
    assert sources - {"loads", "settings"} <= set(watcher.LAG_DAYS)
    # GA4 (ADR-0054) loads once a day as the others.
    assert watcher.LAG_DAYS["ga4"] == 1


def rate(source="bank_of_italy", late=True, in_use=True, gap_days=0, last_day=date(2026, 11, 2)):
    """A row of ops.ops_rates as RATES_SQL reads it."""
    first_gap = date(2025, 5, 14) if gap_days else None
    age = 4 if late else 1
    return (source, "USD", last_day, age, late, in_use, first_gap, gap_days)


def test_the_rates_check_reads_columns_that_the_view_of_the_rates_has():
    text = OPS_MODELS.read_text(encoding="utf-8")
    model = text[text.index("  - name: ops_rates\n") :]
    model = model[: model.index("\n  - name: ", 1)]
    columns = set(re.findall(r"^      - name: (\w+)$", model, re.M))
    [listed] = re.findall(r"SELECT (.*) FROM ops\.ops_rates", watcher.RATES_SQL)
    assert {name.strip() for name in listed.split(",")} <= columns


def test_a_late_rate_of_a_source_in_use_is_a_problem_of_its_source_and_age():
    [problem] = watcher.rates_problems([rate()], set(), NOW)
    assert (problem.kind, problem.subject, problem.reason) == (
        "rates",
        "bank_of_italy",
        "rate_late",
    )
    assert problem.detail == "last rate 2026-11-02, 4 business days ago"


@pytest.mark.parametrize(
    ("row", "late"),
    [
        # Fresh.
        (rate(late=False), set()),
        # The ECB while the Bank of Italy publishes each currency: the age of its last rate that
        # the core took grows while its loads go on.
        (rate("ecb", in_use=False), set()),
        # A source whose loads stopped, as one paused, is a late account, and the late check
        # names it alone.
        (rate(), {"bank_of_italy"}),
        # The rates of the file of the deployment are never late, and the row without a source,
        # while the core holds no rate, has no age.
        (rate("deployment", late=False), set()),
        ((None, "USD", None, None, None, None, None, 0), set()),
        # The first source before its first rate, as on a deployment that keeps it paused.
        (("bank_of_italy", "USD", None, None, None, True, None, 0), set()),
    ],
)
def test_a_rate_that_is_fresh_unused_or_whose_loads_are_late_is_no_problem(row, late):
    assert watcher.rates_problems([row], late, NOW) == []


def test_days_without_a_rate_are_one_problem_with_their_count_and_first_day():
    # The days are the same on every row of the view, and the late source of the rates is a
    # problem of its own.
    rows = [rate(gap_days=548), rate("ecb", late=False, in_use=False, gap_days=548)]
    found = watcher.rates_problems(rows, set(), NOW)
    assert [(p.subject, p.reason) for p in found] == [
        ("bank_of_italy", "rate_late"),
        ("", "rate_missing"),
    ]
    assert found[1].detail == "548 days of the facts without a rate into USD from 2025-05-14"
    [one] = watcher.rates_problems([rate(late=False, gap_days=1)], set(), NOW)
    assert one.detail == "1 day of the facts without a rate into USD from 2025-05-14"


def test_the_sources_with_a_late_account_are_those_of_the_late_check():
    rows = [
        ("ecb", "EUR", date(2026, 11, 5), None),
        ("bank_of_italy", "EUR", date(2026, 10, 30), None),
        ("nbk", "KZT", date(2026, 11, 5), None),
    ]
    assert watcher.late_sources(rows, NOW) == {"bank_of_italy"}


def status(**fields):
    base = {
        "format": 1,
        "checked_epoch": int((NOW - timedelta(minutes=1)).timestamp()),
        "started_epoch": int((NOW - 30 * DAY).timestamp()),
        "result": "ok",
        "last_ok_epoch": int((NOW - timedelta(hours=6)).timestamp()),
    }
    return {**base, **fields}


@pytest.mark.parametrize(
    ("published", "reasons"),
    [
        (None, []),
        (status(), []),
        (status(result="failed"), ["backup_failed"]),
        (status(last_ok_epoch=int((NOW - timedelta(hours=25)).timestamp())), []),
        (status(last_ok_epoch=int((NOW - timedelta(hours=27)).timestamp())), ["backup_late"]),
        (status(last_ok_epoch=0), ["backup_late"]),
        (
            status(last_ok_epoch=0, started_epoch=int((NOW - timedelta(hours=2)).timestamp())),
            [],
        ),
        # A status of seven hours ago: no backup service runs, as when ops is off.
        (
            status(result="failed", checked_epoch=int((NOW - timedelta(hours=7)).timestamp())),
            [],
        ),
        (status(checked_epoch="soon"), []),
    ],
)
def test_the_backups_are_judged_as_their_health_check_does(published, reasons):
    found = watcher.backup_problems(published, NOW)
    assert [problem.reason for problem in found] == reasons


def test_a_status_that_cannot_be_read_is_none(tmp_path):
    assert watcher.read_backup_status(tmp_path / "missing.json") is None
    (tmp_path / "broken.json").write_text("{", encoding="utf-8")
    assert watcher.read_backup_status(tmp_path / "broken.json") is None
    (tmp_path / "list.json").write_text("[]", encoding="utf-8")
    assert watcher.read_backup_status(tmp_path / "list.json") is None


def test_the_disk_is_low_below_what_up_needs():
    assert watcher.disk_problems(10 * 1024**3, NOW) == []
    [problem] = watcher.disk_problems(10 * 1024**3 - 1, NOW)
    assert (problem.kind, problem.reason) == ("disk", "disk_low")
    script = (ROOT / "agoranomos").read_text(encoding="utf-8")
    assert f"MIN_DISK_GB={watcher.DISK_MIN_GIB}\n" in script


def problem(subject="demo_search 4170000012", reason="unknown_currency", kind="quarantine"):
    return watcher.Problem(kind, subject, reason, NOW - DAY)


def row(item, notified_at=None, recovered_at=None):
    return watcher.Row(item.kind, item.subject, item.reason, item.since, notified_at, recovered_at)


ALL = {"quarantine", "late", "rates", "backup", "disk"}


def test_a_new_problem_gets_a_row_and_a_message():
    found = problem()
    result = watcher.plan([found], [], ALL, NOW)
    assert result.insert == [found]
    assert result.new == [found]
    assert (result.still, result.recovered, result.forget) == ([], [], [])


def test_a_problem_that_was_named_stays_quiet_for_a_day_and_then_all_are_named_again():
    one, two = problem(), problem("demo_video 1799999999", "negative_measure")
    rows = [row(one, notified_at=NOW - timedelta(hours=23)), row(two, notified_at=NOW - DAY)]
    result = watcher.plan([one, two], rows, ALL, NOW)
    assert [item.key for item in result.still] == [one.key, two.key]
    assert result.says_something
    quiet = watcher.plan([one], [row(one, notified_at=NOW - timedelta(hours=23))], ALL, NOW)
    assert not quiet.says_something


def test_a_problem_that_no_message_has_named_yet_is_named_again():
    found = problem()
    result = watcher.plan([found], [row(found)], ALL, NOW)
    assert result.insert == []
    assert [item.key for item in result.new] == [found.key]


def test_a_problem_that_goes_away_is_named_gone_and_its_row_waits_for_the_message():
    found = problem()
    held = row(found, notified_at=NOW - timedelta(hours=1))
    result = watcher.plan([], [held], ALL, NOW)
    assert result.recover == [held]
    assert result.recovered == [held]
    # The next run, while the message has not gone out, names it again.
    again = watcher.plan(
        [], [row(found, NOW - timedelta(hours=1), NOW - timedelta(hours=1))], ALL, NOW
    )
    assert again.recover == []
    assert [item.key for item in again.recovered] == [found.key]


def test_a_recovery_that_has_not_gone_out_in_a_day_is_dropped():
    found = problem()
    held = row(found, notified_at=NOW - 3 * DAY, recovered_at=NOW - DAY)
    result = watcher.plan([], [held], ALL, NOW)
    assert result.forget == [held]
    assert result.recovered == []


def test_a_problem_that_went_away_before_any_message_goes_without_one():
    held = row(problem())
    result = watcher.plan([], [held], ALL, NOW)
    assert result.forget == [held]
    assert not result.says_something


def test_a_problem_that_comes_back_before_its_recovery_went_out_is_still_the_same():
    found = problem()
    held = row(found, notified_at=NOW - timedelta(hours=2), recovered_at=NOW - timedelta(hours=1))
    result = watcher.plan([found], [held], ALL, NOW)
    assert result.revive == [held]
    assert not result.says_something


def test_the_rows_of_a_check_that_failed_stay_as_they_are():
    held = row(problem(), notified_at=NOW - timedelta(hours=1))
    result = watcher.plan([], [held], ALL - {"quarantine"}, NOW)
    assert (result.recover, result.forget, result.recovered) == ([], [], [])


def test_a_message_names_codes_ids_and_times_and_counts_what_it_leaves_out(alerts):
    news = [problem(f"demo_search 41700000{n:02}") for n in range(25)]
    late = watcher.Problem(
        "late", "google_ads 1234567890", "late", NOW, "last day 2026-11-04, expected 2026-11-05"
    )
    gone = row(watcher.Problem("disk", "", "disk_low", NOW - DAY), NOW - DAY, NOW)
    result = watcher.Plan(new=[*news, late], recovered=[gone])
    title, body, kind = watcher.message(result, NOW)
    assert title == "agoranomos: 26 new problems, 1 problem gone"
    assert kind == "failure"
    lines = body.splitlines()
    assert lines[0] == "New:"
    assert (
        "- late, google_ads 1234567890, since 2026-11-07 09:34 UTC (last day 2026-11-04, "
        "expected 2026-11-05)"
    ) in lines
    assert "- quarantine unknown_currency, demo_search 4170000000, since 2026-11-06 09:34 UTC" in (
        lines
    )
    assert "- and 6 more" in lines
    assert "- disk_low, at 2026-11-07 09:34 UTC" in lines
    assert lines[-1] == alerts.FOOTER


@pytest.mark.parametrize(
    ("result", "title", "kind"),
    [
        (watcher.Plan(still=[problem()]), "agoranomos: 1 problem still open", "warning"),
        (
            watcher.Plan(recovered=[row(problem(), NOW, NOW)]),
            "agoranomos: 1 problem gone",
            "success",
        ),
    ],
)
def test_the_title_and_the_kind_follow_what_the_message_says(result, title, kind):
    assert watcher.message(result, NOW)[0::2] == (title, kind)


class Warehouse:
    """A stand-in of the warehouse, as the watcher reads and writes it through psycopg2: the
    relations that exist, the rows of the two checks, and ops.alert_state as a dict."""

    def __init__(self, quarantine=(), late=(), rates=(), relations=None):
        self.relations = (
            {"ops.ops_quarantine", "core.loads", "core.dim_account", "ops.ops_rates"}
            if relations is None
            else relations
        )
        self.quarantine = list(quarantine)
        self.late = list(late)
        self.rates = list(rates)
        self.kind_comment = None
        self.state: dict[tuple[str, str, str], list] = {}
        self.statements: list[str] = []
        self.kwargs: dict[str, object] = {}
        self.commits = 0

    def connect(self, **kwargs):
        self.kwargs = kwargs
        return Connection(self)


class Connection:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def __enter__(self):
        return self

    def __exit__(self, kind, *exc):
        if kind is None:
            self.warehouse.commits += 1
        return False

    def cursor(self):
        return Cursor(self.warehouse)

    def close(self):
        pass


class Cursor:
    def __init__(self, warehouse):
        self.warehouse = warehouse
        self.result: list[tuple] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, values=()):
        w = self.warehouse
        w.statements.append(sql)
        if sql.startswith("SELECT to_regclass"):
            self.result = [(values[0] in w.relations,)]
        elif sql.startswith(("CREATE TABLE", "COMMENT ON")):
            w.relations.add(watcher.TABLE)
            if sql.startswith(f"COMMENT ON COLUMN {watcher.TABLE}.kind IS "):
                w.kind_comment = sql.split(" IS ", 1)[1].strip("'")
        elif sql == watcher.KIND_COMMENT_SQL:
            self.result = [(w.kind_comment,)]
        elif sql == "SELECT now()":
            self.result = [(NOW,)]
        elif sql == watcher.QUARANTINE_SQL:
            self.result = w.quarantine
        elif sql == watcher.LATE_SQL:
            self.result = w.late
        elif sql == watcher.RATES_SQL:
            self.result = w.rates
        elif sql.startswith("SELECT kind, subject"):
            self.result = [tuple(key) + tuple(value) for key, value in w.state.items()]
        elif sql.startswith("INSERT"):
            w.state.setdefault(tuple(values[:3]), [values[3], None, None])
        elif sql.startswith("UPDATE") and "recovered_at" in sql:
            w.state[tuple(values[1:])][2] = values[0]
        elif sql.startswith("UPDATE") and "notified_at" in sql:
            w.state[tuple(values[1:])][1] = values[0]
        elif sql.startswith("DELETE"):
            w.state.pop(tuple(values), None)
        else:
            raise AssertionError(sql)

    def fetchone(self):
        return self.result[0]

    def fetchall(self):
        return self.result


@pytest.fixture
def credentials(monkeypatch):
    monkeypatch.setenv("DBT_ENV_SECRET_WAREHOUSE_PASSWORD", "made-up-password")


@pytest.fixture(autouse=True)
def ample_disk(monkeypatch):
    # The check of the disk reads the free space of the folder of the logs, here a temporary folder
    # on the disk of the machine that runs the tests. They give it a terabyte free, so that what
    # they find does not depend on that machine, which can have less than 10 GiB free; a test of a
    # low disk sets its own.
    disk = types.SimpleNamespace(free=1024**4)
    monkeypatch.setattr(watcher.shutil, "disk_usage", lambda path: disk)


def run(warehouse, tmp_path, outcome=True, sent=None):
    def sender(title, body, kind):
        if sent is not None:
            sent.append((title, body, kind))
        return outcome

    return watcher.watch(
        connect=warehouse.connect,
        sender=sender,
        logs=str(tmp_path),
        backup_status=tmp_path / "status.json",
    )


def test_a_run_creates_its_table_as_transformer_and_names_a_new_problem_once(credentials, tmp_path):
    warehouse = Warehouse(quarantine=[("demo_search", "4170000012", "unknown_currency", None)])
    sent = []
    run(warehouse, tmp_path, sent=sent)
    assert {k: v for k, v in warehouse.kwargs.items() if k != "password"} == {
        "host": "warehouse-db",
        "port": 5432,
        "dbname": "warehouse",
        "user": "transformer",
        "connect_timeout": 10,
        "application_name": "agoranomos_watcher",
        "options": "-c lock_timeout=10s -c statement_timeout=30s",
    }
    assert any(
        s.startswith(f"CREATE TABLE IF NOT EXISTS {watcher.TABLE}") for s in warehouse.statements
    )
    [(title, body, kind)] = sent
    assert (title, kind) == ("agoranomos: 1 new problem", "failure")
    assert "- quarantine unknown_currency, demo_search 4170000012, since" in body
    assert warehouse.state[("quarantine", "demo_search 4170000012", "unknown_currency")][1] == NOW
    # The next run says nothing; the run after the account is back says it is gone, and then the
    # row is gone.
    run(warehouse, tmp_path, sent=sent)
    assert len(sent) == 1
    warehouse.quarantine = []
    run(warehouse, tmp_path, sent=sent)
    assert sent[-1][0] == "agoranomos: 1 problem gone"
    assert warehouse.state == {}


def test_a_table_of_an_earlier_release_gets_the_comments_of_this_one(credentials, tmp_path):
    # The comment of the column kind names the kinds of the checks: a run that finds the comment
    # of an earlier release writes the comments again, and the next run leaves them.
    warehouse = Warehouse()
    warehouse.relations.add(watcher.TABLE)
    warehouse.kind_comment = "What the check looks at: quarantine, late, backup or disk."
    run(warehouse, tmp_path)
    assert warehouse.kind_comment == watcher.KIND_COMMENT
    assert not any(s.startswith("CREATE TABLE") for s in warehouse.statements)
    assert (
        sum(s.startswith("COMMENT ON") for s in warehouse.statements) == len(watcher.TABLE_SQL) - 1
    )
    warehouse.statements.clear()
    run(warehouse, tmp_path)
    assert not any(s.startswith("COMMENT ON") for s in warehouse.statements)


def test_a_late_rate_whose_source_loads_is_named_and_one_whose_loads_stopped_is_not(
    credentials, tmp_path
):
    # The Bank of Italy loads every day and brings no newer rate; the ECB is late too, but its
    # loads stopped, which the late check names.
    warehouse = Warehouse(
        late=[
            ("bank_of_italy", "EUR", date(2026, 11, 6), None),
            ("ecb", "EUR", date(2026, 11, 1), None),
        ],
        rates=[rate(), rate("ecb")],
    )
    sent = []
    run(warehouse, tmp_path, sent=sent)
    [(title, body, _)] = sent
    assert title == "agoranomos: 2 new problems"
    assert (
        "- rate_late, bank_of_italy, since 2026-11-07 09:34 UTC (last rate 2026-11-02, 4 business "
        "days ago)" in body
    )
    assert "- late, ecb EUR, since" in body
    assert "rate_late, ecb" not in body
    assert ("rates", "bank_of_italy", "rate_late") in warehouse.state


def test_a_message_that_does_not_go_out_is_sent_again_by_the_next_run(credentials, tmp_path):
    warehouse = Warehouse(quarantine=[("demo_search", "4170000012", "spend_fall", None)])
    sent = []
    run(warehouse, tmp_path, outcome=False, sent=sent)
    assert warehouse.state[("quarantine", "demo_search 4170000012", "spend_fall")][1] is None
    run(warehouse, tmp_path, outcome=True, sent=sent)
    assert [title for title, _, _ in sent] == ["agoranomos: 1 new problem"] * 2
    assert warehouse.state[("quarantine", "demo_search 4170000012", "spend_fall")][1] == NOW


def test_with_no_address_the_rows_wait_and_nothing_is_marked_sent(credentials, tmp_path):
    warehouse = Warehouse(quarantine=[("demo_search", "4170000012", "spend_fall", None)])
    run(warehouse, tmp_path, outcome=None)
    assert warehouse.state[("quarantine", "demo_search 4170000012", "spend_fall")][1] is None


def test_before_the_first_transform_the_checks_of_the_warehouse_find_nothing(credentials, tmp_path):
    warehouse = Warehouse(relations=set())
    sent = []
    result = run(warehouse, tmp_path, sent=sent)
    assert not result.says_something
    assert sent == []


def test_a_check_that_fails_keeps_its_rows_and_fails_the_task_after_the_others(
    credentials, tmp_path, monkeypatch
):
    warehouse = Warehouse(quarantine=[("demo_search", "4170000012", "spend_fall", None)])
    run(warehouse, tmp_path)
    warehouse.quarantine = []

    def broken(*args):
        raise OSError("a made-up error")

    monkeypatch.setattr(watcher, "quarantine_problems", broken)
    monkeypatch.setattr(watcher.shutil, "disk_usage", lambda path: types.SimpleNamespace(free=0))
    sent = []
    with pytest.raises(RuntimeError, match="these checks of the watcher failed: quarantine"):
        run(warehouse, tmp_path, sent=sent)
    assert ("quarantine", "demo_search 4170000012", "spend_fall") in warehouse.state
    # The disk was still checked, and named.
    [(title, body, _)] = sent
    assert title == "agoranomos: 1 new problem"
    assert "- disk_low, since" in body


def test_the_dag_runs_every_15_minutes_by_itself_and_masks_its_secrets():
    tree = ast.parse(DAG_FILE.read_text(encoding="utf-8"))
    [decorator] = [
        decorator
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
        for decorator in node.decorator_list
        if isinstance(decorator, ast.Call) and ast.unparse(decorator.func) == "dag"
    ]
    found = {keyword.arg: ast.unparse(keyword.value) for keyword in decorator.keywords}
    assert found["dag_id"] == "'agoranomos_watcher'"
    assert found["schedule"] == "SCHEDULE"
    assert found["catchup"] == "False"
    assert found["max_active_runs"] == "1"
    assert found["is_paused_upon_creation"] == "False"
    text = DAG_FILE.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("4,19,34,49 * * * *", timezone="UTC")' in text
    calls = [ast.unparse(node) for node in ast.walk(tree)]
    assert "agoranomos_alerts.mask_addresses()" in calls
    assert "mask_secret(maintenance.transformer_credentials()['password'])" in calls
    # The DAG processor parses the file often: the plugin, Apprise and psycopg2 load in the task.
    top = [
        alias.name if isinstance(node, ast.Import) else node.module
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in node.names
    ]
    assert not {"agoranomos_alerts", "apprise", "psycopg2"} & set(top)
