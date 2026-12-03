"""Tests of the planner of the history that Google Ads, Meta, TikTok and GA4 share
(airflow/dags/agoranomos_pipelines/history.py; ADR-0038, "The first load").

dlt is in the Airflow image and not in the development environment, so the module is imported with
a stand-in of dlt that loads nothing, and a stand-in pipeline that answers the queries of the plan
from what a test says the dataset holds. The plan of each source, with its accounts and its first
day, is tested with its own load, in test_google_ads_source.py, test_meta_ads_source.py,
test_tiktok_ads_source.py and test_ga4_source.py."""

import importlib
import logging
import sys
import types
from datetime import UTC, date, datetime, timedelta

import pytest

GOOGLE = ("google_ads", "raw_google_ads", ["1111111111", "2222222222"])
META = ("meta_ads", "raw_meta_ads", ["1111111111111111", "2222222222222222"])
# The advertiser IDs of TikTok, of 19 digits, as its guide shows one.
TIKTOK = ("tiktok_ads", "raw_tiktok_ads", ["7000000000000000001", "7000000000000000002"])
# GA4 (ADR-0054), whose accounts are the digits of its properties.
GA4 = ("ga4", "raw_ga4", ["123456789", "987654321"])
SOURCES = [GOOGLE, META, TIKTOK, GA4]
LIMIT = date(2023, 10, 1)


class UndefinedRelation(Exception):
    pass


class StandInClient:
    def __init__(self, pipeline):
        self.pipeline = pipeline

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def make_qualified_table_name(self, name):
        return f'"{self.pipeline.dataset_name}"."{name}"'

    def execute_sql(self, sql):
        self.pipeline.queries.append(sql)
        state = self.pipeline.state
        if sql.startswith("SELECT count(*) FROM ") and '"_dlt_loads"' in sql:
            if state["loads"] is None:
                raise UndefinedRelation(sql)
            return [(state["loads"],)]
        if sql.startswith("SELECT account_id, window_from, window_to FROM core.loads "):
            return state["core_windows"]
        if sql.startswith("SELECT account_id, kind, outcome, max(finished_at) FROM core.loads "):
            if state["attempts"] is None:
                raise UndefinedRelation(sql)
            return state["attempts"]
        if sql.startswith("SELECT count(DISTINCT j._dlt_load_id) "):
            return [(state["waiting"],)]
        if sql.startswith("SELECT j.account_id, j.window_from, j.window_to "):
            return state["windows"]
        raise AssertionError(f"an unexpected query: {sql}")


class StandInPipeline:
    def __init__(self, dataset_name, **state):
        self.dataset_name, self.queries = dataset_name, []
        self.state = {
            "loads": 1,
            "core_windows": [],
            "attempts": [],
            "waiting": 0,
            "windows": [],
            **state,
        }

    def sql_client(self):
        return StandInClient(self)


class StandInCursor:
    def __init__(self, connection):
        self.connection, self.rows = connection, []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, parameters=None):
        self.connection.queries.append((sql, parameters))
        if sql == "SET TRANSACTION READ ONLY":
            self.rows = []
        elif "JOIN core.account_quarantine" in sql:
            self.rows = [row for row in self.connection.held if row[0] in parameters["accounts"]]
        elif sql.startswith("SELECT account_id, load_id, window_from, window_to FROM core.loads "):
            self.rows = [row for row in self.connection.whole if row[0] in parameters["accounts"]]
        else:
            raise AssertionError(f"an unexpected query: {sql}")

    def fetchall(self):
        return self.rows


class StandInConnection:
    """The connection of the plan as transformer: the loads of the history that the checks of
    quarantine hold, as (account, load id, first day, last day, reasons), and the whole loads, as
    (account, load id, first day, last day)."""

    def __init__(self, held=(), whole=()):
        self.held, self.whole = list(held), list(whole)
        self.queries, self.closed, self.committed = [], False, False

    def __call__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.committed = exc[0] is None
        return False

    def cursor(self):
        return StandInCursor(self)

    def close(self):
        self.closed = True


@pytest.fixture
def history(monkeypatch):
    modules = {
        "dlt": types.ModuleType("dlt"),
        "dlt.destinations": types.ModuleType("dlt.destinations"),
        "dlt.destinations.exceptions": types.ModuleType("dlt.destinations.exceptions"),
    }
    modules["dlt.destinations.exceptions"].DatabaseUndefinedRelation = UndefinedRelation
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    names = ("agoranomos_pipelines.history", "agoranomos_pipelines.loads")
    for name in names:
        sys.modules.pop(name, None)
    module = importlib.import_module("agoranomos_pipelines.history")
    # No load of the history is held unless a test says so, and no test reaches a warehouse.
    monkeypatch.setattr(module, "transformer_connection", StandInConnection())
    yield module
    for name in names:
        sys.modules.pop(name, None)


def test_the_history_starts_on_the_first_day_of_the_month_36_months_before(history):
    # ADR-0034: the last 36 months, from the first day of their month.
    assert history.HISTORY_MONTHS == 36
    assert history.history_start(date(2026, 10, 28)) == date(2023, 10, 1)
    assert history.history_start(date(2026, 1, 1)) == date(2023, 1, 1)
    assert history.history_start(date(2026, 12, 31)) == date(2023, 12, 1)
    assert history.history_start(date(2026, 3, 31), 37) == date(2023, 2, 1)
    # The same day of a month before, or the last day of a shorter month.
    assert history.months_back(date(2026, 10, 29), 37) == date(2023, 9, 29)
    assert history.months_back(date(2026, 3, 31), 37) == date(2023, 2, 28)
    assert history.months_back(date(2027, 5, 31), 39) == date(2024, 2, 29)
    assert history.months_back(date(2026, 1, 15), 1) == date(2025, 12, 15)


def test_a_quarter_runs_from_its_first_to_its_last_day(history):
    assert history.quarter(date(2026, 2, 28)) == (date(2026, 1, 1), date(2026, 3, 31))
    assert history.quarter(date(2026, 4, 1)) == (date(2026, 4, 1), date(2026, 6, 30))
    assert history.quarter(date(2026, 12, 31)) == (date(2026, 10, 1), date(2026, 12, 31))


@pytest.mark.parametrize(
    ("usual", "count"),
    [
        # The usual window of Google Ads, 90 days, of Meta, 28 days, and of GA4, 14 days, ending on
        # 28 October 2026 in one account and on the 27th in the other, in another time zone: GA4
        # lacks the first days of October too.
        (90, 12),
        (28, 12),
        (14, 13),
    ],
)
def test_the_history_goes_by_quarters_from_the_newest_back_to_the_limit(history, usual, count):
    # ADR-0038: a portion is one quarter across all the accounts that lack it, from the new
    # quarters to the old ones, until every account holds its days back to the limit; an account
    # without a load waits for its usual window.
    known = {
        "1": [(date.fromordinal(date(2026, 10, 27).toordinal() - usual + 1), date(2026, 10, 27))],
        "2": [(date.fromordinal(date(2026, 10, 28).toordinal() - usual + 1), date(2026, 10, 28))],
        "3": [],
    }
    portions = []
    while (portion := history.next_portion(known, LIMIT)) is not None:
        portions.append(portion)
        for account_id in portion.accounts:
            known[account_id].append((portion.first, portion.last))
        assert len(portions) < 20, "the history never ends"
    assert len(portions) == count
    assert [p.first for p in portions] == sorted((p.first for p in portions), reverse=True)
    for portion in portions:
        assert history.quarter(portion.first) == history.quarter(portion.last)
        assert portion.accounts == ("1", "2")
    assert (portions[-1].first, portions[-1].last) == (LIMIT, date(2023, 12, 31))
    assert history.missing(known["1"], LIMIT) == history.missing(known["2"], LIMIT) == []


def test_an_account_whose_history_fails_holds_up_no_other_account(history):
    # One account fails at its first portion, as one that its platform refuses would: the portions
    # go on with the others back to the limit, and the failed account waits until a load of its
    # usual window has ended since, then its portion comes again, alone, and its history goes on.
    known = {
        account_id: [(date(2026, 7, 31), date(2026, 10, 28))] for account_id in ("1", "2", "3")
    }
    failed, broken, moment = {}, {"1"}, datetime(2026, 10, 29, 12, tzinfo=UTC)
    portions = []
    while (portion := history.next_portion(known, LIMIT, failed)) is not None:
        portions.append(portion)
        moment += timedelta(hours=1)
        for account_id in portion.accounts:
            if account_id in broken:
                failed[account_id] = history.Failure(moment, again=False)
            else:
                known[account_id].append((portion.first, portion.last))
                failed.pop(account_id, None)
        assert len(portions) < 30, "the history never ends"
    first = history.Portion(("1", "2", "3"), date(2026, 7, 1), date(2026, 7, 30))
    assert portions[0] == first
    # The eleven quarters before it, of the two others alone.
    assert len(portions) == 12
    assert all(portion.accounts == ("2", "3") for portion in portions[1:])
    assert (portions[-1].first, portions[-1].last) == (LIMIT, date(2023, 12, 31))
    assert history.missing(known["1"], LIMIT) == [(LIMIT, date(2026, 7, 30))]
    # A load of its usual window has ended since: its quarter comes again, of it alone.
    failed["1"] = history.Failure(failed["1"].at, again=True)
    assert history.next_portion(known, LIMIT, failed) == history.Portion(
        ("1",), date(2026, 7, 1), date(2026, 7, 30)
    )
    # Once it is loaded, it goes on as any other.
    known["1"].append((date(2026, 7, 1), date(2026, 7, 30)))
    del failed["1"]
    assert history.next_portion(known, LIMIT, failed) == history.Portion(
        ("1",), date(2026, 4, 1), date(2026, 6, 30)
    )


def test_the_accounts_set_aside_come_again_the_one_that_failed_longest_ago_first(history):
    usual = [(date(2026, 7, 31), date(2026, 10, 28))]
    known = {
        # Failed on the newest quarter, an hour after the other.
        "1": list(usual),
        # Failed on the quarter before, after it loaded the newest one.
        "2": [*usual, (date(2026, 7, 1), date(2026, 7, 30))],
        # Holds its history.
        "3": [(LIMIT, date(2026, 10, 28))],
    }
    at = datetime(2026, 10, 30, 9, tzinfo=UTC)
    failed = {
        "1": history.Failure(at + timedelta(hours=1), again=True),
        "2": history.Failure(at, again=True),
    }
    # The quarter that the account that failed first lacks, of each account that lacks it.
    assert history.next_portion(known, LIMIT, failed) == history.Portion(
        ("1", "2"), date(2026, 4, 1), date(2026, 6, 30)
    )
    failed["2"] = history.Failure(at + timedelta(hours=2), again=True)
    assert history.next_portion(known, LIMIT, failed) == history.Portion(
        ("1",), date(2026, 7, 1), date(2026, 7, 30)
    )
    # An account that waits for its usual window is not taken, nor one that lacks no day.
    failed["1"] = history.Failure(at + timedelta(hours=1), again=False)
    failed["3"] = history.Failure(at, again=True)
    assert history.next_portion(known, LIMIT, failed) == history.Portion(
        ("2",), date(2026, 4, 1), date(2026, 6, 30)
    )
    failed["2"] = history.Failure(at + timedelta(hours=2), again=False)
    assert history.next_portion(known, LIMIT, failed) is None


def test_the_failures_are_the_accounts_whose_newest_load_of_the_history_failed(history):
    source, dataset, _ = GOOGLE
    at = datetime(2026, 10, 30, 10, tzinfo=UTC)
    hour = timedelta(hours=1)
    pipeline = StandInPipeline(
        dataset,
        attempts=[
            # Its usual window loaded after its history failed.
            ("1", "history", "failed", at),
            ("1", "history", "loaded", at - hour),
            ("1", "window", "loaded", at + hour),
            # A later load of its history loaded it.
            ("2", "history", "failed", at),
            ("2", "history", "loaded", at + hour),
            # Its usual window has not loaded since.
            ("3", "history", "failed", at),
            ("3", "window", "loaded", at - hour),
            ("3", "window", "failed", at + hour),
            # A failed usual window sets nothing aside.
            ("4", "window", "failed", at),
        ],
    )
    assert history.failures(pipeline, source, ["4", "3", "2", "1", "5"]) == {
        "1": history.Failure(at, again=True),
        "3": history.Failure(at, again=False),
    }
    assert pipeline.queries == [
        "SELECT account_id, kind, outcome, max(finished_at) FROM core.loads "
        "WHERE source = 'google_ads' AND account_id IN ('1', '2', '3', '4', '5') "
        "GROUP BY account_id, kind, outcome"
    ]
    # A warehouse without core.loads: none.
    assert history.failures(StandInPipeline(dataset, attempts=None), source, ["1"]) == {}


@pytest.mark.parametrize(("source", "dataset", "accounts"), SOURCES)
def test_the_plan_goes_on_without_an_account_whose_history_failed(
    history, caplog, source, dataset, accounts
):
    one, two = accounts
    at = datetime(2026, 10, 30, 10, tzinfo=UTC)
    pipeline = StandInPipeline(
        dataset,
        windows=[
            (one, date(2026, 7, 31), date(2026, 10, 28)),
            (two, date(2026, 7, 31), date(2026, 10, 28)),
            (two, date(2026, 7, 1), date(2026, 7, 30)),
        ],
        attempts=[(one, "history", "failed", at), (one, "window", "loaded", at)],
    )
    with caplog.at_level(logging.INFO):
        portion = history.planned(pipeline, source, "The platform", accounts, LIMIT)
    assert portion == history.Portion((two,), date(2026, 4, 1), date(2026, 6, 30))
    said = f"The newest load of the history of 1 accounts ({one}) of The platform failed for them"
    assert said in caplog.text
    # Once the other holds its history, nothing, until a load of the usual window of the failed
    # account ends with it loaded.
    pipeline.state["windows"].append((two, LIMIT, date(2026, 6, 30)))
    caplog.clear()
    with caplog.at_level(logging.INFO):
        assert history.planned(pipeline, source, "The platform", accounts, LIMIT) is None
    assert "No account of The platform that the history may take now lacks a day" in caplog.text
    assert "holds its days back to" not in caplog.text
    pipeline.state["attempts"].append((one, "window", "loaded", at + timedelta(days=1)))
    assert history.planned(pipeline, source, "The platform", accounts, LIMIT) == history.Portion(
        (one,), date(2026, 7, 1), date(2026, 7, 30)
    )


def test_the_parameters_of_a_run_name_a_portion_with_the_form_of_the_platform(history):
    class PlatformError(RuntimeError):
        pass

    def portion(*args):
        return history.portion_from(
            *args, form=history.ACCOUNT_ID, shape="digits", error=PlatformError
        )

    assert portion(None, None, None) is None
    assert portion(["2", "1", "2"], "2026-01-01", "2026-03-31") == history.Portion(
        ("1", "2"), date(2026, 1, 1), date(2026, 3, 31)
    )
    assert history.Portion((), date(2026, 1, 1), date(2026, 3, 31)).conf() == {
        "accounts": [],
        "window_from": "2026-01-01",
        "window_to": "2026-03-31",
    }
    for args, message in (
        ((["1"], None, None), "names the days of their history too"),
        (([], "2026-01-01", None), "both window_from and window_to"),
        (([], "2026-02-30", "2026-03-31"), "are dates"),
        (([], "2026-04-01", "2026-03-31"), "is after window_to"),
        ((["act_1"], "2026-01-01", "2026-03-31"), "an account of a run is digits, not 'act_1'"),
    ):
        with pytest.raises(PlatformError, match=message):
            portion(*args)


@pytest.mark.parametrize(("source", "dataset", "accounts"), SOURCES)
def test_the_plan_of_a_source_reads_its_own_journal_and_its_rows_of_core_loads(
    history, caplog, source, dataset, accounts
):
    one, two = accounts
    pipeline = StandInPipeline(
        dataset,
        windows=[
            (one, date(2026, 7, 30), date(2026, 10, 27)),
            (one, None, None),
            (two, date(2026, 7, 31), date(2026, 10, 28)),
        ],
        core_windows=[(two, date(2026, 4, 1), date(2026, 7, 30))],
    )
    with caplog.at_level(logging.INFO):
        portion = history.planned(pipeline, source, "The platform", [two, one], LIMIT)
    assert portion == history.Portion((one,), date(2026, 7, 1), date(2026, 7, 29))
    assert "of 1 accounts (" + one + ") of The platform" in caplog.text
    # The queries as the plan sends them, with the names of the source and of its dataset.
    queries = [
        'SELECT count(*) FROM "DATASET"."_dlt_loads" WHERE status = 0',
        "SELECT count(DISTINCT j._dlt_load_id) "
        'FROM "DATASET"."_agoranomos_loads" AS j '
        'JOIN "DATASET"."_dlt_loads" AS l '
        "ON l.load_id = j._dlt_load_id AND l.status = 0 "
        "WHERE NOT EXISTS (SELECT FROM core.loads AS p "
        "WHERE p.source = 'SOURCE' AND p.load_id = j._dlt_load_id "
        "AND p.account_id = j.account_id)",
        'SELECT count(*) FROM "DATASET"."_dlt_loads" WHERE status = 0',
        "SELECT account_id, window_from, window_to FROM core.loads "
        "WHERE source = 'SOURCE' AND outcome = 'loaded' AND kind <> 'intraday' "
        "AND account_id IN ('ONE', 'TWO')",
        "SELECT j.account_id, j.window_from, j.window_to "
        'FROM "DATASET"."_agoranomos_loads" AS j '
        'JOIN "DATASET"."_dlt_loads" AS l '
        "ON l.load_id = j._dlt_load_id AND l.status = 0 "
        "WHERE j.status = 'loaded' AND j.kind IS DISTINCT FROM 'intraday' "
        "AND j.account_id IN ('ONE', 'TWO')",
        "SELECT account_id, kind, outcome, max(finished_at) FROM core.loads "
        "WHERE source = 'SOURCE' AND account_id IN ('ONE', 'TWO') "
        "GROUP BY account_id, kind, outcome",
    ]
    names = {"DATASET": dataset, "SOURCE": source, "ONE": one, "TWO": two}
    for name, value in names.items():
        queries = [query.replace(name, value) for query in queries]
    assert pipeline.queries == queries


@pytest.mark.parametrize(("source", "dataset", "accounts"), SOURCES)
def test_the_plan_of_a_source_waits_for_its_own_loads_that_no_run_pinned(
    history, caplog, source, dataset, accounts
):
    pipeline = StandInPipeline(
        dataset, waiting=2, windows=[(accounts[0], date(2026, 7, 30), date(2026, 10, 27))]
    )
    with caplog.at_level(logging.INFO):
        assert history.planned(pipeline, source, "The platform", accounts, LIMIT) is None
    assert "2 whole loads of The platform wait for the run of the transform" in caplog.text
    # It reads the windows no more.
    assert not [q for q in pipeline.queries if "window_from" in q]


def test_the_plan_starts_nothing_before_a_first_load_or_once_the_history_is_whole(history, caplog):
    source, dataset, (one, two) = META
    # A dataset that no load wrote yet: no journal, and core.loads holds nothing of the source.
    empty = StandInPipeline(dataset, loads=None)
    assert history.waiting(empty, source) == 0
    assert history.known_windows(empty, source, [one]) == {one: []}
    assert history.planned(empty, source, "Meta", [one, two], LIMIT) is None
    whole = StandInPipeline(
        dataset,
        windows=[(one, LIMIT, date(2026, 10, 27)), (two, date(2023, 9, 1), date(2026, 10, 28))],
    )
    with caplog.at_level(logging.INFO):
        assert history.planned(whole, source, "Meta", [one, two], LIMIT) is None
    said = "Every account of Meta that has had its usual window holds its days back to 2023-10-01"
    assert said in caplog.text


def test_the_history_of_tiktok_goes_by_quarters_from_its_28_days_back_to_the_limit(history):
    # ADR-0053: the usual window of an advertiser is 28 days in its time zone, and the history goes
    # back to the first day of the month 36 months before yesterday, with no oldest day of TikTok,
    # a quarter a portion for every advertiser that lacks it. An advertiser named in clients.toml
    # that no load has taken yet waits for its usual window.
    source, dataset, (one, two) = TIKTOK
    three = "7000000000000000003"
    pipeline = StandInPipeline(
        dataset,
        windows=[
            (one, date(2026, 9, 30), date(2026, 10, 27)),
            (two, date(2026, 10, 1), date(2026, 10, 28)),
        ],
    )
    portions = []
    while portion := history.planned(pipeline, source, "TikTok", [one, two, three], LIMIT):
        portions.append(portion)
        for account_id in portion.accounts:
            pipeline.state["windows"].append((account_id, portion.first, portion.last))
        assert len(portions) < 20, "the history never ends"
    # The third quarter of 2026 back to the fourth of 2023.
    assert len(portions) == 12
    assert portions[0] == history.Portion((one, two), date(2026, 7, 1), date(2026, 9, 30))
    assert all(portion.accounts == (one, two) for portion in portions)
    assert (portions[-1].first, portions[-1].last) == (LIMIT, date(2023, 12, 31))
    for portion in portions:
        assert history.quarter(portion.first) == history.quarter(portion.last)
        assert portion.conf()["accounts"] == [one, two]


def test_the_code_and_the_accounts_of_a_query_are_checked(history):
    pipeline = StandInPipeline("raw_meta_ads")
    for source, accounts in (
        ("meta_ads'; --", ["1"]),
        ("Meta", ["1"]),
        ("meta_ads", []),
        ("meta_ads", ["act_1"]),
        ("meta_ads", ["1' OR true --"]),
    ):
        with pytest.raises(ValueError, match=r"the code of a source|one account ID of digits"):
            history.known_windows(pipeline, source, accounts)
    with pytest.raises(ValueError, match="the code of a source is lower case letters"):
        history.waiting(pipeline, "meta ads")
    assert pipeline.queries == []
    assert history.checked("google_ads", ["2", "1"]) == ["1", "2"]


# The days of a quarter of the history of an account, as a portion of 2024 that the checks of
# quarantine held on the long-running stand, and its usual window.
HELD_FIRST, HELD_LAST = date(2024, 7, 1), date(2024, 9, 30)
USUAL = (date(2026, 10, 1), date(2026, 10, 28))


def held_load(account_id, load_id, first=HELD_FIRST, last=HELD_LAST, reasons=("totals_differ",)):
    return (account_id, load_id, first, last, list(reasons))


def test_a_held_load_of_the_history_is_taken_once_more_and_then_left_to_a_person(history):
    def again(held, whole, failed=None):
        loads = {}
        for account_id, load_id, first, last in whole:
            loads.setdefault(account_id, []).append((load_id, first, last))
        found = [history.Held(a, i, f, t, tuple(r)) for a, i, f, t, r in held]
        taken, waits = history.held_again(found, loads, LIMIT, failed)
        return [h.load_id for h in taken], [h.load_id for h in waits]

    portion = ("1", "1732000000.5", HELD_FIRST, HELD_LAST)
    daily = ("1", "1732100000.25", *USUAL)
    # A held portion that no newer load covers: taken once more. A daily window after it, whose
    # days are others, covers none of it.
    assert again([held_load("1", "1732000000.5")], [portion, daily]) == (["1732000000.5"], [])
    # A newer load of part of its days covers it not whole: still taken.
    part = ("1", "1732200000", HELD_FIRST, date(2024, 8, 31))
    assert again([held_load("1", "1732000000.5")], [portion, part]) == (["1732000000.5"], [])
    # The load that took it once more, newer and of the same days, held too: the first is covered,
    # and the second, which covers an older held load, stays for a person. Load ids compare as
    # numbers, not as text.
    retry = ("1", "1732300000", HELD_FIRST, HELD_LAST)
    assert again(
        [held_load("1", "1732000000.5"), held_load("1", "1732300000")], [portion, daily, retry]
    ) == ([], ["1732300000"])
    # A newer load that covers it and passed the checks: nothing of it, as the account is held
    # for another load, which comes once more on its own.
    other = held_load("1", "1732050000", date(2024, 4, 1), date(2024, 6, 30))
    assert again(
        [held_load("1", "1732000000.5"), other],
        [portion, retry, ("1", "1732050000", date(2024, 4, 1), date(2024, 6, 30))],
    ) == (["1732050000"], [])
    # The held load of another account is its own.
    assert again(
        [held_load("1", "1732300000"), held_load("2", "1732000000.5")],
        [retry, ("2", "1732000000.5", HELD_FIRST, HELD_LAST)],
    ) == (["1732300000", "1732000000.5"], [])
    # One that starts before the first day of the history, which a load may no longer reach.
    old = held_load("1", "1732000000.5", date(2023, 7, 1), date(2023, 9, 30))
    assert again([old], [("1", "1732000000.5", date(2023, 7, 1), date(2023, 9, 30))]) == (
        [],
        ["1732000000.5"],
    )
    # An account that the newest load of its history failed for, as the load that took it once
    # more, waits for its usual window, and then comes once more.
    at = datetime(2026, 10, 30, 10, tzinfo=UTC)
    failed = {"1": history.Failure(at, again=False)}
    assert again([held_load("1", "1732000000.5")], [portion], failed) == ([], [])
    failed = {"1": history.Failure(at, again=True)}
    assert again([held_load("1", "1732000000.5")], [portion], failed) == (["1732000000.5"], [])


def test_the_portion_of_held_loads_takes_the_newest_days_for_every_account_held_on_them(history):
    assert history.held_portion([]) is None
    loads = [
        history.Held("3", "1732000000", date(2024, 4, 1), date(2024, 6, 30), ("totals_differ",)),
        history.Held("2", "1732000001", HELD_FIRST, HELD_LAST, ("totals_differ",)),
        history.Held("1", "1732000001", HELD_FIRST, HELD_LAST, ("negative_measure",)),
    ]
    assert history.held_portion(loads) == history.Portion(("1", "2"), HELD_FIRST, HELD_LAST)


@pytest.mark.parametrize(("source", "dataset", "accounts"), SOURCES)
def test_the_plan_takes_a_held_portion_once_more_first_and_only_once(
    history, caplog, source, dataset, accounts
):
    # The case of the stand: a portion of a quarter of 2024 held in quarantine for G0a, whose days
    # the plan counts as loaded, while the history goes on to the older quarters.
    one, two = accounts
    pipeline = StandInPipeline(
        dataset,
        core_windows=[
            (one, *USUAL),
            (two, *USUAL),
            (one, date(2024, 10, 1), date(2026, 9, 30)),
            (two, date(2024, 10, 1), date(2026, 9, 30)),
            (one, HELD_FIRST, HELD_LAST),
            (two, HELD_FIRST, HELD_LAST),
        ],
    )
    held = held_load(one, "1732000000.5")
    whole = [(one, "1732000000.5", HELD_FIRST, HELD_LAST), (one, "1732100000", *USUAL)]
    connection = StandInConnection(held=[held], whole=whole)
    with caplog.at_level(logging.INFO):
        portion = history.planned(pipeline, source, "The platform", accounts, LIMIT, connection)
    # It comes first, before the older quarter that both accounts lack.
    assert portion == history.Portion((one,), HELD_FIRST, HELD_LAST)
    said = (
        f"The checks of quarantine hold the load of the history of 1 accounts ({one}) of The "
        "platform from 2024-07-01 to 2024-09-30 (totals_differ): the history takes those days "
        "once more"
    )
    assert said in caplog.text
    # It reads as transformer, read-only, the held loads of the accounts of the source and the
    # whole loads of the held account, and closes the connection.
    assert [(sql.split(" ")[0], parameters) for sql, parameters in connection.queries] == [
        ("SET", None),
        ("SELECT", {"source": source, "accounts": sorted(accounts)}),
        ("SELECT", {"source": source, "accounts": [one]}),
    ]
    assert connection.closed
    assert connection.committed
    # The newer load of the same days is held too: the plan goes on with the history, and says
    # what a person can do.
    connection = StandInConnection(
        held=[held, held_load(one, "1732300000")],
        whole=[*whole, (one, "1732300000", HELD_FIRST, HELD_LAST)],
    )
    caplog.clear()
    with caplog.at_level(logging.INFO):
        portion = history.planned(pipeline, source, "The platform", accounts, LIMIT, connection)
    assert portion == history.Portion((one, two), date(2024, 4, 1), date(2024, 6, 30))
    said = (
        f"The checks of quarantine hold the load 1732300000 of the history of the account {one} "
        "of The platform, from 2024-07-01 to 2024-09-30 (totals_differ), which took those days "
        "once more: the history does not take them again, and the account stays in quarantine "
        "until a person acts: the card Accounts in quarantine of the Ops collection gives the "
        "reason"
    )
    assert said in caplog.text
    assert "platform_totals_tolerance of dbt/dbt_project.yml" in caplog.text
    assert "takes those days once more" not in caplog.text


def test_the_held_loads_are_read_only_for_the_accounts_of_the_source(history):
    connection = StandInConnection(held=[], whole=[("1", "1732000000", *USUAL)])
    assert history.held_loads("meta_ads", ["2", "1"], connection) == ([], {})
    # With no held load, the whole loads are not read.
    assert len(connection.queries) == 2
    sql = connection.queries[1][0]
    for part in (
        "JOIN core.account_quarantine AS q",
        "l.kind = 'history' AND l.outcome = 'loaded' AND l.status = 'pinned'",
        "q.reason NOT IN ('load_failed', 'source_stopped')",
        "l.account_id = ANY(%(accounts)s)",
    ):
        assert part in sql
    with pytest.raises(ValueError, match="one account ID of digits"):
        history.held_loads("meta_ads", ["act_1"], StandInConnection())
