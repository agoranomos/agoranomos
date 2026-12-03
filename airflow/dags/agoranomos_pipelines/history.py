"""history: the planner of the history of the ad platforms, which the loads of Google Ads, of Meta,
of TikTok and of GA4 share (ADR-0038, "The first load").

The first load of an account takes the usual window of its platform, so that a dashboard fills in
minutes, and its history comes after it, in the background, in portions: the DAG of the history of
a source runs after each run of the transform that succeeded, on the asset TRANSFORMED, and starts
at most one portion, a run of the DAG of the load of the source with the accounts and the days of
the portion as its parameters (Portion.conf). A portion is the newest calendar quarter that an
account of the source lacks days of, for every account of the source that lacks days of it
(next_portion), so that each portion goes from raw to the core whole before the next one starts,
from the new quarters to the old ones, back to a first day that the source gives: the first day of
the month 36 months before yesterday (ADR-0034), and for Meta never before the 37 months past which
the API refuses a start date (meta_ads.oldest); TikTok keeps its reports with no such limit
(tiktok_ads.history_limit).

The plan of a source reads, as the role loader, the windows of the whole loads of each account in
the journal _agoranomos_loads of its raw dataset and in core.loads, of the kinds window and
history, and not those of the kind intraday, which take days still in progress (known_windows,
ADR-0051), and asks the API of the platform nothing. It starts nothing while a whole load of the
source waits for the run of the transform that pins it (waiting), before the first load of an
account, whose usual window comes first, or once every account holds its days back to the first
day. Each source plans on its own: the loads of two sources may run at the same time, as their
APIs and quotas are apart, and the one transform takes them one run at a time (max_active_runs of
the transform, and the pin of ADR-0046, which reads only the loads that have ended). A load of the
kind intraday that has ended and waits for its pin holds the plan back as any such load does
(waiting), for one run of the transform.

An account that the newest load of its history failed for, an error of its API or a Meta account
that ran out of the time of its portion, is set aside (failures), so that it never holds up the
other accounts of its source: a portion that fails for every account it takes fails the task of
its load, which then updates no asset, so the next plan waits for a run of the transform that
another load starts, and a portion that took the account again and again would hold the others as
long; one that fails for some of its accounts fails its run after the transform has started for
the others (outcome.py), and would fail it again and again. The
portions go on without it, and once no other account lacks a day, a portion takes it again, the
account that failed longest ago first, if a load of its usual window has ended with it loaded since
it failed: an account that its platform refuses whole waits for that, and one whose history alone
fails is taken again at most once for each load of its usual window. A load of its history that
ends with it loaded, by a portion or by a person with the parameters of a run, puts it back among
the others.

A load of the history that ends with an account loaded, and whose data fails a check of the
quarantine of a run of the transform, such as G0a with totals_differ, stays pinned and holds the
account in quarantine with every later load of it (ADR-0035, ADR-0046), and its days count as
loaded here. A daily window reads its days again, and its newer load replaces the held one, as
staging reads the newest pinned load of each account and day; nothing reads the days of a portion
again. So the plan takes such a load once more, first (held_loads, held_again): a load of the kind
history, loaded, pinned and never accepted, that the journal core.account_quarantine names for a
check of its data, which no newer whole load of the account covers. The newer load of the same
days replaces it, and when it passes, the next run takes the account out of quarantine and accepts
its loads, the held one and the later ones among them. Once only: a held load that covers an older
held load of its account is the one that the plan took once more, or a person took by hand, and
the plan does not take it again; the account stays in quarantine for a person, and the log says
what to look at. The plan reads the journal as transformer, as the watcher does (watcher.py): it
gives no role a new right, and loader, which reads core.loads, reads nothing of the quarantine.
"""

from __future__ import annotations

import calendar
import logging
import re
from collections.abc import Callable, Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from dlt.destinations.exceptions import DatabaseUndefinedRelation

from agoranomos_pipelines.loads import FAILED, HISTORY, INTRADAY, LOADED, LOADS, WINDOW, has_loads

log = logging.getLogger(__name__)

# The history of a real source takes the last 36 months (ADR-0034).
HISTORY_MONTHS = 36
# The code of a source goes into SQL as it is, as do the IDs of its accounts, which are digits on
# every platform that plans a history: ten on Google Ads, more on Meta and on TikTok.
SOURCE = re.compile(r"[a-z][a-z0-9_]*")
ACCOUNT_ID = re.compile(r"[0-9]{1,20}")
# The reasons of quarantine that are no check of the data of a load (dbt/macros/quarantine.sql):
# a load that failed for an account, which has no days to read again and which the failures below
# take, and the stop of a source with more than half of its accounts in quarantine, which the
# journal gives the newest load that the run read of each account of the source, whatever it holds.
NOT_THE_DATA = ("load_failed", "source_stopped")
# What a person does about an account whose load of the history the checks held twice.
FOR_A_PERSON = (
    "the card Accounts in quarantine of the Ops collection gives the reason and what the check "
    "found; for totals_differ, the share of the platform in platform_totals_tolerance of "
    "dbt/dbt_project.yml decides how far the campaigns may differ from the totals of the account, "
    "and a run of the load with window_from, window_to and accounts takes the days again"
)
# The loads of the history of the accounts of a source that the checks of quarantine hold, as
# transformer, which reads core.loads and the journal core.account_quarantine: pinned and loaded,
# with the reasons for a check of their data.
HELD_SQL = (
    "SELECT l.account_id, l.load_id, l.window_from, l.window_to, "  # noqa: S608 (constants)
    "array_agg(DISTINCT q.reason ORDER BY q.reason) "
    "FROM core.loads AS l JOIN core.account_quarantine AS q "
    "ON q.source = l.source AND q.load_id = l.load_id AND q.account_id = l.account_id "
    "WHERE l.source = %(source)s AND l.account_id = ANY(%(accounts)s) "
    f"AND l.kind = '{HISTORY}' AND l.outcome = '{LOADED}' AND l.status = 'pinned' "
    f"AND q.reason NOT IN ({', '.join(f"'{reason}'" for reason in NOT_THE_DATA)}) "
    "GROUP BY l.account_id, l.load_id, l.window_from, l.window_to"
)
# The whole loads of those accounts, pinned or accepted, of the kinds window and history: the
# newer ones that may cover a held load.
WHOLE_SQL = (
    "SELECT account_id, load_id, window_from, window_to FROM core.loads "  # noqa: S608 (constants)
    "WHERE source = %(source)s AND account_id = ANY(%(accounts)s) "
    f"AND outcome = '{LOADED}' AND kind <> '{INTRADAY}'"
)
SESSION_OPTIONS = "-c lock_timeout=10s -c statement_timeout=60s"


@dataclass(frozen=True)
class Portion:
    """A load of the history (ADR-0038, "The first load"): the days from first to last of some
    accounts, which a run of the DAG of the load takes from its parameters, with the kind history
    in the journal. No accounts are every account of the deployment."""

    accounts: tuple[str, ...]
    first: date
    last: date

    def conf(self) -> dict[str, object]:
        """The parameters of the run of the DAG of the load that takes the portion."""
        return {
            "accounts": list(self.accounts),
            "window_from": self.first.isoformat(),
            "window_to": self.last.isoformat(),
        }


@dataclass(frozen=True)
class Failure:
    """An account that the newest load of its history failed for: when that load ended (at), and
    whether a load of the usual window of the account has ended with it loaded since (again)."""

    at: datetime
    again: bool


@dataclass(frozen=True)
class Held:
    """A load of the history of an account that the checks of quarantine hold (ADR-0035): pinned,
    loaded and never accepted, with the days of its window, from first to last, and the codes of
    the reasons that core.account_quarantine gives it."""

    account_id: str
    load_id: str
    first: date
    last: date
    reasons: tuple[str, ...]


def portion_from(
    account_ids: Iterable[str] | None,
    first: str | None,
    last: str | None,
    *,
    form: re.Pattern,
    shape: str,
    error: type[Exception],
) -> Portion | None:
    """The portion that the parameters of a run of the DAG of a load name: accounts, each of the
    form of its platform, which shape says in words, or none for every account, and the first and
    last day, as ISO dates; none when the run names no days, as a scheduled run does, which takes
    the usual window of each account. A wrong parameter raises error, that of the platform."""
    account_ids = list(account_ids or ())
    if first is None and last is None:
        if account_ids:
            raise error(
                "a run of some accounts names the days of their history too: window_from and "
                "window_to"
            )
        return None
    if first is None or last is None:
        raise error("a run of the history names both window_from and window_to")
    try:
        days = date.fromisoformat(first), date.fromisoformat(last)
    except (TypeError, ValueError):
        raise error("window_from and window_to are dates, such as 2026-07-01") from None
    if days[0] > days[1]:
        raise error(f"window_from {first} is after window_to {last}")
    wrong = [account_id for account_id in account_ids if not form.fullmatch(account_id)]
    if wrong:
        raise error(f"an account of a run is {shape}, not {wrong[0]!r}")
    return Portion(tuple(sorted(set(account_ids))), *days)


def months_back(day: date, months: int) -> date:
    """The same day of the month months before day, or the last day of that month when it is
    shorter."""
    index = day.year * 12 + day.month - 1 - months
    year, month = index // 12, index % 12 + 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def history_start(last: date, months: int = HISTORY_MONTHS) -> date:
    """The first day of the history of an account whose last day is last: the first day of the
    month months before it."""
    return months_back(last, months).replace(day=1)


def quarter(day: date) -> tuple[date, date]:
    """The first and the last day of the calendar quarter of a day."""
    first = date(day.year, (day.month - 1) // 3 * 3 + 1, 1)
    following = date(first.year + first.month // 10, (first.month + 2) % 12 + 1, 1)
    return first, following - timedelta(days=1)


def missing(windows: Iterable[tuple[date, date]], limit: date) -> list[tuple[date, date]]:
    """The days of the history of an account that no window of its whole loads holds, from limit
    to the last day that they reach, as runs of days from the oldest; none before its first load,
    whose usual window comes first."""
    held = sorted(windows)
    if not held:
        return []
    gaps, start = [], limit
    for first, last in held:
        if first > start:
            gaps.append((start, first - timedelta(days=1)))
        start = max(start, last + timedelta(days=1))
    return gaps


def next_portion(
    known: dict[str, list[tuple[date, date]]],
    limit: date,
    failed: dict[str, Failure] | None = None,
) -> Portion | None:
    """The next load of the history, from the windows of the whole loads of each account, known:
    the newest calendar quarter that an account lacks days of, back to limit, for every account
    that lacks days of it, from the first to the last of those days, so that a portion takes one
    quarter across all the new accounts and the history goes from the new quarters to the old
    ones (ADR-0038). An account whose days of the quarter are fewer takes the others again, which
    the newest load replaces whole. The accounts that the newest load of their history failed
    for, failed, are set aside: once no other account lacks a day, the portion is the newest
    quarter that the one that failed longest ago lacks, for every account set aside that lacks
    days of it, of those that a load of their usual window has reached since they failed. None
    once no account lacks a day, but those set aside that wait for their usual window."""
    failed = failed or {}
    lacking = {
        account_id: gaps
        for account_id, windows in known.items()
        if (gaps := missing(windows, limit))
    }
    others = {account_id: gaps for account_id, gaps in lacking.items() if account_id not in failed}
    again = {
        account_id: gaps
        for account_id, gaps in lacking.items()
        if account_id in failed and failed[account_id].again
    }
    if others:
        chosen = others
        newest = max(gap[1] for gaps in others.values() for gap in gaps)
    elif again:
        chosen = again
        # The runs of days of an account go from the oldest, so its last ends on its newest day.
        oldest = min(again, key=lambda account_id: (failed[account_id].at, account_id))
        newest = again[oldest][-1][1]
    else:
        return None
    start, end = quarter(newest)
    taken = {
        account_id: [(max(first, start), min(last, end)) for first, last in gaps]
        for account_id, gaps in chosen.items()
    }
    taken = {
        account_id: [(first, last) for first, last in days if first <= last]
        for account_id, days in taken.items()
    }
    taken = {account_id: days for account_id, days in taken.items() if days}
    return Portion(
        tuple(sorted(taken)),
        min(first for days in taken.values() for first, _ in days),
        max(last for days in taken.values() for _, last in days),
    )


def number(load_id: str) -> Decimal:
    """A load id, a time in seconds as text with a fraction of varying length, as a number."""
    return Decimal(load_id)


def held_again(
    held: Iterable[Held],
    loads: dict[str, list[tuple[str, date, date]]],
    limit: date,
    failed: dict[str, Failure] | None = None,
) -> tuple[list[Held], list[Held]]:
    """Of the loads of the history that the checks of quarantine hold, held, with the whole loads
    of their accounts, loads, as (load id, first day, last day): those to take once more, and
    those that stay for a person. A held load that a newer whole load of its account covers is
    neither: that load replaces its days, and the checks read it instead. A held load that covers
    an older held load of its account is the one taken once more, by the plan or by a person, and
    stays for a person, as does one that starts before limit, the first day of the history, which
    a load may no longer reach. An account that the newest load of its history failed for, failed,
    waits for a load of its usual window, as the portions do (next_portion)."""
    failed = failed or {}
    held = sorted(held, key=lambda load: (load.account_id, number(load.load_id)))
    again: list[Held] = []
    waits: list[Held] = []
    for load in held:
        newer = (
            (first, last)
            for load_id, first, last in loads.get(load.account_id, ())
            if number(load_id) > number(load.load_id)
        )
        if any(first <= load.first and last >= load.last for first, last in newer):
            continue
        taken_again = any(
            other.account_id == load.account_id
            and number(other.load_id) < number(load.load_id)
            and load.first <= other.first
            and other.last <= load.last
            for other in held
        )
        if taken_again or load.first < limit:
            waits.append(load)
        elif load.account_id not in failed or failed[load.account_id].again:
            again.append(load)
    return again, waits


def held_portion(again: Iterable[Held]) -> Portion | None:
    """The portion that takes held loads of the history once more: the days of the newest of them,
    for every account whose held load has the same days, so that each account takes the window of
    its held load whole; none when there is none."""
    loads = list(again)
    if not loads:
        return None
    newest = max(loads, key=lambda load: (load.last, load.first))
    accounts = {
        load.account_id for load in loads if (load.first, load.last) == (newest.first, newest.last)
    }
    return Portion(tuple(sorted(accounts)), newest.first, newest.last)


def transformer_connection():
    """A connection to the warehouse as transformer, as the watcher has one (watcher.py), with
    psycopg2 of the Airflow image and the password of the environment of the task."""
    import psycopg2

    from agoranomos_pipelines.maintenance import transformer_credentials

    return psycopg2.connect(
        **transformer_credentials(),
        connect_timeout=10,
        application_name="agoranomos_history",
        options=SESSION_OPTIONS,
    )


def held_loads(
    source: str,
    account_ids: Iterable[str],
    connect: Callable[[], Any] | None = None,
) -> tuple[list[Held], dict[str, list[tuple[str, date, date]]]]:
    """The loads of the history of the accounts of a source that the checks of quarantine hold:
    of the kind history, loaded and pinned, which core.account_quarantine names for a check of
    their data, any reason but load_failed and source_stopped; and the whole loads of their
    accounts, of the kinds window and history, by account, as (load id, first day, last day). It
    reads as transformer, which reads both tables, in a read-only transaction; connect gives the
    connection."""
    wanted = checked(source, account_ids)
    connection = (connect or transformer_connection)()
    # psycopg2 commits the transaction of the connection when the block ends, and closing
    # closes it.
    with closing(connection), connection, connection.cursor() as cursor:
        cursor.execute("SET TRANSACTION READ ONLY")
        cursor.execute(HELD_SQL, {"source": source, "accounts": wanted})
        held = [
            Held(account_id, load_id, first, last, tuple(reasons))
            for account_id, load_id, first, last, reasons in cursor.fetchall()
        ]
        loads: dict[str, list[tuple[str, date, date]]] = {}
        if held:
            accounts = sorted({load.account_id for load in held})
            cursor.execute(WHOLE_SQL, {"source": source, "accounts": accounts})
            for account_id, load_id, first, last in cursor.fetchall():
                loads.setdefault(account_id, []).append((load_id, first, last))
    return held, loads


def source_checked(source: str) -> str:
    """The code of a source, which goes into SQL as it is, so nothing but lower case may."""
    if not SOURCE.fullmatch(source):
        raise ValueError(f"the code of a source is lower case letters, not {source!r}")
    return source


def checked(source: str, account_ids: Iterable[str]) -> list[str]:
    """The IDs of the accounts of a source, sorted, after its code: at least one, each digits. They
    go into SQL as they are, so nothing else may."""
    source_checked(source)
    found = sorted(account_ids)
    if not found or not all(ACCOUNT_ID.fullmatch(account_id) for account_id in found):
        raise ValueError("the history of a source takes one account ID of digits or more")
    return found


def known_windows(
    pipeline, source: str, account_ids: Iterable[str]
) -> dict[str, list[tuple[date, date]]]:
    """The windows of the whole loads of each account of a source, those that _dlt_loads marks
    whole in the journal of the dataset of pipeline and those that core.loads holds, which loader
    may read, of the kinds window and history; an empty list for an account that no whole load took
    yet. A load of the kind intraday holds days still in progress: an account with no other load
    would otherwise look like one that lacks every day before today (ADR-0051)."""
    wanted = checked(source, account_ids)
    found: dict[str, list[tuple[date, date]]] = {account_id: [] for account_id in wanted}
    # IDs of checked digits, and a checked code.
    listed = ", ".join(f"'{account_id}'" for account_id in wanted)
    queries = [
        "SELECT account_id, window_from, window_to FROM core.loads "  # noqa: S608
        f"WHERE source = '{source}' AND outcome = '{LOADED}' AND kind <> '{INTRADAY}' "
        f"AND account_id IN ({listed})"
    ]
    journaled = has_loads(pipeline)
    with pipeline.sql_client() as client:
        if journaled:
            journal = client.make_qualified_table_name(LOADS)
            loads = client.make_qualified_table_name("_dlt_loads")
            # Names that dlt quotes, IDs of checked digits, and constants of this module.
            queries.append(
                "SELECT j.account_id, j.window_from, j.window_to "  # noqa: S608
                f"FROM {journal} AS j JOIN {loads} AS l "
                "ON l.load_id = j._dlt_load_id AND l.status = 0 "
                f"WHERE j.status = '{LOADED}' AND j.kind IS DISTINCT FROM '{INTRADAY}' "
                f"AND j.account_id IN ({listed})"
            )
        for sql in queries:
            try:
                rows = client.execute_sql(sql)
            except DatabaseUndefinedRelation:
                continue
            for account_id, first, last in rows or ():
                if first is not None and last is not None:
                    found[account_id].append((first, last))
    return found


def failures(pipeline, source: str, account_ids: Iterable[str]) -> dict[str, Failure]:
    """The accounts of a source that the newest load of their history failed for, as core.loads
    holds their loads, which loader may read: each with the moment when that load ended, and
    whether a load of its usual window has ended with it loaded since. The plan reads them once
    no whole load of the source waits for its pin, so that core.loads holds every load of the
    journal."""
    wanted = checked(source, account_ids)
    # IDs of checked digits, and a checked code.
    listed = ", ".join(f"'{account_id}'" for account_id in wanted)
    try:
        with pipeline.sql_client() as client:
            rows = client.execute_sql(
                "SELECT account_id, kind, outcome, max(finished_at) FROM core.loads "  # noqa: S608
                f"WHERE source = '{source}' AND account_id IN ({listed}) "
                "GROUP BY account_id, kind, outcome"
            )
    except DatabaseUndefinedRelation:
        return {}
    newest = {(account_id, kind, outcome): at for account_id, kind, outcome, at in rows or ()}
    found: dict[str, Failure] = {}
    for account_id in wanted:
        at = newest.get((account_id, HISTORY, FAILED))
        loaded = newest.get((account_id, HISTORY, LOADED))
        if at is None or (loaded is not None and loaded > at):
            continue
        window = newest.get((account_id, WINDOW, LOADED))
        found[account_id] = Failure(at, window is not None and window > at)
    return found


def waiting(pipeline, source: str) -> int:
    """How many whole loads of the accounts of the journal of a source no run of the transform has
    pinned yet, as core.loads holds none of their rows: the next portion of the history waits for
    the run of the transform that reads them."""
    source_checked(source)
    if not has_loads(pipeline):
        return 0
    try:
        with pipeline.sql_client() as client:
            journal = client.make_qualified_table_name(LOADS)
            loads = client.make_qualified_table_name("_dlt_loads")
            # Names that dlt quotes, a checked code, and constants of this module.
            rows = client.execute_sql(
                "SELECT count(DISTINCT j._dlt_load_id) "  # noqa: S608
                f"FROM {journal} AS j JOIN {loads} AS l "
                "ON l.load_id = j._dlt_load_id AND l.status = 0 "
                "WHERE NOT EXISTS (SELECT FROM core.loads AS p "
                f"WHERE p.source = '{source}' AND p.load_id = j._dlt_load_id "
                "AND p.account_id = j.account_id)"
            )
    except DatabaseUndefinedRelation:
        # A dataset of a release before v0.5, without the journal: no load of it is pinned.
        return 0
    return int(rows[0][0]) if rows else 0


def planned(
    pipeline,
    source: str,
    platform: str,
    account_ids: Iterable[str],
    limit: date,
    connect: Callable[[], Any] | None = None,
) -> Portion | None:
    """The next portion of the history of the accounts of a source, back to limit, from the
    dataset of pipeline, or none: when every account holds its history, when no account has had
    its usual window yet, while a whole load of the source waits for the run of the transform
    that pins it, so that each portion goes from raw to the core before the next one starts
    (ADR-0038), or when only accounts that the newest load of their history failed for lack days,
    and none of them has had its usual window since. A load of the history that the checks of
    quarantine hold comes first, once more (held_again). platform names the source in the log,
    and connect gives the connection as transformer (held_loads)."""
    wanted = checked(source, account_ids)
    pending = waiting(pipeline, source)
    if pending:
        log.info(
            "%d whole loads of %s wait for the run of the transform that pins them: the history "
            "waits for it",
            pending,
            platform,
        )
        return None
    known = known_windows(pipeline, source, wanted)
    failed = failures(pipeline, source, wanted)
    aside = sorted(account_id for account_id in failed if missing(known[account_id], limit))
    if aside:
        log.warning(
            "The newest load of the history of %d accounts (%s) of %s failed for them: the "
            "history takes them again once the other accounts hold their days, and each once a "
            "load of its usual window has ended with it loaded since",
            len(aside),
            ", ".join(aside),
            platform,
        )
    held, loads = held_loads(source, wanted, connect)
    again, waits = held_again(held, loads, limit, failed)
    for load in waits:
        why = (
            f"which starts before {limit.isoformat()}, the first day that the history reaches"
            if load.first < limit
            else "which took those days once more"
        )
        log.warning(
            "The checks of quarantine hold the load %s of the history of the account %s of %s, "
            "from %s to %s (%s), %s: the history does not take them again, and the account stays "
            "in quarantine until a person acts: %s",
            load.load_id,
            load.account_id,
            platform,
            load.first.isoformat(),
            load.last.isoformat(),
            ", ".join(load.reasons),
            why,
            FOR_A_PERSON,
        )
    portion = held_portion(again)
    if portion is not None:
        reasons = sorted(
            {
                reason
                for load in again
                if load.account_id in portion.accounts
                and (load.first, load.last) == (portion.first, portion.last)
                for reason in load.reasons
            }
        )
        log.warning(
            "The checks of quarantine hold the load of the history of %d accounts (%s) of %s from "
            "%s to %s (%s): the history takes those days once more, so that a newer load replaces "
            "it, and does so only once",
            len(portion.accounts),
            ", ".join(portion.accounts),
            platform,
            portion.first.isoformat(),
            portion.last.isoformat(),
            ", ".join(reasons),
        )
        return portion
    portion = next_portion(known, limit, failed)
    if portion is None and aside:
        log.info("No account of %s that the history may take now lacks a day", platform)
    elif portion is None:
        log.info(
            "Every account of %s that has had its usual window holds its days back to %s",
            platform,
            limit.isoformat(),
        )
    else:
        log.info(
            "The next portion of the history: %s to %s of %d accounts (%s) of %s",
            portion.first.isoformat(),
            portion.last.isoformat(),
            len(portion.accounts),
            ", ".join(portion.accounts),
            platform,
        )
    return portion
