"""The smoke test of the three sources of the rates against their real APIs: the ECB
(airflow/dags/agoranomos_pipelines/ecb.py), the Bank of Italy (bank_of_italy.py) and the National
Bank of Kazakhstan (nbk.py), none of which needs a key (ADR-0032, ADR-0042).

Each test asks its source for one recent day through the code of the source, its request, its
client of dlt with its retries, and its parsing, and checks that the answer parses into rows with
the columns that the source writes into raw, by the names that dlt gives them, and with the
currencies that the shape macros of dbt/macros/shapes/ read, as the source wrote them in December
2026. A day without a rate, a weekend or a closing day of TARGET, has no row, so a test steps back
to the day before it, for the Bank of Italy one request a second, as the load does, and for the
NBK at least a second apart. Each test asks for no more than a few days, so a run makes a handful
of requests.

The unit tests never ask an API: dlt is in the Airflow image and not in the development
environment, and they import each source with a stand-in for it. Their answers are of two kinds:
* written by hand: the CSV of the ECB in tests/unit/test_ecb_source.py, two lines in the columns
  of the data API;
* recorded: the answers of the Bank of Italy in tests/unit/fixtures/bank_of_italy/ and those of
  the NBK in tests/unit/fixtures/nbk/, as each source sent them on 16 November 2026, which the
  docstrings of tests/unit/test_bank_of_italy_source.py and tests/unit/test_nbk_source.py list.
When this test shows a change, record a real answer of the source as a fixture of its unit tests,
and change the source, its shape macro and its unit tests with it.

The workflow Rates (.github/workflows/rates.yml) runs this test every week, by hand, and on a pull
request that changes the code of the sources, with dlt installed as the Airflow image installs it
(CONTRIBUTING.md says how to run it on your own machine). It is outside testpaths, so the unit
tests leave it out."""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta

import pytest
from agoranomos_pipelines import bank_of_italy, ecb, nbk
from dlt.common.normalizers.naming.snake_case import NamingConvention
from requests import HTTPError

# A rate, as the shape macros cast it: a decimal number.
NUMBER = re.compile(r"^[0-9]+(\.[0-9]+)?$")
# The days that a test steps back over at most: more than the longest closing of TARGET, from Good
# Friday to Easter Monday, with the weekend before it.
DAYS_BACK = 7
# Currencies that each source quoted every day in December 2026, which agoranomos reads from it: an
# answer without one of them has changed.
ECB_CURRENCIES = {"USD", "GBP", "JPY", "CHF", "PLN", "CNY"}
BANK_OF_ITALY_CURRENCIES = {"USD", "GBP", "JPY", "CHF", "KZT", "CNY"}
NBK_CURRENCIES = {"USD", "EUR", "RUB", "BYN", "GBP", "CNY"}


def columns(row: Mapping[str, object]) -> set[str]:
    """The columns of raw that a row of a source becomes: its keys, by the names that dlt gives
    them (snake_case)."""
    naming = NamingConvention()
    return {naming.normalize_identifier(key) for key in row}


@contextmanager
def answer_shown() -> Iterator[None]:
    """Fail on an answer with an error status, which the client of dlt raises after its retries,
    with the status, the server and the start of the body of the answer, so that the log of the
    run shows what the source answered."""
    try:
        yield
    except HTTPError as error:
        response = error.response
        if response is None:
            raise
        pytest.fail(
            f"{response.status_code} {response.reason} from {response.url}, "
            f"server {response.headers.get('Server')!r}: {response.text[:500]!r}"
        )


def first_with_rows(
    days: list[date], ask: Callable[[date], list[dict]], pace: float
) -> tuple[date, list[dict]]:
    """The newest of days whose answer holds rows, with them, asking one day after another, newest
    first, each request at least pace seconds after the one before."""
    started = None
    for day in days:
        if started is not None:
            time.sleep(max(0.0, pace - (time.monotonic() - started)))
        started = time.monotonic()
        with answer_shown():
            found = ask(day)
        if found:
            return day, found
    pytest.fail(f"No rates for any of the days {days[-1]} to {days[0]}")


def back(last: date, days: int = DAYS_BACK) -> Iterator[date]:
    """last and the days before it, newest first."""
    return (last - timedelta(days=n) for n in range(days))


def test_the_ecb_answers_its_csv_of_the_rates_of_the_euro() -> None:
    now = datetime.now(UTC)
    last = ecb.yesterday(now)
    first = last - timedelta(days=DAYS_BACK - 1)
    # One request for the days to yesterday in Frankfurt, as a daily load asks.
    with answer_shown():
        found = list(ecb.rows(ecb.fetch(first, last)))
    assert found, f"The ECB has no rate from {first} to {last}"
    assert all(columns(row) == set(ecb.HINTS["columns"]) for row in found), found[0]
    days = {row["TIME_PERIOD"] for row in found}
    assert all(first.isoformat() <= day <= last.isoformat() for day in days), sorted(days)
    newest = max(days)
    on_newest = [row for row in found if row["TIME_PERIOD"] == newest]
    # The rows that ecb_exr reads: the daily spot rates of the series EXR/D..EUR.SP00.A, against
    # the euro.
    for row in on_newest:
        assert (row["FREQ"], row["CURRENCY_DENOM"], row["EXR_TYPE"], row["EXR_SUFFIX"]) == (
            "D",
            "EUR",
            "SP00",
            "A",
        ), row
        assert NUMBER.match(row["OBS_VALUE"]), row
    quoted = {row["CURRENCY"] for row in on_newest}
    assert quoted >= ECB_CURRENCIES, sorted(ECB_CURRENCIES - quoted)
    print(f"ECB: {len(quoted)} currencies on {newest}, {len(found)} rows from {first} to {last}")


def test_the_bank_of_italy_answers_its_daily_rates_against_the_euro() -> None:
    now = datetime.now(UTC)
    last = bank_of_italy.yesterday(now)
    weekdays = [day for day in back(last) if bank_of_italy.weekdays(day, day)]
    day, found = first_with_rows(
        weekdays, lambda day: list(bank_of_italy.rows(day, day)), bank_of_italy.PACE_SECONDS
    )
    assert all(columns(row) == set(bank_of_italy.FIELDS) for row in found), found[0]
    assert {row["referenceDate"] for row in found} == {day.isoformat()}
    # The rows that bank_of_italy_rates reads: a rate written as a number, in the convention of the
    # amount of the currency for one euro.
    rated = {
        row["isoCode"]: row
        for row in found
        if NUMBER.match(row["avgRate"] or "")
        and (row["exchangeConvention"] or "")
        .strip()
        .lower()
        .startswith("foreign currency amount for 1 euro")
    }
    assert rated.keys() >= BANK_OF_ITALY_CURRENCIES, sorted(BANK_OF_ITALY_CURRENCIES - rated.keys())
    print(f"Bank of Italy: {len(rated)} currencies with a rate on {day}, {len(found)} rows")


def test_the_nbk_answers_its_feed_of_the_rates_of_the_tenge() -> None:
    now = datetime.now(UTC)
    # Today in Astana: the NBK publishes the set of a day the business day before.
    day, found = first_with_rows(
        list(back(nbk.today(now))), lambda day: list(nbk.rows(day, day)), nbk.PACE
    )
    assert all(columns(row) == {nbk.DAY_COLUMN, *nbk.FIELDS} for row in found), found[0]
    # nbk.items checks the day of the feed; the rows that nbk_rates reads: a price in tenge and a
    # quant, each a positive decimal number.
    assert {row[nbk.DAY_COLUMN] for row in found} == {day.strftime(nbk.DAY_FORMAT)}
    priced = {
        row["title"]
        for row in found
        if NUMBER.match(row["description"] or "")
        and float(row["description"]) > 0
        and re.fullmatch(r"[1-9][0-9]*", row["quant"] or "")
    }
    assert priced >= NBK_CURRENCIES, sorted(NBK_CURRENCIES - priced)
    print(f"NBK: {len(priced)} currencies priced on {day}, {len(found)} rows")
