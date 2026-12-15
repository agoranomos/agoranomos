"""The sources of the rates through the real dlt (ADR-0042, #530): a first load of each source of
the rates, the European Central Bank, the Bank of Italy and the National Bank of Kazakhstan, through
its real dlt source of airflow/dags/agoranomos_pipelines/ with the network faked, takes the history
of 37 months, writes into raw_ecb, raw_bank_of_italy and raw_nbk the columns, with the types, that
their staging models read, and records its window in its journal; the next run of the transform
reads the three in its staging models, and core.fx_rates_daily takes their rates in the order of
AGORANOMOS_RATES_SOURCE, auto in the stack, so the Bank of Italy first: its rate on a day that it
quotes, the rate of the ECB on a day that it does not, and on a day when it gives no rate of the
dollar, the dollar of the NBK through the tenge of the Bank of Italy.

No request reaches a bank: the answers are faked from the documentation of each API, in the form
of the recorded answers that the unit tests of the loads read (tests/unit/fixtures/): the CSV of
the data API of the ECB, the JSON of dailyRates of the Bank of Italy, with N.A. for the rouble and
the CFA franc under two countries, as it writes them, and the XML of the feed of the NBK, with a
currency quoted for ten units. The rates are made up, the same function of the day for the ECB and
the Bank of Italy, as the two publish the same numbers, with the values of the three days of the
checks given by the test. The transport adapter of requests answers (faked_http.py), so the Client
of dlt with the settings of CLIENT and the reading of each answer are real; the pause between two
requests of the banks is set to nothing, as the history takes about 800 requests of the Bank of
Italy and 1,130 of the NBK.

The run of the transform skips its acceptance, so that the loads stay pinned and their rows in raw
for the checks of staging (raw_loads.transform_keeping_raw). The test first copies
core.fx_rates_daily, which the run writes from the rates of the banks where the demo was, and in
its finally puts the copy back, deletes the loads of the three sources from core.loads and the
tables of staging that the run filled, and drops the tables that dlt made in the three schemas of
raw, with the views of staging over them, which dbt then builds again over no table, so that the
stack is as before: the demo serves only while no source of the order has a rate
(dbt/macros/rates.sql), and test_rates.py puts stand-ins under those views. A stack whose raw layer
holds a table of a real bank skips it, as it would lose those rates. If the test is killed before
its cleanup, list the views of DEPENDENT, run RESTORE and DROP by hand as the superuser of the
warehouse, then dbt run --select with the names of those views in the container of the tasks.

The assertions print days, counts, rates and codes of currencies, never a secret.
"""

import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
import skips
from airflow_api import is_busy, wait_for_dag
from faked_http import TRANSPORT, unmatched
from raw_loads import last_moment, run_in_tasks, transform_keeping_raw
from stack_helpers import active_variant, compose, wait_for, warehouse_output

pytestmark = [
    pytest.mark.demo,
    pytest.mark.usefixtures("daily_load_paused"),
    pytest.mark.transform,
]

TRANSFORM = "agoranomos_transform"
ASSETS = 5
# The sources, their schemas of raw, the folders of their staging models, the account of their
# journal, the base of their rates, and the time zone in which each ends its window: yesterday in
# Frankfurt and in Rome, today in Astana, as the NBK publishes the set of a day before it.
SOURCES = {
    "ecb": ("raw_ecb", "EUR", "Europe/Berlin", 1),
    "bank_of_italy": ("raw_bank_of_italy", "EUR", "Europe/Rome", 1),
    "nbk": ("raw_nbk", "KZT", "Asia/Almaty", 0),
}
SCHEMAS = tuple(schema for schema, *_ in SOURCES.values())
IN_SOURCES = "('" + "', '".join(SOURCES) + "')"
# The days of the year on which TARGET closes, which the ECB and the Bank of Italy do not quote and
# the test leaves out of its checks: New Year's Day, Labour Day and Christmas (Good Friday and
# Easter Monday move, and the fake quotes them).
CLOSED = ("01-01", "05-01", "12-25", "12-26")
# The copy of the rates of the core, which the cleanup puts back.
COPY = "public.stack_test_rate_sources"
SAVE = f"DROP TABLE IF EXISTS {COPY}; CREATE TABLE {COPY} AS SELECT * FROM core.fx_rates_daily"  # noqa: S608 (constants of this file)
RESTORE = (
    "BEGIN; DELETE FROM core.fx_rates_daily; "  # noqa: S608 (constants of this file)
    f"INSERT INTO core.fx_rates_daily SELECT * FROM {COPY}; "
    f"DELETE FROM core.loads WHERE source IN {IN_SOURCES}; "
    f"DELETE FROM staging.stg_loads__newest_days WHERE source IN {IN_SOURCES}; "
    "DO $$ BEGIN IF to_regclass('staging.int_g1_failures') IS NOT NULL THEN "
    f"DELETE FROM staging.int_g1_failures WHERE source IN {IN_SOURCES}; END IF; END $$; "
    f"DROP TABLE {COPY}; COMMIT"
)
# The views that depend on a table of raw of the three sources, which DROP drops with them: the
# staging models of the sources, and ops.ops_loads, which reads the journals, once a run has built
# it over them.
DEPENDENT = (
    "SELECT DISTINCT v.relnamespace::regnamespace || '.' || v.relname "  # noqa: S608 (constants of this file)
    "FROM pg_depend AS d JOIN pg_rewrite AS w ON w.oid = d.objid "
    "JOIN pg_class AS v ON v.oid = w.ev_class "
    "JOIN pg_class AS t ON t.oid = d.refobjid "
    f"WHERE t.relnamespace::regnamespace::text IN {SCHEMAS!r} AND v.oid <> t.oid ORDER BY 1"
)
DROP = (
    "DO $$ DECLARE t record; BEGIN FOR t IN SELECT schemaname, tablename FROM pg_tables "  # noqa: S608 (constants of this file)
    f"WHERE schemaname IN {SCHEMAS!r} LOOP "
    "EXECUTE format('DROP TABLE %I.%I CASCADE', t.schemaname, t.tablename); END LOOP; END $$"
)
# dbt in the container of the tasks, with its target and logs folders outside the project, which
# is mounted read-only.
DBT = "/opt/airflow/dbt_venv/bin/dbt"
PROJECT = "/opt/agoranomos/dbt"
WORK = "/tmp/agoranomos-stack-test-rate-sources"  # noqa: S108 (a folder in the container, not on this host)

# The first loads of the three sources as of a moment, through the load of each, with the network
# faked below dlt (faked_http.py). Each answer is made from the day that a request asks for: the
# units of each currency for one euro of the ECB and of the Bank of Italy, a function of the day,
# and the tenge for one unit, or for ten of the dram, of the NBK, with the values of the days of
# argv[2] in their place. The ECB and the Bank of Italy quote no weekend and no closing day of
# TARGET, and the NBK every day. A day whose answer of the Bank of Italy argv[2] gives as null has
# no rate, as a day on which its load missed. dlt reads the password of loader from the environment
# of the container, and the script prints the rows of each load and the requests to each host.
LOAD = (
    TRANSPORT
    + """
import sys
from datetime import date, datetime
from decimal import Decimal
from urllib.parse import parse_qs, urlsplit

from agoranomos_pipelines import bank_of_italy, ecb, nbk

now = datetime.fromisoformat(sys.argv[1])
given = json.loads(sys.argv[2])
closed = set(json.loads(sys.argv[3]))
bank_of_italy.PACE_SECONDS = 0
nbk.PACE = 0
NOTICE = "DISCLAIMER: the exchange rates are only indicative."
NAMES = {
    "GBP": ("UNITED KINGDOM", "Pound Sterling", "002"),
    "JPY": ("JAPAN", "Japanese Yen", "071"),
    "KZT": ("KAZAKHSTAN", "Tenge", "231"),
    "RUB": ("RUSSIAN FEDERATION", "Russian Ruble", "244"),
    "USD": ("UNITED STATES", "U.S. Dollar", "001"),
}
CONVENTION = "Foreign currency amount for 1 Euro."


def quoted(day):
    return day.weekday() < 5 and day.strftime("%m-%d") not in closed


def usual(day):
    n = day.toordinal()
    return {
        "USD": f"{Decimal('1.1') + Decimal(n % 50) / 10000:.4f}",
        "GBP": f"{Decimal('0.85') + Decimal(n % 30) / 10000:.4f}",
        "JPY": f"{Decimal(160) + Decimal(n % 40) / 100:.2f}",
        "KZT": f"{Decimal(500) + Decimal(n % 20) / 10:.2f}",
    }


def euros(day, source):
    return usual(day) | (given.get(day.isoformat(), {}).get(source) or {})


def tenge(day):
    rates = usual(day)
    usd = Decimal(rates["KZT"]) / Decimal(rates["USD"])
    found = {
        "USD": (f"{usd:.2f}", "1"),
        "EUR": (rates["KZT"], "1"),
        "GBP": (f"{Decimal(rates['KZT']) / Decimal(rates['GBP']):.2f}", "1"),
        "RUB": ("5.8", "1"),
        "AMD": ("12.35", "10"),
    }
    for code, price in given.get(day.isoformat(), {}).get("nbk", {}).items():
        found[code] = (price, found[code][1])
    return found


def italy(day):
    items = []
    if quoted(day) and given.get(day.isoformat(), {}).get("bank_of_italy", {}) is not None:
        rates = euros(day, "bank_of_italy") | {"RUB": "N.A."}
        for code, rate in sorted(rates.items()):
            country, currency, uic = NAMES[code]
            items.append((country, currency, code, uic, rate))
        # The franc of the CFA under each country that uses it, with the same rate.
        for country in ("SENEGAL", "BENIN"):
            items.append((country, "CFA Franc BCEAO", "XOF", "209", "655.957"))
    rates = [
        {
            "country": country,
            "currency": currency,
            "isoCode": code,
            "uicCode": uic,
            "avgRate": rate,
            "exchangeConvention": CONVENTION,
            "exchangeConventionCode": "C",
            "referenceDate": day.isoformat(),
        }
        for country, currency, code, uic, rate in items
    ]
    return {"resultsInfo": {"totalRecords": len(rates), "notice": NOTICE}, "rates": rates}


def ecb_csv(first, last):
    lines = ["KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE"]
    for n in range((last - first).days + 1):
        day = date.fromordinal(first.toordinal() + n)
        if quoted(day):
            for code in ("GBP", "JPY", "USD"):
                rate = euros(day, "ecb")[code]
                lines.append(f"EXR.D.{code}.EUR.SP00.A,D,{code},EUR,SP00,A,{day.isoformat()},{rate}")
    return "\\n".join(lines) + "\\n"


def kazakhstan(day):
    items = "".join(
        f"<item><fullname>{code}</fullname><title>{code}</title>"
        f"<description>{price}</description><quant>{quant}</quant>"
        "<index>UP</index><change>+0.01</change></item>"
        for code, (price, quant) in tenge(day).items()
    )
    return (
        '<?xml version="1.0" encoding="utf-8"?><rates><generator>Alternate RSS Builder</generator>'
        "<title>Official exchange rates of National Bank of Republic Kazakhstan</title>"
        f"<date>{day.strftime('%d.%m.%Y')}</date>{items}</rates>"
    )


def handle(request):
    parts = urlsplit(request.url)
    query = {key: value for key, [value] in parse_qs(parts.query).items()}
    url = f"{parts.scheme}://{parts.netloc}{parts.path}"
    if url == ecb.URL:
        assert (query["format"], query["detail"]) == ("csvdata", "dataonly"), query
        first = date.fromisoformat(query["startPeriod"])
        last = date.fromisoformat(query["endPeriod"])
        return 200, ecb_csv(first, last).encode(), {"Content-Type": "text/csv"}
    if url == bank_of_italy.URL:
        assert request.headers["Accept"] == "application/json"
        assert (query["currencyIsoCode"], query["lang"]) == ("EUR", "en"), query
        day = date.fromisoformat(query["referenceDate"])
        body = json.dumps(italy(day)).encode()
        return 200, body, {"Content-Type": "application/json"}
    assert url == nbk.URL, f"a request to {url}"
    day = datetime.strptime(query["fdate"], "%d.%m.%Y").date()
    return 200, kazakhstan(day).encode(), {"Content-Type": "text/xml; charset=utf-8"}


fake(handle)
loaded = {"ecb": ecb.load(now), "bank_of_italy": bank_of_italy.load(now), "nbk": nbk.load(now)}
hosts = {}
for method, url in asked:
    host = urlsplit(url).netloc
    hosts[host] = hosts.get(host, 0) + 1
print(json.dumps({"loaded": loaded, "hosts": hosts}, sort_keys=True))
"""
)


def task_service():
    return "airflow-worker" if active_variant() == "celery" else "airflow-scheduler"


def dbt_run(models):
    """Build models with dbt in the container of the tasks, as a run of the transform builds
    them."""
    command = ["exec", "-T", task_service(), DBT, "--quiet", "--no-use-colors", "run"]
    command += ["--select", *models, "--project-dir", PROJECT, "--profiles-dir", PROJECT]
    command += ["--target-path", f"{WORK}/target", "--log-path", f"{WORK}/logs"]
    compose(*command)


def idle(airflow_url, token):
    wait_for(
        lambda: not is_busy(airflow_url, token, TRANSFORM, assets=ASSETS),
        1800,
        interval=5,
        message="the runs of the transform did not end",
    )


def rows(env, sql, role="postgres"):
    return [line.split("|") for line in warehouse_output(env, sql, role).splitlines() if line]


def history_start(last: date) -> date:
    """The first day of a first load whose last day is last: the first day of the month 37 months
    before it, as each load of the rates has it."""
    months = last.year * 12 + last.month - 1 - 37
    return date(months // 12, months % 12 + 1, 1)


def windows(now: datetime) -> dict[str, tuple[date, date]]:
    """The window of the first load of each source as of now."""
    found = {}
    for code, (_, _, zone, back) in SOURCES.items():
        last = now.astimezone(ZoneInfo(zone)).date() - timedelta(days=back)
        found[code] = (history_start(last), last)
    return found


def days_of(first: date, last: date) -> list[date]:
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def quoted(day: date) -> bool:
    """Whether the ECB and the Bank of Italy of the fake quote a day."""
    return day.weekday() < 5 and day.strftime("%m-%d") not in CLOSED


def checked_days(last: date) -> tuple[date, date, date]:
    """Three days of a week before the last day of the windows of the euro, Tuesday to Thursday,
    each quoted: the day that the Bank of Italy quotes as usual, the day that it does not quote,
    and the day that it quotes without the dollar."""
    thursday = last - timedelta(days=7)
    while thursday.weekday() != 3 or not all(
        quoted(thursday - timedelta(days=n)) for n in range(3)
    ):
        thursday -= timedelta(days=1)
    return thursday - timedelta(days=2), thursday - timedelta(days=1), thursday


def test_the_loads_of_the_rates_through_dlt_reach_staging_and_the_core(env, airflow_url, token):
    found = warehouse_output(
        env,
        "SELECT count(*) FROM pg_tables WHERE schemaname IN "  # noqa: S608 (constants of this file)
        f"{SCHEMAS!r} AND tablename = 'rates_daily'",
    )
    if found != "0":
        skips.skip(
            "own-data",
            "the raw layer holds the rates of a bank, which the cleanup of the test would drop",
        )
    wait_for_dag(airflow_url, token, TRANSFORM)
    idle(airflow_url, token)
    now = last_moment(env, "demo_fx")
    window = windows(now)
    plain, unquoted, without_dollar = checked_days(window["bank_of_italy"][1])
    saturday = without_dollar + timedelta(days=2)
    # The values of the three days: the dollar of the Bank of Italy and of the ECB on the first,
    # no answer of the Bank of Italy and the dollar of the ECB on the second, and on the third no
    # dollar of the Bank of Italy, its tenge, and the dollar of the NBK in tenge.
    given = {
        plain.isoformat(): {"bank_of_italy": {"USD": "1.1234"}, "ecb": {"USD": "1.1234"}},
        unquoted.isoformat(): {"bank_of_italy": None, "ecb": {"USD": "1.2345"}},
        without_dollar.isoformat(): {
            "bank_of_italy": {"USD": "N.A.", "KZT": "600.00"},
            "nbk": {"USD": "480.00"},
        },
    }
    warehouse_output(env, SAVE)
    try:
        result = run_in_tasks(env, LOAD, now.isoformat(), json.dumps(given), json.dumps(CLOSED))
        loaded = json.loads(result.stdout.strip().splitlines()[-1])

        # One request of the window of the ECB, one for each weekday of the Bank of Italy, its
        # closing days too, and one for each day of the NBK; no other host.
        weekdays = {
            code: [d for d in days_of(*window[code]) if d.weekday() < 5] for code in SOURCES
        }
        every = {code: days_of(*window[code]) for code in SOURCES}
        assert loaded["hosts"] == {
            "data-api.ecb.europa.eu": 1,
            "tassidicambio.bancaditalia.it": len(weekdays["bank_of_italy"]),
            "nationalbank.kz": len(every["nbk"]),
        }, loaded["hosts"]
        # The rows of each: three currencies on each day that the ECB quotes; seven items on each
        # day that the Bank of Italy quotes, the rouble and the franc twice among them, but the
        # day that it does not; five on each day of the NBK.
        italy_days = [d for d in every["bank_of_italy"] if quoted(d) and d != unquoted]
        assert loaded["loaded"] == {
            "ecb": 3 * len([d for d in every["ecb"] if quoted(d)]),
            "bank_of_italy": 7 * len(italy_days),
            "nbk": 5 * len(every["nbk"]),
        }, loaded["loaded"]

        # Every column that the staging models read is in raw, with the type that they declare
        # for a table that does not exist.
        for code in SOURCES:
            assert unmatched(env, code) == [], code
        # Each journal holds the first load of its source, of the kind history, from the first day
        # of the month 37 months back to the last day of the window, with the base of its rates.
        for code, (schema, account, *_) in SOURCES.items():
            journal = rows(
                env,
                "SELECT account_id, status, kind, window_from, window_to "  # noqa: S608 (constants of this file)
                f"FROM {schema}._agoranomos_loads",
            )
            first, last = window[code]
            assert journal == [[account, "loaded", "history", str(first), str(last)]], (
                code,
                journal,
            )

        transform_keeping_raw(airflow_url, token)

        # The views of staging read the tables that dlt made, and give the rates as each bank
        # published them: the units for one euro of the ECB and of the Bank of Italy, without
        # N.A., the franc once a day, and nothing on the day that it did not answer; the price of
        # one unit in tenge of the NBK, and the units for one tenge, also for the dram, quoted for
        # ten.
        for code, (schema, *_) in SOURCES.items():
            definition = warehouse_output(
                env, f"SELECT pg_get_viewdef('staging.stg_{code}__rates_daily'::regclass)"
            )
            assert f"{schema}.rates_daily" in definition, code
        staged = rows(
            env,
            "SELECT rate_source, rate_date, quote_currency, rate FROM staging.stg_ecb__rates_daily "  # noqa: S608 (days of the test)
            f"WHERE rate_date IN ('{plain}', '{unquoted}') AND quote_currency = 'USD' "
            "UNION ALL SELECT rate_source, rate_date, quote_currency, rate "
            "FROM staging.stg_bank_of_italy__rates_daily "
            f"WHERE rate_date IN ('{plain}', '{unquoted}', '{without_dollar}') "
            "AND quote_currency IN ('USD', 'KZT') ORDER BY 1, 2, 3",
        )
        assert staged == [
            ["bank_of_italy", str(plain), "KZT", staged[0][3]],
            ["bank_of_italy", str(plain), "USD", "1.12340000"],
            ["bank_of_italy", str(without_dollar), "KZT", "600.00000000"],
            ["ecb", str(plain), "USD", "1.12340000"],
            ["ecb", str(unquoted), "USD", "1.23450000"],
        ], staged
        counts = rows(
            env,
            "SELECT count(*), count(DISTINCT rate_date), "
            "count(*) FILTER (WHERE quote_currency = 'RUB'), "
            "count(*) FILTER (WHERE quote_currency = 'XOF') "
            "FROM staging.stg_bank_of_italy__rates_daily",
        )
        # Five currencies with a rate on each day, the dollar but on one, and the franc once.
        assert counts == [
            [str(5 * len(italy_days) - 1), str(len(italy_days)), "0", str(len(italy_days))]
        ], counts
        tenge = rows(
            env,
            "SELECT quote_currency, base_rate, round(rate * base_rate, 12) "  # noqa: S608 (days of the test)
            "FROM staging.stg_nbk__rates_daily "
            f"WHERE rate_date = '{without_dollar}' AND quote_currency IN ('USD', 'AMD') ORDER BY 1",
        )
        assert [[c, Decimal(b), Decimal(p)] for c, b, p in tenge] == [
            ["AMD", Decimal("1.235"), 1],
            ["USD", Decimal("480"), 1],
        ], tenge

        # The core takes the euro into the dollar from the Bank of Italy on the day that it quotes,
        # from the ECB on the day that it does not, and from the dollar of the NBK through the
        # tenge of the Bank of Italy, 600 / 480, on the day that it gives no dollar; a Saturday
        # carries the Friday.
        core = rows(
            env,
            "SELECT rate_date, rate_source, rate_into_reporting_currency, is_carried_forward "  # noqa: S608 (days of the test)
            "FROM core.fx_rates_daily WHERE currency = 'EUR' AND reporting_currency = 'USD' "
            f"AND rate_date IN ('{plain}', '{unquoted}', '{without_dollar}', '{saturday}') "
            "ORDER BY 1",
        )
        assert [[d, s, Decimal(r), c] for d, s, r, c in core] == [
            [str(plain), "bank_of_italy", Decimal("1.1234"), "f"],
            [str(unquoted), "ecb", Decimal("1.2345"), "f"],
            [str(without_dollar), "bank_of_italy", Decimal("1.25"), "f"],
            [str(saturday), "bank_of_italy", Decimal(core[3][2]), "t"],
        ], core
    finally:
        idle(airflow_url, token)
        dropped = [name for [name] in rows(env, DEPENDENT)]
        warehouse_output(env, RESTORE)
        warehouse_output(env, DROP)
        # The views that went with the tables, built again over no table.
        if dropped:
            dbt_run([name.split(".")[1] for name in dropped])
    assert warehouse_output(env, f"SELECT to_regclass('{COPY}') IS NULL") == "t"
    for code, (schema, *_) in SOURCES.items():
        definition = warehouse_output(
            env, f"SELECT pg_get_viewdef('staging.stg_{code}__rates_daily'::regclass)"
        )
        assert f"{schema}.rates_daily" not in definition, code
