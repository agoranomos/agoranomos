"""Google Ads through the real dlt (ADR-0032, #530): a load of the connector of Google Ads, through
the real dlt source of airflow/dags/agoranomos_pipelines/google_ads.py with the network faked,
writes into raw_google_ads the columns, with the types, that the twelve staging models of
dbt/models/staging/google_ads/ read, records its window and a refused account in its journal, and
reaches the core and the marts through the next run of the transform: the statistics of the three
levels with the conversions of the platform, the conversions by action, the totals of the account
that G0a checks the campaigns against, the conversion actions with whether each is primary, and the
states of the campaigns, ad groups and ads; the refused account goes to quarantine with
load_failed, and the other is accepted (agoranomos_pipelines/outcome.py, ADR-0035).

No load reaches Google, and no answer comes from a real account: the answers below are faked by
hand from the reference of searchStream of the REST interface of the Google Ads API v26, as
tests/unit/test_google_ads_source.py fakes them, a JSON array of batches with the rows in results,
INT64 numbers as strings and DOUBLE numbers as JSON numbers, and the token endpoint of Google
answers with a stand-in access token of low entropy. The seam is lower than that of the tests of
Meta, TikTok and GA4, which replace the Client of dlt: here the transport adapter of requests
answers (faked_http.py), so the Client of dlt with the retries of CLIENT, the stream of each answer
and the exchange of the key of the service account by google-auth are real. The key is made in the
container for the one run and never leaves it. The first request of the healthy account answers
503 with a Retry-After of one second, which dlt asks again.

The test names two Google Ads accounts of its own, with made-up IDs, in
extensions/model/clients.toml, loads them as of the newest load of demo_search, so that the rates of
the demo cover their days, and runs the transform. In its finally it deletes every row of the two
accounts from raw_google_ads, from the core, as the superuser with the thaw of ADR-0035, from the
tables of staging that the run wrote, its conversion actions from core.dim_conversion_action, and
the file, so that the demo is as before and no later test finds an account that left the settings.
The tables that dlt made in raw_google_ads stay, empty, as those of Meta do after its test. If it is
killed before that, run the cleanup of REMOVE by hand as the superuser of the warehouse, and delete
extensions/model/clients.toml.

The assertions print IDs, days, counts, sums and states, never a secret.
"""

import json
from datetime import date, timedelta
from decimal import Decimal

import pytest
from airflow_api import is_busy, trigger, unpause, wait_for_dag, wait_for_run
from faked_http import TRANSPORT, unmatched
from raw_loads import last_moment, run_in_tasks
from stack_helpers import REPO_ROOT, wait_for, warehouse_output

pytestmark = [
    pytest.mark.demo,
    pytest.mark.usefixtures("daily_load_paused"),
    pytest.mark.transform,
]

TRANSFORM = "agoranomos_transform"
ASSETS = 5
# The two accounts of the test, ten digits each, and the manager account through which the service
# account reaches them: one whose data is healthy, and one that the API refuses, as one that the
# service account may not read. One of two in quarantine stops no source.
HEALTHY, REFUSED, MANAGER = "9100000001", "9100000002", "9100000009"
ACCOUNTS = (HEALTHY, REFUSED)
IN_ACCOUNTS = "('" + "', '".join(ACCOUNTS) + "')"
ZONE = "America/New_York"
CLIENTS = f"""\
[clients.google-ads-stack-test]
name = "Google Ads of the stack test"

[[accounts]]
platform = "google_ads"
account_id = "{HEALTHY}"
client = "google-ads-stack-test"

[[accounts]]
platform = "google_ads"
account_id = "{REFUSED}"
client = "google-ads-stack-test"
"""
# A stand-in of the access token that the token endpoint gives, of low entropy: no request leaves
# the container.
TOKEN = "stand-in-token-of-the-google-ads-stack-test"
# The answer, with the status 403, to each request about the refused account, as Google writes an
# error over HTTP and JSON (AIP-193), which dlt does not ask again.
REFUSAL = {
    "error": {
        "code": 403,
        "message": "The caller does not have permission",
        "status": "PERMISSION_DENIED",
    }
}

# Each day of the healthy account, faked by hand: an enabled campaign and a paused one, an ad group
# in each, and three responsive search ads, which have no name in the API; two conversion actions,
# a purchase that Google counts in metrics.conversions and calls from ads that it does not.
CAMPAIGNS = (
    ("21000000001", "Boots search", "ENABLED"),
    ("21000000002", "Socks search", "PAUSED"),
)
AD_GROUPS = (
    ("31000000001", "21000000001", "Boots, men"),
    ("31000000002", "21000000002", "Socks, all"),
)
ADS = (
    ("41000000001", "31000000001", "21000000001"),
    ("41000000002", "31000000001", "21000000001"),
    ("41000000003", "31000000002", "21000000002"),
)
PURCHASE, CALLS = "51000000001", "51000000002"
ACTIONS = (
    (PURCHASE, "Purchase", "PURCHASE", True),
    (CALLS, "Calls from ads", "PHONE_CALL_LEAD", False),
)
# The statistics of a day: impressions, clicks, cost in micros, conversions and their value, and
# all conversions, of each campaign and its ad group, and of each ad; the totals of the account are
# their sum.
DAY = {
    "21000000001": ("1000", "20", "12340000", 2.0, 99.5, 3.0),
    "21000000002": ("500", "5", "3210000", 0.0, 0.0, 0.0),
}
AD_DAY = {
    "41000000001": ("600", "12", "7000000", 1.0, 49.75, 2.0),
    "41000000002": ("400", "8", "5340000", 1.0, 49.75, 1.0),
    "41000000003": ("500", "5", "3210000", 0.0, 0.0, 0.0),
}
# The conversions of a day by action, of the first campaign, its ad group and its first two ads:
# conversions and their value, and all conversions; the calls count in all conversions alone.
CONVERTED = {
    "21000000001": {PURCHASE: (2.0, 99.5, 2.0), CALLS: (0.0, 0.0, 1.0)},
    "41000000001": {PURCHASE: (1.0, 49.75, 1.0), CALLS: (0.0, 0.0, 1.0)},
    "41000000002": {PURCHASE: (1.0, 49.75, 1.0)},
}

# A load of Google Ads as of a moment, through google_ads.load, with the network faked below dlt
# (faked_http.py): the token endpoint of Google gives the access token for the JWT of the key, and
# searchStream answers each query of an account with the rows of its table, every day of a fact
# table between the dates of its WHERE, in batches of at most 50 rows and a last batch without
# rows, as the REST interface writes them. The first request of the healthy account answers 503
# with a Retry-After, and every request about the refused one 403. The key of the service account
# is made here, for this run alone. dlt reads the password of loader from the environment of the
# container, and the script prints the rows of each table, the line of the refused account, as
# the task of the DAG returns it (agoranomos_pipelines/outcome.py), and the requests.
LOAD = (
    TRANSPORT
    + """
import os
import sys
from datetime import date, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from agoranomos_pipelines import google_ads, outcome

now = datetime.fromisoformat(sys.argv[1])
faked = json.loads(sys.argv[2])
token, healthy = sys.argv[3], sys.argv[4]
JSON = {"Content-Type": "application/json; charset=UTF-8"}
GRANT = "urn:ietf:params:oauth:grant-type:jwt-bearer"

key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
    serialization.Encoding.PEM,
    serialization.PrivateFormat.PKCS8,
    serialization.NoEncryption(),
)
os.environ[google_ads.KEY] = json.dumps(
    {
        "type": "service_account",
        "project_id": "stack-test",
        "private_key_id": "stack-test",
        "private_key": key.decode(),
        "client_email": "stack-test@stack-test.iam.gserviceaccount.com",
        "client_id": "1",
        "token_uri": "https://oauth2.googleapis.com/token",
    }
)
refused_once = set()


def rows_of(account, table, gaql):
    if table not in google_ads.FACTS:
        return account[table]
    first, last = gaql.split("BETWEEN '")[1].replace("'", "").split(" AND ")
    first, last = date.fromisoformat(first), date.fromisoformat(last)
    found = []
    for n in range((last - first).days + 1):
        day = (first + timedelta(days=n)).isoformat()
        for row in account[table]:
            found.append({**row, "segments": {**row.get("segments", {}), "date": day}})
    return found


def handle(request):
    parts = urlsplit(request.url)
    if parts.netloc == "oauth2.googleapis.com":
        form = parse_qs(request.body if isinstance(request.body, str) else request.body.decode())
        assert form["grant_type"] == [GRANT], "not the grant of a service account"
        signed = {"access_token": token, "expires_in": 3599, "token_type": "Bearer"}
        return 200, json.dumps(signed).encode(), JSON
    assert parts.netloc == "googleads.googleapis.com", f"a request to {parts.netloc}"
    assert request.headers["Authorization"] == "Bearer " + token, "a request without the token"
    assert request.headers["login-customer-id"] == os.environ[google_ads.LOGIN]
    account_id = parts.path.split("/")[3]
    account = faked[account_id]
    if "refusal" in account:
        return 403, json.dumps(account["refusal"]).encode(), JSON
    if account_id == healthy and account_id not in refused_once:
        refused_once.add(account_id)
        busy = {"error": {"code": 503, "message": "The service is busy", "status": "UNAVAILABLE"}}
        return 503, json.dumps(busy).encode(), {**JSON, "Retry-After": "1"}
    gaql = json.loads(request.body)["query"]
    [table] = [t for t in google_ads.FIELDS if gaql.split(" WHERE ")[0] == google_ads.query(t)]
    rows = rows_of(account, table, gaql)
    mask = ",".join(field.strip() for field in google_ads.FIELDS[table].split(","))
    batches = [
        {"results": rows[at : at + 50], "fieldMask": mask, "requestId": "stack-test"}
        for at in range(0, len(rows), 50)
    ]
    last = {"fieldMask": mask, "requestId": "stack-test", "queryResourceConsumption": "120"}
    batches.append(last)
    return 200, json.dumps(batches).encode(), JSON


fake(handle)
try:
    counts = google_ads.load(now)
    line = None
except google_ads.AccountsFailed as failed:
    counts, line = None, outcome.line_of(failed)
searched = [url for method, url in asked if url.endswith(":searchStream")]
signed = [url for method, url in asked if "oauth2" in url]
print(json.dumps({"line": line, "searched": len(searched), "signed": len(signed)}))
"""
)


def answers() -> dict:
    """The answers of searchStream for each account of the test, by table: its rows as the REST
    interface writes them, a fact table for one day, without segments.date; and for the refused
    account the error of each request."""
    named = {"customer": {"id": HEALTHY}}
    campaign_of = {
        c: {"resourceName": f"customers/{HEALTHY}/campaigns/{c}", "id": c} for c, *_ in CAMPAIGNS
    }
    group_of = {
        g: {"resourceName": f"customers/{HEALTHY}/adGroups/{g}", "id": g} for g, *_ in AD_GROUPS
    }
    campaigns, ad_groups, ads, actions = [], [], [], []
    for campaign_id, name, status in CAMPAIGNS:
        listed = {"name": name, "status": status, "advertisingChannelType": "SEARCH"}
        campaigns.append(named | {"campaign": campaign_of[campaign_id] | listed})
    for ad_group_id, campaign_id, name in AD_GROUPS:
        ad_groups.append(
            named
            | {"campaign": campaign_of[campaign_id]}
            | {
                "adGroup": group_of[ad_group_id]
                | {"name": name, "status": "ENABLED", "type": "SEARCH_STANDARD"}
            }
        )

    def ad_part(ad_id, ad_group_id):
        return {
            "resourceName": f"customers/{HEALTHY}/adGroupAds/{ad_group_id}~{ad_id}",
            "ad": {"resourceName": f"customers/{HEALTHY}/ads/{ad_id}", "id": ad_id},
        }

    for ad_id, ad_group_id, campaign_id in ADS:
        part = ad_part(ad_id, ad_group_id)
        ads.append(
            named
            | {"campaign": campaign_of[campaign_id], "adGroup": group_of[ad_group_id]}
            | {
                "adGroupAd": part
                | {"status": "ENABLED", "ad": part["ad"] | {"type": "RESPONSIVE_SEARCH_AD"}}
            }
        )
    for action_id, name, category, counted in ACTIONS:
        actions.append(
            named
            | {
                "conversionAction": {
                    "resourceName": f"customers/{HEALTHY}/conversionActions/{action_id}",
                    "id": action_id,
                    "name": name,
                    "status": "ENABLED",
                    "category": category,
                    "includeInConversionsMetric": counted,
                    "primaryForGoal": counted,
                }
            }
        )

    def metrics(impressions, clicks, cost, conversions, value, every):
        return {
            "metrics": {
                "impressions": impressions,
                "clicks": clicks,
                "costMicros": cost,
                "conversions": conversions,
                "conversionsValue": value,
                "allConversions": every,
                "allConversionsValue": value,
            }
        }

    def converted(by_action):
        for action_id, (conversions, value, every) in by_action.items():
            [(name, category)] = [(n, c) for a, n, c, _ in ACTIONS if a == action_id]
            yield {
                "segments": {
                    "conversionAction": f"customers/{HEALTHY}/conversionActions/{action_id}",
                    "conversionActionName": name,
                    "conversionActionCategory": category,
                },
                "metrics": {
                    "conversions": conversions,
                    "conversionsValue": value,
                    "allConversions": every,
                    "allConversionsValue": value,
                },
            }

    tables: dict[str, list[dict]] = {
        "customer_stats": [],
        "campaign_stats": [],
        "campaign_conversions": [],
        "ad_group_stats": [],
        "ad_group_conversions": [],
        "ad_stats": [],
        "ad_conversions": [],
    }
    totals = [sum(int(day[n]) for day in DAY.values()) for n in range(3)]
    tables["customer_stats"].append(
        named
        | {
            "metrics": {
                "impressions": str(totals[0]),
                "clicks": str(totals[1]),
                "costMicros": str(totals[2]),
            }
        }
    )
    for campaign_id, name, _ in CAMPAIGNS:
        row = named | {"campaign": campaign_of[campaign_id] | {"name": name}}
        tables["campaign_stats"].append(row | metrics(*DAY[campaign_id]))
        for found in converted(CONVERTED.get(campaign_id, {})):
            tables["campaign_conversions"].append(row | found)
        [(ad_group_id, ad_group_name)] = [(g, n) for g, c, n in AD_GROUPS if c == campaign_id]
        row = named | {
            "campaign": campaign_of[campaign_id],
            "adGroup": group_of[ad_group_id] | {"name": ad_group_name},
        }
        tables["ad_group_stats"].append(row | metrics(*DAY[campaign_id]))
        for found in converted(CONVERTED.get(campaign_id, {})):
            tables["ad_group_conversions"].append(row | found)
    for ad_id, ad_group_id, campaign_id in ADS:
        row = named | {"campaign": campaign_of[campaign_id], "adGroup": group_of[ad_group_id]}
        row |= {"adGroupAd": ad_part(ad_id, ad_group_id)}
        tables["ad_stats"].append(row | metrics(*AD_DAY[ad_id]))
        for found in converted(CONVERTED.get(ad_id, {})):
            tables["ad_conversions"].append(row | found)
    healthy = {
        "customers": [
            {
                "customer": {
                    "resourceName": f"customers/{HEALTHY}",
                    "id": HEALTHY,
                    "descriptiveName": "Stack test account",
                    "currencyCode": "USD",
                    "timeZone": ZONE,
                    "manager": False,
                    "status": "ENABLED",
                }
            }
        ],
        "campaigns": campaigns,
        "ad_groups": ad_groups,
        "ads": ads,
        "conversion_actions": actions,
        **tables,
    }
    return {HEALTHY: healthy, REFUSED: {"refusal": REFUSAL}}


# The rows of the two accounts everywhere that the load and the run wrote them, in one transaction
# with the thaw of the facts (ADR-0035), as the superuser: the tables of raw by customer, the loads
# of dlt that only these accounts had and their journal, the facts and the journals of
# restatements, the dimensions and their versions, the totals, the quarantine, the loads of the core
# and the registry of accounts, the conversion actions of the test, and the rows of the tables of
# staging that the run filled, which the next run fills anew. A table that does not exist is
# passed over.
REMOVE = """
BEGIN;
SELECT set_config('agoranomos.thaw', pg_current_xact_id()::text, true) <> '';
DO $$
DECLARE
    t record;
    accounts text[] := ARRAY[{accounts}];
    keys integer[];
BEGIN
    IF to_regclass('raw_google_ads._agoranomos_loads') IS NOT NULL
        AND to_regclass('raw_google_ads._dlt_loads') IS NOT NULL THEN
        DELETE FROM raw_google_ads._dlt_loads AS l
        WHERE l.load_id IN (
            SELECT _dlt_load_id FROM raw_google_ads._agoranomos_loads
            WHERE account_id = ANY(accounts)
        )
            AND NOT EXISTS (
                SELECT FROM raw_google_ads._agoranomos_loads AS j
                WHERE j._dlt_load_id = l.load_id AND NOT j.account_id = ANY(accounts)
            );
        DELETE FROM raw_google_ads._agoranomos_loads WHERE account_id = ANY(accounts);
    END IF;
    FOR t IN
        SELECT c.table_name
        FROM information_schema.columns AS c
        WHERE c.table_schema = 'raw_google_ads' AND c.column_name = 'customer__id'
    LOOP
        EXECUTE format('DELETE FROM raw_google_ads.%I WHERE customer__id = ANY($1)', t.table_name)
            USING accounts;
    END LOOP;
    keys := ARRAY(
        SELECT account_sk FROM core.dim_account
        WHERE platform = 'google_ads' AND account_id = ANY(accounts)
    );
    FOR t IN
        SELECT c.table_name
        FROM information_schema.columns AS c
        JOIN information_schema.tables AS b
            ON b.table_schema = c.table_schema AND b.table_name = c.table_name
        WHERE c.table_schema = 'core' AND c.column_name = 'account_sk'
            AND b.table_type = 'BASE TABLE' AND c.table_name <> 'dim_account'
            AND NOT EXISTS (
                SELECT FROM pg_inherits AS i
                WHERE i.inhrelid = format('core.%I', c.table_name)::regclass
            )
    LOOP
        EXECUTE format('DELETE FROM core.%I WHERE account_sk = ANY($1)', t.table_name)
            USING keys;
    END LOOP;
    DELETE FROM core.platform_totals_daily
        WHERE source = 'google_ads' AND account_id = ANY(accounts);
    DELETE FROM core.account_quarantine
        WHERE source = 'google_ads' AND account_id = ANY(accounts);
    DELETE FROM core.loads WHERE source = 'google_ads' AND account_id = ANY(accounts);
    DELETE FROM core.dim_account WHERE account_sk = ANY(keys);
    DELETE FROM core.dim_conversion_action
        WHERE platform = 'google_ads' AND conversion_action_id IN ({actions});
    IF to_regclass('staging.int_g1_failures') IS NOT NULL THEN
        DELETE FROM staging.int_g1_failures
            WHERE source = 'google_ads' AND account_id = ANY(accounts);
    END IF;
    IF to_regclass('staging.stg_loads__newest_days') IS NOT NULL THEN
        DELETE FROM staging.stg_loads__newest_days
            WHERE source = 'google_ads' AND account_id = ANY(accounts);
    END IF;
    IF to_regclass('staging.stg_loads__newest_lists') IS NOT NULL THEN
        DELETE FROM staging.stg_loads__newest_lists
            WHERE source = 'google_ads' AND account_id = ANY(accounts);
    END IF;
END $$;
COMMIT;
""".replace("{accounts}", ", ".join(f"'{account}'" for account in ACCOUNTS)).replace(
    "{actions}", ", ".join(f"'{action_id}'" for action_id, *_ in ACTIONS)
)


def rows(env, sql, role="postgres"):
    return warehouse_output(env, sql, role).splitlines()


def idle(airflow_url, token):
    wait_for(
        lambda: not is_busy(airflow_url, token, TRANSFORM, assets=ASSETS),
        1800,
        interval=5,
        message="the runs of the transform did not end",
    )


def healthy_sums(env, table, columns):
    """The count of the rows of a fact table of the core of the healthy account, and the sums of
    columns, as texts."""
    sums = " || '|' || ".join(f"sum(f.{column})" for column in columns)
    return warehouse_output(
        env,
        f"SELECT count(*) || '|' || {sums} FROM core.{table} AS f "  # noqa: S608 (constants of this file)
        "JOIN core.dim_account AS a ON a.account_sk = f.account_sk "
        f"WHERE a.platform = 'google_ads' AND a.account_id = '{HEALTHY}'",
    ).split("|")


def test_a_load_of_google_ads_through_dlt_reaches_the_core_and_the_marts(env, airflow_url, token):
    folder = env.get("AGORANOMOS_EXTENSIONS_DIR") or "./extensions"
    path = (REPO_ROOT / folder).resolve() / "model" / "clients.toml"
    assert not path.exists(), "extensions/model/clients.toml is in the way of this test"
    wait_for_dag(airflow_url, token, TRANSFORM)
    idle(airflow_url, token)
    # Left behind by a test that was stopped.
    warehouse_output(env, REMOVE)
    now = last_moment(env, "demo_search")
    path.write_text(CLIENTS, encoding="utf-8")
    try:
        result = run_in_tasks(
            env,
            LOAD,
            now.isoformat(),
            json.dumps(answers()),
            TOKEN,
            HEALTHY,
            environment={"GOOGLE_ADS_LOGIN_CUSTOMER_ID": MANAGER},
        )
        loaded = json.loads(result.stdout.strip().splitlines()[-1])
        # The load took the healthy account and ended as its task does: with the line of the
        # refused one, which check_accounts fails the run with.
        assert loaded["line"].startswith(
            f"1 of 2 Google Ads accounts failed, the other 1 is loaded: Google Ads account "
            f"{REFUSED}: 403 "
        ), loaded["line"]
        assert "PERMISSION_DENIED" in loaded["line"], loaded["line"]
        # One token for the load, and twelve requests of the healthy account, its customer, its
        # four lists and its seven tables of facts, each window of 90 days in one request, with
        # the first asked again by dlt after the 503, and one of the refused account, which dlt
        # does not ask again.
        assert (loaded["signed"], loaded["searched"]) == (1, 12 + 1 + 1), loaded

        # Every column that the staging models read is in raw_google_ads, with the type that they
        # declare for a table that does not exist.
        assert unmatched(env, "google_ads") == []
        # The journal holds the usual window of the healthy account, the last 90 days to
        # yesterday in its time zone, and the refused one with its error and no window.
        journal = rows(
            env,
            "SELECT account_id || '|' || status || '|' || kind || '|' "  # noqa: S608 (IDs of the test)
            "|| coalesce(window_from::text, 'none') || '|' || coalesce(window_to::text, 'none') "
            "|| '|' || coalesce(left(error, 34), 'none') "
            f"FROM raw_google_ads._agoranomos_loads WHERE account_id IN {IN_ACCOUNTS} ORDER BY 1",
        )
        assert len(journal) == 2, journal
        healthy, status, kind, first, last, error = journal[0].split("|")
        assert (healthy, status, kind, error) == (HEALTHY, "loaded", "window", "none"), journal
        first, last = date.fromisoformat(first), date.fromisoformat(last)
        assert last - first == timedelta(days=89), (first, last)
        assert journal[1] == (
            f"{REFUSED}|failed|window|none|none|Google Ads account {REFUSED}: 403"
        ), journal
        days = (last - first).days + 1
        # dlt wrote the rows as the API gave them: the numbers of INT64 as text, the conversions
        # as double precision, the date as a date, and the flags of the actions as booleans.
        raw = rows(
            env,
            "SELECT count(*) || '|' || sum(metrics__cost_micros::bigint) || '|' "  # noqa: S608 (IDs of the test)
            "|| sum(metrics__conversions) || '|' || min(segments__date) "
            f"FROM raw_google_ads.campaign_stats WHERE customer__id = '{HEALTHY}'",
        )
        cost = sum(int(day[2]) for day in DAY.values())
        assert raw == [f"{2 * days}|{cost * days}|{2 * days}|{first}"], raw
        flags = rows(
            env,
            "SELECT conversion_action__id || '|' "  # noqa: S608 (IDs of the test)
            "|| conversion_action__include_in_conversions_metric || '|' "
            "|| conversion_action__primary_for_goal FROM raw_google_ads.conversion_actions "
            f"WHERE customer__id = '{HEALTHY}' ORDER BY 1",
        )
        assert flags == [f"{PURCHASE}|true|true", f"{CALLS}|false|false"], flags

        unpause(airflow_url, token, TRANSFORM)
        run = trigger(airflow_url, token, TRANSFORM)
        run = wait_for_run(airflow_url, token, TRANSFORM, run["dag_run_id"], timeout=1800)
        assert run["state"] == "success", run["state"]

        # The views of staging read the tables that dlt made, no longer the empty query of a
        # table that does not exist.
        for model in ("stg_google_ads__accounts", "stg_google_ads__campaign_stats"):
            definition = warehouse_output(
                env, f"SELECT pg_get_viewdef('staging.{model}'::regclass)"
            )
            assert "raw_google_ads." in definition, model
        # The core accepted the healthy account, and the refused one is in quarantine with
        # load_failed, its row of the journal pinned; one of two stops no source.
        statuses = rows(
            env,
            "SELECT account_id || '|' || status FROM core.loads "  # noqa: S608 (IDs of the test)
            f"WHERE source = 'google_ads' AND account_id IN {IN_ACCOUNTS} ORDER BY 1",
        )
        assert statuses == [f"{HEALTHY}|accepted", f"{REFUSED}|pinned"], statuses
        quarantined = rows(
            env,
            "SELECT platform || '|' || account_id || '|' || reason FROM ops.ops_quarantine "
            "WHERE platform = 'google_ads' ORDER BY 1",
            "metabase_reader",
        )
        assert quarantined == [f"google_ads|{REFUSED}|load_failed"], quarantined
        registered = rows(
            env,
            "SELECT account_id || '|' || client_id || '|' || currency || '|' || is_stub "  # noqa: S608 (IDs of the test)
            f"FROM core.dim_account WHERE platform = 'google_ads' AND account_id IN {IN_ACCOUNTS}",
        )
        assert registered == [f"{HEALTHY}|google-ads-stack-test|USD|false"], registered

        # The facts of each level hold every day of the window, the cost in micros as money.
        impressions = sum(int(day[0]) for day in DAY.values())
        clicks = sum(int(day[1]) for day in DAY.values())
        spend = Decimal(cost) / 1_000_000
        measures = ("impressions", "clicks", "spend", "conversions", "all_conversions")
        measures += ("conversion_value",)
        expected = [impressions * days, clicks * days, spend * days, 2 * days, 3 * days]
        expected += [Decimal("99.5") * days]
        for table, count in (
            ("ad_stats_campaign_daily", len(DAY)),
            ("ad_stats_ad_group_daily", len(AD_GROUPS)),
            ("ad_stats_ad_daily", len(ADS)),
        ):
            found = healthy_sums(env, table, measures)
            assert int(found[0]) == count * days, (table, found)
            assert [int(found[1]), int(found[2]), *map(Decimal, found[3:])] == expected, (
                table,
                found,
            )
        totals = warehouse_output(
            env,
            "SELECT count(*) || '|' || sum(impressions) || '|' || sum(clicks) || '|' || "  # noqa: S608 (IDs of the test)
            "sum(spend) FROM core.platform_totals_daily "
            f"WHERE source = 'google_ads' AND account_id = '{HEALTHY}'",
        ).split("|")
        assert [int(totals[0]), int(totals[1]), int(totals[2]), Decimal(totals[3])] == [
            days,
            impressions * days,
            clicks * days,
            spend * days,
        ], totals
        # The conversions by action, and the actions, primary where Google counts them in
        # metrics.conversions, as extensions/model/conversion_actions.toml names neither.
        actions = rows(
            env,
            "SELECT d.conversion_action_id || '|' || d.conversion_category || '|' || d.is_primary "  # noqa: S608 (IDs of the test)
            "|| '|' || sum(f.conversions) || '|' || sum(f.all_conversions) "
            "FROM core.ad_conversions_campaign_daily AS f "
            "JOIN core.dim_conversion_action AS d "
            "ON d.conversion_action_sk = f.conversion_action_sk "
            "JOIN core.dim_account AS a ON a.account_sk = f.account_sk "
            f"WHERE a.platform = 'google_ads' AND a.account_id = '{HEALTHY}' "
            "GROUP BY d.conversion_action_id, d.conversion_category, d.is_primary ORDER BY 1",
        )
        assert [a.split("|")[:3] for a in actions] == [
            [PURCHASE, "purchase", "true"],
            [CALLS, "lead", "false"],
        ], actions
        assert [[Decimal(v) for v in a.split("|")[3:]] for a in actions] == [
            [2 * days, 2 * days],
            [0, days],
        ], actions
        # The states of the lists: ENABLED is active and PAUSED paused, and a responsive search ad
        # has no name.
        states = rows(
            env,
            "SELECT m.campaign_id_text || '|' || m.campaign_name || '|' || m.campaign_state "  # noqa: S608 (IDs of the test)
            "|| '|' || m.campaign_type || '|' || m.is_listed "
            "FROM core.dim_campaign AS m JOIN core.dim_account AS a ON a.account_sk = m.account_sk "
            f"WHERE a.platform = 'google_ads' AND a.account_id = '{HEALTHY}' ORDER BY 1",
        )
        assert states == [
            "21000000001|Boots search|active|SEARCH|true",
            "21000000002|Socks search|paused|SEARCH|true",
        ], states
        listed_ads = rows(
            env,
            "SELECT d.ad_id_text || '|' || coalesce(d.ad_name, 'none') || '|' || d.ad_type "  # noqa: S608 (IDs of the test)
            "|| '|' || d.ad_state || '|' || d.is_listed "
            "FROM core.dim_ad AS d JOIN core.dim_account AS a ON a.account_sk = d.account_sk "
            f"WHERE a.platform = 'google_ads' AND a.account_id = '{HEALTHY}' ORDER BY 1",
        )
        assert listed_ads == [
            f"{ad_id}|none|RESPONSIVE_SEARCH_AD|active|true" for ad_id, *_ in ADS
        ], listed_ads

        # The view of the marts shows the account in its currency, with the conversions of the
        # platform and those of the primary actions.
        shown = warehouse_output(
            env,
            "SELECT count(DISTINCT account_id) || '|' || count(*) || '|' || sum(spend) "
            "|| '|' || sum(conversions) || '|' || sum(conversions_primary) || '|' || min(currency) "
            "FROM marts.ad_stats_campaign_daily WHERE platform = 'google_ads'",
            "metabase_reader",
        ).split("|")
        assert shown[:2] == ["1", str(len(DAY) * days)], shown
        assert [Decimal(v) for v in shown[2:5]] == [spend * days, 2 * days, 2 * days], shown
        assert shown[5] == "USD", shown
    finally:
        idle(airflow_url, token)
        warehouse_output(env, REMOVE)
        path.unlink(missing_ok=True)
    assert (
        rows(
            env,
            "SELECT account_id FROM core.dim_account WHERE platform = 'google_ads' "  # noqa: S608 (IDs of the test)
            f"AND account_id IN {IN_ACCOUNTS}",
        )
        == []
    )
