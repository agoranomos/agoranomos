"""The scenario of the skill of installation, .claude/skills/install-agoranomos/SKILL.md (C12 of
#232), on a running stack, with no language model: the steps that the skill tells an agent to take,
in its order, with the commands that it names.

./agoranomos preflight --json, up --json and status --json are checked by their exit codes and by
the fields that the skill reads (ADR-0063), never by the texts of their messages, and their output
holds no value of .env. up runs on the running stack, as an agent runs it again after it changes a
setting. Then the report: the calls of MCP tools of the skill, its blocks of JSON, go as an MCP
client sends them, through ./agoranomos mcp warehouse, and each answer is compared with SQL over
the mart, so that the numbers that an agent reports are those of the warehouse.
tests/unit/test_skills.py checks that each command, field, exit code and tool that the skill names
exists in the code."""

import json
import re
import subprocess
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
import skips
from mcp_client import Session
from services import AI_SERVERS, LONG_RUNNING, ONE_SHOT, SERVER
from stack_helpers import REPO_ROOT, leaked, secrets, warehouse_output

SKILL = REPO_ROOT / ".claude" / "skills" / "install-agoranomos" / "SKILL.md"
# A block of JSON of the skill, which a list item indents: a call of an MCP tool.
JSON_BLOCK = re.compile(r"^( *)```json\n(.*?)^\1```$", re.MULTILINE | re.DOTALL)
# The marts of the grains of stats_by and list_metrics (ADR-0043).
GRAINS = {
    "campaigns": "ad_stats_campaign_daily",
    "ad_groups": "ad_stats_ad_group_daily",
    "ads": "ad_stats_ad_daily",
}
# The first start of the demo waits up to 40 minutes; on a running stack up takes minutes.
UP_SECONDS = 2400


def run(env: dict[str, str], *args: str, timeout: int = 300) -> tuple[int, dict[str, Any]]:
    """Run a command of the skill with --json, as an agent does: its exit code and its document,
    after the checks that every document passes."""
    result = subprocess.run(
        [str(REPO_ROOT / "agoranomos"), *args],
        cwd=REPO_ROOT,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    command = " ".join(args)
    found = leaked(secrets(env), [result.stdout, result.stderr])
    assert not found, f"the output of ./agoranomos {command} holds the values of {found}"
    document = json.loads(result.stdout)
    assert document["format_version"] == 1, command
    assert document["command"] == args[0]
    assert document["exit_code"] == result.returncode, command
    assert document["ok"] is (result.returncode == 0), command
    assert document["mode"] == ("server" if SERVER else "local")
    for message in document["messages"]:
        assert message["level"] in {"info", "warning", "error"}, message
        assert isinstance(message["text"], str), message
    errors = [m["text"] for m in document["messages"] if m["level"] == "error"]
    assert result.returncode == 0, (
        f"./agoranomos {command} exited with {result.returncode}: {errors}"
    )
    return result.returncode, document


def check_services(document: dict[str, Any]) -> None:
    """Every service of the stack is listed, active and ready, as the skill reads them."""
    listed = {service["name"]: service for service in document["services"]}
    for name in sorted(LONG_RUNNING | ONE_SHOT):
        assert name in listed, f"{document['command']} --json does not list {name}"
        assert listed[name]["active"] is True, listed[name]
        assert listed[name]["ready"] is True, listed[name]
    for service in listed.values():
        assert isinstance(service["exit_code"], int), service
        assert service["state"], service


def test_1_preflight_finds_no_problem(env):
    _, document = run(env, "preflight", "--json")
    assert document["preflight"]["problems"] == 0
    docker = document["preflight"]["docker"]
    assert set(docker) >= {"engine", "compose", "architecture", "cpus", "memory_mb"}
    assert docker["memory_mb"] > 0
    assert docker["cpus"] > 0


def test_2_up_starts_the_stack_and_gives_its_addresses(env, airflow_url, metabase_url):
    _, document = run(env, "up", "--json", timeout=UP_SECONDS)
    assert document["preflight"]["problems"] == 0
    check_services(document)
    site = env.get("AGORANOMOS_SITE_URL")
    assert document["addresses"] == {
        "airflow": airflow_url,
        "metabase": site if SERVER else metabase_url,
    }


def quarantined(env: dict[str, str]) -> set[tuple[str, str]]:
    """The accounts in quarantine of the view that status reads, by source and account."""
    built = warehouse_output(env, "SELECT to_regclass('ops.ops_quarantine') IS NOT NULL")
    if built != "t":
        return set()
    rows = warehouse_output(env, "SELECT DISTINCT platform, account_id FROM ops.ops_quarantine")
    pairs = (row.split("|", 1) for row in rows.splitlines())
    return {(platform, account) for platform, account in pairs}


def test_3_status_shows_the_services_and_the_quarantine(env):
    _, document = run(env, "status", "--json")
    check_services(document)
    # warehouse-db runs, so the field is a list, empty before the first run of the transform.
    quarantine = document["quarantine"]
    assert isinstance(quarantine, list)
    for account in quarantine:
        assert set(account) >= {"platform", "account_id", "reasons", "since"}, account
        assert account["reasons"], account
    assert {(a["platform"], a["account_id"]) for a in quarantine} == quarantined(env)


def tool_calls() -> list[dict[str, Any]]:
    """The calls of MCP tools of the skill, in its order."""
    text = SKILL.read_text(encoding="utf-8")
    return [json.loads(block) for _, block in JSON_BLOCK.findall(text)]


def today() -> datetime:
    return datetime.now(UTC)


def filled(arguments: dict[str, Any], day: datetime) -> dict[str, Any]:
    """The arguments of a call with the placeholders of the skill filled in, as an agent fills
    them: the dates of the day of the test, in UTC."""
    places = {
        "<today>": day.date().isoformat(),
        "<today minus 30 days>": (day.date() - timedelta(days=30)).isoformat(),
    }
    found = {}
    for name, value in arguments.items():
        if isinstance(value, str) and value.startswith("<"):
            assert value in places, (
                f"the skill has a placeholder that this test does not fill: {value}"
            )
            value = places[value]
        found[name] = value
    return found


def call_of(tool: str, **wanted: str) -> dict[str, Any]:
    """The call of the skill of a tool whose arguments hold these values."""
    for call in tool_calls():
        if call["tool"] == tool and wanted.items() <= call["arguments"].items():
            return call["arguments"]
    pytest.fail(f"the skill has no call of {tool} with {wanted}")


@pytest.fixture(scope="module")
def warehouse_server(env):
    """The MCP server of the warehouse, as the skill reaches it in local mode."""
    if not AI_SERVERS:
        skips.skip("no-ai-profile", ".env does not list the ai profile")
    if env.get("WAREHOUSE_MCP") != "true":
        skips.skip("warehouse-mcp-off", "WAREHOUSE_MCP is off in .env")
    session = Session("warehouse")
    yield session
    session.close()


def number(text: str) -> Decimal | None:
    return Decimal(text) if text else None


def close(found: Any, expected: Decimal | None) -> bool:
    """Whether a number of a tool is that of the warehouse, to the six decimals of the rounding."""
    if found is None or expected is None:
        return found is None and expected is None
    return abs(Decimal(str(found)) - expected) <= Decimal("1e-6") * max(Decimal(1), abs(expected))


def test_4_the_calls_of_the_report_are_those_of_the_skill():
    # The report of the skill: the definitions, then stats_by by platform and by day.
    assert [call["tool"] for call in tool_calls()] == ["list_metrics", "stats_by", "stats_by"]


# The numbers mean something once the marts hold the rows of the demo, which no load changes while
# a test compares an answer with the warehouse.
@pytest.mark.demo
@pytest.mark.usefixtures("daily_load_paused")
def test_5_the_definitions_that_the_skill_takes_are_those_of_the_warehouse(warehouse_server, env):
    arguments = call_of("list_metrics")
    rows = warehouse_server.rows("list_metrics", arguments)
    mart = GRAINS[arguments["grain"]]
    expected = warehouse_output(
        env,
        f"SELECT metric_name FROM marts.metric_definitions WHERE mart = '{mart}'",  # noqa: S608 (a constant of this file)
    ).split()
    assert sorted(row["metric_name"] for row in rows) == sorted(expected)
    assert all(row["sql_formula"] for row in rows)


@pytest.mark.demo
@pytest.mark.usefixtures("daily_load_paused")
def test_6_the_numbers_by_platform_are_those_of_the_mart(warehouse_server, env):
    day = today()
    arguments = filled(call_of("stats_by", dimension="platform"), day)
    found = warehouse_server.rows("stats_by", arguments)
    assert found, arguments
    mart = GRAINS[arguments["grain"]]
    sql = (
        "SELECT platform, count(DISTINCT report_date), sum(impressions), sum(clicks),"  # noqa: S608 (constants of this file and dates)
        " sum(spend_reporting), sum(conversions)"
        f" FROM marts.{mart}"
        f" WHERE report_date BETWEEN '{arguments['date_from']}' AND '{arguments['date_to']}'"
        " AND NOT is_partial_day GROUP BY platform"
    )
    expected = {}
    for line in warehouse_output(env, sql).splitlines():
        platform, days, impressions, clicks, spend, conversions = line.split("|")
        sums = (number(impressions), number(clicks), number(spend), number(conversions))
        expected[platform] = (int(days), *sums)
    assert {row["platform"] for row in found} == set(expected)
    # The demo goes through the whole pipeline: its platforms are there, and named demo_.
    assert any(platform.startswith("demo_") for platform in expected)
    for row in found:
        days, impressions, clicks, spend, conversions = expected[row["platform"]]
        assert row["total_groups"] == len(expected), row["platform"]
        assert row["days"] == days, row["platform"]
        assert close(row["impressions"], impressions), row["platform"]
        assert close(row["clicks"], clicks), row["platform"]
        assert close(row["spend_reporting"], spend), row["platform"]
        assert close(row["conversions"], conversions), row["platform"]
        assert row["reporting_currency"], row["platform"]


@pytest.mark.demo
@pytest.mark.usefixtures("daily_load_paused")
def test_7_the_newest_whole_day_is_that_of_the_mart(warehouse_server, env):
    day = today()
    arguments = filled(call_of("stats_by", dimension="day"), day)
    found = warehouse_server.rows("stats_by", arguments)
    assert found, arguments
    mart = GRAINS[arguments["grain"]]
    sql = (
        "SELECT report_date, sum(spend_reporting)"  # noqa: S608 (constants of this file and dates)
        f" FROM marts.{mart}"
        f" WHERE report_date BETWEEN '{arguments['date_from']}' AND '{arguments['date_to']}'"
        " AND NOT is_partial_day GROUP BY report_date ORDER BY report_date"
    )
    expected = [line.split("|") for line in warehouse_output(env, sql).splitlines()]
    # Toolbox 1.20.0 gives a date as the midnight of the day in UTC, such as 2026-11-18T00:00:00Z,
    # whose date is the day, as the skill says.
    days = [row["report_date"].removesuffix("T00:00:00Z") for row in found]
    # The skill takes fewer days than the limit of stats_by, so its rows are every whole day of
    # the period, and the last of them is the newest whole day.
    assert days == [date for date, _ in expected]
    for row, (_, spend) in zip(found, expected, strict=True):
        assert close(row["spend_reporting"], number(spend)), row["report_date"]
    newest = warehouse_output(
        env,
        f"SELECT max(report_date) FROM marts.{mart}"  # noqa: S608 (constants of this file and a date)
        f" WHERE NOT is_partial_day AND report_date <= '{arguments['date_to']}'",
    )
    assert days[-1] == newest
