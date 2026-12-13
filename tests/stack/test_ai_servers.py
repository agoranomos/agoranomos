"""The MCP servers of the warehouse and of Airflow in the container ai, on a running stack
(ADR-0030).

The tests run when .env lists the ai profile, as a new installation in local mode does. Each starts
a server as an AI client does, with ./agoranomos mcp <server>, speaks MCP to it over stdio, and
checks the two limits of each server: its switch, and the account behind it, ai_reader in the
warehouse and the Airflow user ai with the role Viewer. They print tool names, statuses and errors,
never a value of .env.
"""

import itertools
import json
import subprocess
from typing import Any

import pytest
import skips
from services import AI_SERVERS
from stack_helpers import REPO_ROOT, SecretHeaders, compose, http_json, warehouse_output

pytestmark = skips.skipif(not AI_SERVERS, "no-ai-profile", ".env does not list the ai profile")

# The tools of ai/tools.yaml, and those of a fixed statement, which say that they only read.
WAREHOUSE_TOOLS = {"list_tables", "describe_table", "list_metrics", "stats_by", "execute_sql"}
READ_ONLY_TOOLS = WAREHOUSE_TOOLS - {"execute_sql"}
# The grains of stats_by and their marts, and the dimensions that a grain lacks (ADR-0043).
GRAINS = {
    "campaigns": "ad_stats_campaign_daily",
    "ad_groups": "ad_stats_ad_group_daily",
    "ads": "ad_stats_ad_daily",
}
DIMENSIONS = ("day", "week", "month", "platform", "client", "account", "campaign", "ad_group", "ad")
BELOW = {"campaigns": {"ad_group", "ad"}, "ad_groups": {"ad"}, "ads": set()}
# The mart that the demo fills, which ai_reader reads.
MART = "marts.ad_stats_campaign_daily"
# The relations of marts, as the superuser sees them: the views over the core (ADR-0037).
MARTS = (
    "SELECT relname FROM pg_class WHERE relnamespace = 'marts'::regnamespace "
    "AND relkind IN ('r', 'p', 'v', 'm', 'f')"
)


class Session:
    """One session of an MCP client with a server of the container ai, over stdio: newline-delimited
    JSON-RPC, as the stdio transport of MCP sends it."""

    def __init__(self, server: str) -> None:
        self.process = subprocess.Popen(
            [str(REPO_ROOT / "agoranomos"), "mcp", server],
            cwd=REPO_ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.next_id = 0
        self.request(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "agoranomos-stack-tests", "version": "0"},
            },
        )
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def send(self, message: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """Send a request and return the result of its answer; the notifications and the requests
        of the server that come before it are skipped."""
        self.next_id += 1
        self.send({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params})
        assert self.process.stdout is not None
        for line in self.process.stdout:
            message = json.loads(line)
            if message.get("id") == self.next_id and "method" not in message:
                assert "error" not in message, f"{method}: {message['error']}"
                return message["result"]
        self.process.wait(timeout=30)
        assert self.process.stderr is not None
        pytest.fail(f"the server ended before it answered {method}: {self.process.stderr.read()}")

    def tools(self) -> set[str]:
        return set(self.listed())

    def listed(self) -> dict[str, dict[str, Any]]:
        """The tools that the server lists, by name."""
        return {tool["name"]: tool for tool in self.request("tools/list", {})["tools"]}

    def call(self, tool: str, arguments: dict[str, Any]) -> tuple[bool, str]:
        """Call a tool: whether the server reports an error, and the text of its answer, one line
        for each item of its content."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        text = "\n".join(c.get("text", "") for c in result.get("content", []))
        return bool(result.get("isError")), text

    def rows(self, tool: str, arguments: dict[str, Any]) -> list[dict[str, Any]]:
        """The rows that a tool of Toolbox returns: Toolbox 1.19.0 sends each row as an item of
        the content of its answer, a JSON object."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        texts = [c.get("text", "") for c in result.get("content", [])]
        assert not result.get("isError"), "\n".join(texts)
        return [json.loads(text) for text in texts]

    def close(self) -> None:
        assert self.process.stdin is not None
        self.process.stdin.close()
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()


def switch_on(env: dict[str, str], server: str) -> bool:
    """Whether the switch of a server is on in .env; the tests of a server that is off skip."""
    return env.get({"warehouse": "WAREHOUSE_MCP", "airflow": "AIRFLOW_MCP"}[server]) == "true"


@pytest.fixture(scope="module")
def warehouse_server(env):
    if not switch_on(env, "warehouse"):
        skips.skip("warehouse-mcp-off", "WAREHOUSE_MCP is off in .env")
    session = Session("warehouse")
    yield session
    session.close()


@pytest.fixture(scope="module")
def airflow_server(env):
    if not switch_on(env, "airflow"):
        skips.skip("airflow-mcp-off", "AIRFLOW_MCP is off in .env")
    session = Session("airflow")
    yield session
    session.close()


def test_the_warehouse_server_offers_the_tools_of_the_repository(warehouse_server):
    assert warehouse_server.tools() == WAREHOUSE_TOOLS


def test_the_tools_of_a_fixed_statement_say_that_they_only_read(warehouse_server):
    # ADR-0043: readOnlyHint. Toolbox 1.19.0 lists the annotations of ai/tools.yaml; execute_sql
    # keeps its default, as only the role keeps it from writing.
    listed = warehouse_server.listed()
    for name in READ_ONLY_TOOLS:
        assert listed[name]["annotations"]["readOnlyHint"] is True, name
        assert listed[name]["annotations"]["openWorldHint"] is False, name
    assert listed["execute_sql"].get("annotations", {}).get("readOnlyHint") is not True


def test_list_metrics_returns_the_definitions_of_the_warehouse(warehouse_server, env):
    # The view of C9 holds one row for each metric of Metabase, from the YAML of dbt, whatever data
    # the marts hold.
    rows = warehouse_server.rows("list_metrics", {})
    keys = sorted(f"{row['mart']}.{row['metric_name']}" for row in rows)
    expected = warehouse_output(
        env, "SELECT mart || '.' || metric_name FROM marts.metric_definitions"
    ).split()
    assert keys == sorted(expected)
    assert all(row["sql_formula"] and row["description"] for row in rows)
    for grain, mart in GRAINS.items():
        some = warehouse_server.rows("list_metrics", {"grain": grain})
        assert some, grain
        assert {row["mart"] for row in some} == {mart}


def test_the_warehouse_server_lists_the_marts_and_nothing_else(warehouse_server, env):
    # ADR-0043: ai_reader reads the views of marts, and not staging, whose views stand over a raw
    # layer that is to be erased. The default privileges of transformer give it each new view.
    tables = warehouse_server.rows("list_tables", {})
    assert {row["schema_name"] for row in tables} == {"marts"}
    # Sorted here: the collation of the database may sort a _ elsewhere.
    names = sorted(row["table_name"] for row in tables)
    assert names == sorted(warehouse_output(env, MARTS).split())


def test_the_warehouse_server_reads_every_mart_that_it_lists(warehouse_server):
    for row in warehouse_server.rows("list_tables", {}):
        sql = f"SELECT 1 FROM marts.{row['table_name']} LIMIT 1"  # noqa: S608 (names of the warehouse)
        failed, text = warehouse_server.call("execute_sql", {"sql": sql})
        assert not failed, f"{sql}: {text}"


# The count means something once the mart holds the rows of the demo.
@pytest.mark.demo
def test_the_warehouse_server_reads_a_mart_and_describes_it(warehouse_server, env):
    count = f"SELECT count(*) AS n FROM {MART}"  # noqa: S608 (a constant of this file)
    [row] = warehouse_server.rows("execute_sql", {"sql": count})
    assert row["n"] == int(warehouse_output(env, count))
    schema, table = MART.split(".")
    columns = warehouse_server.rows("describe_table", {"schema_name": schema, "table_name": table})
    assert columns
    assert all(column["description"] for column in columns)


def last_week(env) -> tuple[str, str]:
    """The last seven whole days of the statistics of the campaigns."""
    last = warehouse_output(
        env,
        f"SELECT max(report_date) FROM {MART} WHERE NOT is_partial_day",  # noqa: S608 (a constant)
    )
    first = warehouse_output(env, f"SELECT date '{last}' - 6")
    return first, last


def close(found: Any, expected: Any) -> bool:
    """Whether a number of a tool is that of the warehouse, to the six decimals of the rounding."""
    if found is None or expected is None:
        return found is None and expected is None
    return abs(float(found) - float(expected)) <= 1e-6 * max(1.0, abs(float(expected)))


# The numbers mean something once the marts hold the rows of the demo, which no load changes
# while a test compares two answers.
@pytest.mark.demo
@pytest.mark.usefixtures("daily_load_paused")
@pytest.mark.parametrize("grain", list(GRAINS))
def test_stats_by_gives_the_numbers_of_the_definitions(warehouse_server, env, grain):
    # One number for one question (ADR-0043): each metric of stats_by is the sql_formula of
    # list_metrics over the same rows, which execute_sql runs, and its sums those of the mart over
    # the whole days. On the mart of the campaigns the formula leaves out the partial days itself,
    # and the sums of stats_by leave them out too.
    first, last = last_week(env)
    mart = GRAINS[grain]
    definitions = warehouse_server.rows("list_metrics", {"grain": grain})
    found = warehouse_server.rows(
        "stats_by",
        {
            "grain": grain,
            "dimension": "platform",
            "format": "long",
            "date_from": first,
            "date_to": last,
            "limit": 500,
        },
    )
    assert found
    formulas = ", ".join(f"{row['sql_formula']} AS {row['metric_name']}" for row in definitions)
    # The whole days of a mart: those of the campaigns leave out is_partial_day.
    whole = "filter (where not is_partial_day)" if grain == "campaigns" else ""
    sql = (
        f"SELECT platform, sum(spend_reporting) {whole} AS spend_reporting, {formulas}"  # noqa: S608 (the definitions of the view and constants of this file)
        f" FROM marts.{mart} WHERE report_date BETWEEN '{first}' AND '{last}'"
        f" GROUP BY platform HAVING count(*) {whole} > 0"
    )
    expected = {row["platform"]: row for row in warehouse_server.rows("execute_sql", {"sql": sql})}
    assert {row["platform"] for row in found} == set(expected)
    for row in found:
        assert row["total_groups"] == len(expected)
        assert row["days"] <= 7
        wanted = expected[row["platform"]]
        for definition in definitions:
            name = definition["metric_name"]
            assert close(row[name], wanted[name]), (grain, row["platform"], name)
        assert close(row["spend_reporting"], wanted["spend_reporting"]), row["platform"]


@pytest.mark.demo
def test_stats_by_answers_each_allowed_combination(warehouse_server, env):
    first, last = last_week(env)
    for grain, dimension, form in itertools.product(GRAINS, DIMENSIONS, ("short", "long")):
        arguments = {
            "grain": grain,
            "dimension": dimension,
            "format": form,
            "date_from": first,
            "date_to": last,
            "limit": 3,
        }
        failed, text = warehouse_server.call("stats_by", arguments)
        if dimension in BELOW[grain]:
            # A dimension below the grain names a column that its mart does not have.
            assert failed, arguments
            assert "does not exist" in text, text
            continue
        assert not failed, f"{arguments}: {text}"
        rows = [json.loads(item) for item in text.splitlines() if item]
        assert 0 < len(rows) <= 3, arguments
        for row in rows:
            assert "ctr" in row, arguments
            assert "total_groups" in row, arguments
            assert ("days" in row) == (form == "long"), arguments
            if form == "short":
                # The short format names a group; the long one adds its IDs.
                assert not [key for key in row if key.endswith("_id")], arguments


@pytest.mark.demo
@pytest.mark.usefixtures("daily_load_paused")
def test_stats_by_returns_fifty_groups_unless_told_otherwise(warehouse_server, env):
    first, last = warehouse_output(
        env,
        f"SELECT min(report_date), max(report_date) FROM {MART}"  # noqa: S608 (a constant)
        " WHERE NOT is_partial_day",
    ).split("|")
    days = int(
        warehouse_output(
            env,
            f"SELECT count(DISTINCT report_date) FROM {MART} WHERE NOT is_partial_day",  # noqa: S608 (a constant)
        )
    )
    rows = warehouse_server.rows(
        "stats_by", {"dimension": "day", "date_from": first, "date_to": last}
    )
    assert len(rows) == min(days, 50)
    assert {row["total_groups"] for row in rows} == {days}
    dates = [row["report_date"] for row in rows]
    assert dates == sorted(dates)


@pytest.mark.parametrize(
    ("arguments", "refusal"),
    [
        # The template parameters take the words of their lists alone, before any SQL is built.
        ({"dimension": "platform; DROP TABLE marts.ad_platforms"}, "is not an allowed value"),
        ({"dimension": "platform", "grain": "ad_stats_campaign_daily"}, "is not an allowed value"),
        ({"dimension": "platform", "format": "csv"}, "is not an allowed value"),
        ({"dimension": "campaign_name"}, "is not an allowed value"),
        # The limit has a maximum.
        ({"dimension": "day", "limit": 501}, "above the maximum value"),
        ({"dimension": "day", "limit": 0}, "under the minimum value"),
        # A bound value is a value, never SQL: an account that does not exist has no rows, and a
        # day that is not a date fails as a date.
        (
            {"dimension": "day", "date_from": "2026-01-01'; --"},
            "invalid input syntax for type date",
        ),
    ],
)
def test_stats_by_refuses_what_its_lists_and_bounds_do_not_hold(
    warehouse_server, arguments, refusal
):
    failed, text = warehouse_server.call(
        "stats_by", {"date_from": "2026-01-01", "date_to": "2026-01-31", **arguments}
    )
    assert failed, f"{arguments} passed: {text}"
    assert refusal in text, text


def test_stats_by_binds_the_account(warehouse_server):
    rows = warehouse_server.rows(
        "stats_by",
        {
            "dimension": "account",
            "date_from": "2000-01-01",
            "date_to": "2100-12-31",
            "account_id": "1' OR '1' = '1",
        },
    )
    assert rows == []


@pytest.mark.parametrize(
    ("sql", "refusal"),
    [
        # A write: the session is read-only, and the role has no grant to write.
        ("CREATE TABLE marts.ai_was_here (n integer)", "read-only transaction"),
        # A mart is a view of a join, which PostgreSQL writes through for no role (ADR-0037), and
        # it says so before it looks at the session.
        (f"DELETE FROM {MART}", "cannot delete from view"),  # noqa: S608 (a constant of this file)
        # The schemas that the role does not read: staging, whose views stand over the raw layer
        # (ADR-0043), the core, which the views of marts read as their owner, a raw schema, and
        # ops, which records the runs. A schema that the role may not enter refuses the name of
        # any relation in it, whether the relation exists or not.
        (
            "SELECT count(*) FROM staging.stg_demo_search__campaign_stats",
            "permission denied for schema staging",
        ),
        ("SELECT count(*) FROM core.loads", "permission denied for schema core"),
        (
            "SELECT count(*) FROM raw_demo_search._dlt_loads",
            "permission denied for schema raw_demo_search",
        ),
        ("SELECT count(*) FROM ops.dbt_run_results", "permission denied for schema ops"),
    ],
)
def test_the_warehouse_server_refuses_what_ai_reader_may_not_do(warehouse_server, sql, refusal):
    failed, text = warehouse_server.call("execute_sql", {"sql": sql})
    assert failed, f"{sql} passed"
    assert refusal in text, text


def test_ai_reader_keeps_the_limits_of_the_decision(env):
    found = warehouse_output(
        env,
        "SELECT rolcanlogin, rolconnlimit, array_to_string(rolconfig, ',')"
        " FROM pg_roles WHERE rolname = 'ai_reader'",
    )
    can_login, connections, config = found.split("|")
    # It signs in only while the MCP server of the warehouse is on.
    assert can_login == ("t" if switch_on(env, "warehouse") else "f")
    assert connections == "3"
    assert set(config.split(",")) == {
        "default_transaction_read_only=on",
        "statement_timeout=1min",
        "idle_in_transaction_session_timeout=1min",
        "transaction_timeout=2min",
        "work_mem=4MB",
        # The planner of a question over the views of marts reorders up to 12 relations (ADR-0037).
        "from_collapse_limit=12",
        "join_collapse_limit=12",
    }


def test_the_airflow_server_reads_the_dags(airflow_server):
    tools = airflow_server.tools()
    assert {"list_dags", "get_task_logs", "trigger_dag"} <= tools
    failed, text = airflow_server.call("list_dags", {})
    assert not failed, text
    assert "agoranomos_transform" in text


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("trigger_dag", {"dag_id": "agoranomos_transform"}),
        ("pause_dag", {"dag_id": "agoranomos_transform"}),
    ],
)
def test_the_airflow_server_refuses_every_tool_that_writes(airflow_server, tool, arguments):
    # astro-airflow-mcp 0.9.2 answers a refused call with an error object as its result, and not
    # with an error of MCP: the call never reaches Airflow, whose role Viewer would refuse it too.
    failed, text = airflow_server.call(tool, arguments)
    answer = json.loads(text)
    assert failed or answer.get("error_type") == "ReadOnlyError", f"{tool} passed: {text}"
    assert "read-only mode" in answer["error"], text


def test_the_airflow_user_ai_is_a_viewer(env, airflow_url):
    if not switch_on(env, "airflow"):
        skips.skip(
            "airflow-mcp-off",
            "AIRFLOW_MCP is off in .env: the user ai is gone, as a test below checks",
        )
    status, body = http_json(
        "POST",
        f"{airflow_url}/auth/token",
        {"username": "ai", "password": env["AIRFLOW_AI_PASSWORD"]},
    )
    assert status in (200, 201), status
    # pytest prints the headers of a failed call by their names only: see SecretHeaders.
    headers = SecretHeaders({"Authorization": f"Bearer {body['access_token']}"})
    assert http_json("GET", f"{airflow_url}/api/v2/dags?limit=1", headers=headers)[0] == 200
    for path in ("/api/v2/connections", "/api/v2/variables", "/api/v2/config"):
        assert http_json("GET", f"{airflow_url}{path}", headers=headers)[0] == 403, path


@pytest.mark.parametrize("server", ["warehouse", "airflow"])
def test_a_server_whose_switch_is_off_does_not_start(server):
    switch = {"warehouse": "WAREHOUSE_MCP", "airflow": "AIRFLOW_MCP"}[server]
    result = compose(
        "exec",
        "-T",
        "-e",
        f"{switch}=false",
        "ai",
        "/opt/agoranomos/ai/mcp.sh",
        server,
        check=False,
    )
    assert result.returncode == 1
    assert f"./agoranomos ai {server} on" in result.stderr


def test_the_airflow_user_ai_is_gone_while_its_switch_is_off(env, airflow_url):
    if switch_on(env, "airflow"):
        skips.skip("airflow-mcp-on", "AIRFLOW_MCP is on in .env")
    status, _ = http_json(
        "POST",
        f"{airflow_url}/auth/token",
        {"username": "ai", "password": env["AIRFLOW_AI_PASSWORD"]},
    )
    assert status == 401


def test_the_image_holds_no_pip():
    # ai/Dockerfile uninstalls pip after the install: the servers run without it.
    result = compose("exec", "-T", "ai", "python", "-c", "import pip", check=False)
    assert result.returncode != 0
    assert "No module named 'pip'" in result.stderr
