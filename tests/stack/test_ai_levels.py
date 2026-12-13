"""A change of the level of AI access in Metabase on a running stack (ADR-0017, #533).

test_ai_access.py checks the permissions of the level that .env holds. These tests change the
level as a deployment does, with ./agoranomos ai set and ./agoranomos up, which applies it and
restarts Metabase: they raise it to build with the default answers, then to build-sql (#433), then
lower it to explore, to answers, and to off with the default explore. After each start they read
the groups of the setup and their members, the data graph and the collection graph, a draft that a
member of the group of build made in Workspace, the MCP server and the OAuth clients. At build-sql
the same member, through a client of ./agoranomos ai connect, runs SQL on the marts once the group
of build-sql has them, and saves a SQL question; at explore the SQL that a client writes is off
again, and ./agoranomos up warns about that question. A lower level removes nothing: the groups
keep their members, the draft and the question stay, at off the permissions stay as answers left
them, and ./agoranomos deletes every OAuth client (ADR-0031). At the end the stack has the level
and the default level that it had before, which the job of CI sets to off and explore.

They change .env and restart Metabase several times, so they run only with AGORANOMOS_AI_LEVELS=1,
which the job of the Stack workflow with another AI setting sets: a run of every stack test leaves
them out. They print names, levels and permissions, never a value of .env.
"""

import json
import os
import secrets
import subprocess

import ai_access
import pytest
import skips
from metabase_content import (
    another_account,
    get,
    group_ids,
    item,
    post,
    put,
    warehouse_database_id,
)
from metabase_mcp import mcp_tool, oauth_token
from stack_helpers import REPO_ROOT, http_json, leaked, read_env
from stack_helpers import secrets as env_secrets

pytestmark = [
    skips.skipif(
        os.environ.get("AGORANOMOS_AI_LEVELS") != "1",
        "opt-in",
        "the changes of the level of AI access run only with AGORANOMOS_AI_LEVELS=1",
    ),
    # A run of the transform holds the lock that marts-init takes on each start (ADR-0039).
    pytest.mark.usefixtures("daily_load_paused"),
]

EXPLORERS = ai_access.GROUPS["explore"]
BUILDERS = ai_access.GROUPS["build"]
SQL_BUILDERS = ai_access.GROUPS["build-sql"]
# The groups of the setup that the tests read: the two that the level build with the default
# answers creates, and the one that build-sql adds.
SETUP = (EXPLORERS, BUILDERS, SQL_BUILDERS)
# The longest start of the stack that a change of the level needs: the one-shot jobs again, and a
# new container of Metabase.
UP_SECONDS = 1800
# The key of the collection agoranomos, of the content of the package, in the registry of the
# content (content.ROOT_KEY).
ROOT_KEY = "agoranomos"
# The port to which the client of these tests returns, another than that of test_ai_access.py.
PORT = "47998"
# SQL on the marts, which the role of Metabase reads, and on the core, which it does not.
ON_THE_MARTS = "SELECT count(*) AS platforms FROM marts.ad_platforms"
ON_THE_CORE = "SELECT count(*) AS loads FROM core.loads"
# The start of the warning of ./agoranomos up about the SQL questions of the members of the groups
# of the setup, below build-sql.
SQL_WARNING = "members of the groups of the setup saved 1 SQL question, still running at the level"


def agoranomos(env, *args, timeout=300):
    """A command of ./agoranomos that must succeed, and whose output holds no value of .env."""
    result = subprocess.run(
        [str(REPO_ROOT / "agoranomos"), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    command = " ".join(args)
    found = leaked(env_secrets(env), [result.stdout, result.stderr])
    assert not found, f"the output of ./agoranomos {command} holds the values of {found}"
    tail = "\n".join(result.stderr.splitlines()[-20:])
    assert result.returncode == 0, f"./agoranomos {command} exited with {result.returncode}: {tail}"
    return result


def settings():
    """The four settings of AI access in .env, with the defaults of compose.yaml."""
    return ai_access.settings(read_env(REPO_ROOT / ".env"))


def set_level(env, level, default):
    """Write the level and the default level into .env with ./agoranomos ai set, and apply them
    with ./agoranomos up, as a deployment does: the result of up."""
    agoranomos(env, "ai", "set", level, "--default", default)
    assert settings() == {
        "METABASE_AI_LEVEL": level,
        "METABASE_AI_DEFAULT_LEVEL": default,
        "METABASE_MCP": "false" if level == "off" else "true",
        "METABASE_MCP_SQL": "true" if level == "build-sql" else "false",
    }
    return agoranomos(env, "up", timeout=UP_SECONDS)


@pytest.fixture(scope="module")
def start(env):
    """The level and the default level of .env before the tests, which they leave as they found
    them, also when one of them fails."""
    found = settings()
    yield found
    if settings() != found:
        set_level(env, found["METABASE_AI_LEVEL"], found["METABASE_AI_DEFAULT_LEVEL"])


@pytest.fixture(scope="module")
def member(metabase_url, session):
    """A second account of Metabase, which the first test puts into the group of build: its ID
    and the headers that sign its requests in. It is deactivated at the end."""
    with another_account(metabase_url, session) as person:
        status, user = http_json("GET", f"{metabase_url}/api/user/current", headers=person)
        assert status == 200, f"GET /api/user/current answered HTTP {status}"
        yield str(user["id"]), person


@pytest.fixture(scope="module")
def made():
    """What the tests made in Metabase, for the tests after the one that made it."""
    return {}


def workspace_id(metabase_url, session):
    """The ID of Workspace, the collection of shared drafts: the stack of the tests has no other
    collection of that name."""
    [found] = [
        c["id"]
        for c in get(metabase_url, session, "/api/collection")
        if c.get("name") == "Workspace" and not c.get("is_personal") and not c.get("archived")
    ]
    return found


def setup_groups(metabase_url, session):
    """The groups of the setup that Metabase has, by name, with their IDs as the graphs name
    them."""
    groups = get(metabase_url, session, "/api/permissions/group")
    return {g["name"]: str(g["id"]) for g in groups if g["name"] in SETUP}


def permissions(metabase_url, session):
    """Create queries on the warehouse and the permission on Workspace of All Users and of each
    group of the setup, by name."""
    data = get(metabase_url, session, "/api/permissions/graph")["groups"]
    collections = get(metabase_url, session, "/api/collection/graph")["groups"]
    warehouse = str(warehouse_database_id(metabase_url, session))
    workspace = str(workspace_id(metabase_url, session))
    _, all_users = group_ids(metabase_url, session)
    ids = {"All Users": all_users} | setup_groups(metabase_url, session)
    return {
        name: (
            (data.get(group) or {}).get(warehouse, {}).get("create-queries", "no"),
            (collections.get(group) or {}).get(workspace, "none"),
        )
        for name, group in ids.items()
    }


def package_is_view_only(metabase_url, session):
    """Whether no group but Administrators curates the collection agoranomos of the content of
    the package, at every level (ADR-0018)."""
    root = item(metabase_url, session, ROOT_KEY)["id"]
    admins, _ = group_ids(metabase_url, session)
    graph = get(metabase_url, session, "/api/collection/graph")["groups"]
    curators = [
        g for g, held in graph.items() if g not in admins and held.get(str(root)) == "write"
    ]
    return curators == []


def members_of(metabase_url, session, group):
    detail = get(metabase_url, session, f"/api/permissions/group/{group}")
    return {str(m["user_id"]) for m in detail.get("members") or []}


def mcp_status(metabase_url):
    """The status of an anonymous initialize at the MCP server of Metabase: 401, which asks for
    OAuth, while it is on, and 403 while it is off."""
    body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "agoranomos-stack-test", "version": "1"},
        },
    }
    return http_json("POST", f"{metabase_url}/api/mcp", body)[0]


def nothing_to_change(env):
    """Whether the dry run of ./agoranomos ai diff finds nothing to change after the start."""
    last = agoranomos(env, "ai", "diff").stdout.splitlines()[-1]
    return last == "Metabase has the permissions of the level of .env: nothing to change"


def a_draft_in_workspace(metabase_url, person, workspace):
    """The status with which Metabase answers the member who makes a collection in Workspace,
    and the collection, which the caller archives."""
    name = f"stack-test draft {secrets.token_hex(4)}"
    return http_json(
        "POST", f"{metabase_url}/api/collection", {"name": name, "parent_id": workspace}, person
    )


def sql_switch(metabase_url, session):
    """Whether Metabase runs the SQL that a client writes: its setting mcp-execute-sql-enabled,
    which METABASE_MCP_SQL sets through MB_MCP_EXECUTE_SQL_ENABLED."""
    return get(metabase_url, session, "/api/session/properties")["mcp-execute-sql-enabled"]


def client_id_of(result):
    """The client ID that ./agoranomos ai connect printed."""
    [found] = [
        line.split("Its client ID: ", 1)[1].split()[0]
        for line in result.stdout.splitlines()
        if "Its client ID: " in line
    ]
    return found


def execute_sql(metabase_url, token, database, sql):
    """The tool execute_sql of the MCP server of Metabase: whether the result is an error, and
    its text, which the call must answer with HTTP 200."""
    status, error, text = mcp_tool(
        metabase_url, token, "execute_sql", {"database_id": database, "sql": sql}
    )
    assert status == 200, f"execute_sql got HTTP {status}"
    return error, text


def draft_stays(metabase_url, session, made):
    """Whether the draft that the member made at build is still in Workspace, out of the trash."""
    assert "draft" in made, "the test of the level build made no draft"
    draft = get(metabase_url, session, f"/api/collection/{made['draft']}")
    workspace = workspace_id(metabase_url, session)
    return not draft.get("archived") and draft.get("location") == f"/{workspace}/"


def test_raising_the_level_to_build_creates_the_groups_and_sets_their_permissions(
    env, metabase_url, session, start, member, made
):
    set_level(env, "build", "answers")
    groups = setup_groups(metabase_url, session)
    assert {EXPLORERS, BUILDERS} <= set(groups)
    expected = {
        "All Users": ("no", "none"),
        EXPLORERS: ("query-builder", "none"),
        BUILDERS: ("query-builder", "write"),
    }
    if SQL_BUILDERS in groups:
        # The group of build-sql of an earlier run of the tests gets the ceiling, build.
        expected[SQL_BUILDERS] = ("query-builder", "write")
    assert permissions(metabase_url, session) == expected
    assert sql_switch(metabase_url, session) is False
    assert package_is_view_only(metabase_url, session)
    assert mcp_status(metabase_url) == 401
    assert nothing_to_change(env)
    # A member of the group of build curates Workspace: a draft of theirs, which the lower levels
    # keep.
    user, person = member
    group = setup_groups(metabase_url, session)[BUILDERS]
    post(
        metabase_url,
        session,
        "/api/permissions/membership",
        {"group_id": int(group), "user_id": int(user)},
    )
    status, draft = a_draft_in_workspace(metabase_url, person, workspace_id(metabase_url, session))
    assert status == 200, f"the member could not make a draft in Workspace: HTTP {status}"
    made["draft"] = draft["id"]


def test_raising_the_level_to_build_sql_gives_its_group_sql_on_the_marts(
    env, metabase_url, session, start, member, made
):
    set_level(env, "build-sql", "answers")
    groups = setup_groups(metabase_url, session)
    assert set(groups) == set(SETUP)
    assert permissions(metabase_url, session) == {
        "All Users": ("no", "none"),
        EXPLORERS: ("query-builder", "none"),
        BUILDERS: ("query-builder", "write"),
        SQL_BUILDERS: ("query-builder-and-native", "write"),
    }
    assert package_is_view_only(metabase_url, session)
    assert mcp_status(metabase_url) == 401
    assert sql_switch(metabase_url, session) is True
    assert nothing_to_change(env)
    # The member of the group of build connects a client, which asks for every scope of the MCP
    # server, agent:sql:run among them.
    user, person = member
    made["client"] = client_id_of(agoranomos(env, "ai", "connect", "claude-code", "--port", PORT))
    made["token"] = oauth_token(
        metabase_url, person, made["client"], f"http://localhost:{PORT}/callback"
    )
    warehouse = warehouse_database_id(metabase_url, session)
    # The switch is on, but the account has no native queries: Metabase refuses the SQL.
    error, text = execute_sql(metabase_url, made["token"], warehouse, ON_THE_MARTS)
    assert error, "execute_sql ran for a member of the group of build"
    assert "permission to run native queries" in text, text
    post(
        metabase_url,
        session,
        "/api/permissions/membership",
        {"group_id": int(groups[SQL_BUILDERS]), "user_id": int(user)},
    )
    # In the group of build-sql, the same token runs SQL on the marts, and none on the core,
    # which the role of Metabase cannot read.
    error, text = execute_sql(metabase_url, made["token"], warehouse, ON_THE_MARTS)
    assert not error, text
    [[platforms]] = json.loads(text)["rows"]
    assert platforms > 0
    error, _ = execute_sql(metabase_url, made["token"], warehouse, ON_THE_CORE)
    assert error, "execute_sql read the core"
    # A SQL question in Workspace, which the lower levels keep and up warns about.
    name = f"stack-test SQL {secrets.token_hex(4)}"
    question = {
        "method": "create",
        "name": name,
        "native": {"database_id": warehouse, "sql": ON_THE_MARTS},
        "collection_id": workspace_id(metabase_url, session),
    }
    status, error, text = mcp_tool(metabase_url, made["token"], "question_write", question)
    assert (status, error) == (200, False), text
    [made["question"]] = [
        c["id"] for c in get(metabase_url, session, "/api/card?f=all") if c.get("name") == name
    ]


def test_lowering_the_level_to_explore_takes_workspace_and_sql_from_the_groups(
    env, metabase_url, session, start, member, made
):
    started = set_level(env, "explore", "answers")
    groups = setup_groups(metabase_url, session)
    assert set(groups) == set(SETUP)
    assert member[0] in members_of(metabase_url, session, groups[BUILDERS])
    assert member[0] in members_of(metabase_url, session, groups[SQL_BUILDERS])
    assert permissions(metabase_url, session) == {
        "All Users": ("no", "none"),
        EXPLORERS: ("query-builder", "none"),
        BUILDERS: ("query-builder", "none"),
        SQL_BUILDERS: ("query-builder", "none"),
    }
    assert package_is_view_only(metabase_url, session)
    assert draft_stays(metabase_url, session, made)
    # The SQL that a client writes is off, and the SQL question of the member keeps running, which
    # up names.
    assert sql_switch(metabase_url, session) is False
    assert "question" in made, "the test of the level build-sql saved no SQL question"
    [warning] = [line for line in started.stderr.splitlines() if SQL_WARNING in line]
    assert warning.endswith(f"explore, which writes no SQL: {made['question']}"), warning
    ran = post(metabase_url, session, f"/api/card/{made['question']}/query", {})
    assert ran.get("status") == "completed", ran.get("status")
    try:
        error, text = execute_sql(
            metabase_url, made["token"], warehouse_database_id(metabase_url, session), ON_THE_MARTS
        )
        assert error, "execute_sql ran at explore"
        assert "disabled on this instance" in text, text
    finally:
        agoranomos(env, "ai", "revoke", made["client"])
    status, draft = a_draft_in_workspace(
        metabase_url, member[1], workspace_id(metabase_url, session)
    )
    if status == 200:
        put(metabase_url, session, f"/api/collection/{draft['id']}", {"archived": True})
    assert status == 403, f"the member made a draft in Workspace at explore: HTTP {status}"
    assert nothing_to_change(env)


def test_lowering_the_level_to_answers_takes_the_query_builder_from_every_group(
    env, metabase_url, session, start, member, made
):
    set_level(env, "answers", "answers")
    groups = setup_groups(metabase_url, session)
    assert set(groups) == set(SETUP)
    assert member[0] in members_of(metabase_url, session, groups[BUILDERS])
    assert permissions(metabase_url, session) == {
        "All Users": ("no", "none"),
        EXPLORERS: ("no", "none"),
        BUILDERS: ("no", "none"),
        SQL_BUILDERS: ("no", "none"),
    }
    assert package_is_view_only(metabase_url, session)
    assert draft_stays(metabase_url, session, made)
    assert mcp_status(metabase_url) == 401
    assert nothing_to_change(env)


def test_lowering_the_level_to_off_keeps_the_permissions_and_deletes_the_clients(
    env, metabase_url, session, start, member, made
):
    connected = agoranomos(env, "ai", "connect", "claude-code", "--port", PORT)
    assert "Its client ID: " in connected.stdout
    try:
        set_level(env, "off", "explore")
        # The tests leave the draft, the SQL question and the member at the end; the groups
        # stay, as a lower level removes nothing.
        groups = setup_groups(metabase_url, session)
        assert set(groups) == set(SETUP)
        assert member[0] in members_of(metabase_url, session, groups[BUILDERS])
        # At off the setup changes no permission: All Users does not get back what it had before
        # the first level.
        assert permissions(metabase_url, session) == {
            "All Users": ("no", "none"),
            EXPLORERS: ("no", "none"),
            BUILDERS: ("no", "none"),
            SQL_BUILDERS: ("no", "none"),
        }
        assert package_is_view_only(metabase_url, session)
        assert draft_stays(metabase_url, session, made)
        assert mcp_status(metabase_url) == 403
        clients = agoranomos(env, "ai", "clients").stdout
        assert clients.startswith("Metabase has no OAuth client."), clients
        assert nothing_to_change(env)
    finally:
        if "draft" in made:
            put(metabase_url, session, f"/api/collection/{made['draft']}", {"archived": True})
        if "question" in made:
            put(metabase_url, session, f"/api/card/{made['question']}", {"archived": True})
