"""Tests of the output for agents of ./agoranomos (ADR-0063): --json of up, status and preflight,
and the exit codes, with the stand-ins of conftest.py."""

import json
import os
import signal
import subprocess
import time

import pytest
from test_agoranomos_cli import (
    HEALTHY_PS,
    OFF,
    QUARANTINE_TWO,
    QUICK,
    ps_file,
    set_env,
)
from test_agoranomos_functions import SCRIPT, SHELLS, run_program, shell_function

COMMON = {"format_version", "command", "exit_code", "ok", "release", "mode", "messages"}
FIELDS = {
    "up": COMMON | {"preflight", "services", "addresses"},
    "status": COMMON | {"services", "quarantine"},
    "preflight": COMMON | {"preflight"},
}


def document(result: subprocess.CompletedProcess[str]) -> dict:
    """The one JSON document on the standard output, with the fields of its command, whose
    exit_code is the exit code of the process."""
    assert result.stdout.count("\n") == 1, result.stdout
    assert result.stdout.endswith("\n"), result.stdout
    found = json.loads(result.stdout)
    assert set(found) == FIELDS[found["command"]]
    assert found["format_version"] == 1
    assert found["exit_code"] == result.returncode
    assert found["ok"] is (result.returncode == 0)
    for message in found["messages"]:
        assert set(message) == {"level", "text"}
        assert message["level"] in {"info", "warning", "error"}
        assert "\033" not in message["text"]
    return found


def texts(found: dict, level: str) -> list[str]:
    return [message["text"] for message in found["messages"] if message["level"] == level]


def test_up_with_json_prints_one_document_with_the_services_and_the_addresses(cli, tmp_path):
    result = cli.run("up", "--json", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), **QUICK)
    found = document(result)
    assert result.returncode == 0, result.stderr
    assert found["command"] == "up"
    assert found["mode"] == "local"
    # The checkout of the test has no version.txt.
    assert found["release"] is None
    assert found["preflight"] == {
        "problems": 0,
        "docker": {
            "engine": "29.0.0",
            "compose": "5.6.0",
            "architecture": "aarch64",
            "cpus": 8,
            "memory_mb": 10240,
        },
    }
    assert found["services"] == [
        {
            "name": "db-init",
            "state": "exited",
            "health": None,
            "exit_code": 0,
            "ready": True,
            "active": True,
        },
        {
            "name": "warehouse-db",
            "state": "running",
            "health": "healthy",
            "exit_code": 0,
            "ready": True,
            "active": True,
        },
        {
            "name": "platform-db",
            "state": "running",
            "health": "healthy",
            "exit_code": 0,
            "ready": True,
            "active": True,
        },
    ]
    assert found["addresses"] == {
        "airflow": "http://127.0.0.1:8080",
        "metabase": "http://127.0.0.1:3000",
    }
    info = texts(found, "info")
    assert "The stack is up. ./agoranomos status shows every service." in info
    # No banner, and no line for a person on the standard output but the document.
    assert not any("██" in text for text in info)
    assert "marketing bi" not in result.stdout + result.stderr


def test_up_with_json_names_the_release_of_the_checkout(cli, tmp_path):
    (cli.root / "version.txt").write_text("0.7.0\n", encoding="utf-8")
    result = cli.run("up", "--json", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), **QUICK)
    assert document(result)["release"] == "0.7.0"


def test_up_with_json_in_server_mode_gives_the_site(cli, tmp_path):
    cli.run("init", "--server", "bi.example.com")
    result = cli.run(
        "up",
        "--json",
        FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS),
        AGORANOMOS_CERTIFICATE_TRIES="1",
        **QUICK,
    )
    found = document(result)
    assert found["mode"] == "server"
    assert found["addresses"] == {
        "airflow": "http://127.0.0.1:8080",
        "metabase": "https://bi.example.com",
    }


def test_the_text_of_up_is_as_before_without_json(cli, tmp_path):
    result = cli.run("up", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), **QUICK)
    assert result.returncode == 0, result.stderr
    assert "marketing bi, out of the box." in result.stdout
    assert "The stack is up." in result.stdout
    assert "{" not in result.stdout.splitlines()[0]


def test_a_failed_demo_ends_up_with_5_and_marks_the_job_not_ready(cli, tmp_path):
    ps = HEALTHY_PS + "demo-init|exited||1\n"
    plain = cli.run("up", FAKE_PS_FILE=ps_file(tmp_path, ps), **QUICK)
    assert plain.returncode == 5
    assert "the stack is up, but the demo is not ready" in plain.stderr
    result = cli.run("up", "--json", FAKE_PS_FILE=ps_file(tmp_path, ps), **QUICK)
    found = document(result)
    assert result.returncode == 5
    demo = next(service for service in found["services"] if service["name"] == "demo-init")
    assert demo == {
        "name": "demo-init",
        "state": "exited",
        "health": None,
        "exit_code": 1,
        "ready": False,
        "active": True,
    }
    assert found["addresses"] is not None
    assert "demo-init failed: see ./agoranomos logs demo-init" in texts(found, "warning")
    assert texts(found, "error") == ["the stack is up, but the demo is not ready"]
    # Warnings and errors still go to the standard error, with their prefix.
    assert "warning: demo-init failed" in result.stderr
    assert "error: the stack is up, but the demo is not ready" in result.stderr


def test_oauth_clients_not_deleted_end_up_with_5(cli, tmp_path):
    cli.run("init")
    set_env(cli, **OFF)
    result = cli.run(
        "up", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), FAKE_EXEC_FAIL="psql", **QUICK
    )
    assert result.returncode == 5
    assert "the OAuth clients of Metabase are not deleted" in result.stderr


def test_a_failed_service_ends_up_with_4(cli, tmp_path):
    ps = HEALTHY_PS.replace("platform-db|running|healthy|0", "platform-db|exited||137")
    result = cli.run("up", "--json", FAKE_PS_FILE=ps_file(tmp_path, ps), **QUICK)
    found = document(result)
    assert result.returncode == 4
    assert found["addresses"] is None
    failed = [service["name"] for service in found["services"] if not service["ready"]]
    assert failed == ["platform-db"]
    assert texts(found, "error") == ["the stack did not start"]


def test_a_wait_that_runs_out_ends_up_with_4(cli, tmp_path):
    ps = HEALTHY_PS.replace("platform-db|running|healthy|0", "platform-db|running|starting|0")
    result = cli.run(
        "up",
        FAKE_PS_FILE=ps_file(tmp_path, ps),
        AGORANOMOS_WAIT_INTERVAL="0.1",
        AGORANOMOS_WAIT_TIMEOUT="1",
    )
    assert result.returncode == 4
    assert "still waiting after 1 seconds for: platform-db (running, starting)" in result.stderr


def test_a_compose_up_that_fails_ends_up_with_4(cli, tmp_path):
    result = cli.run(
        "up",
        FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS),
        FAKE_COMPOSE_FAIL="--remove-orphans",
        **QUICK,
    )
    assert result.returncode == 4
    assert "docker compose could not start the stack" in result.stderr


def test_a_problem_of_preflight_ends_up_and_preflight_with_3(cli, tmp_path):
    for command in ("up", "preflight"):
        result = cli.run(command, "--json", FAKE_BUSY_PORTS="8080")
        found = document(result)
        assert result.returncode == 3
        assert found["preflight"]["problems"] == 1
        assert found["preflight"]["docker"]["engine"] == "29.0.0"
        errors = texts(found, "error")
        assert errors[0].startswith("port 8080 is in use")
        assert errors[-1] == "preflight found 1 problem(s)"
        if command == "up":
            assert found["services"] is None
            assert found["addresses"] is None
            assert "compose up --detach --remove-orphans" not in cli.docker_calls()


def test_docker_that_does_not_answer_ends_preflight_with_3(cli):
    result = cli.run("preflight", "--json", FAKE_DOCKER_DOWN="1")
    found = document(result)
    assert result.returncode == 3
    assert found["preflight"] is None
    assert texts(found, "error")[0].startswith("Docker is not running")


def test_low_memory_with_force_passes_and_the_document_counts_no_problem(cli):
    result = cli.run("preflight", "--json", "--force", FAKE_MEMTOTAL=str(4 * 1024**3))
    found = document(result)
    assert result.returncode == 0
    assert found["preflight"]["problems"] == 0
    assert found["preflight"]["docker"]["memory_mb"] == 4096
    assert any("(ignored: --force)" in text for text in texts(found, "warning"))


@pytest.mark.parametrize(
    "args",
    [("up", "--bogus"), ("preflight", "--bogus"), ("status", "--bogus"), ("doctor",)],
    ids=["up", "preflight", "status", "unknown command"],
)
def test_a_call_that_the_command_does_not_take_ends_with_2(cli, args):
    result = cli.run(*args)
    assert result.returncode == 2
    assert "error: unknown" in result.stderr
    # up checks its options before init writes .env.
    assert not cli.env_path.exists()


def test_a_wrong_option_with_json_gives_a_document_with_2(cli):
    found = document(cli.run("status", "--json", "--bogus"))
    assert found["exit_code"] == 2
    assert texts(found, "error") == ["unknown option: --bogus (status takes --json)"]


def test_status_with_json_lists_the_services_and_says_the_rest_as_messages(cli, tmp_path):
    cli.run("init")
    ps = HEALTHY_PS + "backup|running|unhealthy|0|Up 2 hours (unhealthy)\nleft|exited||1\n"
    result = cli.run(
        "status",
        "--json",
        FAKE_PS_FILE=ps_file(tmp_path, ps),
        FAKE_SERVICES="db-init warehouse-db platform-db backup",
    )
    found = document(result)
    assert result.returncode == 0, result.stderr
    services = {service["name"]: service for service in found["services"]}
    assert services["warehouse-db"]["ready"] is True
    assert services["backup"] == {
        "name": "backup",
        "state": "running",
        "health": "unhealthy",
        "exit_code": 0,
        "ready": False,
        "active": True,
    }
    # A container that another profile left behind.
    assert services["left"]["active"] is False
    # warehouse-db runs, so status asks it, as without --json; the table is not printed.
    assert "compose exec -T warehouse-db psql" in "\n".join(cli.docker_calls())
    assert any(text.startswith("warehouse-db: memory limit") for text in texts(found, "info"))
    assert any(text.startswith("Migrations of the core:") for text in texts(found, "info"))
    assert "no good backup in the last 26 hours: ./agoranomos logs backup shows why" in (
        texts(found, "warning")
    )
    assert not any(text.startswith("SERVICE") for text in texts(found, "info"))


def test_status_with_json_names_the_accounts_in_quarantine_and_ends_with_6(cli, tmp_path):
    # ADR-0035 and #591: an object for each account, with the codes of its reasons and since when
    # in ISO 8601, a warning among the messages, and the exit code of a warning.
    cli.run("init")
    rows = QUARANTINE_TWO + "\n\x1f\x1fquarantine\x1f\x1f"
    result = cli.run(
        "status", "--json", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), FAKE_QUARANTINE_OUTPUT=rows
    )
    found = document(result)
    assert (result.returncode, found["ok"]) == (6, False), result.stderr
    assert found["quarantine"] == [
        {
            "platform": "demo_search",
            "account_id": "1110000001",
            "reasons": ["unknown_currency"],
            "since": "2026-12-18T09:30:00Z",
        },
        {
            "platform": "demo_video",
            "account_id": "2220000002",
            "reasons": ["negative_measure", "source_stopped"],
            "since": "2026-12-17T06:00:00Z",
        },
        {"platform": None, "account_id": None, "reasons": ["quarantine"], "since": None},
    ]
    assert [text for text in texts(found, "warning") if "in quarantine" in text] == [
        texts(found, "warning")[0]
    ]
    assert texts(found, "warning")[0].startswith("3 accounts are in quarantine: ")
    assert sum(text.startswith("Quarantine: ") for text in texts(found, "info")) == 3


@pytest.mark.parametrize(
    ("ps", "fake", "quarantine"),
    [
        (HEALTHY_PS, {}, []),
        (HEALTHY_PS, {"FAKE_QUARANTINE_OUTPUT": "built"}, []),
        (HEALTHY_PS, {"FAKE_QUARANTINE_EXIT": "2"}, None),
        (HEALTHY_PS.replace("warehouse-db|running", "warehouse-db|exited"), {}, None),
    ],
    ids=["no view", "none", "no answer", "stopped"],
)
def test_status_with_json_and_no_account_in_quarantine_ends_with_0(
    cli, tmp_path, ps, fake, quarantine
):
    # An empty array when the warehouse holds none, also before the first run of the transform,
    # and null when status could not ask it; neither is a warning.
    cli.run("init")
    result = cli.run("status", "--json", FAKE_PS_FILE=ps_file(tmp_path, ps), **fake)
    found = document(result)
    assert result.returncode == 0, result.stderr
    assert found["quarantine"] == quarantine
    assert not any("quarantine" in text for text in texts(found, "warning"))


def test_status_with_json_when_compose_cannot_list_the_services(cli, tmp_path):
    cli.run("init")
    result = cli.run(
        "status", "--json", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), FAKE_CONFIG_EXIT="1"
    )
    found = document(result)
    assert result.returncode == 0
    assert {service["active"] for service in found["services"]} == {None}


def test_status_with_json_when_docker_does_not_answer(cli):
    cli.run("init")
    found = document(cli.run("status", "--json", FAKE_PS_EXIT="1"))
    assert found["exit_code"] == 1
    assert found["services"] is None
    assert found["quarantine"] is None
    assert texts(found, "error")[0].startswith("docker compose ps failed")


def test_status_without_json_prints_the_table_as_before(cli, tmp_path):
    cli.run("init")
    table = "SERVICE   STATE     STATUS\nwarehouse-db   running   Up 2 hours (healthy)\n"
    result = cli.run("status", FAKE_PS_FILE=ps_file(tmp_path, table))
    assert result.returncode == 0
    assert result.stdout.startswith(table)


def test_an_interrupted_up_with_json_still_writes_the_document(cli, tmp_path):
    ps = HEALTHY_PS.replace("platform-db|running|healthy|0", "platform-db|running|starting|0")
    process = subprocess.Popen(
        [str(cli.root / "agoranomos"), "up", "--json"],
        cwd=cli.root,
        env=cli.environment(
            {"FAKE_PS_FILE": ps_file(tmp_path, ps), "AGORANOMOS_WAIT_INTERVAL": "0.1"}
        ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 30
        while sum(" ps --all --format " in call for call in cli.docker_calls()) < 2:
            assert process.poll() is None, "up ended before its wait"
            assert time.monotonic() < deadline, "up did not reach its wait"
            time.sleep(0.05)
        os.killpg(process.pid, signal.SIGTERM)
        stdout, stderr = process.communicate(timeout=30)
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
    assert process.returncode == 143
    found = document(subprocess.CompletedProcess([], 143, stdout, stderr))
    assert found["services"] is not None
    assert found["addresses"] is None


def test_the_file_of_the_messages_is_removed(cli, tmp_path):
    folder = tmp_path / "temporary"
    folder.mkdir()
    result = cli.run(
        "up", "--json", FAKE_PS_FILE=ps_file(tmp_path, HEALTHY_PS), TMPDIR=str(folder), **QUICK
    )
    assert result.returncode == 0
    assert list(folder.iterdir()) == []


def variable_block(name: str) -> str:
    """The assignment of a variable of the script that spans lines, up to the line that is '."""
    lines = SCRIPT.splitlines()
    start = next(i for i, line in enumerate(lines) if line == f"{name}='")
    end = lines.index("'", start + 1)
    return "\n".join(lines[start : end + 1])


@pytest.mark.parametrize("shell", SHELLS)
def test_json_string_escapes_quotes_backslashes_and_control_characters(shell):
    program = f'{variable_block("JSON_AWK")}\n{shell_function("json_string")}\njson_string "$1"\n'
    text = 'a "quoted" C:\\path,\ttab\nnew line\x01\x1f\x7f end, and \u00fcn\u00efcode'
    result = run_program(shell, program, text, capture_output=True, timeout=60, check=False)
    assert result.returncode == 0, result.stderr
    output = result.stdout.decode("utf-8")
    assert json.loads(output) == text
    for escaped in ("\\u0001", "\\u001f", "\\t", "\\n", '\\"', "\\\\"):
        assert escaped in output


@pytest.mark.parametrize("shell", SHELLS)
def test_the_accounts_in_quarantine_as_lines_and_as_json(shell):
    # quarantine_summary and json_quarantine_array in sh and in dash, from the rows of
    # quarantine_sql: a line and an object for each account, the reasons split at the comma, null
    # for what status does not show.
    names = ("say", "warn", "paint", "sgr", "quarantine_summary", "json_quarantine_array")
    program = "\n".join(
        [
            "set -eu",
            variable_block("JSON_AWK"),
            "FIELD_SEPARATOR=$(printf '\\037') json_mode=0",
            *(shell_function(name) for name in names),
            'quarantine_summary "$1"',
            'printf "%s\\n" "$quarantine_count"',
            "json_quarantine_array",
        ]
    )
    rows = QUARANTINE_TWO + "\n\x1f\x1fquarantine\x1f\x1f"
    result = run_program(shell, program, rows, capture_output=True, timeout=60, check=False)
    assert result.returncode == 0, result.stderr
    lines = result.stdout.decode("utf-8").splitlines()
    assert lines[:4] == [
        "Quarantine: demo_search 1110000001 since 2026-12-18 09:30 UTC, for unknown_currency "
        "(ADR-0035).",
        "Quarantine: demo_video 2220000002 since 2026-12-17 06:00 UTC, for negative_measure, "
        "source_stopped (ADR-0035).",
        "Quarantine: (a source that is not shown) (an ID that is not shown), for quarantine "
        "(ADR-0035).",
        "3",
    ]
    assert json.loads(lines[4]) == [
        {
            "platform": "demo_search",
            "account_id": "1110000001",
            "reasons": ["unknown_currency"],
            "since": "2026-12-18T09:30:00Z",
        },
        {
            "platform": "demo_video",
            "account_id": "2220000002",
            "reasons": ["negative_measure", "source_stopped"],
            "since": "2026-12-17T06:00:00Z",
        },
        {"platform": None, "account_id": None, "reasons": ["quarantine"], "since": None},
    ]
    assert b"3 accounts are in quarantine: " in result.stderr
