"""Tests of single functions of ./agoranomos, run in sh and in dash with the real definitions.

The script runs its command as it loads, so a test cannot source it whole. These tests cut the
definitions they need out of the script, so the code under test is the real one. CI runs on Ubuntu,
where /bin/sh is dash, and on macOS /bin/sh is bash in POSIX mode: both are covered.
"""

import os
import re
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = (REPO_ROOT / "agoranomos").read_text(encoding="utf-8")


def available_shells() -> list[str]:
    """/bin/sh, and dash when it is installed and /bin/sh is not already dash."""
    shells = ["/bin/sh"]
    dash = shutil.which("dash")
    if dash and Path(dash).resolve() != Path("/bin/sh").resolve():
        shells.append(dash)
    return shells


SHELLS = available_shells()


def shell_function(name: str) -> str:
    """The definition of a function of the script: one line, or up to the first line that is }."""
    lines = SCRIPT.splitlines()
    for start, line in enumerate(lines):
        if line.startswith(f"{name}() {{"):
            end = start if line.endswith("}") else lines.index("}", start)
            return "\n".join(lines[start : end + 1])
    raise AssertionError(f"./agoranomos defines no function {name}")


def run_program(shell, program, *args, **kwargs):
    """Run program in shell as sh -c program sh args runs it, with $0 sh and args from $1. The
    program goes into a file that the shell sources, not into the argument of -c: Linux takes at
    most 128 KiB in one argument (MAX_ARG_STRLEN), which the whole script passes."""
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "program.sh"
        path.write_text(program, encoding="utf-8")
        return subprocess.run([shell, "-c", f'. "{path}"', "sh", *args], **kwargs)


def run_env_functions(shell, body, *args, env_file, path=None):
    """Run body, with the functions that env_set needs and ENV_FILE set, in a shell with set -eu."""
    names = ("say", "warn", "error_line", "die", "paint", "sgr", "env_get", "env_set")
    program = "set -eu\n" + "\n".join(shell_function(name) for name in names) + "\n" + body
    return run_program(
        shell,
        program,
        *args,
        env={"PATH": path or os.environ["PATH"], "ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def put_first_on_path(directory: Path) -> str:
    return f"{directory}{os.pathsep}{os.environ['PATH']}"


def write_tool(directory: Path, name: str, body: str) -> None:
    directory.mkdir(exist_ok=True)
    tool = directory / name
    tool.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    tool.chmod(0o755)


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_and_env_get_round_trip_backslashes(shell, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("WINDOWS_PATH=old\nOTHER=1\n", encoding="utf-8")
    env_file.chmod(0o600)
    values = {"WINDOWS_PATH": r"C:\data\new\\x&y", "ESCAPE": r"a\nb"}
    for key, value in values.items():
        result = run_env_functions(
            shell, 'env_set "$1" "$2"; env_get "$1"', key, value, env_file=env_file
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout == value
    # One line per setting: a backslash and an n in a value must not start a new line.
    assert env_file.read_text(encoding="utf-8").splitlines() == [
        r"WINDOWS_PATH=C:\data\new\\x&y",
        "OTHER=1",
        r"ESCAPE=a\nb",
    ]
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
    assert not list(tmp_path.glob(".env.tmp.*"))


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_keeps_the_single_quotes_of_the_session_timeout_and_env_get_reads_the_json(
    shell, tmp_path
):
    # init --server writes METABASE_SESSION_TIMEOUT with env_set, in single quotes: Compose reads
    # the JSON between them, and env_get must too.
    env_file = tmp_path / ".env"
    env_file.write_text("OTHER=1\n", encoding="utf-8")
    env_file.chmod(0o600)
    json = '{"amount":24,"unit":"hours"}'
    result = run_env_functions(
        shell,
        "env_set METABASE_SESSION_TIMEOUT \"'$1'\"; env_get METABASE_SESSION_TIMEOUT",
        json,
        env_file=env_file,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == json
    assert env_file.read_text(encoding="utf-8").splitlines() == [
        "OTHER=1",
        f"METABASE_SESSION_TIMEOUT='{json}'",
    ]


# What Compose reads from a line of .env (compose-go 2.16.1, dotenv/parser.go): a value without
# quotes ends before " #" and loses the blanks at its end, the carriage return of a line of Windows
# among them; a value in quotes is what is between them.
ENV_LINES = [
    ("KEY=plain", "plain"),
    ("KEY=plain # a comment", "plain"),
    ("KEY=plain # a comment\r", "plain"),
    ("KEY=plain\r", "plain"),
    ("KEY=plain   ", "plain"),
    ("KEY=  after blanks", "after blanks"),
    ("KEY=  vivid leaf \r", "vivid leaf"),
    ("KEY=\fform feed and vertical tab\v", "form feed and vertical tab"),
    ("KEY=a#b", "a#b"),
    (
        "KEY=tab\t# no space before the hash, so no comment",
        "tab\t# no space before the hash, so no comment",
    ),
    ("KEY='in single # quotes'", "in single # quotes"),
    ('KEY="in double quotes"\r', "in double quotes"),
    ("KEY='$dollar and spaces '", "$dollar and spaces "),
    ("KEY=", ""),
    # Compose trims the blanks after the = before it looks for a comment, so a comment after an
    # empty value is the value (./agoranomos preflight stops on such a line).
    ("KEY= # a comment", "# a comment"),
    # The rule of the sessions of Metabase in server mode, which ./agoranomos init --server writes.
    ('KEY=\'{"amount":24,"unit":"hours"}\'', '{"amount":24,"unit":"hours"}'),
]


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(("line", "value"), ENV_LINES)
def test_env_get_reads_a_value_as_docker_compose_does(shell, tmp_path, line, value):
    env_file = tmp_path / ".env"
    env_file.write_bytes(f"OTHER=1\n{line}\nKEYS=not this key\n".encode())
    result = run_env_functions(shell, 'env_get "$1"', "KEY", env_file=env_file)
    assert result.returncode == 0, result.stderr
    assert result.stdout == value


@pytest.mark.parametrize("shell", SHELLS)
def test_env_get_takes_the_last_line_that_sets_the_key_and_nothing_for_a_missing_one(
    shell, tmp_path
):
    env_file = tmp_path / ".env"
    env_file.write_text("KEY=first\nKEY=second # the one that counts\n", encoding="utf-8")
    result = run_env_functions(shell, 'env_get KEY; printf "|"; env_get MISSING', env_file=env_file)
    assert result.returncode == 0, result.stderr
    assert result.stdout == "second|"


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_replaces_the_first_line_drops_duplicates_and_appends(shell, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("A=1\nB=2\nA=3\n# A=4\n", encoding="utf-8")
    body = 'env_set A one; env_set C three; env_set "$1" "$2"'
    result = run_env_functions(shell, body, "D", "", env_file=env_file)
    assert result.returncode == 0, result.stderr
    assert env_file.read_text(encoding="utf-8").splitlines() == [
        "A=one",
        "B=2",
        "# A=4",
        "C=three",
        "D=",
    ]


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_keeps_the_value_off_the_command_line(shell, tmp_path):
    # The arguments of a process can be read by other users (ps); its environment cannot.
    log = tmp_path / "awk-arguments"
    spy = tmp_path / "spy"
    write_tool(spy, "awk", f'printf "%s\\n" "$@" >> "{log}"\nexec "{shutil.which("awk")}" "$@"')
    env_file = tmp_path / ".env"
    env_file.write_text("PRIVATE_SETTING=old\n", encoding="utf-8")
    result = run_env_functions(
        shell,
        'env_set "$1" "$2"',
        "PRIVATE_SETTING",
        "value-that-must-stay-private",
        env_file=env_file,
        path=put_first_on_path(spy),
    )
    assert result.returncode == 0, result.stderr
    assert env_file.read_text(encoding="utf-8") == "PRIVATE_SETTING=value-that-must-stay-private\n"
    arguments = log.read_text(encoding="utf-8")
    assert arguments  # the spy did see the call
    assert "value-that-must-stay-private" not in arguments
    assert "PRIVATE_SETTING" not in arguments


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_refuses_a_value_with_a_line_break(shell, tmp_path):
    # .env keeps one setting on a line: a line break in a value would add a setting of its own.
    env_file = tmp_path / ".env"
    env_file.write_text("KEEP=1\n", encoding="utf-8")
    result = run_env_functions(
        shell, 'env_set "$1" "$2"', "KEEP", "2\nINJECTED=1", env_file=env_file
    )
    assert result.returncode == 1
    assert "KEEP" in result.stderr
    assert env_file.read_text(encoding="utf-8") == "KEEP=1\n"
    assert not list(tmp_path.glob(".env.tmp.*"))


@pytest.mark.parametrize("shell", SHELLS)
def test_env_set_cleans_up_and_names_the_file_when_awk_fails(shell, tmp_path):
    broken = tmp_path / "broken"
    write_tool(broken, "awk", "exit 2")
    env_file = tmp_path / ".env"
    env_file.write_text("KEEP=1\n", encoding="utf-8")
    result = run_env_functions(
        shell, 'env_set "$1" "$2"', "KEEP", "2", env_file=env_file, path=put_first_on_path(broken)
    )
    assert result.returncode == 1
    assert str(env_file) in result.stderr
    assert env_file.read_text(encoding="utf-8") == "KEEP=1\n"
    assert not list(tmp_path.glob(".env.tmp.*"))


@pytest.mark.parametrize("shell", SHELLS)
def test_problem_and_resource_problem_work_outside_preflight(shell, tmp_path):
    # A later command may call them without running cmd_preflight first.
    script, _, _ = SCRIPT.rpartition('\nmain "$@"')
    assert script != SCRIPT
    program = f'{script}\nproblem "one"\nresource_problem "two"\nprintf "%s" "$problems"\n'
    result = run_program(
        shell,
        program,
        cwd=tmp_path,
        env={"PATH": os.environ["PATH"]},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == "2"
    assert "error: one" in result.stderr
    assert "error: two" in result.stderr


def run_with_script_functions(shell, body, *args, cwd):
    """Run body in a shell that has every function of the script and has not run any command."""
    script, _, _ = SCRIPT.rpartition('\nmain "$@"')
    assert script != SCRIPT
    return run_program(
        shell,
        f"{script}\n{body}\n",
        *args,
        cwd=cwd,
        env={"PATH": os.environ["PATH"]},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def answers(shell, tmp_path, function, *args):
    """Whether a function that is a test (true or false) says yes to its arguments."""
    result = run_with_script_functions(
        shell, f'if {function} "$@"; then printf yes; else printf no; fi', *args, cwd=tmp_path
    )
    assert result.returncode == 0, result.stderr
    return result.stdout == "yes"


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("name", "valid"),
    [
        ("bi.example.com", True),
        ("a.b", True),
        ("BI.Example.COM", True),
        ("xn--bcher-kva.example", True),
        ("a" * 63 + ".example.com", True),
        ("bi.example." + "a" * 63, True),
        ("a" * 64 + ".example.com", False),
        ("bi.example." + "a" * 64, False),
        ("", False),
        ("localhost", False),
        ("203.0.113.7", False),
        ("foo.1com", False),
        ("-bad.example.com", False),
        ("bad-.example.com", False),
        ("under_score.example.com", False),
        (".example.com", False),
        ("example.com.", False),
        ("bi.example.com/metabase", False),
        ("bi.example.com:8443", False),
        ("https://bi.example.com", False),
        ("bi example.com", False),
        ("bi.example.com\r", False),
        # grep reads lines: a name on one line of several is still not a name.
        ("bi.example.com\nother.example.com", False),
        ("other\nbi.example.com", False),
        ("bi.example.com\n", False),
    ],
    ids=repr,
)
def test_valid_domain_takes_a_name_of_labels_of_63_characters_and_nothing_else(
    shell, tmp_path, name, valid
):
    assert answers(shell, tmp_path, "valid_domain", name) is valid


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("name", "public"),
    [
        ("bi.example.com", True),
        ("example.org", True),
        ("bi.localhost.example.com", True),
        ("notlocalhost.com", True),
        ("testing.com", True),
        ("my.home.arpa.example.com", True),
        ("localhost", False),
        ("bi.localhost", False),
        ("bi.test", False),
        ("bi.example", False),
        ("bi.invalid", False),
        ("bi.local", False),
        ("bi.internal", False),
        ("bi.home.arpa", False),
        ("home.arpa", False),
        # DNS names are not case-sensitive.
        ("Bi.LOCALHOST", False),
        ("LocalHost", False),
        ("a.Test", False),
        ("HOME.ARPA", False),
        ("Bi.Home.Arpa", False),
        ("Bi.Example.COM", True),
    ],
    ids=repr,
)
def test_public_name_refuses_the_names_that_no_public_authority_certifies(
    shell, tmp_path, name, public
):
    assert answers(shell, tmp_path, "public_name", name) is public


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("profiles", "added", "expected"),
    [
        ("core,demo", ["server"], "core,demo,server"),
        ("core,server", ["server"], "core,server"),
        ("server,core", ["server", "ops"], "server,core,ops"),
        ("core", ["server", "ops", "server"], "core,server,ops"),
        ("", ["server"], "server"),
        ("core,demo", [], "core,demo"),
        # A profile that only contains the name is another profile.
        ("serverx,core", ["server"], "serverx,core,server"),
        ("xserver", ["server"], "xserver,server"),
    ],
    ids=repr,
)
def test_with_profiles_adds_each_profile_once_at_the_end(
    shell, tmp_path, profiles, added, expected
):
    result = run_with_script_functions(shell, 'with_profiles "$@"', profiles, *added, cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout == expected


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("line", "server"),
    [
        (None, False),
        ("COMPOSE_PROFILES=core,demo", False),
        ("COMPOSE_PROFILES=", False),
        ("COMPOSE_PROFILES=core,demo,server", True),
        ("COMPOSE_PROFILES=server", True),
        ("COMPOSE_PROFILES=x,server,y", True),
        ('COMPOSE_PROFILES="core,server" # mine', True),
        ("COMPOSE_PROFILES=serverx,core", False),
        ("COMPOSE_PROFILES=core,xserver", False),
    ],
    ids=repr,
)
def test_server_mode_is_on_when_compose_profiles_lists_server(shell, tmp_path, line, server):
    if line is not None:
        (tmp_path / ".env").write_text(f"OTHER=1\n{line}\n", encoding="utf-8")
    assert answers(shell, tmp_path, "server_mode") is server


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("line", "ops"),
    [
        (None, False),
        ("COMPOSE_PROFILES=core,demo", False),
        ("COMPOSE_PROFILES=core,demo,server", False),
        ("COMPOSE_PROFILES=core,demo,server,ops", True),
        ("COMPOSE_PROFILES=ops", True),
        ('COMPOSE_PROFILES="core,ops" # mine', True),
        ("COMPOSE_PROFILES=opsx,core", False),
        ("COMPOSE_PROFILES=core,xops", False),
    ],
    ids=repr,
)
def test_ops_mode_is_on_when_compose_profiles_lists_ops(shell, tmp_path, line, ops):
    if line is not None:
        (tmp_path / ".env").write_text(f"OTHER=1\n{line}\n", encoding="utf-8")
    assert answers(shell, tmp_path, "ops_mode") is ops


LATEST = (
    "{\n"
    '  "result": "ok",\n'
    '  "attempted": "2026-10-11T03:00:12Z",\n'
    '  "step": "",\n'
    '  "last_ok": "20261011T030012Z",\n'
    '  "last_ok_epoch": 1791687612,\n'
    '  "last_scheduled_local": "2026-10-11 03:00"\n'
    "}\n"
)


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("result", "ok"),
        ("attempted", "2026-10-11T03:00:12Z"),
        ("step", ""),
        ("last_ok", "20261011T030012Z"),
        # A number has no quotes, and a last field has no comma.
        ("last_ok_epoch", "1791687612"),
        ("last_scheduled_local", "2026-10-11 03:00"),
        ("missing", ""),
        # A key that only starts with the name is another key.
        ("last", ""),
    ],
)
def test_json_field_reads_the_fields_that_the_backup_script_writes(shell, tmp_path, key, value):
    (tmp_path / "latest.json").write_text(LATEST, encoding="utf-8")
    result = run_with_script_functions(shell, 'json_field latest.json "$1"', key, cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    # The caller reads it with $(...), which drops the newline.
    assert result.stdout.rstrip("\n") == value


@pytest.mark.parametrize("shell", SHELLS)
def test_json_field_of_a_file_that_is_not_there_prints_nothing_and_succeeds(shell, tmp_path):
    result = run_with_script_functions(shell, "json_field none.json result", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("shell", SHELLS)
def test_image_refs_lists_the_images_of_the_checkout_once_each_and_leaves_out_built_images(
    shell, tmp_path
):
    (tmp_path / "compose.yaml").write_text(
        "services:\n"
        "  a:\n"
        "    image: postgres:18.6-trixie@sha256:aaa\n"
        "  b:\n"
        "    image:   metabase/metabase:v0.64.1@sha256:bbb   # a comment\n"
        "  c:\n"
        "    image: postgres:18.6-trixie@sha256:aaa\n"
        "  d:\n"
        "    image: agoranomos-airflow:local\n",
        encoding="utf-8",
    )
    (tmp_path / "compose.celery.yaml").write_text(
        "services:\n  e:\n    image: valkey/valkey:9.1.2-trixie@sha256:ccc\n", encoding="utf-8"
    )
    (tmp_path / "airflow").mkdir()
    (tmp_path / "airflow" / "Dockerfile").write_text(
        "# FROM not/an-image:1\n"
        "FROM apache/airflow:3.3.2-python3.13@sha256:ddd AS base\n"
        "RUN true\n",
        encoding="utf-8",
    )
    (tmp_path / "caddy").mkdir()
    (tmp_path / "caddy" / "Dockerfile").write_text(
        "FROM caddy:2.11.7-alpine@sha256:eee\nRUN true\n", encoding="utf-8"
    )
    result = run_with_script_functions(shell, "image_refs", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "apache/airflow:3.3.2-python3.13@sha256:ddd",
        "caddy:2.11.7-alpine@sha256:eee",
        "metabase/metabase:v0.64.1@sha256:bbb",
        "postgres:18.6-trixie@sha256:aaa",
        "valkey/valkey:9.1.2-trixie@sha256:ccc",
    ]


@pytest.mark.parametrize("shell", SHELLS)
def test_image_refs_of_a_checkout_without_files_prints_nothing_and_succeeds(shell, tmp_path):
    result = run_with_script_functions(shell, "image_refs", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("line", "path"),
    [
        (None, "{root}/backups"),
        ("AGORANOMOS_BACKUP_DIR=./backups", "{root}/backups"),
        ("AGORANOMOS_BACKUP_DIR=./data/backups", "{root}/data/backups"),
        ("AGORANOMOS_BACKUP_DIR=other", "{root}/other"),
        ("AGORANOMOS_BACKUP_DIR=/srv/backups", "/srv/backups"),
        ("AGORANOMOS_BACKUP_DIR=", "{root}/backups"),
    ],
    ids=repr,
)
def test_backups_path_is_absolute_and_a_relative_path_starts_at_the_checkout(
    shell, tmp_path, line, path
):
    if line is not None:
        (tmp_path / ".env").write_text(f"{line}\n", encoding="utf-8")
    result = run_with_script_functions(shell, "backups_path", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    # The script finds its folder with pwd, which resolves a link such as /var on macOS.
    assert result.stdout == path.format(root=tmp_path.resolve())


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("ids", "problem"),
    [
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=1000", ""),
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=0", ""),
        ("AGORANOMOS_UID=0\nAGORANOMOS_GID=1000", "AGORANOMOS_UID in .env is 0"),
        ("AGORANOMOS_UID=0\nAGORANOMOS_GID=auto", "AGORANOMOS_UID in .env is 0"),
        ("AGORANOMOS_UID=auto\nAGORANOMOS_GID=auto", "must be numbers"),
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=auto", "must be numbers"),
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=", "must be numbers"),
        ("AGORANOMOS_UID=\nAGORANOMOS_GID=1000", "must be numbers"),
        ("AGORANOMOS_UID=1000", "must be numbers"),
        ("OTHER=1", "must be numbers"),
        ("AGORANOMOS_UID=-1\nAGORANOMOS_GID=1000", "must be numbers"),
        ("AGORANOMOS_UID=10x0\nAGORANOMOS_GID=1000", "must be numbers"),
        # Docker reads 00 as 0, which is root; a colon makes a value no number, whatever the other
        # one is, and the group ID is judged on its own.
        ("AGORANOMOS_UID=00\nAGORANOMOS_GID=1000", "AGORANOMOS_UID in .env is 0"),
        ("AGORANOMOS_UID=0000\nAGORANOMOS_GID=00", "AGORANOMOS_UID in .env is 0"),
        ("AGORANOMOS_UID=1000:1000\nAGORANOMOS_GID=1000", "must be numbers"),
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=1000:1000", "must be numbers"),
        ("AGORANOMOS_UID=:\nAGORANOMOS_GID=1000", "must be numbers"),
        ("AGORANOMOS_UID=auto\nAGORANOMOS_GID=0", "must be numbers"),
        ("AGORANOMOS_UID=1000\nAGORANOMOS_GID=00", ""),
        ("AGORANOMOS_UID=1001\nAGORANOMOS_GID=20", ""),
    ],
    ids=repr,
)
def test_backup_user_problem_names_root_and_anything_that_is_not_a_number(
    shell, tmp_path, ids, problem
):
    (tmp_path / ".env").write_text(f"{ids}\n", encoding="utf-8")
    result = run_with_script_functions(shell, "backup_user_problem", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert (problem in result.stdout) if problem else (result.stdout == "")


REFS = (
    "apache/airflow:3.3.2-python3.13@sha256:bbb metabase/metabase:v0.64.1@sha256:ccc "
    "postgres:18.6-trixie@sha256:aaa postgres:18.6-trixie@sha256:zzz valkey/valkey:9.1.2-trixie"
)


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("refs", "repository", "tags"),
    [
        # The tag without the digest, which changes with every rebuild of the same version.
        (REFS, "apache/airflow", ["apache/airflow:3.3.2-python3.13"]),
        (REFS, "metabase/metabase", ["metabase/metabase:v0.64.1"]),
        # PostgreSQL by its major version, whatever the number of images that name it.
        (REFS, "postgres", ["postgres:18"]),
        ("postgres:18.7-trixie@sha256:eee", "postgres", ["postgres:18"]),
        ("postgres:18.7-trixie", "postgres", ["postgres:18"]),
        ("postgres:17.2-trixie postgres:18.6-trixie", "postgres", ["postgres:17", "postgres:18"]),
        ("postgres:9.6.24", "postgres", ["postgres:9"]),
        # An image that the list does not hold, and a name that only starts like the repository.
        (REFS, "caddy", []),
        ("postgres-exporter:1.0 mypostgres:18.6 postgres:18.6", "postgres", ["postgres:18"]),
        ("", "postgres", []),
    ],
    ids=repr,
)
def test_image_tags_name_the_version_of_a_repository_without_its_digest(
    shell, tmp_path, refs, repository, tags
):
    result = run_with_script_functions(
        shell, 'image_tags "$1" "$2"', refs, repository, cwd=tmp_path
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == tags


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("database", "service", "images"),
    [
        ("warehouse", "warehouse-db", "postgres"),
        ("airflow", "platform-db", "postgres apache/airflow"),
        ("metabase", "platform-db", "postgres metabase/metabase"),
    ],
)
def test_a_database_belongs_to_a_service_and_depends_on_the_images_that_read_it(
    shell, tmp_path, database, service, images
):
    result = run_with_script_functions(
        shell,
        'printf "%s|%s" "$(database_service "$1")" "$(database_images "$1")"',
        database,
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"{service}|{images}"


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("value", "path"),
    [
        ("./backups", "{root}/backups"),
        ("backups", "{root}/backups"),
        ("../backups", "{root}/../backups"),
        ("/srv/backups", "/srv/backups"),
        # Compose reads a leading ~ as the home folder of the user.
        ("~/backups", "/home/someone/backups"),
        ("~", "/home/someone"),
        ("~/my backups", "/home/someone/my backups"),
        # A tilde that is not the first character is a character of the name.
        ("./~/backups", "{root}/~/backups"),
    ],
    ids=repr,
)
def test_folder_path_reads_a_folder_as_compose_does(shell, tmp_path, value, path):
    script, _, _ = SCRIPT.rpartition('\nmain "$@"')
    result = run_program(
        shell,
        f'{script}\nfolder_path "$1"\n',
        value,
        cwd=tmp_path,
        env={"PATH": os.environ["PATH"], "HOME": "/home/someone/"},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == path.format(root=tmp_path.resolve())


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("value", "is_path"),
    [
        ("./backups", True),
        ("../backups", True),
        ("/srv/backups", True),
        ("~/backups", True),
        (".", True),
        ("..", True),
        ("~", True),
        ("backups", False),
        ("data/backups", False),
        ("", False),
    ],
    ids=repr,
)
def test_is_folder_path_tells_a_path_from_the_name_of_a_volume(shell, tmp_path, value, is_path):
    assert answers(shell, tmp_path, "is_folder_path", value) is is_path


# The settings of PostgreSQL of warehouse-db that follow its memory limit, and shm_size, the
# /dev/shm of its container, for the four limits of the table of ADR-0040: the values of that
# table, in the MB of PostgreSQL, which are MiB (its 4 GB is 4096MB and its 10.7 GB 10922MB), and
# in the m of Compose for shm_size. checkpoint_timeout and autovacuum_vacuum_cost_limit, which the
# record leaves to a profile, take the thresholds of 8 GiB and of 16 GiB.
WAREHOUSE_DB_SETTINGS = {
    "384m": {
        "SHARED_BUFFERS": "128MB",
        "EFFECTIVE_CACHE_SIZE": "256MB",
        "WORK_MEM": "4MB",
        "MAINTENANCE_WORK_MEM": "64MB",
        "AUTOVACUUM_WORK_MEM": "32MB",
        "MAX_PARALLEL_WORKERS_PER_GATHER": "0",
        "AUTOVACUUM_MAX_WORKERS": "2",
        "MAX_WAL_SIZE": "1GB",
        "CHECKPOINT_TIMEOUT": "15min",
        "AUTOVACUUM_VACUUM_COST_LIMIT": "1000",
        "MAX_LOCKS_PER_TRANSACTION": "128",
        "MAX_CONNECTIONS": "100",
        "RANDOM_PAGE_COST": "1.1",
        "SHM_SIZE": "64m",
    },
    "1.5g": {
        "SHARED_BUFFERS": "384MB",
        "EFFECTIVE_CACHE_SIZE": "1024MB",
        "WORK_MEM": "8MB",
        "MAINTENANCE_WORK_MEM": "128MB",
        "AUTOVACUUM_WORK_MEM": "64MB",
        "MAX_PARALLEL_WORKERS_PER_GATHER": "1",
        "AUTOVACUUM_MAX_WORKERS": "3",
        "MAX_WAL_SIZE": "4GB",
        "CHECKPOINT_TIMEOUT": "15min",
        "AUTOVACUUM_VACUUM_COST_LIMIT": "1000",
        "MAX_LOCKS_PER_TRANSACTION": "128",
        "MAX_CONNECTIONS": "100",
        "RANDOM_PAGE_COST": "1.1",
        "SHM_SIZE": "256m",
    },
    "3g": {
        "SHARED_BUFFERS": "768MB",
        "EFFECTIVE_CACHE_SIZE": "2048MB",
        "WORK_MEM": "16MB",
        "MAINTENANCE_WORK_MEM": "256MB",
        "AUTOVACUUM_WORK_MEM": "128MB",
        "MAX_PARALLEL_WORKERS_PER_GATHER": "1",
        "AUTOVACUUM_MAX_WORKERS": "3",
        "MAX_WAL_SIZE": "4GB",
        "CHECKPOINT_TIMEOUT": "15min",
        "AUTOVACUUM_VACUUM_COST_LIMIT": "1000",
        "MAX_LOCKS_PER_TRANSACTION": "128",
        "MAX_CONNECTIONS": "100",
        "RANDOM_PAGE_COST": "1.1",
        "SHM_SIZE": "512m",
    },
    "16g": {
        "SHARED_BUFFERS": "4096MB",
        "EFFECTIVE_CACHE_SIZE": "10922MB",
        "WORK_MEM": "32MB",
        "MAINTENANCE_WORK_MEM": "512MB",
        "AUTOVACUUM_WORK_MEM": "256MB",
        "MAX_PARALLEL_WORKERS_PER_GATHER": "2",
        "AUTOVACUUM_MAX_WORKERS": "3",
        "MAX_WAL_SIZE": "8GB",
        "CHECKPOINT_TIMEOUT": "30min",
        "AUTOVACUUM_VACUUM_COST_LIMIT": "1500",
        "MAX_LOCKS_PER_TRANSACTION": "128",
        "MAX_CONNECTIONS": "100",
        "RANDOM_PAGE_COST": "1.1",
        "SHM_SIZE": "1024m",
    },
}
# The limit of the default of the stack, that of one business.
DEFAULT_LIMIT = "384m"


def mib(size: str) -> int:
    """A size in MiB: the MB of PostgreSQL, or the m of Compose."""
    match = re.fullmatch(r"(\d+)(MB|m)", size)
    assert match, f"{size!r} is not a size in MB or m"
    return int(match.group(1))


def warehouse_db_settings(shell, tmp_path, env_text: str | None) -> dict[str, str]:
    """What warehouse_db_settings prints for this .env, by the name of each setting without
    WAREHOUSE_DB_, in the order of the script; None is a checkout without .env."""
    if env_text is not None:
        (tmp_path / ".env").write_text(env_text, encoding="utf-8")
    result = run_with_script_functions(shell, "warehouse_db_settings", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    settings = {}
    for line in result.stdout.splitlines():
        key, value = line.split("=", 1)
        assert key.startswith("WAREHOUSE_DB_"), key
        settings[key.removeprefix("WAREHOUSE_DB_")] = value
    return settings


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("limit", sorted(WAREHOUSE_DB_SETTINGS))
def test_the_settings_of_warehouse_db_follow_its_limit_as_adr_0040_says(shell, tmp_path, limit):
    settings = warehouse_db_settings(shell, tmp_path, f"WAREHOUSE_DB_MEMORY={limit}\n")
    assert settings == WAREHOUSE_DB_SETTINGS[limit]
    # In the order of the command of compose.yaml, shm_size last.
    assert list(settings) == list(WAREHOUSE_DB_SETTINGS[limit])


@pytest.mark.parametrize("limit", sorted(WAREHOUSE_DB_SETTINGS))
def test_the_worst_case_of_the_settings_fits_the_limit(limit):
    # The sum of ADR-0040, with the active queries of the profile of the limit: the eight of one
    # business below 1 GiB, the 20 of an agency and of the limit of one server from there. The
    # shared memory is shared_buffers and about 26 MiB of the rest (the buffers of the WAL, the
    # locks of max_locks_per_transaction and the other segments). Each active query has a backend
    # of 2 MiB that holds up to twice work_mem, for a hash, and so does each of its parallel
    # workers. One build of an index takes maintenance_work_mem, and each worker of autovacuum
    # autovacuum_work_mem. The page cache takes what is left of the limit, and the kernel gives it
    # back before it stops a process. For 384 MiB: 128 + 26 + 8 x (2 + 2 x 4) + 64 + 2 x 32, about
    # 360 MiB, as the record says.
    settings = WAREHOUSE_DB_SETTINGS[limit]
    limit_mib = int(float(limit[:-1]) * (1024 if limit.endswith("g") else 1))
    active = 8 if limit_mib < 1024 else 20
    processes = 1 + int(settings["MAX_PARALLEL_WORKERS_PER_GATHER"])
    worst = (
        mib(settings["SHARED_BUFFERS"])
        + 26
        + active * processes * (2 + 2 * mib(settings["WORK_MEM"]))
        + mib(settings["MAINTENANCE_WORK_MEM"])
        + int(settings["AUTOVACUUM_MAX_WORKERS"]) * mib(settings["AUTOVACUUM_WORK_MEM"])
    )
    assert worst <= limit_mib, f"the worst case of {limit} is {worst} MiB"
    if limit == DEFAULT_LIMIT:
        assert worst == 362
    # The shared memory of the parallel queries, in /dev/shm, is counted in the limit too.
    assert mib(settings["SHM_SIZE"]) <= limit_mib // 4


@pytest.mark.parametrize("shell", SHELLS)
def test_a_value_of_env_wins_over_the_formula_and_an_empty_one_takes_it(shell, tmp_path):
    settings = warehouse_db_settings(
        shell,
        tmp_path,
        "WAREHOUSE_DB_MEMORY=3g\n"
        "WAREHOUSE_DB_WORK_MEM=64MB\n"
        "WAREHOUSE_DB_SHM_SIZE=\n"
        "WAREHOUSE_DB_MAX_CONNECTIONS=200 # for more clients\n"
        "WAREHOUSE_DB_CHECKPOINT_TIMEOUT='1h'\n",
    )
    assert settings == {
        **WAREHOUSE_DB_SETTINGS["3g"],
        "WORK_MEM": "64MB",
        "MAX_CONNECTIONS": "200",
        "CHECKPOINT_TIMEOUT": "1h",
    }


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    "env_text",
    [None, "OTHER=1\n", "WAREHOUSE_DB_MEMORY=\n", "WAREHOUSE_DB_MEMORY=lots\n"],
    ids=["no .env", "no limit", "empty limit", "not a size"],
)
def test_without_a_limit_the_settings_are_those_of_the_default_limit(shell, tmp_path, env_text):
    # preflight stops on a limit that is not a size before up; the other commands still call
    # Compose, with the settings of the default.
    assert warehouse_db_settings(shell, tmp_path, env_text) == WAREHOUSE_DB_SETTINGS[DEFAULT_LIMIT]


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("limit", "mib_of_limit"),
    [("1023m", 1023), ("1g", 1024), ("1024m", 1024), ("8191m", 8191), ("8g", 8192)],
)
def test_the_thresholds_of_the_formulas_are_whole_gib(shell, tmp_path, limit, mib_of_limit):
    settings = warehouse_db_settings(shell, tmp_path, f"WAREHOUSE_DB_MEMORY={limit}\n")
    below_one_gib = mib_of_limit < 1024
    assert settings["MAX_PARALLEL_WORKERS_PER_GATHER"] == ("0" if below_one_gib else "1")
    assert settings["AUTOVACUUM_MAX_WORKERS"] == ("2" if below_one_gib else "3")
    assert settings["MAX_WAL_SIZE"] == ("1GB" if below_one_gib else "4GB")
    assert settings["CHECKPOINT_TIMEOUT"] == ("15min" if mib_of_limit < 8192 else "30min")
    assert settings["AUTOVACUUM_VACUUM_COST_LIMIT"] == "1000"
    assert mib(settings["SHARED_BUFFERS"]) == max(mib_of_limit // 4, 128)
    assert mib(settings["EFFECTIVE_CACHE_SIZE"]) == mib_of_limit * 2 // 3


def test_the_defaults_of_compose_yaml_are_the_settings_of_the_default_limit(tmp_path):
    # A docker compose that runs without the script, and the stack tests that render the
    # configuration, get the values of the default limit, and the command of the service passes
    # every setting that the script computes.
    compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")
    service = compose.split("\n  warehouse-db:\n", 1)[1].split("\n  platform-db:\n", 1)[0]
    defaults = dict(re.findall(r"\$\{(WAREHOUSE_DB_[A-Z_]+):-([^}]+)\}", service))
    assert defaults.pop("WAREHOUSE_DB_MEMORY") == DEFAULT_LIMIT
    settings = warehouse_db_settings("/bin/sh", tmp_path, f"WAREHOUSE_DB_MEMORY={DEFAULT_LIMIT}\n")
    assert defaults == {f"WAREHOUSE_DB_{name}": value for name, value in settings.items()}
    for name, value in settings.items():
        key = f"WAREHOUSE_DB_{name}"
        if name == "SHM_SIZE":
            assert f"\n    shm_size: ${{{key}:-{value}}}\n" in service
        else:
            assert f"\n      - -c\n      - {name.lower()}=${{{key}:-{value}}}\n" in service
    # The script and .env.example know the same default limit.
    assert re.search(r"^WAREHOUSE_DB_MEMORY_DEFAULT=(.+)$", SCRIPT, re.M).group(1) == DEFAULT_LIMIT
    example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    assert f"\nWAREHOUSE_DB_MEMORY={DEFAULT_LIMIT}\n" in example
    # platform-db keeps the settings of its image: ADR-0040 is about the warehouse.
    platform = compose.split("\n  platform-db:\n", 1)[1].split("\n  db-init:\n", 1)[0]
    assert "WAREHOUSE_DB_" not in platform
    assert "shm_size" not in platform


def test_env_example_lists_each_setting_commented_out_with_the_value_of_the_default_limit(
    tmp_path,
):
    # One line of explanation above each, and no line that sets one: a value there would reach
    # every .env that init makes, and the formula would never run.
    lines = (REPO_ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    commented = {}
    for number, line in enumerate(lines):
        if match := re.fullmatch(r"# (WAREHOUSE_DB_[A-Z_]+)=(.*)", line):
            commented[match.group(1)] = match.group(2)
            above = lines[number - 1]
            assert above.startswith("# "), line
            assert not re.match(r"# [A-Z_]+=", above), line
    settings = warehouse_db_settings("/bin/sh", tmp_path, f"WAREHOUSE_DB_MEMORY={DEFAULT_LIMIT}\n")
    assert commented == {f"WAREHOUSE_DB_{name}": value for name, value in settings.items()}
    set_lines = [line for line in lines if re.match(r"WAREHOUSE_DB_[A-Z_]+=", line)]
    assert set_lines == [f"WAREHOUSE_DB_MEMORY={DEFAULT_LIMIT}"]
    # The reference describes each of them.
    page = (REPO_ROOT / "docs/reference/configuration.md").read_text(encoding="utf-8")
    missing = [key for key in commented if f"`{key}`" not in page]
    assert not missing, f"add these settings to docs/reference/configuration.md: {missing}"


@pytest.mark.parametrize("shell", SHELLS)
def test_migration_files_lists_the_migrations_of_the_checkout_in_the_order_of_their_numbers(
    shell, tmp_path
):
    # The script runs from the checkout, here tmp_path, so its folder is the root.
    folder = tmp_path / "postgres" / "migrations"
    folder.mkdir(parents=True)
    for name in ("0010_tenth.sql", "0002_second.sql", "0009_ninth.sql", "0001_first.sql"):
        (folder / name).write_text("SELECT 1;\n", encoding="utf-8")
    # Not migrations: db-init stops on the first two, and the last is no file.
    (folder / "README.md").write_text("", encoding="utf-8")
    (folder / "0003_third.sql.orig").write_text("", encoding="utf-8")
    (folder / "0004_folder.sql").mkdir()
    result = run_with_script_functions(shell, "migration_files", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["0001_first", "0002_second", "0009_ninth", "0010_tenth"]


@pytest.mark.parametrize("shell", SHELLS)
def test_migration_files_prints_nothing_without_the_folder(shell, tmp_path):
    result = run_with_script_functions(shell, "migration_files", cwd=tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize("shell", SHELLS)
def test_migrations_summary_counts_only_the_rows_of_the_migrations(shell, tmp_path):
    # A line that is no row, such as a notice, counts for nothing. A migration that waits below
    # an applied one is listed as waiting: db-init stops on it, and its log says why.
    checkout = "0001_first\n0002_second\n0003_third"
    rows = "NOTICE: something\n0001_first\x1f2026-11-03 10:15 UTC\n\n0003_third\x1f2026-11-05 UTC\n"
    result = run_with_script_functions(
        shell, 'migrations_summary "$1" "$2"', checkout, rows, cwd=tmp_path
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == (
        "Migrations of the core: 2 applied, the last 0003_third on 2026-11-05 UTC; 1 waiting, "
        "which ./agoranomos up applies: 0002_second (ADR-0044).\n"
    )
    assert result.stderr == ""


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        # A new warehouse: no table, no row, and every migration waits.
        ("", "0|3|0001_first, 0002_second, 0003_third|0001_first 0002_second 0003_third|"),
        (
            "0001_first\x1f2026-11-03 10:15 UTC",
            "1|2|0002_second, 0003_third|0002_second 0003_third|",
        ),
        (
            "0001_first\x1f2026-11-03 10:15 UTC\n0002_second\x1f2026-11-04 UTC\n"
            "0003_third\x1f2026-11-05 UTC",
            "3|0|||",
        ),
        # A newer release applied 0004: nothing waits, and db-init stops on what lacks.
        (
            "0001_first\x1f2026-11-03 UTC\n0002_second\x1f2026-11-04 UTC\n"
            "0003_third\x1f2026-11-05 UTC\n0004_fourth\x1f2026-11-06 UTC",
            "4|0|||0004_fourth",
        ),
    ],
    ids=["none applied", "two wait", "none waits", "one lacks"],
)
def test_migrations_compare_names_those_that_wait_and_prints_nothing(
    shell, tmp_path, rows, expected
):
    # up takes the backup before the migrations of waiting_names, and status says the rest.
    checkout = "0001_first\n0002_second\n0003_third"
    result = run_with_script_functions(
        shell,
        'migrations_compare "$1" "$2"; '
        'printf "%s|%s|%s|%s|%s\\n" "$applied_count" "$waiting_count" "$waiting" '
        '"$waiting_names" "$lacking"',
        checkout,
        rows,
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"{expected}\n"
    assert result.stderr == ""


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize(
    ("value", "valid"),
    [
        ("", True),
        ("c3RhbmQtaW4=", True),
        ("c3RhbmQtaW4tc3RhbmQ=", True),
        ("c3RhbmQtaW4tc3Rh", True),
        ("c3RhbmQtaW4tc3R+/w==", True),
        ('{"type": "service_account"}', True),
        ("c3RhbmQtaW4", False),
        ("c3RhbmQtaW4==", False),
        ("c3Rh=bmQt", False),
        ("c3RhbmQt===", False),
        ("c3RhbmQt aW4=", False),
        ("c3RhbmQt-aW4=", False),
        ('{"type": "service_account"', False),
        ("c3RhbmQtaW4\nc3RhbmQ=", False),
    ],
    ids=repr,
)
def test_google_key_problem_takes_base64_on_one_line_or_json_and_never_shows_the_value(
    shell, tmp_path, value, valid
):
    # The form of the keys of Google Ads and GA4 in .env (ADR-0032, ADR-0054), as base64.b64decode
    # of Python with validate=True and json.loads of the loads take them.
    result = run_with_script_functions(
        shell, 'google_key_problem GA4_SERVICE_ACCOUNT_KEY "$1" ga4', value, cwd=tmp_path
    )
    assert result.returncode == 0, result.stderr
    if valid:
        assert result.stdout == ""
    else:
        assert result.stdout == (
            "GA4_SERVICE_ACCOUNT_KEY in .env must be the key of a service account as base64 on one "
            "line, as ./agoranomos ga4 connect writes it, or its JSON in single quotes\n"
        )
    if value:
        assert value not in result.stdout + result.stderr
