"""Tests of the one-shot job marts-init (metabase/marts_init.py, ADR-0039, ADR-0044): what it builds
for each state of the warehouse, the lock that it shares with the transform, and how it fails, with
a fake connection and a fake dbt."""

import json
import re
import subprocess
from pathlib import Path

import marts_init as mi
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT = REPO_ROOT / "dbt"
COMPOSE = REPO_ROOT / "compose.yaml"
ENVIRON = {mi.PASSWORD: "made-up-password", mi.CURRENCY: "EUR"}


class Cursor:
    """A cursor that records what it runs and answers from a list of rows."""

    def __init__(self, connection: "Connection") -> None:
        self.connection = connection

    def __enter__(self) -> "Cursor":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, parameters: tuple = ()) -> None:
        self.connection.executed.append((sql, parameters))
        if self.connection.fail_on and self.connection.fail_on in sql:
            raise RuntimeError("canceling statement due to lock timeout\nCONTEXT: more")

    def fetchone(self) -> tuple:
        return self.connection.rows.pop(0)


class Connection:
    def __init__(self, rows: list[tuple], fail_on: str = "") -> None:
        self.rows = rows
        self.fail_on = fail_on
        self.executed: list[tuple[str, tuple]] = []
        self.autocommit = False
        self.closed = False

    def cursor(self) -> Cursor:
        return Cursor(self)

    def close(self) -> None:
        self.closed = True


class Dbt:
    """A fake subprocess.run of dbt: it records the call and the connection that holds the lock."""

    def __init__(
        self, connection: Connection | None, returncode: int = 0, later: int | None = None
    ) -> None:
        self.connection = connection
        # The exit code of the first call, the build of the views of marts, and of the calls after
        # it, the build of the views of ops, the same unless later says otherwise.
        self.returncode = returncode
        self.later = returncode if later is None else later
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **options: object) -> subprocess.CompletedProcess:
        # dbt runs while the job holds the lock, on its open connection.
        assert self.connection is None or not self.connection.closed
        assert options == {"timeout": mi.DBT_TIMEOUT, "check": False}
        self.calls.append(argv)
        if self.connection is not None:
            self.connection.executed.append(("dbt", ()))
        return subprocess.CompletedProcess(
            argv, self.returncode if len(self.calls) == 1 else self.later
        )


def run_job(rows, returncode=0, fail_on="", environ=ENVIRON, later=None):
    connection = Connection(rows, fail_on)
    dbt = Dbt(connection, returncode, later)
    code = mi.main([], environ, lambda env: connection, dbt)
    return code, connection, dbt


def flag(argv: list[str], name: str) -> list[str]:
    """The values of a flag of a call of dbt, up to the next flag, or [] without it."""
    if name not in argv:
        return []
    start = argv.index(name) + 1
    end = next((i for i in range(start, len(argv)) if argv[i].startswith("--")), len(argv))
    return argv[start:end]


def selected(argv: list[str]) -> tuple[str, list[str], list[str], dict]:
    """The command of dbt, what it selects, the kinds of node that it leaves out and its vars."""
    [variables] = flag(argv, "--vars")
    return (
        argv[2],
        flag(argv, "--select"),
        flag(argv, "--exclude-resource-type"),
        json.loads(variables),
    )


SEEDS = "package:agoranomos,resource_type:seed"


@pytest.mark.parametrize(
    ("snapshots", "other", "nodes", "excluded", "variables"),
    [
        (True, False, [SEEDS, "marts"], ["test", "unit_test"], {"rebuild_views": True}),
        (False, False, [SEEDS, "+marts"], [], {"rebuild_views": True}),
        (
            True,
            True,
            [
                SEEDS,
                "marts",
                "stg_settings__rates",
                "core_fx_rates_daily",
                "int_rates__given",
                "int_accounts__currencies",
                "ops_rates",
            ],
            ["test", "unit_test"],
            {"rebuild_views": True, "recompute_rates": True},
        ),
        (
            False,
            True,
            [SEEDS, "+marts", "int_rates__given", "int_accounts__currencies", "ops_rates"],
            [],
            {"rebuild_views": True, "recompute_rates": True},
        ),
    ],
)
def test_the_job_builds_what_the_state_of_the_warehouse_asks(
    capsys, snapshots, other, nodes, excluded, variables
):
    # After a change of the reporting currency, the job reads the days without a rate: none here.
    code, connection, dbt = run_job([(True,), (snapshots, other, False)] + [(None, 0)] * other)
    assert code == 0
    [argv] = dbt.calls
    assert argv[0] == mi.DBT
    # One build, the seeds of the base package first, whose rows the views carry in their text:
    # with their tests on a warehouse without the snapshots, and without where they exist, as the
    # next run of the transform runs them.
    assert selected(argv) == ("build", nodes, excluded, variables)
    # The project is read-only: dbt writes its target and logs on the tmpfs.
    assert argv[argv.index("--target-path") + 1] == f"{mi.WORK}/target"
    assert argv[argv.index("--log-path") + 1] == f"{mi.WORK}/logs"
    assert argv[argv.index("--project-dir") + 1] == mi.PROJECT
    assert argv[argv.index("--profiles-dir") + 1] == mi.PROJECT
    # The lock first, then the state, then dbt, and the lock goes with the connection.
    assert connection.autocommit is True
    assert connection.executed[0] == ("SELECT pg_try_advisory_lock(%s)", (mi.LOCK,))
    assert connection.executed[1] == (
        mi.STATE,
        (list(mi.SNAPSHOTS), len(mi.SNAPSHOTS), "EUR", list(mi.ELEMENTARY), len(mi.ELEMENTARY)),
    )
    assert connection.closed
    out = capsys.readouterr().out
    assert out.endswith("marts-init: done\n")
    assert ("in EUR, the new reporting currency" in out) == other


def test_a_new_reporting_currency_without_older_rates_is_a_warning_and_no_failure(capsys):
    # The core cannot give the rates of the days whose loads it accepted in the new currency:
    # ops.ops_rates names them, and the job says so, in a line that ./agoranomos up shows.
    code, connection, _ = run_job([(True,), (True, True, False), ("2025-05-14", 548)])
    assert code == 0
    assert connection.executed[-1] == (mi.GAPS, ())
    out = capsys.readouterr().out
    assert (
        "marts-init: warning: the core holds no rate into EUR on 548 days from 2025-05-14 on, of "
        "the currencies of the accounts, as their loads of the rates are accepted and have left "
        "the raw layer: the next load of the rates of their source takes their history again, "
        "agoranomos_bank_of_italy_daily, agoranomos_nbk_daily or agoranomos_ecb_daily, or with "
        "the demo alone agoranomos_demo_daily, and until the transform reads it, the amounts of "
        "those days in EUR are empty (ADR-0042)\n"
    ) in out
    assert out.endswith("marts-init: done\n")
    # A view that cannot be read is a warning too.
    code, _, _ = run_job([(True,), (True, True, False)], fail_on=mi.GAPS)
    assert code == 0
    assert (
        "marts-init: warning: cannot read ops.ops_rates: RuntimeError: canceling statement due to "
        "lock timeout\n"
    ) in capsys.readouterr().out
    # The same start without a change of the currency reads nothing more.
    _, connection, _ = run_job([(True,), (True, False, False)])
    assert mi.GAPS not in [sql for sql, _ in connection.executed]


def test_the_view_of_the_rates_has_the_columns_that_the_job_reads():
    view = (DBT / "models" / "ops" / f"{mi.OPS_RATES}.sql").read_text(encoding="utf-8")
    for column in ("first_day_without_rate", "days_without_rate"):
        assert re.search(rf" as {column}\b", view), column
        assert column in mi.GAPS


def test_the_rates_read_a_list_of_accounts_that_does_not_exist_yet_as_empty():
    # The first up of a release builds the rates of the core, the currencies of the listed
    # accounts and ops.ops_rates before any run of the transform, and a list of accounts that the
    # release before lacked, as those of TikTok and GA4 after v0.6.0, does not exist yet: the rates
    # and the currencies read each list through relation_or_empty, with the three columns that
    # they take, so that a missing one gives no currency.
    text = (DBT / "macros" / "quarantine.sql").read_text(encoding="utf-8")
    body = text[text.index("{% macro listed_currencies(") :]
    body = body[: body.index("{%- endmacro %}")]
    # A relation of ref() goes through relation_or_empty; a string, the name of a table that a
    # test of the stack makes as a stand-in, is read as it is, as load_relation needs a relation.
    assert (
        "    {%- if relation is string %}\n"
        "    from {{ relation }}\n"
        "    {%- else %}\n"
        "    from {{ relation_or_empty(relation, {'platform': 'text', account: 'text', "
        "'currency': 'text'}) }}\n"
        "    {%- endif %}\n"
    ) in body
    assert body.count("from ") == 2
    for path in (
        DBT / "models" / "core" / f"{mi.RATES}.sql",
        DBT / "models" / "intermediate" / f"{mi.CURRENCIES}.sql",
    ):
        model = path.read_text(encoding="utf-8")
        assert "{{ listed_currencies(lists) }}" in model, path.name
        assert not re.search(r"from \{\{ ref\('stg_\w+__(accounts|properties)'\)", model)


@pytest.mark.parametrize("snapshots", [True, False])
@pytest.mark.parametrize("other", [True, False])
def test_no_build_of_the_job_builds_a_list_of_accounts(snapshots, other):
    # dbt replaces a view by dropping the old one with cascade: a rebuild of a list of accounts
    # or of properties would drop int_accounts__current and the views over it on every start,
    # until the next run of the transform, and a node of a run that reads them between two nodes
    # would fail. The rates read a list that does not exist yet as empty instead.
    state = mi.State(snapshots=snapshots, other_currency=other, ops=True)
    for argv in (mi.command(state), mi.ops_command(state)):
        nodes = flag(argv, "--select")
        lists = [n for n in nodes if re.fullmatch(r"\+?stg_\w+__(accounts|properties)", n)]
        assert lists == [], (snapshots, other, lists)
        assert not any(n.startswith("+") and n != "+marts" for n in nodes), nodes


def test_the_job_waits_for_the_nodes_of_the_transform_that_write(capsys):
    code, connection, dbt = run_job([(False,), (True, False, False)])
    assert code == 0
    assert [sql for sql, _ in connection.executed[:4]] == [
        "SELECT pg_try_advisory_lock(%s)",
        "SET lock_timeout = '11min'",
        "SELECT pg_advisory_lock(%s)",
        "RESET lock_timeout",
    ]
    assert "waiting for the run of the transform that writes now" in capsys.readouterr().out
    assert len(dbt.calls) == 1


def test_a_lock_that_does_not_come_fails_the_job_before_dbt(capsys):
    code, connection, dbt = run_job([(False,)], fail_on="pg_advisory_lock(")
    assert code == 1
    assert dbt.calls == []
    assert connection.closed
    err = capsys.readouterr().err
    assert err == (
        "marts-init: cannot take the lock of the views or read the core (see ./agoranomos logs "
        "marts-init): RuntimeError: canceling statement due to lock timeout\n"
    )


def test_a_failed_dbt_fails_the_job_with_its_exit_code(capsys):
    code, connection, _ = run_job([(True,), (True, False, False)], returncode=2)
    assert code == 2
    assert connection.closed
    assert capsys.readouterr().err == "marts-init: dbt exited with 2: the lines above say why\n"


@pytest.mark.parametrize(("snapshots", "other"), [(True, False), (False, False), (True, True)])
def test_the_job_builds_the_views_of_ops_where_a_transform_has_made_elementary(
    capsys, snapshots, other
):
    # After an upgrade, a view of ops that the release adds, such as ops.ops_restatements of v0.6,
    # exists from the start, and the Ops collection does not wait a day for a run of the transform.
    rows = [(True,), (snapshots, other, True)] + [(None, 0)] * other
    code, connection, dbt = run_job(rows)
    assert code == 0
    first, second = dbt.calls
    variables = {"rebuild_views": True} | ({"recompute_rates": True} if other else {})
    # With the tables of the rates of the file and of the currencies of the listed accounts, which
    # ops.ops_rates reads and which an upgrade starts without, the view of the rates of the file
    # that the first reads, and no list of the accounts: dbt replaces a view of staging by
    # dropping the old one with cascade.
    assert selected(second) == (
        "build",
        ["stg_settings__rates", "int_rates__given", "int_accounts__currencies", mi.OPS],
        ["test", "unit_test"],
        variables,
    )
    assert selected(first)[1][:2] == [SEEDS, "marts" if snapshots else "+marts"]
    for name in ("--target-path", "--log-path", "--project-dir", "--profiles-dir"):
        assert second[second.index(name) + 1] == first[first.index(name) + 1]
    # Both builds run under the lock, on its open connection (Dbt).
    statements = [sql for sql, _ in connection.executed]
    assert statements.count("dbt") == 2
    out = capsys.readouterr().out
    assert (
        "marts-init: building the views of ops of the base package, which the Ops collection "
        "reads\n"
    ) in out
    assert out.endswith("marts-init: done\n")


def test_the_job_leaves_the_views_of_ops_to_the_first_transform_on_a_new_warehouse(capsys):
    code, _, dbt = run_job([(True,), (False, False, False)])
    assert code == 0
    assert len(dbt.calls) == 1
    assert "views of ops" not in capsys.readouterr().out


def test_a_build_of_the_views_of_ops_that_fails_is_a_warning(capsys):
    code, connection, dbt = run_job([(True,), (True, False, True)], later=1)
    assert code == 0
    assert len(dbt.calls) == 2
    assert connection.closed
    out = capsys.readouterr().out
    assert (
        "marts-init: warning: dbt exited with 1 on the views of ops, as the lines above say, so "
        "the questions of the Ops collection on a view of ops that this release adds or changes "
        "show an error until the next run of the transform builds it\n"
    ) in out
    assert out.endswith("marts-init: done\n")
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize(
    ("error", "line"),
    [
        (
            subprocess.TimeoutExpired("dbt", mi.DBT_TIMEOUT),
            "marts-init: warning: dbt did not build the views of ops within 1800 seconds, so",
        ),
        (
            FileNotFoundError("dbt"),
            f"marts-init: warning: cannot run dbt ({mi.DBT}) for the views of ops: "
            "FileNotFoundError, so",
        ),
    ],
)
def test_a_build_of_the_views_of_ops_that_hangs_or_cannot_run_is_a_warning(capsys, error, line):
    connection = Connection([(True,), (True, False, True)])
    calls = []

    def run(argv, **options):
        calls.append(argv)
        if len(calls) == 2:
            raise error
        return subprocess.CompletedProcess(argv, 0)

    assert mi.main([], ENVIRON, lambda env: connection, run) == 0
    out = capsys.readouterr().out
    assert line in out
    assert out.endswith("marts-init: done\n")


def test_the_views_of_ops_are_the_models_of_the_folder_ops_and_read_those_tables():
    # The selector names the folder of the views of ops in the project agoranomos.
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    [name] = re.findall(r"^name: (\w+)$", project, flags=re.MULTILINE)
    folder = mi.OPS.split(",path:", 1)[1]
    assert f"package:{name},path:{folder}" == mi.OPS
    models = sorted((DBT / folder).glob("*.sql"))
    assert models, folder
    # The tables of elementary that the job looks for are those that the views of ops read.
    read = {
        table
        for path in models
        for table in re.findall(r"ref\('elementary', '(\w+)'\)", path.read_text(encoding="utf-8"))
    }
    assert tuple(sorted(read)) == mi.ELEMENTARY


def test_the_job_runs_nothing_after_dbt_and_says_what_it_built(capsys):
    code, connection, _ = run_job([(True,), (True, False, False)])
    assert code == 0
    statements = [sql for sql, _ in connection.executed]
    assert statements[-1] == "dbt"
    assert capsys.readouterr().out == (
        "marts-init: building the views of marts again from the seeds of the base package\n"
        "marts-init: done\n"
    )


def test_a_dbt_that_hangs_or_is_missing_fails_the_job(capsys):
    connection = Connection([(True,), (True, False, False)])

    def hangs(argv, **options):
        raise subprocess.TimeoutExpired(argv, mi.DBT_TIMEOUT)

    assert mi.main([], ENVIRON, lambda env: connection, hangs) == 1
    assert "dbt did not end within 1800 seconds" in capsys.readouterr().err
    connection = Connection([(True,), (True, False, False)])

    def missing(argv, **options):
        raise FileNotFoundError(argv[0])

    assert mi.main([], ENVIRON, lambda env: connection, missing) == 1
    assert capsys.readouterr().err == (
        f"marts-init: cannot run dbt ({mi.DBT}): FileNotFoundError\n"
    )


def test_a_warehouse_out_of_reach_or_no_password_fails_the_job_in_one_line(capsys):
    def refuses(environ):
        raise RuntimeError('connection to server at "warehouse-db" failed\nIs the server running?')

    assert mi.main([], ENVIRON, refuses, Dbt(None)) == 1
    assert capsys.readouterr().err == (
        "marts-init: cannot connect to the warehouse as transformer: RuntimeError: connection to "
        'server at "warehouse-db" failed\n'
    )
    assert mi.main([], {}, mi.connect_to_warehouse, Dbt(None)) == 1
    assert capsys.readouterr().err == (
        "marts-init: DBT_ENV_SECRET_WAREHOUSE_PASSWORD is empty: run ./agoranomos init\n"
    )
    assert mi.main(["extra"], ENVIRON, refuses, Dbt(None)) == 2


def test_the_reporting_currency_is_usd_by_default():
    _, connection, _ = run_job([(True,), (True, False, False)], environ={mi.PASSWORD: "x"})
    assert connection.executed[1][1][2] == "USD"


def test_the_key_of_the_lock_is_that_of_the_dbt_project():
    macro = (DBT / "macros" / "marts_init.sql").read_text(encoding="utf-8")
    [key] = re.findall(r"return\((\d+)\)", macro)
    assert int(key) == mi.LOCK
    # Each node of a run of the transform that writes takes it, shared, in its transaction; dbt by
    # hand, and marts-init, which set no DBT_JOB_RUN_ID, do not.
    assert "pg_advisory_xact_lock_shared({{ marts_init_lock() }})" in macro
    assert "env_var('DBT_JOB_RUN_ID', '') != ''" in macro
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    assert project.count('+pre-hook: "{{ wait_for_marts_init() }}"') == 3
    for section in ("models:\n  agoranomos:", "seeds:\n  agoranomos:", "snapshots:\n  agoranomos:"):
        block = project.split(section, 1)[1].split("\n\n", 1)[0]
        assert "wait_for_marts_init" in block, section
    # The pin holds it, shared, through all of its transactions, and lets go at the end.
    pin = (DBT / "macros" / "pin_loads.sql").read_text(encoding="utf-8")
    assert pin.count("pg_advisory_lock_shared({{ marts_init_lock() }})") == 1
    assert pin.count("pg_advisory_unlock_shared({{ marts_init_lock() }})") == 1


def test_the_snapshots_are_those_that_the_views_of_marts_read():
    # A build of +marts builds these and no other snapshot, so the next start finds them.
    snapshots = {path.stem for path in (DBT / "snapshots").glob("*.sql")}
    read = {
        name
        for path in (DBT / "models" / "marts").glob("*.sql")
        for name in re.findall(r"ref\('(\w+)'\)", path.read_text(encoding="utf-8"))
        if name in snapshots
    }
    assert tuple(sorted(read)) == mi.SNAPSHOTS


def test_the_seeds_that_the_job_loads_are_those_of_the_dbt_project():
    # The seeds of the project agoranomos, and no seed of a package that it installs, with the
    # seed whose rows the views of marts carry among them.
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    [name] = re.findall(r"^name: (\w+)$", project, flags=re.MULTILINE)
    assert f"package:{name},resource_type:seed" == mi.SEEDS
    seeds = {path.stem for path in (DBT / "seeds").glob("*.csv")}
    read = {
        seed
        for path in (DBT / "models" / "marts").glob("*.sql")
        for seed in re.findall(r"ref\('(seed_\w+)'\)", path.read_text(encoding="utf-8"))
    }
    assert read == {"seed_ad_platforms"}
    assert read <= seeds


def test_the_warehouse_is_the_one_of_the_profile_of_dbt():
    profile = (DBT / "profiles.yml").read_text(encoding="utf-8")
    assert f"host: {mi.HOST}\n" in profile
    assert f"port: {mi.PORT}\n" in profile
    assert f"user: {mi.USER}\n" in profile
    assert f"dbname: {mi.DATABASE}\n" in profile
    assert f"env_var('{mi.PASSWORD}', '')" in profile


def test_the_service_runs_the_job_with_the_python_of_dbt():
    text = COMPOSE.read_text(encoding="utf-8")
    block = text.split("\n  marts-init:\n", 1)[1].split("\n\n", 1)[0]
    assert (
        'entrypoint: ["/opt/airflow/dbt_venv/bin/python", "/opt/agoranomos/metabase/marts_init.py"]'
        in block
    )
    assert "DBT_JOB_RUN_ID" not in block
    assert f"{mi.PASSWORD}: ${{WAREHOUSE_TRANSFORMER_PASSWORD:?run ./agoranomos init}}" in block
    # metabase-init waits for the views of the release.
    init = text.split("\n  metabase-init:\n", 1)[1].split("\n\n", 1)[0]
    assert "      marts-init:\n        condition: service_completed_successfully" in init
