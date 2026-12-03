"""Static checks of what the DAG files of the base package import, without Airflow."""

import ast
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "airflow" / "dags"
DAG_FILES = sorted(DAGS.glob("*.py"))
LOAD_DAGS = ("agoranomos_demo_history.py", "agoranomos_demo_daily.py")


def imports(path: Path) -> list[tuple[str, list[str]]]:
    """The imports of a file, at any depth, as (module, names): ("x", []) for import x."""
    found = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found += [(alias.name, []) for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append((node.module, [alias.name for alias in node.names]))
    return found


@pytest.mark.parametrize("name", LOAD_DAGS)
def test_the_load_dags_do_not_import_cosmos(name):
    # Cosmos reads the manifest of the dbt project each time that a file that builds a DAG of it is
    # parsed: by the DAG processor, and by each task of that file when it starts. Each load DAG
    # has a file of its own without Cosmos, so that a missing or broken manifest cannot break its
    # import.
    modules = [module for module, _ in imports(DAGS / name)]
    assert modules, f"{name} imports nothing"
    assert [module for module in modules if module.split(".")[0] == "cosmos"] == []


def test_no_dag_file_imports_another():
    # A DAG file that imported another would define the DAGs of that file twice.
    stems = {path.stem for path in DAG_FILES}
    assert {
        "agoranomos_demo_daily",
        "agoranomos_demo_history",
        "agoranomos_demo_intraday",
        "agoranomos_transform",
        "agoranomos_bank_of_italy_daily",
        "agoranomos_ecb_daily",
        "agoranomos_google_ads_daily",
        "agoranomos_google_ads_history",
        "agoranomos_google_ads_intraday",
        "agoranomos_meta_ads_daily",
        "agoranomos_meta_ads_history",
        "agoranomos_meta_ads_intraday",
        "agoranomos_nbk_daily",
        "agoranomos_selfcheck",
        "agoranomos_tiktok_ads_daily",
        "agoranomos_tiktok_ads_history",
        "agoranomos_tiktok_ads_intraday",
    } <= stems
    for path in DAG_FILES:
        others = stems - {path.stem}
        imported = {module.split(".")[0] for module, _ in imports(path)}
        assert not imported & others, f"{path.name} imports {sorted(imported & others)}"


ASSETS = DAGS / "agoranomos_pipelines" / "assets.py"
# The asset of the rates of the ECB, as the DAG of the rates updates it and the stack test of the
# schedule of the transform, tests/stack/test_transform_schedule.py, makes an event of it.
RAW_ECB = "postgres://warehouse-db:5432/warehouse/raw_ecb/rates_daily"
# The asset of the rates of the Bank of Italy (ADR-0042), as its DAG updates it.
RAW_BANK_OF_ITALY = "postgres://warehouse-db:5432/warehouse/raw_bank_of_italy/rates_daily"
RAW_NBK = "postgres://warehouse-db:5432/warehouse/raw_nbk/rates_daily"


def test_the_transform_runs_when_the_demo_the_rates_or_a_platform_have_loaded():
    # Any of twelve conditions (ADR-0039): all five assets of the demo, the asset of the rates of
    # the ECB, that of the rates of the Bank of Italy (ADR-0042), that of Google Ads (ADR-0032),
    # that of Meta (ADR-0050), that of GA4 (ADR-0054), that of the rates of the NBK (ADR-0042),
    # that of TikTok (ADR-0053), or that of the short cycle of the current day of Google Ads, of
    # Meta, of TikTok or of the demo (ADR-0051). The five of the demo stay one condition, so that
    # one run of the history or of the daily load starts one run of the transform, after its last
    # platform, and not one after its first platform and one more for the other four, the first
    # reading tables whose days the loads still replace. One run at a time, as before.
    text = (DAGS / "agoranomos_transform.py").read_text(encoding="utf-8")
    assert "schedule=LOADED" in text
    assert "max_active_runs=1" in text
    found = imports(DAGS / "agoranomos_transform.py")
    assert ("agoranomos_pipelines.assets", ["LOADED", "TRANSFORMED"]) in found
    assert ("airflow.sdk", ["Asset", "AssetAll", "AssetAny"]) in imports(ASSETS)
    assets = ASSETS.read_text(encoding="utf-8")
    assert "DEMO_LOADED = AssetAll(*RAW_DEMO_PLATFORMS.values())" in assets
    assert f'RAW_ECB = Asset("{RAW_ECB}")' in assets
    assert f'RAW_BANK_OF_ITALY = Asset("{RAW_BANK_OF_ITALY}")' in assets
    assert f'RAW_NBK = Asset("{RAW_NBK}")' in assets
    assert (
        "LOADED = AssetAny(\n    DEMO_LOADED,\n    RAW_ECB,\n    RAW_BANK_OF_ITALY,\n"
        "    RAW_GOOGLE_ADS,\n    RAW_META_ADS,\n    RAW_GA4,\n    RAW_NBK,\n    RAW_TIKTOK_ADS,\n"
        "    RAW_GOOGLE_ADS_INTRADAY,\n    RAW_META_ADS_INTRADAY,\n    RAW_TIKTOK_ADS_INTRADAY,\n"
        "    RAW_DEMO_INTRADAY,\n)"
    ) in assets
    assert 'RAW_GOOGLE_ADS_INTRADAY = Asset("agoranomos_google_ads_intraday")' in assets
    assert 'RAW_DEMO_INTRADAY = Asset("agoranomos_demo_intraday")' in assets
    assert 'RAW_META_ADS_INTRADAY = Asset("agoranomos_meta_ads_intraday")' in assets
    assert 'RAW_TIKTOK_ADS_INTRADAY = Asset("agoranomos_tiktok_ads_intraday")' in assets
    assert "DEMO_LOADED |" not in assets


def test_the_demo_of_v0_1_is_gone():
    assert not (DAGS / "agoranomos_demo.py").exists()
    for name in ("demo_data.py", "demo_source.py"):
        assert not (DAGS / "agoranomos_pipelines" / name).exists(), name
    assets = (DAGS / "agoranomos_pipelines" / "assets.py").read_text(encoding="utf-8")
    assert "RAW_DEMO =" not in assets
    assert "raw_demo/" not in assets


def keyword_values(path: Path, name: str) -> list[ast.AST]:
    """The values of the keyword arguments of that name in a file, at any depth."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [n.value for n in ast.walk(tree) if isinstance(n, ast.keyword) and n.arg == name]


def test_the_transform_renders_from_the_manifest_in_the_pool_of_dbt():
    # ADR-0027: Cosmos renders the tasks from the manifest that metadata-export writes, and the
    # tasks of dbt run in the pool dbt, set on the task group so that other tasks stay out of it.
    path = DAGS / "agoranomos_transform.py"
    text = path.read_text(encoding="utf-8")
    assert "LoadMode.DBT_MANIFEST" in text
    assert "LoadMode.DBT_LS" not in text
    assert 'DBT_MANIFEST = Path("/opt/agoranomos/manifest/manifest.json")' in text
    [manifest] = keyword_values(path, "manifest_path")
    assert isinstance(manifest, ast.Name)
    assert manifest.id == "DBT_MANIFEST"
    defaults = [v for v in keyword_values(path, "default_args") if isinstance(v, ast.Dict)]
    pools = [
        ast.unparse(value)
        for d in defaults
        for key, value in zip(d.keys, d.values, strict=True)
        if isinstance(key, ast.Constant) and key.value == "pool"
    ]
    assert pools == ["DBT_POOL"], "the pool is set once on the task group of dbt"
    assert 'DBT_POOL = "dbt"' in text
    # The task of the pin and the task that builds the tables of elementary are processes of dbt
    # too.
    assert [ast.unparse(v) for v in keyword_values(path, "pool")] == ["DBT_POOL", "DBT_POOL"]


def test_a_test_of_two_nodes_runs_in_the_task_of_the_one_that_depends_on_the_other():
    # Cosmos 1.16.0 builds each node and runs its tests in one task, dbt build (BUILD, ADR-0028),
    # and selects the tests as ExecutionConfig says. Buildable: a test of two nodes, such as a
    # relationships test of a model against a seed, runs only in the task of the node that depends
    # on the other, after both, and its failure stops the models below. Eager, the default: the task
    # of either node runs it, on a first run also before the other exists. test_dbt_project.py
    # checks the dependencies.
    path = DAGS / "agoranomos_transform.py"
    calls = {
        node.func.id: {k.arg: ast.unparse(k.value) for k in node.keywords}
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert calls["ExecutionConfig"]["test_indirect_selection"] == "TestIndirectSelection.BUILDABLE"
    assert calls["RenderConfig"]["test_behavior"] == "TestBehavior.BUILD"
    assert len(keyword_values(path, "test_indirect_selection")) == 1
    assert any(m == "cosmos" and "TestIndirectSelection" in names for m, names in imports(path))


def test_the_transform_loads_the_settings_of_the_model_before_dbt():
    # The first task loads extensions/model/*.toml (ADR-0024), outside the pool of dbt, and every
    # task of dbt comes after it, so a mistake in a file stops the run before dbt. dlt is imported
    # inside the task, not at the top: the DAG processor parses the file often.
    path = DAGS / "agoranomos_transform.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    [function] = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "load_settings"
    ]
    [decorator] = function.decorator_list
    assert ast.unparse(decorator) == "task(task_id='load_settings')"
    assert ("airflow.sdk", ["dag", "task"]) in imports(path)
    assert ("airflow.sdk.log", ["mask_secret"]) in imports(path)
    inner = [node for node in ast.walk(function) if isinstance(node, ast.ImportFrom)]
    assert [(node.module, [a.name for a in node.names]) for node in inner] == [
        ("agoranomos_pipelines.settings", ["source"])
    ]
    calls = [ast.unparse(node) for node in ast.walk(function) if isinstance(node, ast.Call)]
    assert "mask_secret(source.credentials()['password'])" in calls
    assert "source.load()" in calls
    top = [node for node in tree.body if isinstance(node, (ast.Import, ast.ImportFrom))]
    assert not [n for n in top if "settings" in ast.dump(n) or "dlt" in ast.dump(n)]
    # The task comes first, then the pin, the tables of elementary and the task group of dbt,
    # then the acceptance, and last the task that updates the asset of a run that succeeded
    # (ADR-0038), beside the cleanup of raw (ADR-0046).
    chains = [
        ast.unparse(node)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp)
    ]
    assert chains == [
        "load_settings() >> pin >> elementary >> dbt >> accepted >> transformed()",
        "accepted >> clean_raw()",
    ]
    assert decorators(path)["transformed"] == ["task(task_id='transformed', outlets=[TRANSFORMED])"]
    assigned = {
        node.targets[0].id: ast.unparse(node.value.func)
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and isinstance(node.value, ast.Call)
    }
    assert assigned["pin"] == "DbtRunOperationLocalOperator"
    assert assigned["elementary"] == "DbtRunLocalOperator"
    assert assigned["dbt"] == "DbtTaskGroup"


def test_one_task_pins_the_loads_before_every_other_task_of_dbt():
    # ADR-0046: dbt run-operation pin_loads, once in a run and before the other tasks of dbt, and
    # not in on-run-start, which every call of dbt runs, one for each node (ADR-0028). The macro
    # pins only with the run of Airflow that JOB_ENV gives it, so dbt by hand pins nothing. A pin
    # updates no asset.
    path = DAGS / "agoranomos_transform.py"
    calls = {
        node.func.id: {k.arg: ast.unparse(k.value) for k in node.keywords}
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    pin = calls["DbtRunOperationLocalOperator"]
    assert pin["task_id"] == "'pin'"
    assert pin["macro_name"] == "'pin_loads'"
    assert pin["env"] == "JOB_ENV"
    assert pin["install_deps"] == "False"
    assert pin["emit_datasets"] == "False"
    assert pin["invocation_mode"] == "InvocationMode.SUBPROCESS"
    assert pin["pool"] == "DBT_POOL"
    assert "args" not in pin
    macro = (ROOT / "dbt" / "macros" / "pin_loads.sql").read_text(encoding="utf-8")
    assert "{% macro pin_loads() %}" in macro
    assert "{%- if env_var('DBT_JOB_RUN_ID', '') == '' -%}" in macro
    project = (ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    assert "on-run-start" not in project
    assert "on-run-end" not in project


def test_the_core_accepts_the_loads_of_a_run_and_the_raw_layer_loses_them_after_dbt():
    # ADR-0046: after every task of dbt, by the default rule all_success, which a failed or a
    # skipped task of dbt stops: the acceptance as transformer, then the cleanup of raw as loader,
    # each with retries, as each step finds what is left. Neither runs dbt, so neither is in its
    # pool, and both import their module in the task.
    path = DAGS / "agoranomos_transform.py"
    found = decorators(path)
    assert found["accept"] == [
        "task(task_id='accept', retries=2, retry_delay=timedelta(minutes=1))"
    ]
    assert found["clean_raw"] == [
        "task(task_id='clean_raw', retries=2, retry_delay=timedelta(minutes=1), "
        "execution_timeout=timedelta(minutes=30))"
    ]
    text = path.read_text(encoding="utf-8")
    assert "trigger_rule" not in text
    assert "accepted = accept()" in text
    tree = ast.parse(text)
    for name, call in (("accept", "acceptance.accept()"), ("clean_raw", "acceptance.clean_raw()")):
        [function] = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == name
        ]
        assert ast.unparse(function.body[-1]) == f"return {call}", name
        inner = [node for node in ast.walk(function) if isinstance(node, ast.ImportFrom)]
        assert [(n.module, [a.name for a in n.names]) for n in inner] == [
            ("agoranomos_pipelines", ["acceptance"])
        ]


def test_the_transform_builds_elementary_in_one_task_and_records_its_run():
    # ADR-0029: one task builds the models of the package elementary, before the other tasks of
    # dbt, and the task group leaves them out; every task of dbt gives dbt the DAG and the run of
    # Airflow, which elementary records, and none runs dbt deps.
    path = DAGS / "agoranomos_transform.py"
    text = path.read_text(encoding="utf-8")
    assert 'ELEMENTARY = ["package:elementary"]' in text
    assert 'JOB_ENV = {"DBT_JOB_ID": "{{ dag.dag_id }}", "DBT_JOB_RUN_ID": "{{ run_id }}"}' in text
    calls = {
        node.func.id: {k.arg: ast.unparse(k.value) for k in node.keywords}
        for node in ast.walk(ast.parse(text))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    elementary = calls["DbtRunLocalOperator"]
    assert elementary["select"] == "ELEMENTARY"
    assert elementary["env"] == "JOB_ENV"
    assert elementary["install_deps"] == "False"
    assert elementary["emit_datasets"] == "False"
    assert calls["RenderConfig"]["exclude"] == "ELEMENTARY"
    assert calls["DbtTaskGroup"]["operator_args"] == "{'env': JOB_ENV}"
    assert calls["ProjectConfig"]["install_dbt_deps"] == "False"


@pytest.mark.parametrize("name", LOAD_DAGS)
def test_the_load_dags_take_their_assets_and_platforms_from_the_shared_package(name):
    found = imports(DAGS / name)
    assert ("agoranomos_pipelines.assets", ["RAW_DEMO_PLATFORMS"]) in found
    assert ("agoranomos_pipelines.demo.platforms", ["LOAD_ORDER"]) in found
    # dlt is imported inside the task, not at the top: the DAG processor parses the file often.
    tree = ast.parse((DAGS / name).read_text(encoding="utf-8"))
    top = [node for node in tree.body if isinstance(node, (ast.Import, ast.ImportFrom))]
    assert not [n for n in top if "sources" in ast.dump(n) or "dlt" in ast.dump(n)]


def decorators(path: Path) -> dict[str, list[str]]:
    """The decorators of each function of a file, at any depth, as source."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.name: [ast.unparse(d) for d in node.decorator_list]
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
    }


@pytest.mark.parametrize("name", LOAD_DAGS)
def test_the_loads_of_the_demo_run_one_at_a_time_in_their_pool(name):
    # The history and the daily load would otherwise replace the days of a platform at the same
    # time. airflow-init sets the pool, with one slot, on every start.
    text = (DAGS / name).read_text(encoding="utf-8")
    assert 'LOAD_POOL = "demo_load"' in text
    assert decorators(DAGS / name)["load"] == [
        "task(task_id=f'load_{code}', outlets=[RAW_DEMO_PLATFORMS[code]], pool=LOAD_POOL)"
    ]
    compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
    assert '"pools", "set", "demo_load", "1",' in compose


def test_the_daily_load_skips_a_run_with_nothing_to_load_and_then_loads_in_order():
    path = DAGS / "agoranomos_demo_daily.py"
    assert decorators(path)["due"] == ["task.short_circuit(task_id='due')"]
    tree = ast.parse(path.read_text(encoding="utf-8"))
    [function] = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "agoranomos_demo_daily"
    ]
    # The first task is due, and each load comes after the one before it, in LOAD_ORDER.
    assert ast.unparse(function.body[0]) == "previous = due()"
    assert ast.unparse(function.body[1].iter) == "LOAD_ORDER"
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert "sources.due(get_current_context()['dag_run'].run_after)" in calls
    assert "sources.load_daily(code, get_current_context()['dag_run'].run_after)" in calls
    assert "mask_secret(sources.credentials()['password'])" in calls


def test_the_daily_load_runs_after_midnight_in_every_time_zone_of_the_demo():
    # At 09:17 UTC it is the same day as in UTC in the time zone of every account of the demo,
    # summer and winter: so a run takes the same yesterday of every account, and the day of every
    # account is new since the run before.
    from agoranomos_pipelines.demo import common, world

    path = DAGS / "agoranomos_demo_daily.py"
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.keyword)
    }
    assert keywords["schedule"] == "SCHEDULE"
    assert keywords["catchup"] == "False"
    assert keywords["max_active_runs"] == "1"
    text = path.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("17 9 * * *", timezone="UTC")' in text
    zones = {account.time_zone for account in (*world.ACCOUNTS, world.RATES)}
    assert "Etc/GMT+8" in zones
    for offset in range(366):
        day = date(2026, 1, 1) + timedelta(days=offset)
        moment = datetime.combine(day, time(9, 17), UTC)
        assert {common.local_today(moment, zone) for zone in zones} == {day}, day


def test_the_demo_dags_start_paused():
    # Without the demo profile no job unpauses the demo DAGs, and the docs say that they stay
    # paused: Airflow pauses a new DAG (compose.yaml says so too), unless the DAG says otherwise.
    for name in LOAD_DAGS:
        tree = ast.parse((DAGS / name).read_text(encoding="utf-8"))
        overrides = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == "is_paused_upon_creation"
        ]
        unpaused = [
            node
            for node in overrides
            if not (isinstance(node.value, ast.Constant) and node.value.value is True)
        ]
        assert not unpaused, f"{name} sets is_paused_upon_creation to something other than True"


def test_the_transform_starts_unpaused_and_the_earlier_one_is_gone():
    # The transform asks no one outside the stack and runs only after a load, so it starts
    # unpaused: a new deployment never unpauses it, and one that updates from v0.6, whose
    # agoranomos_demo_transform a person or demo-init unpaused, finds it unpaused too. Its tags
    # name no demo, as every deployment runs it.
    path = DAGS / "agoranomos_transform.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
        and node.arg in ("dag_id", "is_paused_upon_creation", "tags")
    }
    assert keywords == {
        "dag_id": "'agoranomos_transform'",
        "is_paused_upon_creation": "False",
        "tags": "['agoranomos']",
    }
    assert not (DAGS / "agoranomos_demo_transform.py").exists()


# The version of Airflow of the image of v0.6.0, the one release that the current one updates from
# (ADR-0059), as its airflow/Dockerfile names it: the stack of v0.6.0 reads the DAG files of the
# checkout between git checkout and ./agoranomos up.
AIRFLOW_OF_V0_6_0 = "3.3.2"


def guard_of_the_transform() -> tuple[ast.Module, object]:
    """The file of the transform as a tree, and its function on_the_image_of_this_release, run from
    its own source with what it reads, re and FIRST_AIRFLOW: the DAG file itself needs Airflow."""
    tree = ast.parse((DAGS / "agoranomos_transform.py").read_text(encoding="utf-8"))
    kept = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name == "on_the_image_of_this_release")
        or (
            isinstance(node, ast.Assign)
            and [ast.unparse(target) for target in node.targets] == ["FIRST_AIRFLOW"]
        )
    ]
    namespace: dict[str, object] = {"re": __import__("re")}
    exec(compile(ast.Module(body=kept, type_ignores=[]), "guard", "exec"), namespace)  # noqa: S102
    return tree, namespace["on_the_image_of_this_release"]


def test_the_guard_keeps_the_transform_on_the_image_and_off_that_of_v0_6_0():
    # The file defines the DAG only when the guard lets it: a wrong guard would drop the transform
    # of every deployment. The version of Airflow of the image of the checkout passes it, and that
    # of v0.6.0 does not, so the stack of v0.6.0 never creates the DAG during an update.
    tree, guard = guard_of_the_transform()
    [line] = [
        line
        for line in (ROOT / "airflow" / "Dockerfile").read_text(encoding="utf-8").splitlines()
        if line.startswith("FROM apache/airflow:")
    ]
    version = line.removeprefix("FROM apache/airflow:").split("-", 1)[0]
    assert guard(version), version
    assert not guard(AIRFLOW_OF_V0_6_0)
    assert guard("3.10.0")
    assert guard("4.0.0")
    assert not guard("not a version")
    # The one call that defines the DAG is the body of that guard, at the end of the module.
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and ast.unparse(node.func) == "agoranomos_transform"
    ]
    assert len(calls) == 1
    last = tree.body[-1]
    assert isinstance(last, ast.If)
    assert ast.unparse(last.test) == "on_the_image_of_this_release(AIRFLOW_VERSION)"
    assert [ast.unparse(node) for node in last.body] == ["agoranomos_transform()"]
    assert last.orelse == []
    assert ("airflow", ["__version__"]) in imports(DAGS / "agoranomos_transform.py")


ECB_DAILY = DAGS / "agoranomos_ecb_daily.py"


def test_the_load_of_the_rates_of_the_ecb_imports_dlt_in_its_tasks_and_no_cosmos():
    # As the loads of the demo: the DAG processor parses the file often, and a broken manifest of
    # dbt must not break its import.
    found = imports(ECB_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_ECB"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(ECB_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".ecb", ".loads"))]


def test_the_load_of_the_rates_of_the_ecb_updates_its_asset():
    # The task of the load updates the asset of the rates, on which the transform runs (ADR-0039).
    assert decorators(ECB_DAILY)["load_ecb"] == ["task(task_id='load_ecb', outlets=[RAW_ECB])"]


def test_the_load_of_the_rates_of_the_ecb_starts_paused():
    # The demo keeps its own rates and asks the ECB nothing, so a deployment with the demo alone
    # and the stack tests need no network (ADR-0032): the setup of a real source unpauses it.
    tree = ast.parse(ECB_DAILY.read_text(encoding="utf-8"))
    paused = [
        node.value.value
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword) and node.arg == "is_paused_upon_creation"
    ]
    assert paused == [True]


def test_the_load_of_the_rates_of_the_ecb_runs_after_midnight_in_frankfurt():
    # 06:47 UTC is 07:47 in CET and 08:47 in CEST, and before the daily load of the demo, so that
    # its transform takes the rates of the day.
    text = ECB_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("47 6 * * *", timezone="UTC")' in text
    assert 'CronTriggerTimetable("17 9 * * *"' in (DAGS / "agoranomos_demo_daily.py").read_text(
        encoding="utf-8"
    )


BANK_OF_ITALY_DAILY = DAGS / "agoranomos_bank_of_italy_daily.py"


def test_the_load_of_the_rates_of_the_bank_of_italy_imports_dlt_in_its_tasks_and_no_cosmos():
    # As the load of the ECB: the DAG processor parses the file often.
    found = imports(BANK_OF_ITALY_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_BANK_OF_ITALY"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(BANK_OF_ITALY_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [
        m for m in top if m.split(".")[0] == "dlt" or m.endswith((".bank_of_italy", ".loads"))
    ]


def test_the_load_of_the_rates_of_the_bank_of_italy_updates_its_asset_and_starts_paused():
    # The task of the load updates the asset of the rates, on which the transform runs
    # (ADR-0039), and the DAG starts paused, so the demo and the stack tests ask the bank nothing.
    assert decorators(BANK_OF_ITALY_DAILY)["load_bank_of_italy"] == [
        "task(task_id='load_bank_of_italy', outlets=[RAW_BANK_OF_ITALY])"
    ]
    tree = ast.parse(BANK_OF_ITALY_DAILY.read_text(encoding="utf-8"))
    paused = [
        node.value.value
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword) and node.arg == "is_paused_upon_creation"
    ]
    assert paused == [True]
    assert "due() >> load_bank_of_italy()" in BANK_OF_ITALY_DAILY.read_text(encoding="utf-8")


def test_the_load_of_the_rates_of_the_bank_of_italy_runs_after_midnight_in_rome():
    # 07:17 UTC is 08:17 in CET and 09:17 in CEST: after the load of the ECB, and before the daily
    # load of the demo.
    text = BANK_OF_ITALY_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("17 7 * * *", timezone="UTC")' in text


NBK_DAILY = DAGS / "agoranomos_nbk_daily.py"


def test_the_load_of_the_rates_of_the_nbk_imports_dlt_in_its_tasks_and_no_cosmos():
    # As the load of the ECB: the DAG processor parses the file often, and a broken manifest of
    # dbt must not break its import.
    found = imports(NBK_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_NBK"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(NBK_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".nbk", ".loads"))]


def test_the_load_of_the_rates_of_the_nbk_updates_its_asset_and_starts_paused():
    # The task of the load updates the asset of the rates of the NBK, on which the transform runs
    # (ADR-0039). The demo asks the NBK nothing, so the DAG starts paused, as that of the ECB.
    assert decorators(NBK_DAILY)["load_nbk"] == ["task(task_id='load_nbk', outlets=[RAW_NBK])"]
    tree = ast.parse(NBK_DAILY.read_text(encoding="utf-8"))
    paused = [
        node.value.value
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword) and node.arg == "is_paused_upon_creation"
    ]
    assert paused == [True]


def test_the_load_of_the_rates_of_the_nbk_runs_after_the_fixing_in_astana():
    # 11:13 UTC is 16:13 in Astana, UTC+5, after the fixing of 15:30 and the cross rates of 16:00.
    text = NBK_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("13 11 * * *", timezone="UTC")' in text


GOOGLE_ADS_DAILY = DAGS / "agoranomos_google_ads_daily.py"


def test_the_load_of_google_ads_imports_dlt_and_google_auth_in_its_task_and_no_cosmos():
    found = imports(GOOGLE_ADS_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_GOOGLE_ADS"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(GOOGLE_ADS_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [
        m
        for m in top
        if m.split(".")[0] in {"dlt", "google"} or m.endswith((".google_ads", ".loads"))
    ]


def test_the_load_of_google_ads_starts_paused_and_masks_the_key():
    # A deployment unpauses it once its key and accounts are in place (ADR-0032).
    text = GOOGLE_ADS_DAILY.read_text(encoding="utf-8")
    tree = ast.parse(text)
    paused = [
        node.value.value
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword) and node.arg == "is_paused_upon_creation"
    ]
    assert paused == [True]
    assert 'mask_secret(google_ads.key_info()["private_key"])' in text


def test_the_load_of_google_ads_keeps_its_watermarks_in_the_state_of_its_asset():
    # The asset state store of Airflow 3.3 as a cache of the watermark of each account (ADR-0038):
    # the task reads and writes that of the asset that it updates, RAW_GOOGLE_ADS, which is a
    # concrete outlet of the task, as the store needs.
    text = GOOGLE_ADS_DAILY.read_text(encoding="utf-8")
    assert decorators(GOOGLE_ADS_DAILY)["load_google_ads"] == [
        "task(task_id='load_google_ads', outlets=[RAW_GOOGLE_ADS], pool=LOAD_POOL)"
    ]
    assert 'cache=context["asset_state_store"][RAW_GOOGLE_ADS]' in text


def test_a_run_of_the_load_of_google_ads_takes_a_portion_of_the_history_from_its_parameters():
    # ADR-0038, "The first load": a parameterized run takes accounts, a start and an end, as runs
    # on an asset have no logical date and backfills of Airflow need a schedule by time. A
    # scheduled run has the defaults, no days, and takes the usual window.
    text = GOOGLE_ADS_DAILY.read_text(encoding="utf-8")
    assert (
        "airflow.sdk",
        ["CronTriggerTimetable", "Param", "dag", "get_current_context", "task"],
    ) in (imports(GOOGLE_ADS_DAILY))
    assert "    params=PARAMS,\n" in text
    tree = ast.parse(text)
    [params] = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "PARAMS"
    ]
    assert isinstance(params, ast.Dict)
    found = {
        ast.literal_eval(key): {k.arg: ast.literal_eval(k.value) for k in value.keywords}
        | {"default": ast.literal_eval(value.args[0])}
        for key, value in zip(params.keys, params.values, strict=True)
    }
    assert set(found) == {"accounts", "window_from", "window_to"}
    assert found["accounts"]["default"] == []
    assert found["accounts"]["items"] == {"type": "string", "pattern": "^[0-9]{10}$"}
    for day in ("window_from", "window_to"):
        assert found[day]["default"] is None
        assert (found[day]["type"], found[day]["format"]) == (["null", "string"], "date")
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert (
        "google_ads.portion_of(params['accounts'], params['window_from'], params['window_to'])"
    ) in calls
    assert any("portion=portion" in call for call in calls if call.startswith("google_ads.load("))


META_ADS_DAILY = DAGS / "agoranomos_meta_ads_daily.py"


def test_the_load_of_meta_imports_dlt_in_its_task_and_no_cosmos():
    found = imports(META_ADS_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_META_ADS"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(META_ADS_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".meta_ads", ".loads"))]


def test_the_load_of_meta_starts_paused_masks_its_secrets_and_keeps_a_token_in_a_variable():
    # A deployment unpauses it once its token and accounts are in place (ADR-0050). The task masks
    # the token and the App Secret of .env, and gives the load the Variables of Airflow, which keep
    # a token that a refresh gave, and mask_secret, with which it masks that token.
    text = META_ADS_DAILY.read_text(encoding="utf-8")
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(ast.parse(text))
        if isinstance(node, ast.keyword)
    }
    assert keywords["is_paused_upon_creation"] == "True"
    assert keywords["max_active_runs"] == "1"
    assert keywords["catchup"] == "False"
    assert "for name in (meta_ads.TOKEN, meta_ads.APP_SECRET):" in text
    assert "mask_secret(os.environ[name].strip())" in text
    assert keywords["variables"] == "Variable"
    assert keywords["mask"] == "mask_secret"
    assert (
        "airflow.sdk",
        ["CronTriggerTimetable", "Param", "Variable", "dag", "get_current_context", "task"],
    ) in imports(META_ADS_DAILY)


def test_the_load_of_meta_runs_before_that_of_google_ads_and_keeps_its_watermarks():
    # 10:07 UTC: after midnight from UTC-10 east, and half an hour before the load of Google Ads,
    # so that the run of the transform after it ends before that load. The asset state store of
    # its asset is the cache of the watermarks (ADR-0038).
    text = META_ADS_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("7 10 * * *", timezone="UTC")' in text
    assert 'CronTriggerTimetable("37 10 * * *"' in GOOGLE_ADS_DAILY.read_text(encoding="utf-8")
    assert decorators(META_ADS_DAILY)["load_meta_ads"] == [
        "task(task_id='load_meta_ads', outlets=[RAW_META_ADS], pool=LOAD_POOL)"
    ]
    assert 'cache=context["asset_state_store"][RAW_META_ADS]' in text
    assets = ASSETS.read_text(encoding="utf-8")
    assert (
        'RAW_META_ADS = Asset("postgres://warehouse-db:5432/warehouse/raw_meta_ads/'
        'insights_campaign")'
    ) in assets


def test_a_run_of_the_load_of_meta_takes_a_portion_of_the_history_from_its_parameters():
    # As for Google Ads, so that C1c of #221 adds the planner alone. An account of Meta is digits.
    text = META_ADS_DAILY.read_text(encoding="utf-8")
    tree = ast.parse(text)
    [params] = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "PARAMS"
    ]
    found = {
        ast.literal_eval(key): {k.arg: ast.literal_eval(k.value) for k in value.keywords}
        | {"default": ast.literal_eval(value.args[0])}
        for key, value in zip(params.keys, params.values, strict=True)
    }
    assert set(found) == {"accounts", "window_from", "window_to"}
    assert found["accounts"]["default"] == []
    assert found["accounts"]["items"] == {"type": "string", "pattern": "^[0-9]{1,20}$"}
    for day in ("window_from", "window_to"):
        assert found[day]["default"] is None
        assert (found[day]["type"], found[day]["format"]) == (["null", "string"], "date")
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert (
        "meta_ads.portion_of(params['accounts'], params['window_from'], params['window_to'])"
    ) in calls
    assert any("portion=portion" in call for call in calls if call.startswith("meta_ads.load("))


TIKTOK_ADS_DAILY = DAGS / "agoranomos_tiktok_ads_daily.py"


def test_the_load_of_tiktok_imports_dlt_in_its_task_and_no_cosmos():
    found = imports(TIKTOK_ADS_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_TIKTOK_ADS"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(TIKTOK_ADS_DAILY.read_text(encoding="utf-8"))
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".tiktok_ads", ".loads"))]


def test_the_load_of_tiktok_starts_paused_and_masks_its_token():
    # A deployment unpauses it once its token and advertisers are in place (ADR-0053). The load
    # masks the token of .env with mask_secret, which the task gives it.
    text = TIKTOK_ADS_DAILY.read_text(encoding="utf-8")
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(ast.parse(text))
        if isinstance(node, ast.keyword)
    }
    assert keywords["is_paused_upon_creation"] == "True"
    assert keywords["max_active_runs"] == "1"
    assert keywords["catchup"] == "False"
    assert keywords["mask"] == "mask_secret"
    assert (
        "airflow.sdk",
        ["CronTriggerTimetable", "Param", "dag", "get_current_context", "task"],
    ) in imports(TIKTOK_ADS_DAILY)
    assert "except tiktok_ads.AdvertisersFailed as failed:" in text
    assert "return outcome.line_of(failed)" in text


def test_the_load_of_tiktok_runs_after_its_data_fix_and_keeps_its_watermarks():
    # 12:17 UTC: after the data fix of TikTok at 12:00 UTC (ADR-0053), and after the loads of Meta
    # and of Google Ads. The asset state store of its asset is the cache of the watermarks.
    text = TIKTOK_ADS_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("17 12 * * *", timezone="UTC")' in text
    assert 'CronTriggerTimetable("37 10 * * *"' in GOOGLE_ADS_DAILY.read_text(encoding="utf-8")
    assert 'CronTriggerTimetable("7 10 * * *"' in META_ADS_DAILY.read_text(encoding="utf-8")
    assert decorators(TIKTOK_ADS_DAILY)["load_tiktok_ads"] == [
        "task(task_id='load_tiktok_ads', outlets=[RAW_TIKTOK_ADS], pool=LOAD_POOL)"
    ]
    assert 'cache=context["asset_state_store"][RAW_TIKTOK_ADS]' in text
    assets = ASSETS.read_text(encoding="utf-8")
    assert "postgres://warehouse-db:5432/warehouse/raw_tiktok_ads/report_campaign_daily" in assets


def test_a_run_of_the_load_of_tiktok_takes_a_portion_of_the_history_from_its_parameters():
    # As for Google Ads and Meta, so that C5c of #225 adds the planner alone. An advertiser of
    # TikTok is digits.
    text = TIKTOK_ADS_DAILY.read_text(encoding="utf-8")
    tree = ast.parse(text)
    [params] = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "PARAMS"
    ]
    found = {
        ast.literal_eval(key): {k.arg: ast.literal_eval(k.value) for k in value.keywords}
        | {"default": ast.literal_eval(value.args[0])}
        for key, value in zip(params.keys, params.values, strict=True)
    }
    assert set(found) == {"accounts", "window_from", "window_to"}
    assert found["accounts"]["default"] == []
    assert found["accounts"]["items"] == {"type": "string", "pattern": "^[0-9]{1,20}$"}
    for day in ("window_from", "window_to"):
        assert found[day]["default"] is None
        assert (found[day]["type"], found[day]["format"]) == (["null", "string"], "date")
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert (
        "tiktok_ads.portion_of(params['accounts'], params['window_from'], params['window_to'])"
    ) in calls
    assert any("portion=portion" in call for call in calls if call.startswith("tiktok_ads.load("))


GA4_DAILY = DAGS / "agoranomos_ga4_daily.py"


def test_the_load_of_ga4_imports_dlt_in_its_task_starts_paused_and_masks_the_key():
    # ADR-0054: a deployment unpauses it once its key and its properties are in place. The task
    # masks the password of the loader and the private key of the service account.
    found = imports(GA4_DAILY)
    assert ("agoranomos_pipelines.assets", ["RAW_GA4"]) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    text = GA4_DAILY.read_text(encoding="utf-8")
    tree = ast.parse(text)
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".ga4", ".loads"))]
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
    }
    assert 'dag_id="agoranomos_ga4_daily",' in text
    assert keywords["is_paused_upon_creation"] == "True"
    assert keywords["max_active_runs"] == "1"
    assert keywords["catchup"] == "False"
    assert keywords["tags"] == "['agoranomos', 'ga4']"
    assert 'mask_secret(loads.credentials()["password"])' in text
    assert 'mask_secret(ga4.key_info()["private_key"])' in text
    assert decorators(GA4_DAILY)["load_ga4"] == ["task(task_id='load_ga4', outlets=[RAW_GA4])"]
    assets = ASSETS.read_text(encoding="utf-8")
    assert (
        'RAW_GA4 = Asset("postgres://warehouse-db:5432/warehouse/raw_ga4/report_sessions_daily")'
    ) in assets


def test_the_load_of_ga4_runs_once_the_daily_data_of_europe_and_asia_is_ready():
    # GA4 gives the daily data of a standard property about 12 hours after its day ends ("[GA4]
    # Data freshness"): at 14:07 UTC, from UTC-2 to UTC+9, after the loads of the ad platforms.
    text = GA4_DAILY.read_text(encoding="utf-8")
    assert 'SCHEDULE = CronTriggerTimetable("7 14 * * *", timezone="UTC")' in text
    for offset in range(-2, 10):
        assert (14 + offset) % 24 >= 12, offset


def test_a_run_of_the_load_of_ga4_takes_a_portion_of_the_history_from_its_parameters():
    # As for Google Ads and Meta, whose planner names the properties accounts. A property is digits.
    tree = ast.parse(GA4_DAILY.read_text(encoding="utf-8"))
    [params] = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "PARAMS"
    ]
    found = {
        ast.literal_eval(key): {k.arg: ast.literal_eval(k.value) for k in value.keywords}
        | {"default": ast.literal_eval(value.args[0])}
        for key, value in zip(params.keys, params.values, strict=True)
    }
    assert set(found) == {"accounts", "window_from", "window_to"}
    assert found["accounts"]["default"] == []
    assert found["accounts"]["items"] == {"type": "string", "pattern": "^[0-9]{1,20}$"}
    for day in ("window_from", "window_to"):
        assert found[day]["default"] is None
        assert (found[day]["type"], found[day]["format"]) == (["null", "string"], "date")
    calls = [ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)]
    assert "ga4.portion_of(params['accounts'], params['window_from'], params['window_to'])" in calls
    assert "ga4.load(context['dag_run'].run_after, portion=portion)" in calls


GOOGLE_ADS_HISTORY = DAGS / "agoranomos_google_ads_history.py"


def test_the_history_of_google_ads_plans_a_portion_after_each_transform_that_succeeded():
    # ADR-0038: the portions start one by one after a run of the transform that succeeded, whose
    # last task updates TRANSFORMED; a portion is a run of the load of Google Ads with its
    # parameters, which the plan gives, and which starts nothing while a run of the load is
    # queued or running. The DAG starts paused, as the load does, and imports dlt in its task.
    text = GOOGLE_ADS_HISTORY.read_text(encoding="utf-8")
    found = imports(GOOGLE_ADS_HISTORY)
    assert ("agoranomos_pipelines.assets", ["TRANSFORMED"]) in found
    assert (
        "airflow.providers.standard.operators.trigger_dagrun",
        ["TriggerDagRunOperator"],
    ) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(text)
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [m for m in top if m.split(".")[0] == "dlt" or m.endswith((".google_ads", ".loads"))]
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
    }
    assert keywords["schedule"] == "TRANSFORMED"
    assert keywords["max_active_runs"] == "1"
    assert keywords["is_paused_upon_creation"] == "True"
    assert keywords["catchup"] == "False"
    assert keywords["trigger_dag_id"] == "LOAD"
    assert 'LOAD = "agoranomos_google_ads_daily"' in text
    assert keywords["conf"] == "plan()"
    assert keywords["fail_when_dag_is_paused"] == "True"
    assert keywords["openlineage_inject_parent_info"] == "False"
    assert decorators(GOOGLE_ADS_HISTORY)["plan"] == ["task.short_circuit(task_id='plan')"]
    assert 'context["ti"].get_dr_count(dag_id=LOAD, states=["queued", "running"])' in text
    assert 'google_ads.plan(context["dag_run"].run_after)' in text
    assert "return None if portion is None else portion.conf()" in text
    assets = ASSETS.read_text(encoding="utf-8")
    assert 'TRANSFORMED = Asset("agoranomos_transformed")' in assets


META_ADS_HISTORY = DAGS / "agoranomos_meta_ads_history.py"


def test_the_history_of_meta_plans_a_portion_after_each_transform_that_succeeded():
    # As the history of Google Ads, with the planner that both share (history.py): a portion is a
    # run of the load of Meta with its parameters, which starts nothing while a run of that load is
    # queued or running. The DAG starts paused and imports dlt in its task only.
    text = META_ADS_HISTORY.read_text(encoding="utf-8")
    found = imports(META_ADS_HISTORY)
    assert ("agoranomos_pipelines.assets", ["TRANSFORMED"]) in found
    assert (
        "airflow.providers.standard.operators.trigger_dagrun",
        ["TriggerDagRunOperator"],
    ) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(text)
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [
        m
        for m in top
        if m.split(".")[0] == "dlt" or m.endswith((".meta_ads", ".loads", ".history"))
    ]
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
    }
    assert 'dag_id="agoranomos_meta_ads_history",' in text
    assert keywords["schedule"] == "TRANSFORMED"
    assert keywords["max_active_runs"] == "1"
    assert keywords["is_paused_upon_creation"] == "True"
    assert keywords["catchup"] == "False"
    assert keywords["trigger_dag_id"] == "LOAD"
    assert 'LOAD = "agoranomos_meta_ads_daily"' in text
    assert keywords["conf"] == "plan()"
    assert keywords["fail_when_dag_is_paused"] == "True"
    assert keywords["openlineage_inject_parent_info"] == "False"
    assert keywords["tags"] == "['agoranomos', 'meta_ads']"
    assert decorators(META_ADS_HISTORY)["plan"] == ["task.short_circuit(task_id='plan')"]
    assert 'context["ti"].get_dr_count(dag_id=LOAD, states=["queued", "running"])' in text
    assert 'meta_ads.plan(context["dag_run"].run_after)' in text
    assert "return None if portion is None else portion.conf()" in text
    # The plan reads the warehouse as loader, and no secret of Meta.
    assert 'mask_secret(loads.credentials()["password"])' in text
    assert "TOKEN" not in text


def test_the_two_histories_have_the_same_shape():
    # One planner, two DAGs that differ only in their platform: their schedule, their runs and
    # their timeouts are the same.
    def settings(path):
        return {
            node.arg: ast.unparse(node.value)
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
            if isinstance(node, ast.keyword)
            and node.arg not in ("dag_id", "tags", "trigger_dag_id")
        }

    assert settings(GOOGLE_ADS_HISTORY) == settings(META_ADS_HISTORY)


TIKTOK_ADS_HISTORY = DAGS / "agoranomos_tiktok_ads_history.py"


def test_the_history_of_tiktok_plans_a_portion_after_each_transform_that_succeeded():
    # As the histories of Google Ads and of Meta, with the planner that they share (history.py):
    # a portion is a run of the load of TikTok with its parameters, which starts nothing while a
    # run of that load is queued or running. The DAG starts paused and imports dlt in its task
    # only.
    text = TIKTOK_ADS_HISTORY.read_text(encoding="utf-8")
    found = imports(TIKTOK_ADS_HISTORY)
    assert ("agoranomos_pipelines.assets", ["TRANSFORMED"]) in found
    assert (
        "airflow.providers.standard.operators.trigger_dagrun",
        ["TriggerDagRunOperator"],
    ) in found
    assert [module for module, _ in found if module.split(".")[0] == "cosmos"] == []
    tree = ast.parse(text)
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [
        m
        for m in top
        if m.split(".")[0] == "dlt" or m.endswith((".tiktok_ads", ".loads", ".history"))
    ]
    keywords = {
        node.arg: ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
    }
    assert 'dag_id="agoranomos_tiktok_ads_history",' in text
    assert keywords["schedule"] == "TRANSFORMED"
    assert keywords["trigger_dag_id"] == "LOAD"
    assert 'LOAD = "agoranomos_tiktok_ads_daily"' in text
    assert keywords["conf"] == "plan()"
    assert keywords["tags"] == "['agoranomos', 'tiktok_ads']"
    assert decorators(TIKTOK_ADS_HISTORY)["plan"] == ["task.short_circuit(task_id='plan')"]
    assert 'context["ti"].get_dr_count(dag_id=LOAD, states=["queued", "running"])' in text
    assert 'tiktok_ads.plan(context["dag_run"].run_after)' in text
    assert "return None if portion is None else portion.conf()" in text
    # The plan reads the warehouse as loader, and no secret of TikTok.
    assert 'mask_secret(loads.credentials()["password"])' in text
    assert "TOKEN" not in text


def test_the_history_of_tiktok_has_the_shape_of_the_other_two():
    # One planner, three DAGs that differ only in their platform: their schedule, their runs, their
    # pause at creation and their timeouts are the same.
    def settings(path):
        return {
            node.arg: ast.unparse(node.value)
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
            if isinstance(node, ast.keyword)
            and node.arg not in ("dag_id", "tags", "trigger_dag_id")
        }

    assert settings(TIKTOK_ADS_HISTORY) == settings(META_ADS_HISTORY)
    assert settings(TIKTOK_ADS_HISTORY)["is_paused_upon_creation"] == "True"


GA4_HISTORY = DAGS / "agoranomos_ga4_history.py"


def test_the_history_of_ga4_plans_as_those_of_the_ad_platforms():
    # The same planner (history.py), with the load of GA4: the same schedule, runs and timeouts as
    # the history of Meta, and no secret of GA4 in the plan.
    text = GA4_HISTORY.read_text(encoding="utf-8")
    found = imports(GA4_HISTORY)
    assert ("agoranomos_pipelines.assets", ["TRANSFORMED"]) in found
    tree = ast.parse(text)
    top = [
        node.module if isinstance(node, ast.ImportFrom) else node.names[0].name
        for node in tree.body
        if isinstance(node, (ast.Import, ast.ImportFrom))
    ]
    assert not [
        m for m in top if m.split(".")[0] == "dlt" or m.endswith((".ga4", ".loads", ".history"))
    ]
    assert 'dag_id="agoranomos_ga4_history",' in text
    assert 'LOAD = "agoranomos_ga4_daily"' in text
    assert 'ga4.plan(context["dag_run"].run_after)' in text
    assert "key_info" not in text
    assert decorators(GA4_HISTORY)["plan"] == ["task.short_circuit(task_id='plan')"]

    def settings(path):
        return {
            node.arg: ast.unparse(node.value)
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
            if isinstance(node, ast.keyword)
            and node.arg not in ("dag_id", "tags", "trigger_dag_id")
        }

    assert settings(GA4_HISTORY) == settings(META_ADS_HISTORY)
    assert 'tags=["agoranomos", "ga4"]' in text


TEN_MINUTES = "timedelta(minutes=10)"


@pytest.mark.parametrize(
    ("name", "retry_delay", "max_retry_delay", "execution_timeout", "dagrun_timeout"),
    [
        ("agoranomos_demo_history.py", "timedelta(minutes=1)", None, TEN_MINUTES, "hours=1"),
        ("agoranomos_demo_daily.py", "timedelta(minutes=1)", None, TEN_MINUTES, "hours=1"),
        ("agoranomos_ecb_daily.py", "timedelta(minutes=5)", TEN_MINUTES, TEN_MINUTES, "hours=1"),
        (
            "agoranomos_bank_of_italy_daily.py",
            "timedelta(minutes=5)",
            TEN_MINUTES,
            "timedelta(minutes=30)",
            "hours=2",
        ),
        (
            "agoranomos_google_ads_daily.py",
            TEN_MINUTES,
            "timedelta(minutes=20)",
            "timedelta(hours=2)",
            "hours=7",
        ),
        (
            "agoranomos_meta_ads_daily.py",
            TEN_MINUTES,
            "timedelta(minutes=20)",
            "timedelta(hours=2)",
            "hours=7",
        ),
        (
            "agoranomos_tiktok_ads_daily.py",
            TEN_MINUTES,
            "timedelta(minutes=20)",
            "timedelta(hours=2)",
            "hours=7",
        ),
        (
            "agoranomos_ga4_daily.py",
            TEN_MINUTES,
            "timedelta(minutes=20)",
            "timedelta(hours=2)",
            "hours=7",
        ),
        (
            "agoranomos_nbk_daily.py",
            "timedelta(minutes=5)",
            TEN_MINUTES,
            "timedelta(hours=1)",
            "hours=4",
        ),
    ],
)
def test_the_loads_retry_with_a_growing_wait_and_end_within_their_timeout(
    name, retry_delay, max_retry_delay, execution_timeout, dagrun_timeout
):
    # ADR-0039: the DAGs of the loads retry with an exponential backoff, also after a new column
    # waited past the lock timeout of loader for a run of the transform (ADR-0046), and a run ends
    # within its timeout, an hour, and for Google Ads, whose load of many accounts, or whose window
    # after a long stop, takes long, its three tries of two hours and the waits between them, and
    # for the Bank of Italy, whose history is about 800 requests at one a second, its three tries
    # of half an hour and their waits within two hours, so that a load never lives longer: the
    # cleanup of the rows of a load that did not end is to wait at least that long. Airflow 3.4.0
    # takes a multiplier for the backoff, and the DAGs give it as a number.
    keywords = {
        node.arg: node.value
        for node in ast.walk(ast.parse((DAGS / name).read_text(encoding="utf-8")))
        if isinstance(node, ast.keyword)
    }
    assert ast.unparse(keywords["dagrun_timeout"]) == f"timedelta({dagrun_timeout})"
    arguments = keywords["default_args"]
    assert isinstance(arguments, ast.Dict)
    found = {
        ast.literal_eval(key): ast.unparse(value)
        for key, value in zip(arguments.keys, arguments.values, strict=True)
    }
    assert found["retries"] == "2"
    assert found["retry_exponential_backoff"] == "2.0"
    assert found["retry_delay"] == retry_delay
    assert found.get("max_retry_delay") == max_retry_delay
    assert found["execution_timeout"] == execution_timeout
