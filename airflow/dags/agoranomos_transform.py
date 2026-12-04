"""The transform of agoranomos: the settings of the model, and then dbt builds the model of
advertising statistics.

agoranomos_transform first loads the settings of the model of the deployment, the files of
extensions/model, and the clients of the demo into raw_settings, as the loader role (ADR-0024): a
mistake in a file fails that task with one line that names the file and the entry, nothing is
written, and no task of dbt runs. Then one task pins the finished loads of every source into
core.loads (ADR-0046), and the run reads those and no other: a load that ends while the run runs,
between two of its tasks of dbt, waits for the next run. Then it runs the dbt project through
Cosmos, as the transformer role: the seeds, the staging models of each platform, the steps that the
platforms share, the dimensions of the core with the snapshots of the versions of the entities
(ADR-0036), and the marts, each built with its tests in one task, dbt build (ADR-0025, ADR-0028),
and the views of the Ops collection. A failed critical test stops the models that read
it, and the marts keep their data. Before them, one task builds the tables of elementary in the
schema ops, into which the hooks of elementary in every task of dbt write the results of its models
and tests (ADR-0029). Once every task of dbt has succeeded, the task accept marks as accepted in
core.loads, as transformer, the loads that the run read, but those of the accounts that the checks
of the run held in quarantine, and then the task transformed updates the asset TRANSFORMED, after
which the histories of Google Ads, of Meta and of TikTok take their next portions
(agoranomos_google_ads_history, agoranomos_meta_ads_history, agoranomos_tiktok_ads_history,
ADR-0038), while the task clean_raw deletes, as loader, the rows of the accepted loads from the raw
layer, and those of a load that did not end and began more than a day ago (ADR-0035, ADR-0046,
agoranomos_pipelines/acceptance.py). A run with a failed or a skipped task of dbt accepts nothing
and cleans nothing, and the next run reads its loads again. The DAG runs when each of the five
platforms of the demo has loaded since its last run, each load updating the asset of its main table,
after each load of the rates of the ECB, and after each load of Google Ads (ADR-0032, ADR-0039), the
loads of its short cycle of the current day among them, which update an asset of their own
(agoranomos_google_ads_intraday, ADR-0051), and after each load of the short cycle of the demo
(agoranomos_demo_intraday), one run at a time: a run takes the events of the loads that ended while
the run before it ran. A load of the kind intraday is pinned, read, accepted and
cleaned like any load: a day that only such a load took is partial in the core, and a whole load of
the day replaces it, whatever their load IDs. A repeat is safe: the settings are loaded again, dbt
rebuilds the models, and the acceptance and the cleanup find what is left to do. The DAG starts
unpaused, unlike the loads: it asks no one outside the stack and runs only after a load, so it
waits until a load is unpaused, and a deployment never has to unpause it. Until v0.7.0 it was
agoranomos_demo_transform, whose runs Airflow keeps, stale and paused (airflow-init in
compose.yaml): the Ops collection groups the runs of dbt by the run of Airflow, so it shows the
runs of both, and demo-init counts a run of either after the history of the demo. The file
defines the DAG only on the image of this release (on_the_image_of_this_release, below), so that
the stack of v0.6.0, which reads this file from the checkout between git checkout and
./agoranomos up, never creates it.

Cosmos renders its tasks from the manifest that metadata-export writes on every start (ADR-0027),
so a change of the dbt project reaches the DAG at the next ./agoranomos up; its tasks of dbt run at
most two at a time, in the pool dbt.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

from agoranomos_pipelines.assets import LOADED, TRANSFORMED
from airflow.sdk import dag, task
from airflow.sdk.log import mask_secret
from cosmos import (
    DbtRunLocalOperator,
    DbtRunOperationLocalOperator,
    DbtTaskGroup,
    ExecutionConfig,
    ExecutionMode,
    InvocationMode,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
    TestIndirectSelection,
)

from airflow import __version__ as AIRFLOW_VERSION

DBT_PROJECT = Path("/opt/agoranomos/dbt")
# dbt has a virtual environment of its own in the image (airflow/Dockerfile).
DBT_EXECUTABLE = "/opt/airflow/dbt_venv/bin/dbt"
# The manifest of the dbt project, which metadata-export writes on every start into a volume that
# the Airflow services mount read-only (ADR-0027): Cosmos renders the tasks from it, without dbt ls.
DBT_MANIFEST = Path("/opt/agoranomos/manifest/manifest.json")
# The pool of the tasks of dbt, which airflow-init sets on every start: at most two processes of dbt
# share the memory of the container that runs the tasks (ADR-0027).
DBT_POOL = "dbt"
# The models of the package elementary (ADR-0029): one task builds them, before the tasks of dbt,
# and the task group leaves them out.
ELEMENTARY = ["package:elementary"]
# The DAG and the run of Airflow, which elementary records with each run of dbt, from these names
# of its own, so that the Ops collection can group the runs of dbt of one run of the transform.
JOB_ENV = {"DBT_JOB_ID": "{{ dag.dag_id }}", "DBT_JOB_RUN_ID": "{{ run_id }}"}
START = datetime(2026, 1, 1, tzinfo=UTC)
PROFILE = ProfileConfig(
    profile_name="agoranomos",
    target_name="prod",
    profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
)


@dag(
    dag_id="agoranomos_transform",
    schedule=LOADED,
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args={
        # A failed dbt test does not pass on a retry: it found data to fix. Nor does a mistake in
        # a settings file.
        "retries": 0,
        # A dbt task takes seconds. The timeout ends one that hangs: Cosmos interrupts its dbt
        # process, and dbt then ends its queries in PostgreSQL. A statement that waits on a lock
        # fails sooner, at the lock timeout of the transformer role (warehouse.sql).
        "execution_timeout": timedelta(minutes=10),
    },
    # A new deployment and one that updates from agoranomos_demo_transform, which a person or
    # demo-init unpaused, both find it unpaused: Airflow would otherwise pause a new DAG
    # (AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION in compose.yaml). A pause that a person makes
    # later stays.
    is_paused_upon_creation=False,
    tags=["agoranomos"],
    doc_md=__doc__,
)
def agoranomos_transform():
    @task(task_id="load_settings")
    def load_settings() -> None:
        # dlt is imported here and not at the top: the DAG processor parses this file often.
        from agoranomos_pipelines.settings import source

        # Should anything write the password of the loader into the log, Airflow shows ***.
        mask_secret(source.credentials()["password"])
        # The settings of the deployment, extensions/model/*.toml, and the clients of the demo;
        # a mistake in a file fails this task, and the tasks of dbt after it do not run.
        source.load()

    # The pin (ADR-0046): dbt run-operation pin_loads copies the rows of the journal of every
    # finished load into core.loads, which the staging models read the loads by, and creates the
    # partitions of the facts for the months of the pinned windows, outside any model. It runs once
    # in a run, before every other task of dbt, as a pin in on-run-start would run in each of them,
    # one call of dbt for each node (ADR-0028): a load that ended between two would reach the second
    # and not the first. A failed pin stops the run before dbt reads anything, and a repeat pins
    # what it had not.
    pin = DbtRunOperationLocalOperator(
        task_id="pin",
        macro_name="pin_loads",
        project_dir=DBT_PROJECT,
        profile_config=PROFILE,
        dbt_executable_path=DBT_EXECUTABLE,
        invocation_mode=InvocationMode.SUBPROCESS,
        install_deps=False,
        # The run of Airflow, without which the macro refuses to pin: dbt by hand does not pin.
        env=JOB_ENV,
        # A pin writes no data of the model: no asset event.
        emit_datasets=False,
        pool=DBT_POOL,
    )

    # The tables of elementary: its incremental ones keep their rows, and the post-hooks of those of
    # the artifacts of the project write its models and tests once a run. Built before the other
    # tasks of dbt, so that the hooks of the first run find them; until they exist, the hooks write
    # nothing. The image holds the packages (airflow/Dockerfile): no dbt deps.
    elementary = DbtRunLocalOperator(
        task_id="elementary",
        project_dir=DBT_PROJECT,
        profile_config=PROFILE,
        dbt_executable_path=DBT_EXECUTABLE,
        invocation_mode=InvocationMode.SUBPROCESS,
        install_deps=False,
        select=ELEMENTARY,
        env=JOB_ENV,
        # Its tables are no data of the model: no asset event, which Airflow would log as one of
        # an asset that no DAG declares.
        emit_datasets=False,
        pool=DBT_POOL,
    )

    # Cosmos renders the tasks from the manifest of the project, without dbt ls; the DAG still has a
    # file of its own, so that a missing or broken manifest, which fails the import of this file,
    # cannot break the import of the other DAGs.
    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT, manifest_path=DBT_MANIFEST, install_dbt_deps=False
        ),
        profile_config=PROFILE,
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path=DBT_EXECUTABLE,
            # A test of two nodes, such as a relationships test of a model against a seed, runs
            # only in the task of the node that depends on the other, so after both, and its
            # failure stops the models below that node. By default (eager), the task of either
            # node would run it, on a first run also before the other exists. The dbt project names
            # such a dependency where no ref makes it, and tests/unit/test_dbt_project.py checks it.
            test_indirect_selection=TestIndirectSelection.BUILDABLE,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            # Each model and each seed is one task, dbt build, which builds it and then runs its
            # tests: a failed one fails the task and stops the models that read it. One process of
            # dbt for each node, instead of one for the node and one for its tests, halves the
            # processes of a run (ADR-0028).
            test_behavior=TestBehavior.BUILD,
            exclude=ELEMENTARY,
        ),
        operator_args={"env": JOB_ENV},
        # Only the tasks of dbt go into its pool.
        default_args={"pool": DBT_POOL},
    )

    # Once every task of dbt has succeeded, the default rule all_success, which a failed or a
    # skipped task of dbt stops: the core accepts what the run read, as transformer, by load and
    # account, but the accounts that the checks of the run held (ADR-0046). One statement, so a
    # retry finds what is left; it waits for no lock but those of the rows of core.loads.
    @task(task_id="accept", retries=2, retry_delay=timedelta(minutes=1))
    def accept() -> dict[str, int]:
        from agoranomos_pipelines import acceptance

        return acceptance.accept()

    # Then the rows of the accepted loads leave the raw layer, as loader, the owner of raw, table by
    # table, each in a transaction of its own, so a retry finds what is left (ADR-0046). The first
    # cleanup after an update can have much to delete, so it may take longer than a task of dbt.
    @task(
        task_id="clean_raw",
        retries=2,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=30),
    )
    def clean_raw() -> dict[str, int]:
        from agoranomos_pipelines import acceptance

        return acceptance.clean_raw()

    # Once the core has accepted the loads of the run: its event of TRANSFORMED tells the history
    # of Google Ads that the loads of the pin are in the core (ADR-0038). A run with a failed task
    # ends without it. The cleanup goes on beside it, and a load that the event starts writes
    # beside the cleanup, which takes only the rows of accepted loads.
    @task(task_id="transformed", outlets=[TRANSFORMED])
    def transformed() -> None:
        pass

    # Every task of dbt comes after the settings, the pin and the tables of elementary, and the
    # acceptance after every task of dbt.
    accepted = accept()
    load_settings() >> pin >> elementary >> dbt >> accepted >> transformed()
    accepted >> clean_raw()


# The guard of the update from v0.6.0, the one release that this one updates from (ADR-0059).
# Between git checkout and ./agoranomos up the stack of v0.6.0 still runs, and its DAG processor
# reads this file from the checkout. Without the guard it would create agoranomos_transform there,
# unpaused, and the next event of a load would start it on the image of v0.6.0, whose Airflow,
# Cosmos and manifest are those of v0.6.0: the run fails, or up cuts it off, and the alert of a
# failed run goes. The image of v0.6.0 runs Airflow 3.3.2 and that of this release 3.4.0
# (airflow/Dockerfile), so the file defines the DAG from Airflow 3.4 on only, which the stack of
# v0.6.0 cannot have. A load that ends while the update waits starts no run there, and the first
# run of the new stack pins it. v0.8.0, which updates from v0.7.0 only, removes the guard;
# tests/unit/test_dag_files.py checks it against the image of the checkout.
FIRST_AIRFLOW = (3, 4)


def on_the_image_of_this_release(version: str) -> bool:
    """Whether a version of Airflow is that of the image of this release or a later one."""
    match = re.match(r"(\d+)\.(\d+)", version)
    return match is not None and (int(match[1]), int(match[2])) >= FIRST_AIRFLOW


if on_the_image_of_this_release(AIRFLOW_VERSION):
    agoranomos_transform()
