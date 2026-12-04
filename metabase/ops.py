"""The Ops collection of agoranomos: a dashboard about the pipeline itself, which metabase-init
keeps in the collection agoranomos / Ops as the code says, on every start, with or without the demo
(content.py, ADR-0018, ADR-0029).

Its questions are native SQL on the views of the schema ops that the transform builds
(dbt/models/ops): the accounts that the checks of the last run kept out of the core (ADR-0035), the
last load of each account, the runs of the transform with their models and tests, as the hooks of
elementary record them, the size of the tables of the warehouse, how far back the loads of each
account reach, with the portions of its history (ADR-0038), and how much the platforms change the
days that the loads replace, by the age of the day (ADR-0036); and on the tables of ops that the DAG
of maintenance fills and the transform creates (ADR-0039): the disk, the steps of the maintenance,
and the monthly comparison of the core with the totals of the platforms.
Metabase reads them as metabase_reader, which may read these views and tables and no table of
elementary. The connection shows only the schema marts in Metabase, and a native question reads any
schema that its role may read. On a new warehouse, until the first run of the transform has built
them, the questions show the error of PostgreSQL that the relation does not exist. Once a run has
made the tables of elementary, marts-init builds the views and tables of ops on every start, before
metabase-init, so that a view or a column that a release adds is there from the start of the
release (marts_init.py).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import content

OPS_KEY = "ops"
OPS_NAME = "Ops"
OPS_DESCRIPTION = (
    "The pipeline of agoranomos itself: the accounts in quarantine, the loads of each account, the "
    "age of the rates, the runs of the transform with their models and tests, the size of the "
    "warehouse, the disk, the maintenance of the core, the history of each account, and how much "
    "the platforms change recent days."
)
PIPELINE = "pipeline"
PIPELINE_NAME = "Pipeline health"
PIPELINE_DESCRIPTION = (
    "The state of the pipeline: which accounts the last run of the transform kept out of the core "
    "and why, when each account was last loaded, how old the rates are, how the last runs of the "
    "transform went, which models failed and which tests warned or failed, the largest tables of "
    "the warehouse, the free disk, what the daily maintenance did, how the core compares with the "
    "totals of the platforms, how far back the loads of each account reach, and up to which age "
    "the platforms still change the numbers of a day."
)

# The types that Metabase 0.64.1 gives the columns of the answers, and the semantic types that it
# gives some of them by their names, each time that it computes their metadata (read on the stand
# in October 2026): the views of ops fix the types of their columns, and a sum or a rounded number
# is numeric in PostgreSQL.
TEXT = ("type/Text", "text")
VARCHAR = ("type/Text", "varchar")
COUNT = ("type/BigInteger", "int8")
INTEGER = ("type/Integer", "int4")
NUMBER = ("type/Decimal", "numeric")
MOMENT = ("type/DateTimeWithLocalTZ", "timestamptz")
BOOLEAN = ("type/Boolean", "bool")
COLUMN_TYPES = {
    "accounts": COUNT,
    "models": COUNT,
    "tests": COUNT,
    "megabytes": NUMBER,
    "platform": TEXT,
    "account_id": VARCHAR,
    "last_day_loaded": ("type/Date", "date"),
    "last_loaded_at": MOMENT,
    "hours_since_load": NUMBER,
    "loads": COUNT,
    "last_intraday_at": MOMENT,
    "hours_since_intraday": NUMBER,
    "is_in_settings": BOOLEAN,
    "rate_source": TEXT,
    "reporting_currency": TEXT,
    "last_rate_date": ("type/Date", "date"),
    "business_days_since_rate": INTEGER,
    "is_late": BOOLEAN,
    "is_in_use": BOOLEAN,
    "first_day_without_rate": ("type/Date", "date"),
    "days_without_rate": INTEGER,
    "started_at": MOMENT,
    "minutes": NUMBER,
    "node_name": TEXT,
    "seconds": NUMBER,
    "resource_type": VARCHAR,
    "message": TEXT,
    "model_name": VARCHAR,
    "column_name": VARCHAR,
    "test_type": VARCHAR,
    "severity": TEXT,
    "status": VARCHAR,
    "runs": COUNT,
    "most_rows": COUNT,
    "last_run_at": MOMENT,
    "schema_name": TEXT,
    "table_name": TEXT,
    "estimated_rows": COUNT,
    "reason": TEXT,
    "since": MOMENT,
    "detail": TEXT,
    "gigabytes": NUMBER,
    "measured_at": MOMENT,
    "free_gigabytes": NUMBER,
    "disk_gigabytes": NUMBER,
    "warehouse_megabytes": NUMBER,
    "window_megabytes": NUMBER,
    "window_free_megabytes": NUMBER,
    "finished_at": MOMENT,
    "task": TEXT,
    "target": TEXT,
    "rows_deleted": COUNT,
    "checked_at": MOMENT,
    "days": COUNT,
    "days_differing": COUNT,
    "platform_spend": NUMBER,
    "core_spend": NUMBER,
    "platform_clicks": COUNT,
    "core_clicks": COUNT,
    "platform_impressions": COUNT,
    "core_impressions": COUNT,
    "first_day_loaded": ("type/Date", "date"),
    "portions": COUNT,
    "last_portion_at": MOMENT,
    "age_days": INTEGER,
    "series_name": TEXT,
    "pct_of_day": NUMBER,
}
SEMANTIC_TYPES = {
    "started_at": "type/CreationTimestamp",
    "resource_type": "type/Category",
    "test_type": "type/Category",
    "status": "type/Category",
    "rate_source": "type/Source",
}
# The titles of the columns: the views of ops have no display names in Metabase, whose metadata of
# the code covers the marts only (metadata.py).
TITLES = {
    "accounts": "Accounts",
    "models": "Models",
    "tests": "Tests",
    "megabytes": "Size, MB",
    "platform": "Platform",
    "account_id": "Account ID",
    "last_day_loaded": "Last Day Loaded",
    "last_loaded_at": "Last Load",
    "hours_since_load": "Hours Since Load",
    "loads": "Loads",
    "last_intraday_at": "Last Load of Today",
    "hours_since_intraday": "Hours Since Load of Today",
    "is_in_settings": "In the Settings",
    "rate_source": "Source",
    "reporting_currency": "Into",
    "last_rate_date": "Last Rate",
    "business_days_since_rate": "Business Days Since",
    "is_late": "Late",
    "is_in_use": "In Use",
    "first_day_without_rate": "First Day Without a Rate",
    "days_without_rate": "Days Without a Rate",
    "started_at": "Started",
    "minutes": "Minutes",
    "node_name": "Node",
    "seconds": "Seconds",
    "resource_type": "Type",
    "message": "Message",
    "model_name": "Model",
    "column_name": "Column",
    "test_type": "Test",
    "severity": "Severity",
    "status": "Status",
    "runs": "Runs",
    "most_rows": "Most Rows Found",
    "last_run_at": "Last Run",
    "schema_name": "Schema",
    "table_name": "Table",
    "estimated_rows": "Rows (Estimate)",
    "reason": "Reason",
    "since": "In Quarantine Since",
    "detail": "What the Check Found",
    "gigabytes": "Free, GB",
    "measured_at": "Measured",
    "free_gigabytes": "Free, GB",
    "disk_gigabytes": "Disk, GB",
    "warehouse_megabytes": "Warehouse, MB",
    "window_megabytes": "Window of Restatements, MB",
    "window_free_megabytes": "Free in the Window, MB (Estimate)",
    "finished_at": "Ended",
    "task": "Task",
    "target": "Table",
    "rows_deleted": "Rows Deleted",
    "checked_at": "Compared",
    "days": "Days",
    "days_differing": "Days That Differ",
    "platform_spend": "Spend, Platform",
    "core_spend": "Spend, Core",
    "platform_clicks": "Clicks, Platform",
    "core_clicks": "Clicks, Core",
    "platform_impressions": "Impressions, Platform",
    "core_impressions": "Impressions, Core",
    "first_day_loaded": "First Day Loaded",
    "portions": "Portions of History",
    "last_portion_at": "Last Portion",
    "age_days": "Age of the Day (Days)",
    "series_name": "Series",
    "pct_of_day": "Share, %",
}
# The columns shown with one decimal; the others as Metabase shows them.
ONE_DECIMAL = frozenset(
    {
        "megabytes",
        "hours_since_load",
        "hours_since_intraday",
        "minutes",
        "seconds",
        "gigabytes",
        "free_gigabytes",
        "disk_gigabytes",
        "warehouse_megabytes",
        "window_megabytes",
        "window_free_megabytes",
    }
)
# An account is late when its last load is older than this, in hours: the daily load runs once a
# day, so a day and a half leaves room for a run that took long or was retried. An account that the
# settings of the model do not name, as one taken out of extensions/model/clients.toml, is never
# late: its platform no longer loads it, and ops.ops_loads keeps its last load for good. A source of
# the rates, which the settings do not name, counts, as does the alert of late accounts of the
# watcher (agoranomos_pipelines/watcher.py).
LATE_HOURS = 36
IN_SETTINGS = "is_in_settings IS NOT FALSE"
# The last run of the transform: the run of Airflow whose last node ended last.
LAST_RUN = (
    "WITH last_run AS (",
    "    SELECT airflow_run_id",
    "    FROM ops.ops_transform_nodes",
    "    WHERE airflow_run_id IS NOT NULL",
    "    GROUP BY airflow_run_id",
    "    ORDER BY max(completed_at) DESC NULLS LAST",
    "    LIMIT 1",
    ")",
)
IN_LAST_RUN = "airflow_run_id = (SELECT airflow_run_id FROM last_run)"


def sql(*lines: str) -> str:
    return "\n".join(lines)


# The questions of the dashboard, in the order of its cards, with their place on its grid of 24
# columns. key is the key of a question in the package, which the registry of the content keeps,
# and columns are the columns of the answer, in their order. The descriptions say what each counts,
# as facts for people and AI clients.
QUESTIONS: tuple[dict[str, Any], ...] = (
    {
        "key": "late-accounts",
        "name": "Late accounts",
        "description": (
            f"How many accounts of the platforms were last loaded more than {LATE_HOURS} hours "
            "ago, as the record of the loads says, of those that the settings of the model name "
            "and of the sources of the rates."
        ),
        "display": "scalar",
        "columns": ("accounts",),
        "query": sql(
            "SELECT count(*) AS accounts",
            "FROM ops.ops_loads",
            f"WHERE hours_since_load > {LATE_HOURS}",
            f"    AND {IN_SETTINGS}",
        ),
        "layout": {"row": 0, "col": 0, "size_x": 6, "size_y": 3},
    },
    {
        "key": "failed-models",
        "name": "Failed models",
        "description": (
            "How many models, seeds and snapshots of the dbt project failed in the last run of the "
            "transform."
        ),
        "display": "scalar",
        "columns": ("models",),
        "query": sql(
            *LAST_RUN,
            "SELECT count(*) AS models",
            "FROM ops.ops_transform_nodes",
            f"WHERE {IN_LAST_RUN}",
            "    AND resource_type IN ('model', 'seed', 'snapshot')",
            "    AND status = 'error'",
        ),
        "layout": {"row": 0, "col": 6, "size_x": 6, "size_y": 3},
    },
    {
        "key": "problem-tests",
        "name": "Failed or warned tests",
        "description": (
            "How many tests of the dbt project warned, failed or ended in an error in the last run "
            "of the transform."
        ),
        "display": "scalar",
        "columns": ("tests",),
        "query": sql(
            *LAST_RUN,
            "SELECT count(*) AS tests",
            "FROM ops.ops_transform_nodes",
            f"WHERE {IN_LAST_RUN}",
            "    AND resource_type = 'test'",
            "    AND status IN ('warn', 'fail', 'error')",
        ),
        "layout": {"row": 0, "col": 12, "size_x": 6, "size_y": 3},
    },
    {
        "key": "warehouse-size",
        "name": "Warehouse, MB",
        "description": "The megabytes that the tables of the warehouse take, with their indexes.",
        "display": "scalar",
        "columns": ("megabytes",),
        "query": sql(
            "SELECT round(sum(total_bytes) / 1048576.0, 1) AS megabytes",
            "FROM ops.ops_warehouse_tables",
        ),
        "layout": {"row": 0, "col": 18, "size_x": 6, "size_y": 3},
    },
    {
        "key": "quarantine",
        "name": "Accounts in quarantine",
        "description": (
            "The accounts that the last run of the transform kept out of the core, by the reason "
            "of the check that each failed, since when, and what the check found: the core keeps "
            "their data as it was until a load of the account passes the checks. A load of the "
            "history that the checks hold is loaded once more, and when that load is held too, "
            "the account waits for a person: read the reason and the detail, and for "
            "totals_differ, platform_totals_tolerance of dbt/dbt_project.yml is the share by "
            "which the campaigns may differ from the totals of the account."
        ),
        "display": "table",
        "columns": ("platform", "account_id", "reason", "since", "detail"),
        "query": sql(
            "SELECT platform, account_id, reason, since, detail",
            "FROM ops.ops_quarantine",
            "ORDER BY since DESC NULLS FIRST, platform, account_id, reason",
        ),
        "layout": {"row": 3, "col": 0, "size_x": 24, "size_y": 5},
    },
    {
        "key": "loads",
        "name": "Last load of each account",
        "description": (
            "The last day that a whole load took for each account of each platform, in the time "
            "zone of the account, when that load ran, how many hours ago, when the last load of "
            "the short cycle of the current day ran and how many hours ago, empty for an account "
            "without one, and whether the settings of the model name the account: those that they "
            "do not name come last and are never late."
        ),
        "display": "table",
        "columns": (
            "platform",
            "account_id",
            "last_day_loaded",
            "last_loaded_at",
            "hours_since_load",
            "loads",
            "last_intraday_at",
            "hours_since_intraday",
            "is_in_settings",
        ),
        "query": sql(
            "SELECT platform, account_id, last_day_loaded, last_loaded_at, hours_since_load,",
            "    loads, last_intraday_at, hours_since_intraday, is_in_settings",
            "FROM ops.ops_loads",
            f"ORDER BY {IN_SETTINGS} DESC, hours_since_load DESC, platform, account_id",
        ),
        "layout": {"row": 8, "col": 0, "size_x": 24, "size_y": 9},
    },
    {
        "key": "rates",
        "name": "Age of the rates",
        "description": (
            "For each source of the rates into the reporting currency, the day of the last rate "
            "that it published, as the core holds it, how many business days, Monday to Friday, "
            "have passed since then, whether that is more than 3, and whether the core takes a "
            "rate of it for the newest day of the rates; and the days of the facts without a rate "
            "into the reporting currency, the first of them and how many, the same on every row. "
            "A source that is not in use serves no currency of the accounts, and the age of its "
            "last rate grows while its loads go on."
        ),
        "display": "table",
        "columns": (
            "rate_source",
            "reporting_currency",
            "last_rate_date",
            "business_days_since_rate",
            "is_late",
            "is_in_use",
            "first_day_without_rate",
            "days_without_rate",
        ),
        "query": sql(
            "SELECT rate_source, reporting_currency::text AS reporting_currency, last_rate_date,",
            "    business_days_since_rate, is_late, is_in_use, first_day_without_rate,",
            "    days_without_rate",
            "FROM ops.ops_rates",
            "ORDER BY is_in_use DESC NULLS LAST, rate_source",
        ),
        "layout": {"row": 17, "col": 0, "size_x": 24, "size_y": 4},
    },
    {
        "key": "run-durations",
        "name": "Duration of each run of the transform, last 30 days",
        "description": (
            "The minutes from the start of the first node of the dbt project to the end of the "
            "last one, for each run of the transform of the last 30 days."
        ),
        "display": "line",
        "columns": ("started_at", "minutes"),
        "visualization_settings": {
            "graph.dimensions": ["started_at"],
            "graph.metrics": ["minutes"],
        },
        "query": sql(
            "SELECT",
            "    min(started_at) AS started_at,",
            "    round((extract(epoch FROM max(completed_at) - min(started_at)) / 60)::numeric, 1)"
            " AS minutes",
            "FROM ops.ops_transform_nodes",
            "WHERE airflow_run_id IS NOT NULL AND started_at >= now() - interval '30 days'",
            "GROUP BY airflow_run_id",
            "ORDER BY started_at",
        ),
        "layout": {"row": 21, "col": 0, "size_x": 12, "size_y": 6},
    },
    {
        "key": "slowest-models",
        "name": "Slowest models of the last run",
        "description": (
            "The ten models, seeds and snapshots of the dbt project that took the most seconds in "
            "the last run of the transform, without their tests."
        ),
        "display": "row",
        "columns": ("node_name", "seconds"),
        "visualization_settings": {"graph.dimensions": ["node_name"], "graph.metrics": ["seconds"]},
        "query": sql(
            *LAST_RUN,
            "SELECT node_name, round(execution_seconds::numeric, 1) AS seconds",
            "FROM ops.ops_transform_nodes",
            f"WHERE {IN_LAST_RUN}",
            "    AND resource_type IN ('model', 'seed', 'snapshot')",
            "ORDER BY execution_seconds DESC",
            "LIMIT 10",
        ),
        "layout": {"row": 21, "col": 12, "size_x": 12, "size_y": 6},
    },
    {
        "key": "failed-model-runs",
        "name": "Models that failed, last 30 days",
        "description": (
            "Each run of a model, a seed or a snapshot of the dbt project that failed in the last "
            "30 days, with what dbt said of it, newest first."
        ),
        "display": "table",
        "columns": ("started_at", "node_name", "resource_type", "message"),
        "query": sql(
            "SELECT started_at, node_name, resource_type, message",
            "FROM ops.ops_transform_nodes",
            "WHERE resource_type IN ('model', 'seed', 'snapshot')",
            "    AND status = 'error'",
            "    AND started_at >= now() - interval '30 days'",
            "ORDER BY started_at DESC",
            "LIMIT 100",
        ),
        "layout": {"row": 27, "col": 0, "size_x": 24, "size_y": 5},
    },
    {
        "key": "problem-test-runs",
        "name": "Tests that warned or failed, last 30 days",
        "description": (
            "The tests of the dbt project that warned, failed or ended in an error in the last 30 "
            "days, by model, column, kind of test and status: how many runs, the most rows that "
            "one run found, and the last run."
        ),
        "display": "table",
        "columns": (
            "model_name",
            "column_name",
            "test_type",
            "severity",
            "status",
            "runs",
            "most_rows",
            "last_run_at",
        ),
        "query": sql(
            "SELECT",
            "    model_name,",
            "    column_name,",
            "    test_type,",
            "    severity,",
            "    status,",
            "    count(*) AS runs,",
            "    max(failures) AS most_rows,",
            "    max(detected_at) AS last_run_at",
            "FROM ops.ops_transform_tests",
            "WHERE status IN ('warn', 'fail', 'error')",
            "    AND detected_at >= now() - interval '30 days'",
            "GROUP BY model_name, column_name, test_type, severity, status",
            "ORDER BY last_run_at DESC",
            "LIMIT 100",
        ),
        "layout": {"row": 32, "col": 0, "size_x": 24, "size_y": 6},
    },
    {
        "key": "largest-tables",
        "name": "Largest tables of the warehouse",
        "description": (
            "The 20 tables of the warehouse that take the most room, with their indexes, and the "
            "rows that PostgreSQL estimates for each."
        ),
        "display": "table",
        "columns": ("schema_name", "table_name", "estimated_rows", "megabytes"),
        "query": sql(
            "SELECT",
            "    schema_name,",
            "    table_name,",
            "    estimated_rows,",
            "    round(total_bytes / 1048576.0, 1) AS megabytes",
            "FROM ops.ops_warehouse_tables",
            "ORDER BY total_bytes DESC",
            "LIMIT 20",
        ),
        "layout": {"row": 38, "col": 0, "size_x": 24, "size_y": 6},
    },
    {
        "key": "free-disk",
        "name": "Free disk, GB",
        "description": (
            "The gigabytes still free on the disk of the volumes of Docker, the warehouse among "
            "them, when the daily maintenance last measured it."
        ),
        "display": "scalar",
        "columns": ("gigabytes",),
        "query": sql(
            "SELECT round(disk_free_bytes / 1073741824.0, 1) AS gigabytes",
            "FROM ops.ops_disk",
            "ORDER BY measured_at DESC",
            "LIMIT 1",
        ),
        "layout": {"row": 44, "col": 0, "size_x": 6, "size_y": 3},
    },
    {
        "key": "disk",
        "name": "Disk and warehouse, last 30 days",
        "description": (
            "For each day that the daily maintenance measured them in the last 30 days, the free "
            "space and the size of the disk of the volumes of Docker, the megabytes of the "
            "warehouse, those of the partitions of the facts of the window of restatements, which "
            "each run of the transform writes again, and an estimate of the room inside them that "
            "no row fills, newest first."
        ),
        "display": "table",
        "columns": (
            "measured_at",
            "free_gigabytes",
            "disk_gigabytes",
            "warehouse_megabytes",
            "window_megabytes",
            "window_free_megabytes",
        ),
        "query": sql(
            "SELECT",
            "    measured_at,",
            "    round(disk_free_bytes / 1073741824.0, 1) AS free_gigabytes,",
            "    round(disk_bytes / 1073741824.0, 1) AS disk_gigabytes,",
            "    round(warehouse_bytes / 1048576.0, 1) AS warehouse_megabytes,",
            "    round(window_bytes / 1048576.0, 1) AS window_megabytes,",
            "    round(window_free_bytes / 1048576.0, 1) AS window_free_megabytes",
            "FROM ops.ops_disk",
            "WHERE measured_at >= now() - interval '30 days'",
            "ORDER BY measured_at DESC",
        ),
        "layout": {"row": 44, "col": 6, "size_x": 18, "size_y": 6},
    },
    {
        "key": "maintenance",
        "name": "Maintenance of the core, last 30 days",
        "description": (
            "The 300 newest steps of the daily maintenance on a table in the last 30 days: the "
            "partitions that it made, the facts that it analyzed, the old months that it froze "
            "and the months of the journals that it dropped, with the seconds of each, and the "
            "rows that it deleted from _dlt_loads and core.loads, newest first."
        ),
        "display": "table",
        "columns": ("finished_at", "task", "target", "seconds", "rows_deleted"),
        "query": sql(
            "SELECT finished_at, task, target, seconds, rows_deleted",
            "FROM ops.ops_maintenance_steps",
            "WHERE finished_at >= now() - interval '30 days'",
            "ORDER BY finished_at DESC",
            "LIMIT 300",
        ),
        "layout": {"row": 50, "col": 0, "size_x": 24, "size_y": 6},
    },
    {
        "key": "core-totals",
        "name": "The core against the totals of the platforms",
        "description": (
            "The last monthly comparison of the core with the totals that the platforms give for "
            "each account and day, over the 90 days before it: for each account, the days with "
            "totals, those on which the impressions, the clicks or the spend of its campaigns in "
            "the core differ, and the sums of both. Empty until a source gives such totals."
        ),
        "display": "table",
        "columns": (
            "checked_at",
            "platform",
            "account_id",
            "days",
            "days_differing",
            "platform_spend",
            "core_spend",
            "platform_clicks",
            "core_clicks",
            "platform_impressions",
            "core_impressions",
        ),
        "query": sql(
            "SELECT",
            "    checked_at,",
            "    platform,",
            "    account_id::varchar AS account_id,",
            "    days,",
            "    days_differing,",
            "    platform_spend,",
            "    core_spend,",
            "    platform_clicks,",
            "    core_clicks,",
            "    platform_impressions,",
            "    core_impressions",
            "FROM ops.ops_core_totals",
            "WHERE checked_at = (SELECT max(checked_at) FROM ops.ops_core_totals)",
            "ORDER BY days_differing DESC, platform, account_id",
        ),
        "layout": {"row": 56, "col": 0, "size_x": 24, "size_y": 5},
    },
    {
        "key": "history",
        "name": "History of each account",
        "description": (
            "The first day that a load took for each account of each platform, and how many loads "
            "of its history have come, which follow its usual window in portions by quarter, from "
            "the newest to the oldest, and when the last one ended (ADR-0038)."
        ),
        "display": "table",
        "columns": ("platform", "account_id", "first_day_loaded", "portions", "last_portion_at"),
        "query": sql(
            "SELECT platform, account_id, first_day_loaded, portions, last_portion_at",
            "FROM ops.ops_history",
            "ORDER BY platform, account_id",
        ),
        "layout": {"row": 61, "col": 0, "size_x": 24, "size_y": 6},
    },
    {
        "key": "restatements",
        "name": "Restatements by age of the day",
        "description": (
            "How much the daily loads of the last 35 days changed the days that they replaced, by "
            "the age of the day, for each platform, in percent: the share of the days of an "
            "account that changed, and how far the spend and the conversions of a day moved on "
            "average. The age at which the lines of a platform reach 0 is the age after which its "
            "numbers no longer change (ADR-0036)."
        ),
        "display": "line",
        "columns": ("age_days", "series_name", "pct_of_day"),
        "visualization_settings": {
            "graph.dimensions": ["age_days", "series_name"],
            "graph.metrics": ["pct_of_day"],
        },
        "query": sql(
            "SELECT",
            "    r.age_days,",
            "    r.platform || ': ' || s.measure AS series_name,",
            "    round(100 * s.share, 2) AS pct_of_day",
            "FROM ops.ops_restatements AS r",
            "CROSS JOIN LATERAL (VALUES",
            "    ('days changed', r.changed_days_share),",
            "    ('spend', r.spend_shift),",
            "    ('conversions', r.conversions_shift)",
            ") AS s (measure, share)",
            "WHERE r.load_kind = 'window'",
            "ORDER BY r.age_days, series_name",
        ),
        "layout": {"row": 67, "col": 0, "size_x": 24, "size_y": 7},
    },
)


def visualization_settings(question: Mapping[str, Any]) -> dict[str, Any]:
    """The settings of a question: the title of each of its columns, one decimal where ONE_DECIMAL
    says, and for a chart the titles of its axes and, with one series, its color: a chart with a
    breakout, a second dimension, has a series for each of its values, in the colors of
    Metabase."""
    settings = dict(question.get("visualization_settings", {}))
    columns = {}
    for name in question["columns"]:
        shown: dict[str, Any] = {"column_title": TITLES[name]}
        if name in ONE_DECIMAL:
            shown["decimals"] = 1
        columns[content.column_key(name)] = shown
    settings["column_settings"] = columns
    if "graph.dimensions" in settings:
        dimension, *breakout = settings["graph.dimensions"]
        [metric] = settings["graph.metrics"]
        for key, name in zip(content.AXIS_TITLES, (dimension, metric), strict=True):
            settings[key] = TITLES[name]
        if not breakout:
            settings["series_settings"] = {metric: {"color": content.SERIES_COLOR}}
    return settings


def answer_columns(question: Mapping[str, Any]) -> tuple[content.Column, ...]:
    """The columns of the answer of a question, with the types that Metabase gives them."""
    return tuple(
        content.Column(c, *COLUMN_TYPES[c], SEMANTIC_TYPES.get(c)) for c in question["columns"]
    )


def ops_package() -> content.Package:
    """The Ops collection as a package of the content: its questions and its one dashboard."""
    return content.Package(
        key=OPS_KEY,
        name=OPS_NAME,
        description=OPS_DESCRIPTION,
        questions=tuple(
            content.Question(
                key=q["key"],
                name=q["name"],
                description=q["description"],
                display=q["display"],
                query=q["query"],
                columns=answer_columns(q),
                visualization_settings=visualization_settings(q),
            )
            for q in QUESTIONS
        ),
        dashboards=(
            content.Dashboard(
                PIPELINE,
                PIPELINE_NAME,
                PIPELINE_DESCRIPTION,
                tuple(content.Placement(q["key"], **q["layout"]) for q in QUESTIONS),
            ),
        ),
    )
