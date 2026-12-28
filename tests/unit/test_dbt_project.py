"""Static checks of the dbt project in dbt/, for what Cosmos and the stack rely on, without dbt."""

import ast
import csv
import json
import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

DBT = Path(__file__).resolve().parents[2] / "dbt"
SEEDS = DBT / "seeds"
REPORTING = "{{ env_var('AGORANOMOS_REPORTING_CURRENCY', 'USD') }}"


def test_the_profile_has_no_jinja_filter_and_literal_numbers():
    # Cosmos 1.16.1 reads profiles.yml again, without dbt, to build the URIs of the assets that it
    # emits. Its readers know the filters of Jinja but not all those of dbt: the reader of the
    # local mode, that of openlineage-integration-common, knows only as_number of them. The reader
    # of the watcher mode knows the four of dbt since Cosmos 1.16.0
    # (astronomer/astronomer-cosmos#2950), and emits no asset when the type, the host or the port
    # keeps Jinja that it cannot render. So the profile keeps to one plain env_var call.
    profile = (DBT / "profiles.yml").read_text(encoding="utf-8")
    assert re.findall(r"\{\{(.*?)\}\}", profile) == [
        " env_var('DBT_ENV_SECRET_WAREHOUSE_PASSWORD', '') "
    ]
    for line in ("host: warehouse-db", "port: 5432", "dbname: warehouse", "threads: 4"):
        # The host, the port and the database make the URIs of the assets that Cosmos emits.
        assert re.search(rf"^\s+{line}$", profile, flags=re.MULTILINE), line


def test_the_project_sends_no_usage_statistics():
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    pattern = r"^flags:\n(?:  #.*\n)*  send_anonymous_usage_stats: false$"
    assert re.search(pattern, project, flags=re.MULTILINE)


# Each package of packages.yml with the comment that tells Renovate where to look for its versions.
PACKAGE = re.compile(
    r"^  - package: (\S+)\n"
    r"    # renovate: datasource=github-tags packageName=(\S+)\n"
    r"    version: (\S+)$",
    re.MULTILINE,
)


def pinned_packages() -> dict[str, str]:
    """The packages of packages.yml, with their versions."""
    text = (DBT / "packages.yml").read_text(encoding="utf-8")
    return {name: version for name, _, version in PACKAGE.findall(text)}


def test_the_packages_are_pinned_and_installed_where_the_image_puts_them():
    # The image installs the packages when it is built (ADR-0029): no task of dbt runs dbt deps,
    # so a task needs no network. Each package has an exact version, and a comment for Renovate.
    text = (DBT / "packages.yml").read_text(encoding="utf-8")
    entries = re.findall(r"^  - package: (\S+)$", text, re.MULTILINE)
    pinned = pinned_packages()
    assert sorted(pinned) == sorted(entries) == ["dbt-labs/dbt_utils", "elementary-data/elementary"]
    for version in pinned.values():
        assert re.fullmatch(r"\d+\.\d+\.\d+", version), version
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    assert "\npackages-install-path: /opt/airflow/dbt_packages\n" in project


def test_the_lock_names_the_versions_of_packages_yml():
    # dbt deps installs what package-lock.yml names while its sha1_hash matches packages.yml, and
    # the build of the image fails when dbt deps had to write a new lock (airflow/Dockerfile).
    # Renovate changes a version in packages.yml and leaves the lock: this test fails first, until
    # the lock is made again with the command of CONTRIBUTING.md.
    lock = (DBT / "package-lock.yml").read_text(encoding="utf-8")
    locked = dict(
        re.findall(r"^  - name: \S+\n    package: (\S+)\n    version: (\S+)$", lock, re.MULTILINE)
    )
    assert len(locked) == lock.count("\n  - "), "every package of the lock comes from the hub"
    for name, version in pinned_packages().items():
        assert locked.get(name) == version, (
            f"dbt/package-lock.yml names {name} {locked.get(name)}, and dbt/packages.yml {version}:"
            " make the lock again as CONTRIBUTING.md says"
        )
    assert re.search(r"^sha1_hash: [0-9a-f]{40}$", lock, re.MULTILINE)


def test_renovate_finds_every_package_of_the_dbt_project():
    # Renovate has no manager for the packages of dbt: a custom manager of renovate.json reads
    # packages.yml with a regular expression, which must find every package with its comment.
    config = json.loads((DBT.parent / "renovate.json").read_text(encoding="utf-8"))
    [manager] = [
        manager
        for manager in config["customManagers"]
        if "/(^|/)dbt/packages\\.yml$/" in manager["managerFilePatterns"]
    ]
    assert manager["customType"] == "regex"
    [pattern] = manager["matchStrings"]
    text = (DBT / "packages.yml").read_text(encoding="utf-8")
    # Renovate writes a named group as (?<name>...), and Python as (?P<name>...).
    python = re.sub(r"\(\?<(\w+)>", r"(?P<\1>", pattern)
    found = [match.groupdict() for match in re.finditer(python, text)]
    expected = [
        {"depName": name, "datasource": "github-tags", "packageName": repository, "currentValue": v}
        for name, repository, v in PACKAGE.findall(text)
    ]
    assert found == expected
    assert {"elementary-data/dbt-data-reliability", "dbt-labs/dbt-utils"} == {
        entry["packageName"] for entry in found
    }


def test_the_views_of_ops_leave_out_the_rows_and_the_sql_that_elementary_keeps():
    # metabase_reader reads these views: no rows that a test found, no SQL of a model or a test,
    # and no variables of a run, which the tables of elementary keep.
    kept = ("result_rows", "test_results_query", "compiled_code", "test_params", "vars")
    for path in sorted((DBT / "models" / "ops").glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        found = [word for word in kept if re.search(rf"\b{word}\b", text)]
        assert not found, (path.name, found)


# The materialization of the models of each folder of dbt/models that dbt_project.yml gives, where
# a model does not set its own.
FOLDER_MATERIALIZATIONS = {
    "staging": "view",
    "intermediate": "view",
    "marts": "view",
    "core": "incremental",
    "ops": "view",
}
# The tables of elementary that the views of ops read, incremental models of its package that a
# run of dbt fills in place (ADR-0029).
ELEMENTARY_TABLES = {"dbt_invocations", "dbt_run_results", "elementary_test_results"}


def materialization(path: Path) -> str:
    """The materialization of a model: its own config, or that of its folder."""
    found = re.search(r"\bmaterialized='(\w+)'", path.read_text(encoding="utf-8"))
    if found:
        return found.group(1)
    return FOLDER_MATERIALIZATIONS[path.relative_to(DBT / "models").parts[0]]


def test_the_views_of_ops_read_only_relations_that_a_run_keeps():
    # Defect I: dbt replaces a view, and a table that is not incremental, by renaming the old one
    # and dropping it with cascade after the new one is in place, which takes every view over it
    # until its own node builds it again. ops_rates read the view stg_settings__rates and the
    # views of the lists of the accounts, which a run replaces early, and was gone for most of each
    # run, while ./agoranomos status, the Ops collection and the loads of the rates read it. So a
    # view of ops reads only the tables of the core, of elementary and of the sources, the
    # incremental models, seeds and snapshots, which a run fills in place, and the marts, which a
    # run leaves as they are (macros/marts_view.sql).
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    for folder, kind in FOLDER_MATERIALIZATIONS.items():
        pattern = rf"\n    {folder}:\n      \+schema: \w+\n      \+materialized: {kind}\n"
        assert re.search(pattern, project), folder
    models = {path.stem: path for path in (DBT / "models").rglob("*.sql")}
    seeds = {path.stem for path in SEEDS.glob("*.csv")}
    snapshots = set(
        re.findall(
            r"\{% snapshot (\w+) %\}",
            "".join(path.read_text(encoding="utf-8") for path in (DBT / "snapshots").glob("*.sql")),
        )
    )
    # No macro of the project refs a model, so a view's refs are those of its own text.
    for path in (DBT / "macros").rglob("*.sql"):
        assert not REF.search(path.read_text(encoding="utf-8")), path.name
    views = [
        p for p in sorted((DBT / "models" / "ops").glob("*.sql")) if materialization(p) == "view"
    ]
    assert {p.stem for p in views} >= {"ops_loads", "ops_quarantine", "ops_rates"}
    for path in views:
        text = JINJA_COMMENT.sub("", path.read_text(encoding="utf-8"))
        for name in referenced(text):
            if name.startswith("source:") or name in seeds or name in snapshots:
                continue
            model = models[name]
            kept = materialization(model) == "incremental" or model.parent.name == "marts"
            assert kept, (path.stem, name, materialization(model))
        for package, name in re.findall(r"\bref\(\s*'(\w+)'\s*,\s*'(\w+)'\s*\)", text):
            assert (package, name) in {("elementary", table) for table in ELEMENTARY_TABLES}
        # No relation through the lists of the accounts either, which listed_currencies reads.
        assert "listed_currencies(" not in text, path.stem


def test_the_tables_that_ops_rates_reads_are_filled_in_place():
    # The rates of the file and the currencies of the listed accounts, which ops_rates reads in
    # place of the views of staging, are tables that each run fills anew with their rows deleted
    # first, so that they keep their identity, as stg_loads__newest_lists does (#449).
    for path in (
        INTERMEDIATE / "int_rates__given.sql",
        INTERMEDIATE / "int_accounts__currencies.sql",
    ):
        config = model_config(path.read_text(encoding="utf-8"))
        assert "materialized='incremental'" in config, path.stem
        assert "incremental_strategy='append'" in config, path.stem
        assert 'pre_hook=["{% if is_incremental() %}delete from {{ this }}{% endif %}"]' in config
        assert "full_refresh" not in config, path.stem
    view = (DBT / "models" / "ops" / "ops_rates.sql").read_text(encoding="utf-8")
    assert "join {{ ref('int_accounts__currencies') }} as l\n" in view
    assert not set(referenced(view)) & {*ACCOUNT_LISTS, "stg_settings__rates"}
    assert "    from {{ ref('int_rates__given') }} as g\n" in view
    given = (INTERMEDIATE / "int_rates__given.sql").read_text(encoding="utf-8")
    assert given.endswith("from {{ ref('stg_settings__rates') }}\n")
    currencies = (INTERMEDIATE / "int_accounts__currencies.sql").read_text(encoding="utf-8")
    assert "from ({{ listed_currencies(lists) }}) as listed\n" in currencies


def test_elementary_records_no_rows_of_data_and_writes_into_ops():
    # The tables of elementary go to ops, which metabase_reader may enter but whose tables it may
    # not read; a test records its status and the number of rows, never the rows; the artifacts of
    # the project are written by the task of elementary, not by every task of dbt.
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    assert "\n  elementary:\n    +schema: ops\n" in project
    assert "\n  test_sample_row_count: 0\n" in project
    assert "\n  disable_dbt_artifacts_autoupload: true\n" in project
    ops = (
        "\n    ops:\n      +schema: ops\n      +materialized: view\n"
        "      +grants:\n        select: [metabase_reader]\n"
    )
    assert ops in project
    assert not (DBT / "dependencies.yml").exists()


def test_every_model_has_a_description():
    models = {path.stem for path in (DBT / "models").rglob("*.sql")}
    assert models, "dbt/models holds no model"
    described = set()
    for path in (DBT / "models").rglob("*.yml"):
        text = path.read_text(encoding="utf-8")
        described |= set(
            re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
        )
    assert models <= described, sorted(models - described)


def test_the_project_pins_the_dbt_line_of_the_image():
    # dbt_project.yml accepts the 1.12 line that airflow/dbt-requirements.in pins.
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    assert 'require-dbt-version: [">=1.12.0", "<1.13.0"]' in project
    pins = (DBT.parent / "airflow" / "dbt-requirements.in").read_text(encoding="utf-8")
    assert re.search(r"^dbt-core==1\.12\.\d+$", pins, flags=re.MULTILINE)


def test_the_hooks_are_in_the_project_file_alone():
    # dbt 1.12.6 renders a hook in a properties file when it parses the project, where the macros
    # of the project are not defined, so every command of dbt failed on the pre-hook of the seed of
    # the platforms in seeds/_seeds.yml (checked on 17 November 2026). dbt_project.yml keeps its
    # hooks for the run, as the config blocks of the SQL files do.
    files = [
        *(DBT / "models").rglob("*.yml"),
        *SEEDS.glob("*.yml"),
        *(DBT / "snapshots").glob("*.yml"),
    ]
    for path in sorted(files):
        text = path.read_text(encoding="utf-8")
        hook = re.search(r"^\s*\+?(pre|post)[-_]hook\s*:", text, flags=re.MULTILINE)
        assert hook is None, path.relative_to(DBT)
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    assert "    seed_ad_platforms:\n" in project
    assert '+pre-hook: "{{ add_platform_columns(this) }}"' in project


def yaml_files() -> list[Path]:
    return sorted((DBT / "models").rglob("*.yml"))


def test_the_project_writes_its_descriptions_into_the_warehouse():
    # persist_docs makes dbt comment every table, view and column that it builds.
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    pattern = (
        r"^  agoranomos:\n(?:    #.*\n)*"
        r"    \+persist_docs:\n      relation: true\n      columns: true$"
    )
    assert re.search(pattern, project, flags=re.MULTILINE)


# An item of a list of YAML in block style: its indentation, its first line after the dash, and the
# lines below it that are deeper than the dash. The lookahead also finds the items inside an item.
LIST_ITEM = re.compile(r"^(?=( *)- (.*)\n((?:\1  .*\n)*))", flags=re.MULTILINE)


def list_items(text: str) -> list[dict[str, str]]:
    """The keys of every item of a list in a YAML file, with their values, in any order: those on
    the line of the dash and those two spaces deeper, not the keys of the items nested in it."""
    items = []
    for match in LIST_ITEM.finditer(text):
        depth = len(match.group(1)) + 2
        lines = [match.group(2), *(line[depth:] for line in match.group(3).splitlines())]
        items.append(
            {
                key.strip(): value.strip().strip("'\"")
                for key, _, value in (line.partition(":") for line in lines)
                if key and not key.startswith((" ", "#"))
            }
        )
    return items


def test_no_model_declares_a_constraint():
    # The keys of the core are in the tables of its migrations (ADR-0038), and the marts are views,
    # which PostgreSQL gives no constraint (ADR-0037): a constraint in the YAML of a model would be
    # one that nothing enforces.
    found = [
        (path.name, item)
        for path in yaml_files()
        for item in list_items(path.read_text(encoding="utf-8"))
        if item.get("type") in ("primary_key", "foreign_key", "unique", "not_null", "check")
    ]
    assert not found, found
    for path in yaml_files():
        assert "constraints:" not in path.read_text(encoding="utf-8"), path.name


def test_a_description_over_several_lines_ends_without_a_line_break():
    # A folded description, >, ends with a line break, which the comment in the warehouse keeps;
    # >- drops it. A literal block, |, keeps every line break.
    for path in yaml_files():
        text = path.read_text(encoding="utf-8")
        found = re.findall(r"^ *description: *([>|][-+0-9]*)$", text, flags=re.MULTILINE)
        assert set(found) <= {">-"}, f"{path.name}: write descriptions as >-, not {found}"


# The key of each mart (ADR-0025, ADR-0037), which its test unique_combination checks: a view has
# no primary key.
MART_KEYS = {
    "ad_stats_campaign_daily": "[report_date, platform, account_id, campaign_id]",
    "ad_conversions_campaign_daily": (
        "[report_date, platform, account_id, campaign_id, conversion_action_id]"
    ),
    "web_sessions_daily": (
        "[report_date, property_id, session_source, session_medium, session_campaign_name, "
        "session_campaign_id, session_default_channel_group]"
    ),
    "ad_platforms": "[platform]",
    "ad_accounts": "[platform, account_id]",
    "clients": "[client_id]",
    "ad_campaigns": "[platform, account_id, campaign_id]",
    "ad_campaign_names": "[platform, account_id, campaign_id, valid_from]",
    "fx_rates_daily": "[rate_date, currency, reporting_currency]",
    "ad_stats_ad_group_daily": "[report_date, platform, account_id, ad_group_id]",
    "ad_stats_ad_daily": "[report_date, platform, account_id, ad_group_id, ad_id]",
    "ad_groups": "[platform, account_id, ad_group_id]",
    "ads": "[platform, account_id, ad_group_id, ad_id]",
    "conversion_actions": "[platform, conversion_action_id]",
    "metric_definitions": "[mart, metric_name]",
}
# The views of the facts (ADR-0037), whose tests read the days of the windows that the run pinned,
# as those of the facts of the core do (ADR-0038): each test of the view of a whole table would
# read every partition of its fact.
FACT_MARTS = (
    "ad_stats_campaign_daily",
    "ad_conversions_campaign_daily",
    "web_sessions_daily",
    "ad_stats_ad_group_daily",
    "ad_stats_ad_daily",
)
WINDOW_WHERE = (
    "where: >-\n{pad}report_date between (select min(window_from) from core.loads\n"
    "{pad}where status = 'pinned' and outcome = 'loaded')\n"
    "{pad}and (select max(window_to) from core.loads where status = 'pinned'\n"
    "{pad}and outcome = 'loaded')\n"
)


# The semantic types that Metabase 0.64.1 gives a field by its name, each time that it analyzes the
# field, over any type but a key (src/metabase/analyze/classifiers/name.clj, read on 2026-10-20):
# the pattern of the name in lower case, the kinds of base type that it applies to, and the type.
# The first entry that a field matches counts. The entries for times of day are left out: no mart
# has one. The pattern of deletion is written dele(?:te|ti): it matches the same names as that of
# Metabase, which the spell checker would take for a misspelled word.
METABASE_NAME_TYPES = (
    (r"^id$", "any", "type/PK"),
    (r"^lon$", "float", "type/Longitude"),
    (r"^.*_lon$", "float", "type/Longitude"),
    (r"^.*_lng$", "float", "type/Longitude"),
    (r"^.*_long$", "float", "type/Longitude"),
    (r"^.*_longitude$", "float", "type/Longitude"),
    (r"^lng$", "float", "type/Longitude"),
    (r"^long$", "float", "type/Longitude"),
    (r"^longitude$", "float", "type/Longitude"),
    (r"^lat$", "float", "type/Latitude"),
    (r"^.*_lat$", "float", "type/Latitude"),
    (r"^latitude$", "float", "type/Latitude"),
    (r"^.*_latitude$", "float", "type/Latitude"),
    (r"^.*_type$", "text", "type/Category"),
    (r"^.*_url$", "text", "type/URL"),
    (r"^city$", "text", "type/City"),
    (r"^country", "text", "type/Country"),
    (r"_country$", "text", "type/Country"),
    (r"^currency$", "text", "type/Category"),
    (r"^first(?:_?)name$", "text", "type/Name"),
    (r"^full(?:_?)name$", "text", "type/Name"),
    (r"^gender$", "text", "type/Category"),
    (r"^last(?:_?)name$", "text", "type/Name"),
    (r"^name$", "text", "type/Name"),
    (r"^postal(?:_?)code$", "int-or-text", "type/ZipCode"),
    (r"^role$", "text", "type/Category"),
    (r"^sex$", "text", "type/Category"),
    (r"^status$", "text", "type/Category"),
    (r"^type$", "text", "type/Category"),
    (r"^url$", "text", "type/URL"),
    (r"^zip(?:_?)code$", "int-or-text", "type/ZipCode"),
    (r"discount", "number", "type/Discount"),
    (r"income", "number", "type/Income"),
    (r"quantity", "int", "type/Quantity"),
    (r"count$", "int", "type/Quantity"),
    (r"number", "int", "type/Quantity"),
    (r"^num_", "int", "type/Quantity"),
    (r"join", "date", "type/JoinDate"),
    (r"join", "timestamp", "type/JoinTimestamp"),
    (r"create", "date", "type/CreationDate"),
    (r"create", "timestamp", "type/CreationTimestamp"),
    (r"start", "date", "type/CreationDate"),
    (r"start", "timestamp", "type/CreationTimestamp"),
    (r"cancel", "date", "type/CancelationDate"),
    (r"cancel", "timestamp", "type/CancelationTimestamp"),
    (r"dele(?:te|ti)", "date", "type/DeletionDate"),
    (r"dele(?:te|ti)", "timestamp", "type/DeletionTimestamp"),
    (r"update", "date", "type/UpdatedDate"),
    (r"update", "timestamp", "type/UpdatedTimestamp"),
    (r"source", "int-or-text", "type/Source"),
    (r"channel", "int-or-text", "type/Source"),
    (r"share", "float", "type/Share"),
    (r"percent", "float", "type/Share"),
    (r"rate$", "float", "type/Share"),
    (r"margin", "number", "type/GrossMargin"),
    (r"cost", "number", "type/Cost"),
    (r"duration", "number", "type/Duration"),
    (r"author", "int-or-text", "type/Author"),
    (r"creator", "int-or-text", "type/Author"),
    (r"created(?:_?)by", "int-or-text", "type/Author"),
    (r"owner", "int-or-text", "type/Owner"),
    (r"company", "int-or-text", "type/Company"),
    (r"vendor", "int-or-text", "type/Company"),
    (r"subscription", "int-or-text", "type/Subscription"),
    (r"score", "number", "type/Score"),
    (r"rating", "number", "type/Score"),
    (r"stars", "number", "type/Score"),
    (r"description", "text", "type/Description"),
    (r"title", "text", "type/Title"),
    (r"comment", "text", "type/Comment"),
    (r"birthda(?:te|y)", "date", "type/Birthdate"),
    (r"birthda(?:te|y)", "timestamp", "type/Birthdate"),
    (r"(?:te|y)(?:_?)of(?:_?)birth", "date", "type/Birthdate"),
    (r"(?:te|y)(?:_?)of(?:_?)birth", "timestamp", "type/Birthdate"),
)
# The kinds of base type of Metabase that the types of PostgreSQL of the marts are: numeric is
# type/Decimal, a float and a number; bigint is type/BigInteger, an integer and a number;
# timestamp and timestamptz are a date and time.
METABASE_KINDS = {
    "text": {"any", "text", "int-or-text"},
    "numeric": {"any", "float", "number"},
    "bigint": {"any", "int", "int-or-text", "number"},
    "date": {"any", "date"},
    "boolean": {"any"},
    "timestamp": {"any", "timestamp"},
    "timestamptz": {"any", "timestamp"},
}


def test_metabase_gives_no_column_of_a_mart_another_type_by_its_name():
    # A column whose name Metabase types gets that type in the code, or a name that it does not
    # type, as otherwise every analysis in Metabase changes the type, and every start changes it
    # back, as fx_rates_daily.rate, a decimal ending in rate, became a percentage.
    text = (DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8")
    checked = 0
    for mart, block in blocks(text, 2).items():
        for column, lines in blocks(block, 6).items():
            data_type = re.search(r"^        data_type: (\w+)", lines, flags=re.MULTILINE)
            semantic = re.search(r"semantic_type: ([\w/]+)", lines)
            assert data_type, (mart, column)
            assert semantic, (mart, column)
            kinds = METABASE_KINDS[data_type.group(1)]
            named = next(
                (
                    given
                    for pattern, kind, given in METABASE_NAME_TYPES
                    if kind in kinds and re.search(pattern, column)
                ),
                None,
            )
            if named is not None:
                checked += 1
                assert semantic.group(1) == named, (mart, column, named)
    assert checked, "no column of the marts has a name that Metabase types"


# The columns of the marts that a filter offers as a list, each with a short list of values: the
# platform, the status, the state and the type of a thing, a currency, and other codes, such as the
# mart, the level, the columns and the unit of a metric (ADR-0043). A boolean is one too. The names
# are searched: ADR-0037.
LISTED_COLUMNS = {
    "ad_platform",
    "attribution_setting",
    "conversion_category",
    "cross_source",
    "currency",
    "denominator",
    "kind",
    "mart",
    "metric_level",
    "mimics",
    "numerator",
    "platform",
    "platform_category",
    "platform_name",
    "rate_source",
    "reporting_currency",
    "session_default_channel_group",
    "session_medium",
    "time_zone",
    "unit",
    "value_currency",
}
SEARCHED_COLUMNS = {"observed_name", "session_source"}


def field_values(data_type: str, column: str) -> str:
    """How a filter offers the values of a column of a mart (ADR-0037)."""
    if (
        data_type == "boolean"
        or column in LISTED_COLUMNS
        or column.endswith(("_status", "_state", "_type"))
    ):
        return "list"
    if column in SEARCHED_COLUMNS or column.endswith("_name"):
        return "search"
    return "none"


def test_every_column_of_a_mart_declares_how_a_filter_offers_its_values():
    # Metabase makes nearly every field a list by itself and reads the whole table for each of them
    # in its daily scan: list for short lists, search for names, none for identifiers, dates and
    # measures.
    text = (DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8")
    found = {"list": 0, "search": 0, "none": 0}
    for mart, block in blocks(text, 2).items():
        for column, lines in blocks(block, 6).items():
            data_type = re.search(r"^        data_type: (\w+)", lines, flags=re.MULTILINE)
            declared = re.search(r"has_field_values: (\w+)", lines)
            assert declared, (mart, column)
            value = field_values(data_type.group(1), column)
            assert declared.group(1) == value, (mart, column)
            found[value] += 1
    assert all(found.values()), found


def test_every_mart_has_a_contract_and_its_key():
    text = (DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8")
    blocks = re.split(r"^  - name: ", text, flags=re.MULTILINE)[1:]
    found = {block.split("\n", 1)[0]: block for block in blocks}
    assert set(found) == set(MART_KEYS)
    assert {path.stem for path in (DBT / "models" / "marts").glob("*.sql")} == set(MART_KEYS)
    for name, key in MART_KEYS.items():
        # The contract of a view keeps the names and the types of its columns.
        contract = r"^      contract:\n        enforced: true$"
        assert re.search(contract, found[name], flags=re.MULTILINE), name
        unique = f"      - unique_combination:\n          arguments:\n            columns: {key}\n"
        assert unique in found[name], name
        windowed = unique + "          config:\n            " + WINDOW_WHERE.format(pad=" " * 14)
        assert (windowed in found[name]) is (name in FACT_MARTS), name


def test_every_test_of_a_view_of_a_fact_reads_the_days_of_the_windows():
    text = (DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8")
    described = blocks(text, 2)
    for name in FACT_MARTS:
        block = described[name]
        tests = generic_tests(block)
        assert tests, name
        # Every test, of the model and of each column, has the where of the window in its config.
        whereas = re.findall(
            r"^ +where: >-\n +report_date between \(select min\(window_from\)", block, re.M
        )
        assert len(whereas) == len(tests), name
        assert "data_tests: [" not in block, name
    for name in set(MART_KEYS) - set(FACT_MARTS):
        assert "where:" not in described[name], name


def test_the_views_of_the_marts_read_the_core_alone():
    # A view of marts over a view or a table of staging would go with it on every run, as dbt
    # rebuilds those with drop ... cascade, and the view would get a new oid (#187, ADR-0039). The
    # views read the tables of the core, which the migrations create or the snapshots keep, and
    # the platforms as rows of their own text (macros/platforms.sql).
    core = {path.stem for path in (DBT / "models" / "core").glob("*.sql")}
    snapshots = {path.stem for path in SNAPSHOTS.glob("*.sql")}
    marts = DBT / "models" / "marts"
    for path in sorted(marts.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        read = set(referenced(text)) - set(MART_KEYS) - {"source:core.loads"}
        assert read <= core | snapshots | {"seed_ad_platforms"}, (path.stem, read)
        for seed in re.findall(r"ref\('(seed_\w+)'\)", text):
            assert f"platforms(ref('{seed}'))" in text, (path.stem, seed)
        assert set(SOURCE.findall(text)) <= {("core", "loads")}, path.stem
        # A plain join, which PostgreSQL flattens into a query, for a view of a fact.
        if path.stem in FACT_MARTS:
            body = JINJA_COMMENT.sub("", text)
            body = "\n".join(line for line in body.splitlines() if not line.startswith("--"))
            for word in ("distinct", " over (", "limit ", "with "):
                assert word not in body.lower(), (path.stem, word)
            # No subquery in the select list: PostgreSQL runs one for each row that a question
            # reads and again for each mention of its column (B16), and a join runs once a row.
            columns = body.lower().split("\nfrom ", 1)[0]
            assert columns.count("select") == 1, path.stem
            # The one grouping is a subquery of one row for each ID, which the planner leaves out.
            assert body.lower().count("group by") == int(path.stem == "web_sessions_daily"), path
            assert "left join {{ ref('dim_account') }} as a\n" in text, path.stem
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert "    marts:\n      +schema: marts\n      +materialized: view\n" in project


def test_the_primary_conversions_of_a_campaign_are_a_lateral_join_of_one_row():
    # B16: the conversions of the primary actions are looked up once for each row of a question
    # by the key of the fact of the conversions by action, and the join is left out of a question
    # that does not read them, as an aggregate with no GROUP BY returns one row. The primary
    # actions are an array that the query reads once, a condition of the index of that key. A
    # partial day has no conversions, so the column is none on it, and 0 on a whole day of a
    # campaign without a primary conversion (ADR-0051, C3a of #223). The same lookup sums the value
    # of those actions, so that a question that reads both columns of the primary actions still
    # makes one lookup for each row (ADR-0056).
    text = (DBT / "models" / "marts" / "ad_stats_campaign_daily.sql").read_text(encoding="utf-8")
    column = (
        "    cast(\n"
        "        case when not f.is_partial_day then coalesce(q.conversions_primary, 0) end\n"
        "        as numeric(18,6)\n"
        "    ) as conversions_primary,\n"
    )
    assert column in text
    assert PRIMARY_VALUE_COLUMNS in text
    # Only the columns of the primary actions read the join, so that the planner can leave it out.
    assert re.findall(r"\bq\.\w+", text) == [
        "q.conversions_primary",
        "q.conversion_value_primary",
        "q.conversion_value_primary",
    ]
    assert text.endswith(
        "left join lateral (\n"
        "    select\n"
        "        sum(coalesce(x.all_conversions, x.conversions)) as conversions_primary,\n"
        "        sum(coalesce(x.all_conversion_value, x.conversion_value))\n"
        "            as conversion_value_primary\n"
        "    from {{ ref('core_ad_conversions_campaign_daily') }} as x\n"
        "    where x.account_sk = f.account_sk\n"
        "        and x.campaign_id = f.campaign_id\n"
        "        and x.report_date = f.report_date\n"
        "        and x.conversion_action_sk = any(array(\n"
        "            select k.conversion_action_sk\n"
        "            from {{ ref('dim_conversion_action') }} as k\n"
        "            where k.is_primary\n"
        "        ))\n"
        ") as q\n"
        "    on true\n"
    )


def test_each_view_of_a_fact_ends_with_whether_its_row_is_final():
    # ADR-0037 lists is_final among the service columns of a view, and a new column comes last.
    # C8a of #228: final by the load that wrote the row, at least the window of restatements of
    # its platform after the day, from the rows of the seed that the view holds in its text, and
    # never on a partial day; false, not none, without a load or a platform, so that a filter on
    # the column never drops a row silently. One expression, which reads only the joins that the
    # view has already, so that a question that does not read the column plans as before.
    age = "(l.finished_at at time zone a.time_zone)::date - f.report_date\n"
    final = (
        "    coalesce(\n"
        "        {age}"
        "            >= p.restatement_window_days,\n"
        "        false\n"
        "    ) as is_final\n"
        "from "
    )
    marts = DBT / "models" / "marts"
    text = (marts / "_marts__models.yml").read_text(encoding="utf-8")
    described = blocks(text, 2)
    docs = (DBT / "models" / "_docs.md").read_text(encoding="utf-8")
    assert "{% docs is_final %}\n" in docs
    for name in FACT_MARTS:
        view = (marts / f"{name}.sql").read_text(encoding="utf-8")
        whole = "not f.is_partial_day\n        and " if name in PARTIAL_DAY_FACTS else ""
        body = "\n".join(line for line in view.splitlines() if not line.startswith("--"))
        columns = body.split("\nfrom ", 1)[0] + "\nfrom "
        # The view of sessions has the four flags of GA4 after it (C8b of #228), and the views of
        # statistics the value of the primary actions (ADR-0056).
        end = "    ) as is_final\nfrom "
        after = AFTER_IS_FINAL.get(name, end)
        assert columns.endswith(final.format(age=whole + age).replace(end, after)), name
        assert columns.count("is_final") == 1, name
        assert "platforms(ref('seed_ad_platforms'))" in view, name
        assert "left join {{ source('core', 'loads') }} as l\n    on l.load_sk = f.load_sk" in view
        # The last column of the contract but the flags and the value of the primary actions, with
        # its doc block and its metadata.
        last = blocks(described[name], 6)
        flags = list(LOAD_FLAGS) if name in FLAGGED_MARTS else []
        flags = list(PRIMARY_VALUES) if name in STATS_MARTS else flags
        assert list(last)[len(last) - len(flags) - 1 :] == ["is_final", *flags], name
        assert last["is_final"] == (
            "      - name: is_final\n"
            "        data_type: boolean\n"
            "        description: '{{ doc(\"is_final\") }}'\n"
            "        config:\n"
            "          meta:\n"
            "            metabase:\n"
            "              display_name: Is Final\n"
            "              semantic_type: type/Category\n"
            "              has_field_values: list\n"
        ), name
    # The views of the entities have no day of a load.
    for name in set(MART_KEYS) - set(FACT_MARTS):
        assert "is_final" not in described[name], name


# The flags of the answers of a load of web analytics (ADR-0054, C8b of #228), as FLAGS of
# airflow/dags/agoranomos_pipelines/loads.py names them, read without importing dlt.
LOADS_PY = DBT.parent / "airflow" / "dags" / "agoranomos_pipelines" / "loads.py"
LOAD_FLAGS = next(
    tuple(ast.literal_eval(node.value))
    for node in ast.parse(LOADS_PY.read_text(encoding="utf-8")).body
    if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "FLAGS"
)
# The views that end with the flags, after is_final, and the text of their columns.
FLAGGED_MARTS = ("web_sessions_daily",)
WEB_FLAG_COLUMNS = (
    "    ) as is_final,\n" + "".join(f"    l.{flag},\n" for flag in LOAD_FLAGS)[:-2] + "\nfrom "
)
# The views of statistics end with the value of the primary conversion actions, after is_final
# (ADR-0056): that of the campaigns from the lateral join of conversions_primary, 0 on a whole day
# without a primary conversion and none on a partial day, in the currency of the account and at
# the rate of its day, as conversion_value_reporting is computed, and none at the lower levels,
# whose conversions by action are a module (ADR-0036).
STATS_MARTS = ("ad_stats_campaign_daily", "ad_stats_ad_group_daily", "ad_stats_ad_daily")
PRIMARY_VALUES = ("conversion_value_primary", "conversion_value_primary_reporting")
PRIMARY_VALUE_COLUMNS = (
    "    ) as is_final,\n"
    "    cast(\n"
    "        case when not f.is_partial_day then coalesce(q.conversion_value_primary, 0) end\n"
    "        as numeric(18,6)\n"
    "    ) as conversion_value_primary,\n"
    "    cast(\n"
    "        case when not f.is_partial_day\n"
    "            then coalesce(q.conversion_value_primary, 0) * r.rate_into_reporting_currency\n"
    "        end\n"
    "        as numeric(18,6)\n"
    "    ) as conversion_value_primary_reporting\n"
    "from "
)
NULL_VALUE_COLUMNS = (
    "    ) as is_final,\n"
    "    cast(null as numeric(18,6)) as conversion_value_primary,\n"
    "    cast(null as numeric(18,6)) as conversion_value_primary_reporting\n"
    "from "
)
AFTER_IS_FINAL = {
    "web_sessions_daily": WEB_FLAG_COLUMNS,
    "ad_stats_campaign_daily": PRIMARY_VALUE_COLUMNS,
    "ad_stats_ad_group_daily": NULL_VALUE_COLUMNS,
    "ad_stats_ad_daily": NULL_VALUE_COLUMNS,
}


def test_the_flags_of_a_load_go_from_the_journal_through_the_pin_to_the_view_of_sessions():
    # ADR-0054: the four flags under the names of the journal of GA4, in core.loads from the
    # migration 0012, in the macro of the pin, in the view of sessions and in ops_loads, with a doc
    # block each, as two models have them, and the metadata of a boolean of a mart.
    assert LOAD_FLAGS == (
        "is_subject_to_thresholding",
        "has_data_loss_from_other_row",
        "is_sampled",
        "is_truncated",
    )
    migration = (MIGRATIONS / "0012_add_the_flags_of_a_load.sql").read_text(encoding="utf-8")
    for flag in LOAD_FLAGS:
        assert f"ALTER TABLE core.loads ADD COLUMN {flag} boolean;\n" in migration, flag
    pin = PIN.read_text(encoding="utf-8")
    assert (
        "{{- return([\n    " + ", ".join(f"'{flag}'" for flag in LOAD_FLAGS) + ",\n]) -}}"
    ) in pin
    # The pin names the flags among the columns of core.loads and takes each from a journal that
    # has it, and none from one that does not.
    assert "    kind,\n    {{ load_flags() | join(', ') }}\n)" in pin
    assert "{% else %}'window'{% endif %},\n    {{ journal_flags(journal, 'j.') }}\nfrom " in pin
    assert (
        "{%- if flag in names %}{{ prefix }}{{ flag }}{% else %}cast(null as boolean){% endif %}"
        " as {{ flag }}"
    ) in pin
    assert "adapter.get_columns_in_relation(journal) | map(attribute='name')" in pin
    ops = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert (
        "        {{ journal_flags(\n"
        "            load_relation(source(source_name, '_agoranomos_loads')) if execute else none\n"
        "        ) }}\n"
    ) in ops
    # Of the last whole load that the journal holds of the account.
    assert (
        "    (array_agg({{ flag }} order by loaded_at desc)\n"
        "        filter (where not is_intraday and loaded_at is not null))[1] as {{ flag }}\n"
    ) in ops
    docs = (DBT / "models" / "_docs.md").read_text(encoding="utf-8")
    ops_yaml = blocks(
        blocks((DBT / "models" / "ops" / "_ops__models.yml").read_text(encoding="utf-8"), 2)[
            "ops_loads"
        ],
        6,
    )
    marts = blocks(
        blocks((DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8"), 2)[
            "web_sessions_daily"
        ],
        6,
    )
    for flag in LOAD_FLAGS:
        assert f"{{% docs {flag} %}}\n" in docs, flag
        assert f"description: '{{{{ doc(\"{flag}\") }}}}'" in ops_yaml[flag], flag
        assert marts[flag].startswith(
            f"      - name: {flag}\n"
            "        data_type: boolean\n"
            f"        description: '{{{{ doc(\"{flag}\") }}}}'\n"
        ), flag
        assert "semantic_type: type/Category\n" in marts[flag], flag
        assert "has_field_values: list\n" in marts[flag], flag


def test_a_run_keeps_a_view_of_the_marts_that_exists():
    # ADR-0039: a run of the transform leaves a view of marts that exists as it is, and its tests
    # run; a relation of another kind, a table of v0.4, becomes a view, and rebuild_views builds
    # them all again.
    text = (DBT / "macros" / "marts_view.sql").read_text(encoding="utf-8")
    assert "{% materialization view, default %}" in text
    assert "{%- set existing = load_cached_relation(this) -%}" in text
    assert (
        "{%- if model.schema == 'marts' and existing is not none and existing.is_view\n"
        "        and not var('rebuild_views', false) -%}"
    ) in text
    assert "{{- return({'relations': [this.incorporate(type='view')]}) -}}" in text
    assert text.rstrip().endswith(
        "{{- return(dbt.materialization_view_default()) -}}\n{% endmaterialization %}"
    )
    overrides = [
        path.name
        for path in (DBT / "macros").rglob("*.sql")
        if "{% materialization" in path.read_text(encoding="utf-8")
    ]
    assert overrides == ["marts_view.sql"]


# The foreign keys of the marts in Metabase (ADR-0034): the column of each name, in every mart but
# the one whose key it is, points at that key. Metabase joins a foreign key on its one column, so
# only a key of one column can be a target: an account, a campaign, an ad group and an ad are each
# a key only with its platform and its account, and their IDs have no foreign key.
FOREIGN_KEYS = {"client_id": "clients", "platform": "ad_platforms"}


def test_the_foreign_keys_of_the_marts_point_at_a_key_of_one_column():
    text = (DBT / "models" / "marts" / "_marts__models.yml").read_text(encoding="utf-8")
    found = 0
    for mart, block in blocks(text, 2).items():
        for column, lines in blocks(block, 6).items():
            semantic = re.search(r"semantic_type: ([\w/]+)", lines).group(1)
            target = re.search(r"fk_target_table: ([\w.]+)\n +fk_target_field: (\w+)\n", lines)
            home = FOREIGN_KEYS.get(column)
            if home is None or mart == home:
                assert "fk_target" not in lines, (mart, column)
            if home is None:
                assert semantic not in ("type/FK", "type/PK"), (mart, column)
            elif mart == home:
                assert (semantic, MART_KEYS[mart]) == ("type/PK", f"[{column}]")
            else:
                found += 1
                assert semantic == "type/FK", (mart, column)
                assert target is not None, (mart, column)
                assert target.groups() == (f"marts.{home}", column), (mart, column)
    assert found == 20


def seed_rows(name: str) -> list[dict[str, str]]:
    with (SEEDS / f"{name}.csv").open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def described_seed_columns(text: str) -> dict[str, set[str]]:
    """The seeds of _seeds.yml that have a description, each with its columns that have one."""
    found = {}
    for block in re.split(r"^(?=  - name: )", text, flags=re.MULTILINE):
        seed = re.match(r"  - name: (\w+)\n    description:", block)
        if seed:
            pattern = r"^      - name: (\w+)\n        description:"
            found[seed.group(1)] = set(re.findall(pattern, block, flags=re.MULTILINE))
    return found


def test_every_seed_has_a_description_and_its_columns_have_one():
    seeds = {path.stem for path in SEEDS.glob("*.csv")}
    assert seeds == {
        "seed_ad_platforms",
        "seed_conversion_actions",
        "seed_iso_4217_currencies",
        "seed_iana_time_zones",
    }
    described = described_seed_columns((SEEDS / "_seeds.yml").read_text(encoding="utf-8"))
    assert seeds <= described.keys(), sorted(seeds - described.keys())
    for seed in seeds:
        with (SEEDS / f"{seed}.csv").open(encoding="utf-8", newline="") as file:
            header = set(next(csv.reader(file)))
        assert header == described[seed], (seed, sorted(header ^ described[seed]))


def test_the_seeds_go_to_staging_and_comment_their_tables():
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    pattern = (
        r"^seeds:\n  agoranomos:\n(?:    #.*\n)*    \+schema: staging\n"
        r"    \+persist_docs:\n      relation: true\n      columns: true$"
    )
    assert re.search(pattern, project, flags=re.MULTILINE)
    assert 'seed-paths: ["seeds"]' in project


def test_the_intermediate_models_are_views_in_staging():
    # ADR-0025: until an AI role needs to tell them apart, intermediate models are views in staging,
    # but for the checks of G1 and the days of the windows of the facts, which each run fills anew,
    # as the days of the pin are (ADR-0035, ADR-0038), and the current campaigns, ad groups and
    # ads, which their versions, their dimensions and their tests read four times a run (C8 of the
    # audit of 24 November 2026), and the currencies of the listed accounts and the rates of the
    # file of the deployment, which the view ops_rates reads, so that it stays through a run
    # (defect I).
    project = (DBT / "dbt_project.yml").read_text(encoding="utf-8")
    pattern = r"^    intermediate:\n      \+schema: staging\n      \+materialized: view$"
    assert re.search(pattern, project, flags=re.MULTILINE)
    tables = {
        path.stem
        for path in (DBT / "models" / "intermediate").glob("*.sql")
        if "materialized=" in path.read_text(encoding="utf-8")
    }
    assert tables == {
        "int_g1_failures",
        "int_window_days",
        "int_campaigns__current",
        "int_ad_groups__current",
        "int_ads__current",
        "int_accounts__currencies",
        "int_rates__given",
    }


def test_the_reporting_currency_is_written_one_way_everywhere():
    # dbt renders env_var() in meta and in the arguments of tests, but not a project var whose
    # value holds Jinja (dbt 1.12.5): every YAML file writes the one expression.
    for path in [*(DBT / "models").rglob("*.yml"), DBT / "dbt_project.yml"]:
        text = path.read_text(encoding="utf-8")
        assert "var('reporting_currency" not in text, path.name
        for found in re.findall(r"\{\{[^}]*AGORANOMOS_REPORTING_CURRENCY[^}]*\}\}", text):
            assert found == REPORTING, (path.name, found)
    macro = (DBT / "macros" / "reporting_currency.sql").read_text(encoding="utf-8")
    assert "env_var('AGORANOMOS_REPORTING_CURRENCY', 'USD')" in macro


def test_the_conversion_actions_of_the_seed_have_a_known_category_and_one_row_each():
    rows = seed_rows("seed_conversion_actions")
    keys = [(r["platform"], r["conversion_action_id"]) for r in rows]
    assert len(keys) == len(set(keys))
    categories = {"purchase", "lead", "sign_up", "add_to_cart", "app_install", "other"}
    assert {r["conversion_category"] for r in rows} <= categories
    assert {r["is_primary"] for r in rows} <= {"true", "false"}
    # Meta counts the same purchases twice, by the pixel and as omni_purchase: one of them counts.
    meta = {
        r["conversion_action_id"]: r["is_primary"] for r in rows if r["platform"] == "demo_social"
    }
    assert meta["offsite_conversion.fb_pixel_purchase"] == "true"
    assert meta["omni_purchase"] == "false"


def test_the_seed_of_platforms_names_every_demo_platform_and_what_it_mimics():
    rows = {r["platform"]: r for r in seed_rows("seed_ad_platforms")}
    from agoranomos_pipelines.demo import platforms

    # And the real sources, which mimic nothing: the rates of the ECB, Google Ads (ADR-0032), Meta
    # (ADR-0050), GA4 (ADR-0054), the rates of the Bank of Italy and of the NBK (ADR-0042), and
    # TikTok (ADR-0053), whose loads, as those of GA4, read their windows here before their
    # staging exists.
    assert set(rows) == {
        *platforms.PLATFORMS,
        "bank_of_italy",
        "ecb",
        "ga4",
        "google_ads",
        "meta_ads",
        "nbk",
        "tiktok_ads",
    }
    for code, platform in platforms.PLATFORMS.items():
        assert rows[code]["mimics"] == platform.mimics
        assert rows[code]["is_demo"] == "true"
    assert rows["bank_of_italy"] == {
        "platform": "bank_of_italy",
        "platform_name": "Bank of Italy",
        "kind": "exchange_rates",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "14",
    }
    assert rows["ecb"] == {
        "platform": "ecb",
        "platform_name": "European Central Bank",
        "kind": "exchange_rates",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "14",
    }
    assert rows["ga4"] == {
        "platform": "ga4",
        "platform_name": "Google Analytics 4",
        "kind": "web_analytics",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "14",
    }
    assert rows["google_ads"] == {
        "platform": "google_ads",
        "platform_name": "Google Ads",
        "kind": "ads",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "90",
    }
    assert rows["meta_ads"] == {
        "platform": "meta_ads",
        "platform_name": "Meta Ads",
        "kind": "ads",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "28",
    }
    assert rows["tiktok_ads"] == {
        "platform": "tiktok_ads",
        "platform_name": "TikTok Ads",
        "kind": "ads",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "28",
    }
    assert rows["nbk"] == {
        "platform": "nbk",
        "platform_name": "National Bank of Kazakhstan",
        "kind": "exchange_rates",
        "mimics": "",
        "is_demo": "false",
        "restatement_window_days": "14",
    }


def test_the_seeds_of_currencies_and_time_zones_hold_what_the_demo_uses():
    currencies = {r["currency_code"] for r in seed_rows("seed_iso_4217_currencies")}
    zones = {r["time_zone"] for r in seed_rows("seed_iana_time_zones")}
    from agoranomos_pipelines.demo import world

    assert {a.currency for a in world.ACCOUNTS} <= currencies
    assert len(currencies) > 150
    assert {a.time_zone for a in world.ACCOUNTS} <= zones
    assert "Etc/GMT+8" in zones
    assert len(zones) > 400


STAGING = DBT / "models" / "staging"
DAGS_PIPELINES = DBT.parent / "airflow" / "dags" / "agoranomos_pipelines"


def meta_insights(level: str) -> list[str]:
    """The insights of Meta at a level, with their child tables of actions."""
    return [f"insights_{level}", f"insights_{level}__actions", f"insights_{level}__action_values"]


# The staging models of the platforms of the demo (ADR-0025), by platform: each is one call of the
# macro of the shape of its API, over these raw tables of the platform, in this order, with the
# level of a report of statistics or conversions where it is not that of campaigns (ADR-0034).
SHAPED: dict[str, dict[str, Any]] = {
    "demo_search": {
        "campaign_stats": ("google_ads_stats", ["campaign_stats"]),
        "campaign_conversions": ("google_ads_conversions", ["campaign_conversions"]),
        "accounts": ("google_ads_accounts", ["customer_clients"]),
        "campaigns": ("google_ads_campaigns", ["campaigns"]),
        "ad_groups": ("google_ads_ad_groups", ["ad_groups"]),
        "ad_group_stats": ("google_ads_stats", ["ad_group_stats"], "ad_group"),
        "ad_group_conversions": ("google_ads_conversions", ["ad_group_conversions"], "ad_group"),
        "ads": ("google_ads_ads", ["ads"]),
        "ad_stats": ("google_ads_stats", ["ad_stats"], "ad"),
        "ad_conversions": ("google_ads_conversions", ["ad_conversions"], "ad"),
    },
    "demo_social": {
        "campaign_stats": ("meta_stats", ["insights_campaign"]),
        "campaign_conversions": ("meta_conversions", meta_insights("campaign")),
        "accounts": ("meta_accounts", ["ad_accounts"]),
        "campaigns": ("meta_campaigns", ["campaigns"]),
        "ad_groups": ("meta_ad_groups", ["adsets"]),
        "ad_group_stats": ("meta_stats", ["insights_adset"], "ad_group"),
        "ad_group_conversions": ("meta_conversions", meta_insights("adset"), "ad_group"),
        "ads": ("meta_ads", ["ads"]),
        "ad_stats": ("meta_stats", ["insights_ad"], "ad"),
        "ad_conversions": ("meta_conversions", meta_insights("ad"), "ad"),
    },
    "demo_video": {
        "campaign_stats": ("tiktok_stats", ["report_campaign_daily"]),
        "campaign_conversions": ("tiktok_conversions", ["report_campaign_daily"]),
        "accounts": ("tiktok_accounts", ["advertisers"]),
        "campaigns": ("tiktok_campaigns", ["campaigns"]),
        "ad_groups": ("tiktok_ad_groups", ["adgroups"]),
        "ad_group_stats": ("tiktok_stats", ["report_adgroup_daily"], "ad_group"),
        "ad_group_conversions": ("tiktok_conversions", ["report_adgroup_daily"], "ad_group"),
        "ads": ("tiktok_ads", ["ads"]),
        "ad_stats": ("tiktok_stats", ["report_ad_daily"], "ad"),
        "ad_conversions": ("tiktok_conversions", ["report_ad_daily"], "ad"),
    },
    "demo_web": {
        "properties": ("ga4_properties", ["properties"]),
        "sessions_daily": ("ga4_sessions_daily", ["report_sessions_daily"]),
    },
    "demo_fx": {"rates_daily": ("euro_rates", ["rates_daily"])},
}
STATS_KEY = ["report_date", "platform", "account_id", "campaign_id"]
ACCOUNT_KEY = ["platform", "account_id"]
AD_GROUP_KEY = ["report_date", "platform", "account_id", "ad_group_id"]
AD_KEY = [*AD_GROUP_KEY, "ad_id"]
METRICS = ["impressions", "clicks", "spend"]
CONVERTED = ["conversions", "conversion_value"]
# What the checks of int_g1_failures check for each kind of staging model of a platform, for each
# account, as the tests of staging checked it for all accounts at once before (ADR-0035): its key,
# the columns that must be there, and those that are zero or more; and, for the accounts and the
# properties, the currency and the time zone, against the seeds (IN_SEEDS).
CHECKED = {
    "campaign_stats": (
        STATS_KEY,
        [*STATS_KEY, "impressions", "clicks", "spend"],
        ["impressions", "clicks", "spend"],
    ),
    "campaign_conversions": (
        [*STATS_KEY, "conversion_action_id"],
        [*STATS_KEY, "conversion_action_id", "conversions", "conversion_value"],
        ["conversions", "conversion_value"],
    ),
    "accounts": (ACCOUNT_KEY, [*ACCOUNT_KEY, "currency", "time_zone"], []),
    "campaigns": (
        [*ACCOUNT_KEY, "campaign_id"],
        [*ACCOUNT_KEY, "campaign_id", "load_id", "observed_name"],
        [],
    ),
    "ad_group_stats": (AD_GROUP_KEY, [*AD_GROUP_KEY, "campaign_id", *METRICS], METRICS),
    "ad_group_conversions": (
        [*AD_GROUP_KEY, "conversion_action_id"],
        [*AD_GROUP_KEY, "campaign_id", "conversion_action_id", *CONVERTED],
        CONVERTED,
    ),
    "ad_stats": (AD_KEY, [*AD_KEY, "campaign_id", *METRICS], METRICS),
    "ad_conversions": (
        [*AD_KEY, "conversion_action_id"],
        [*AD_KEY, "campaign_id", "conversion_action_id", *CONVERTED],
        CONVERTED,
    ),
    "ad_groups": (
        [*ACCOUNT_KEY, "ad_group_id"],
        [*ACCOUNT_KEY, "campaign_id", "ad_group_id", "load_id", "observed_name"],
        [],
    ),
    "ads": (
        [*ACCOUNT_KEY, "ad_group_id", "ad_id"],
        [*ACCOUNT_KEY, "campaign_id", "ad_group_id", "ad_id", "load_id"],
        [],
    ),
    "properties": (
        ["platform", "property_id"],
        ["platform", "property_id", "currency", "time_zone"],
        [],
    ),
    "sessions_daily": (
        [
            "report_date",
            "property_id",
            "session_source",
            "session_medium",
            "session_campaign_name",
            "session_campaign_id",
            "session_default_channel_group",
        ],
        [
            "report_date",
            "property_id",
            "session_source",
            "session_medium",
            "session_campaign_name",
            "session_campaign_id",
            "session_default_channel_group",
            "sessions",
        ],
        ["sessions", "engaged_sessions", "key_events"],
    ),
    "rates_daily": (
        ["rate_date", "base_currency", "quote_currency"],
        ["rate_date", "base_currency", "quote_currency", "rate", "rate_source"],
        ["rate"],
    ),
}
# The kinds whose data G1 checks for each account: the facts and the lists of accounts and of
# properties. The lists of the entities, which staging reads from the newest load of each account,
# and the rates, which name no account, keep their tests in staging.
BY_ACCOUNT = {
    "campaign_stats",
    "campaign_conversions",
    "ad_group_stats",
    "ad_group_conversions",
    "ad_stats",
    "ad_conversions",
    "sessions_daily",
    "accounts",
    "properties",
}
# The columns of a row that no account can get wrong alone, which the tests of staging still
# check for all accounts: the day, the platform and the account of a fact, which the join of
# newest_load guarantees, and the platform and the ID of an account or a property, without which
# no check can name the account.
NAMED_BY_THE_LOAD = {
    "sessions_daily": ["report_date", "property_id"],
    "accounts": ACCOUNT_KEY,
    "properties": ["platform", "property_id"],
}
# The critical tests of each kind of staging model: its key, which unique_combination checks, or
# none, the columns that not_null checks, and those that non_negative checks.
CRITICAL = {
    kind: (None, NAMED_BY_THE_LOAD.get(kind, STATS_KEY[:3]), []) if kind in BY_ACCOUNT else checked
    for kind, checked in CHECKED.items()
}
# The key test of a model, with its columns in flow style.
UNIQUE = r"^      - unique_combination:\n          arguments:\n            columns: \[(.*)\]$"
# The columns of an account or a property that must be in a seed: the seed and its column, which
# the checks of int_g1_failures read.
IN_SEEDS = {
    "currency": ("seed_iso_4217_currencies", "currency_code"),
    "time_zone": ("seed_iana_time_zones", "time_zone"),
}


def blocks(text: str, indent: int) -> dict[str, str]:
    """The items of a list of YAML with a name, by their name: those whose dash is at indent."""
    found = {}
    for block in re.split(rf"^(?= {{{indent}}}- name: )", text, flags=re.MULTILINE):
        item = re.match(rf" {{{indent}}}- name: (\w+)\n", block)
        if item:
            found[item.group(1)] = block
    return found


def column_tests(block: str) -> set[str]:
    """The names of the tests of a column: a list on the line of data_tests, or a list below it."""
    tests = set(re.findall(r"^          - (\w+)", block, flags=re.MULTILINE))
    flow = re.search(r"^        data_tests: \[(.*)\]$", block, flags=re.MULTILINE)
    if flow:
        tests |= {name.strip() for name in flow.group(1).split(",")}
    return tests


# The kinds of staging models that read a fact table of raw, whose loads each append their rows:
# each reads its table through newest_load, the rows of the newest whole load of each account and
# day (ADR-0038), and the other kinds, the lists of the entities, through newest_list, the rows of
# the newest whole load of each account.
BY_LOAD = {
    "campaign_stats",
    "campaign_conversions",
    "ad_group_stats",
    "ad_group_conversions",
    "ad_stats",
    "ad_conversions",
    "sessions_daily",
    "rates_daily",
    "account_totals",
}
# How the rows of a list of a platform of the demo name the account, where not as the facts of
# its source do (newest_load_sources): the list of accounts of the manager of demo_search, and the
# properties of demo_web, whose name holds the ID after properties/.
LIST_ACCOUNTS = {
    ("demo_search", "accounts"): "'r.customer_client__id'",
    ("demo_web", "properties"): "\"split_part(r.name, '/', 2)\"",
}


def converted(code: str, model: str) -> list[str]:
    """The argument that passes the conversions of the campaigns to the statistics of the
    campaigns of a platform, so that a campaign day with a conversion keeps its row (nonzero)."""
    if model != "campaign_stats":
        return []
    return [f"conversions=ref('stg_{code}__campaign_conversions')"]


def test_each_staging_model_of_a_platform_is_one_call_of_the_shape_of_its_api():
    # With the code of the platform of its folder and the raw tables of its own dataset: a model
    # that passed the code of another platform would still pass its key tests. A model of a fact
    # reads the table of the fact by load, and the child tables of the actions of Meta follow their
    # rows. No model names a seed: the checks of int_g1_failures read the currencies and the time
    # zones, which the tests of the accounts and the properties read before.
    from agoranomos_pipelines.demo import platforms

    assert set(SHAPED) == set(platforms.PLATFORMS)
    found = {path.relative_to(STAGING).as_posix() for path in STAGING.glob("demo_*/*.sql")}
    wanted = {f"{code}/stg_{code}__{model}.sql" for code in SHAPED for model in SHAPED[code]}
    assert found == wanted, sorted(found ^ wanted)
    for code, models in SHAPED.items():
        dataset = platforms.PLATFORMS[code].dataset
        for model, (macro, tables, *level) in models.items():
            path = STAGING / code / f"stg_{code}__{model}.sql"
            comment, *body = path.read_text(encoding="utf-8").splitlines()
            relations = [f"demo_source('{dataset}', '{table}')" for table in tables]
            facts = {fact.table for fact in platforms.PLATFORMS[code].facts}
            if model in BY_LOAD:
                assert tables[0] in facts, (code, model)
                days = "ref('stg_loads__newest_days')"
                relations[0] = f"newest_load({relations[0]}, '{dataset}', {days})"
            else:
                assert tables[0] not in facts, (code, model)
                account = LIST_ACCOUNTS.get((code, model))
                loads = "ref('stg_loads__newest_lists')" + (f", {account}" if account else "")
                relations[0] = f"newest_list({relations[0]}, '{dataset}', {loads})"
            relations = ", ".join(relations)
            arguments = ", ".join(
                [relations, f"'{code}'", *(f"'{name}'" for name in level), *converted(code, model)]
            )
            assert comment.startswith(f"-- {path.name}: "), path.name
            assert body == [f"{{{{ {macro}({arguments}) }}}}"], path.name


def test_staging_reads_the_newest_pinned_load_of_each_account_and_day():
    # The rule of ADR-0038 and ADR-0046, and the findings of the checks of November 2026 (#188,
    # #191): only the loads that a run pinned, only the accounts that loaded, the newest load as a
    # number among the pinned and the accepted, rows of the pinned only, and of the accepted only
    # those newer than the oldest pinned load of the account, which alone can win a day.
    text = (DBT / "macros" / "newest_load.sql").read_text(encoding="utf-8")
    pinned = text[text.index("{% macro pinned_loads(") :]
    pinned = pinned[: pinned.index("{%- endmacro %}")]
    assert "where p.source = '{{ source }}' and p.status = 'pinned' and p.outcome = 'loaded'" in (
        pinned
    )
    assert "where a.source = '{{ source }}' and a.status = 'accepted' and a.outcome = 'loaded'" in (
        pinned
    )
    # Of one rank, whole or intraday, the accepted loads newer than the oldest pinned one count;
    # an accepted whole load counts on the days of a pinned intraday load whatever their load IDs
    # (ADR-0051).
    assert (
        "on oldest.account_id = a.account_id and oldest.is_intraday = (a.kind = 'intraday')\n"
        "            and a.load_id::numeric > oldest.load_number"
    ) in pinned
    assert "min(load_id::numeric) as load_number" in pinned
    assert "group by account_id, kind = 'intraday'" in pinned
    assert (
        "            a.account_id, a.load_id, a.kind, greatest(a.window_from, i.window_from),\n"
        "            least(a.window_to, i.window_to), a.status\n"
    ) in pinned
    assert "and i.status = 'pinned' and i.outcome = 'loaded' and i.kind = 'intraday'" in pinned
    assert "select distinct on (l.account_id, w.day)" in pinned
    # A whole load before an intraday one, and then the largest load ID.
    assert "order by l.account_id, w.day, l.kind = 'intraday', l.load_id::numeric desc" in pinned
    assert pinned.rstrip().endswith("where d.status = 'pinned'")
    # The lists leave out the loads of the kind intraday, which take none.
    lists = text[text.index("{% macro newest_lists(") :]
    lists = lists[: lists.index("{%- endmacro %}")]
    assert lists.count("kind <> 'intraday'") == 2
    # The pin is the one thing that reads the raw journals and _dlt_loads to choose loads.
    assert "_dlt_loads" not in pinned
    assert "_agoranomos_loads" not in pinned
    # The days are a table of each run, with the statistics of PostgreSQL, joined by one key.
    assert "    from {{ days }}\n" in text
    assert "    where source = '{{ source_name[4:] }}'\n) as d" in text
    # Before a run has filled the table, its rows as a query, as after an update that brings it.
    assert "{%- if execute and load_relation(days) is none %}" in text
    assert "    from ({{ pinned_loads(source_name, pinned_loads_journal()) }}) as days" in text
    assert "on d.load_key = {{ newest_load_key(source_name, 'r._dlt_load_id', account, day) }}" in (
        text
    )
    assert (
        "api.Relation.create(database=target.database, schema='core', identifier='loads')" in text
    )
    model = (STAGING / "loads" / "stg_loads__newest_days.sql").read_text(encoding="utf-8")
    assert "materialized='incremental'" in model
    assert 'pre_hook=["{% if is_incremental() %}delete from {{ this }}{% endif %}"]' in model
    assert 'post_hook=["analyze {{ this }}"]' in model
    assert "{%- for source_name in newest_load_sources() %}" in model
    assert "{{ pinned_loads(source_name, source('core', 'loads')) }}" in model
    # The lists too: the newest load of each account is a table of each run, with its statistics,
    # joined by one key, as a subquery over core.loads made the planner take a list for one row
    # and compare each ad with every other in the current entities (C8 of the audit of 24 November
    # 2026), and its rows as a query before a run has filled it.
    newest_list = text[text.index("{% macro newest_list(") :]
    newest_list = newest_list[: newest_list.index("{%- endmacro %}")]
    assert "{%- if execute and load_relation(lists) is none %}" in newest_list
    assert "    from ({{ newest_lists(source_name, pinned_loads_journal()) }}) as lists" in (
        newest_list
    )
    assert "    from {{ lists }}\n" in newest_list
    assert "    on l.list_key = {{ newest_list_key(source_name, 'r._dlt_load_id', account) }}" in (
        newest_list
    )
    assert "{{ newest_list_key(source_name, 'n.load_id', 'n.account_id') }} as list_key" in lists
    accounts = text[text.index("{% macro newest_list_accounts(") :]
    accounts = accounts[: accounts.index("{%- endmacro %}")]
    assert "{%- if execute and load_relation(lists) is none -%}" in accounts
    assert "{{ newest_lists(source_name, pinned_loads_journal()) }}" in accounts
    assert "from {{ lists }}" in accounts
    model = (STAGING / "loads" / "stg_loads__newest_lists.sql").read_text(encoding="utf-8")
    assert "materialized='incremental'" in model
    assert 'pre_hook=["{% if is_incremental() %}delete from {{ this }}{% endif %}"]' in model
    assert 'post_hook=["analyze {{ this }}"]' in model
    assert "{%- for source_name in newest_list_sources() %}" in model
    assert "{{ newest_lists(source_name, source('core', 'loads')) }}" in model
    # The sources that take lists are those whose rows name an account: every source of the
    # newest loads but the rates, which have one account and no list.
    assert "{%- if keys[0] is not none %}{% do found.append(source_name) %}{% endif -%}" in text
    # The current entities are tables of each run, with their statistics, which their versions,
    # their dimension and their tests read.
    for view in ENTITIES.values():
        current = (INTERMEDIATE / f"{view}.sql").read_text(encoding="utf-8")
        config = model_config(current)
        assert "materialized='incremental'" in config, view
        assert "incremental_strategy='append'" in config, view
        assert 'pre_hook=["{% if is_incremental() %}delete from {{ this }}{% endif %}"]' in config
        assert 'post_hook=["analyze {{ this }}"]' in config, view
    sources = (STAGING / "loads" / "_loads__sources.yml").read_text(encoding="utf-8")
    assert "  - name: core\n" in sources
    assert "    schema: core\n" in sources
    assert "      - name: loads\n" in sources


PIN = DBT / "macros" / "pin_loads.sql"
MIGRATIONS = DBT.parent / "postgres" / "migrations"


def test_the_pin_copies_each_whole_load_once_and_skips_a_source_without_tables():
    # ADR-0046 and the check of #188: one insert ... select for each source, the journal joined
    # with _dlt_loads on the load and status 0, on conflict do nothing, a source whose tables do
    # not exist passed over, all of it in one transaction that commits, as dbt run-operation rolls
    # back what it does not commit (dbt-adapters 1.24.5, BaseConnectionManager.close).
    text = PIN.read_text(encoding="utf-8")
    assert "{%- for source_name in newest_load_sources() -%}" in text
    for table in ("_agoranomos_loads", "_dlt_loads"):
        assert (
            "adapter.get_relation(\n"
            f"            database=target.database, schema=source_name, identifier='{table}'\n"
        ) in text, table
    assert "{%- if journal is not none and finished is not none -%}" in text
    assert "insert into {{ loads }} (\n" in text
    assert (
        "    source, load_id, account_id, window_from, window_to, outcome, error, finished_at, "
        "invocation_id,\n    kind,\n    {{ load_flags() | join(', ') }}\n"
    ) in text
    assert "    l.inserted_at, '{{ invocation_id }}'::uuid,\n" in text
    # The kind of the load, window, history (ADR-0038) or intraday (ADR-0051), from a journal that
    # has the column, and window from one that does not, or from a row without it or with another.
    assert (
        "{% if kinds %}case when j.kind in ('history', 'intraday') then j.kind else 'window' end"
        "{% else %}'window'{% endif %}"
    ) in text
    assert "adapter.get_columns_in_relation(journal)" in text
    assert "join {{ finished }} as l\n    on l.load_id = j._dlt_load_id and l.status = 0\n" in text
    assert "on conflict (source, load_id, account_id) do nothing" in text
    assert "{%- set loads = pinned_loads_journal() -%}" in text
    # The lock of marts-init, shared, first, then the rows of the pin and the months of the
    # pinned windows, then one commit; then each partition in a transaction of its own; then the
    # lock goes, and a last commit (marts_init.sql).
    body = text[text.index("{% macro pin_loads() %}") : text.index("{% endmacro %}")]
    assert body.count("{%- do adapter.commit() -%}") == 3
    assert body.index("statement('wait_for_marts_init'") < body.index("statement('pin'")
    assert body.index("statement('partition'") < body.index("statement('done_with_marts_init'")
    assert body.index("statement('pin'") < body.index("statement('months'")
    assert body.index("statement('months'") < body.index("{%- do adapter.commit() -%}")
    assert "select core.ensure_partition('core.{{ fact }}'::regclass, date '{{ month }}')" in body
    assert "where l.status = 'pinned' and l.outcome = 'loaded'" in body
    # No model creates a partition, as a hook before_begin breaks the transaction of a model
    # (#191).
    for path in (DBT / "models").rglob("*"):
        if path.is_file():
            assert "ensure_partition" not in path.read_text(encoding="utf-8"), path.name


def test_the_pin_makes_the_partitions_of_the_facts_that_each_source_is_to_write():
    # The sources of the pin are those whose fact tables staging reads by load; the ad platforms
    # write the four facts of ads, the web analytics the fact of sessions, and the rates a table of
    # the core without partitions (ADR-0036). Every fact of the migrations is in the list.
    text = PIN.read_text(encoding="utf-8")
    macro = text[text.index("{% macro pinned_load_facts() -%}") :]
    ads = re.search(r"\{%- set ads = \[(.*?)\] -%\}", macro, flags=re.DOTALL).group(1)
    ad_facts = re.findall(r"'(\w+)'", ads)
    facts = {
        source: ad_facts if listed == "ads" else re.findall(r"'(\w+)'", listed)
        for source, listed in re.findall(r"^    '(raw_\w+)': (ads|\[.*\]),$", macro, re.MULTILINE)
    }
    newest = (DBT / "macros" / "newest_load.sql").read_text(encoding="utf-8")
    sources = set(re.findall(r"^    '(raw_\w+)': \(", newest, flags=re.MULTILINE))
    assert set(facts) == sources
    migration = (MIGRATIONS / "0005_create_the_facts.sql").read_text(encoding="utf-8")
    partitioned = set(
        re.findall(
            r"^CREATE TABLE core\.(\w+) \(\n(?:.*\n)*?\) PARTITION BY RANGE \(report_date\);$",
            migration,
            flags=re.MULTILINE,
        )
    )
    assert len(partitioned) == 5, sorted(partitioned)
    assert {fact for listed in facts.values() for fact in listed} == partitioned
    assert facts["raw_demo_web"] == facts["raw_ga4"] == ["web_sessions_daily"]
    assert (
        facts["raw_demo_fx"]
        == facts["raw_ecb"]
        == facts["raw_bank_of_italy"]
        == facts["raw_nbk"]
        == []
    )
    for source in (
        "raw_demo_search",
        "raw_demo_social",
        "raw_demo_video",
        "raw_google_ads",
        "raw_meta_ads",
        "raw_tiktok_ads",
    ):
        assert sorted(facts[source]) == sorted(partitioned - {"web_sessions_daily"}), source
    rates = (MIGRATIONS / "0007_create_the_rates.sql").read_text(encoding="utf-8")
    assert "PARTITION BY" not in rates


def test_newest_load_names_the_account_and_the_day_of_each_source_as_its_load_does():
    # For the demo, as the fact tables of platforms.py hold them, through which each load records
    # its windows; Google Ads has the shape of demo_search, Meta that of demo_social, TikTok that
    # of demo_video, GA4 that of demo_web, and the rates of the ECB and of the Bank of Italy, one
    # account.
    from agoranomos_pipelines.demo import platforms

    text = (DBT / "macros" / "newest_load.sql").read_text(encoding="utf-8")
    keys = {
        source: ast.literal_eval(f"({pair.replace('(none,', '(None,')})")
        for source, pair in re.findall(r"^    '(raw_\w+)': (\(.*\)),$", text, flags=re.MULTILINE)
    }
    assert set(keys) == {
        *(platform.dataset for platform in platforms.PLATFORMS.values()),
        "raw_bank_of_italy",
        "raw_ecb",
        "raw_ga4",
        "raw_google_ads",
        "raw_meta_ads",
        "raw_nbk",
        "raw_tiktok_ads",
    }

    def plain(sql):
        return sql.replace("r.", "").replace('"', "") if sql is not None else None

    for platform in platforms.PLATFORMS.values():
        account, day = (plain(sql) for sql in keys[platform.dataset])
        for fact in platform.facts:
            assert day == plain(fact.day_date_sql), (platform.code, fact.table)
            if fact.account_sql is None:
                assert account is None, platform.code
            elif fact.account_text == "{}":
                assert account == plain(fact.account_sql), platform.code
            else:
                # An ID written with a prefix, as properties/{} of GA4.
                prefix = fact.account_text.removesuffix("{}")
                assert prefix.count("/") == 1, platform.code
                assert account == f"split_part({plain(fact.account_sql)}, '/', 2)", platform.code
    assert keys["raw_google_ads"] == keys["raw_demo_search"]
    assert keys["raw_meta_ads"] == keys["raw_demo_social"]
    assert keys["raw_tiktok_ads"] == keys["raw_demo_video"]
    assert keys["raw_ga4"] == keys["raw_demo_web"]
    assert keys["raw_ecb"] == (None, "cast(r.time_period as date)")
    assert keys["raw_bank_of_italy"] == (None, "cast(r.reference_date as date)")
    # The NBK writes its day as DD.MM.YYYY, in the column date of each item (nbk.py).
    assert keys["raw_nbk"] == (None, "to_date(r.date, 'DD.MM.YYYY')")


def test_every_table_of_the_demo_can_be_missing():
    # A deployment without the profile demo never loads these tables, and its model must build all
    # the same: each goes through demo_source, which needs the columns of the table.
    named = set(
        re.findall(
            r"^    '(raw_demo_\w+\.\w+)': \{$",
            (DBT / "macros" / "demo_source.sql").read_text(encoding="utf-8"),
            flags=re.MULTILINE,
        )
    )
    used = set()
    for path in (DBT / "models").rglob("*.sql"):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"(?<![_a-z])source\('raw_demo", text), path.name
        used |= {
            f"{schema}.{table}"
            for schema, table in re.findall(r"demo_source\('(raw_demo_\w+)', '(\w+)'\)", text)
        }
    assert used == named


def test_the_sources_of_a_platform_are_the_tables_that_its_load_writes():
    # dlt writes a table for each table of the shape of the platform, and a child table for each
    # list in it, such as insights_campaign__actions of Meta.
    from agoranomos_pipelines.demo import platforms, shapes

    for code, platform in platforms.PLATFORMS.items():
        # And the journal of the loads (sources.py), which staging and the Ops collection read,
        # and the loads of dlt, whose whole loads staging reads.
        written = {"_agoranomos_loads", "_dlt_loads"}
        for (owner, table), shape in shapes.SHAPES.items():
            if owner == code:
                lists = [field for field, kind in shape.items() if isinstance(kind, list)]
                written |= {table, *(f"{table}__{field}" for field in lists)}
        text = (STAGING / code / f"_{code}__sources.yml").read_text(encoding="utf-8")
        [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
        assert source == platform.dataset
        assert re.search(rf"^    schema: {platform.dataset}$", text, flags=re.MULTILINE), code
        pattern = r"^      - name: (\w+)\n        description:"
        declared = set(re.findall(pattern, text, flags=re.MULTILINE))
        assert declared == written, (code, sorted(declared ^ written))


def test_the_staging_models_of_the_platforms_have_their_critical_tests():
    # Each test is an error, so a row that breaks one stops the models that read the model
    # (TestBehavior.BUILD of Cosmos): no test of staging is a warning. A test of the data of one
    # account would stop every account with it, so G1 checks those for each account instead
    # (ADR-0035), and staging keeps the tests that no account fails alone.
    for code, models in SHAPED.items():
        text = (STAGING / code / f"_{code}__models.yml").read_text(encoding="utf-8")
        assert "severity" not in text, code
        assert "relationships" not in text, code
        described = blocks(text, 2)
        assert set(described) == {f"stg_{code}__{model}" for model in models}, code
        for model in models:
            key, not_null, non_negative = CRITICAL[model]
            block = described[f"stg_{code}__{model}"]
            unique = re.findall(UNIQUE, block, flags=re.MULTILINE)
            assert [part.split(", ") for part in unique] == ([key] if key else []), (code, model)
            columns = blocks(block, 6)
            tested = {name: column_tests(column) for name, column in columns.items()}
            assert {c for c, tests in tested.items() if "not_null" in tests} == set(not_null), (
                code,
                model,
            )
            assert {c for c, tests in tested.items() if "non_negative" in tests} == set(
                non_negative
            ), (code, model)
            # Its description says which checks hold its accounts out.
            assert ("int_g1_failures checks" in folded(block, 4)) is (model in BY_ACCOUNT), model


def test_every_column_of_the_staging_of_the_platforms_takes_the_doc_block_of_its_name():
    # The staging models share their columns with the intermediate models and the marts, where
    # columns of one name say the same.
    docs = (DBT / "models" / "_docs.md").read_text(encoding="utf-8")
    written = set(re.findall(r"^\{% docs (\w+) %\}$", docs, flags=re.MULTILINE))
    for code in SHAPED:
        text = (STAGING / code / f"_{code}__models.yml").read_text(encoding="utf-8")
        for model, block in blocks(text, 2).items():
            columns = blocks(block, 6)
            assert columns, model
            for name, column in columns.items():
                description = re.search(r"^        description: (.*)$", column, flags=re.MULTILINE)
                assert description, (model, name)
                assert description.group(1) == f"'{{{{ doc(\"{name}\") }}}}'", (model, name)
                assert name in written, (model, name)


# A ref or a source in SQL or YAML, outside the comments of Jinja, which dbt does not render; dbt
# also reads one in a comment of SQL, such as -- depends_on: {{ ref('x') }}.
REF = re.compile(r"\bref\(\s*'(\w+)'\s*\)")
SOURCE = re.compile(r"\bsource\(\s*'(\w+)'\s*,\s*'(\w+)'\s*\)")
JINJA_COMMENT = re.compile(r"\{#.*?#\}", flags=re.DOTALL)


def referenced(text: str) -> list[str]:
    """The nodes that a text refs, by name, and the sources that it reads, as source:<name>.<table>,
    in their order."""
    text = JINJA_COMMENT.sub("", text)
    found = [(m.start(), m.group(1)) for m in REF.finditer(text)]
    found += [(m.start(), f"source:{m.group(1)}.{m.group(2)}") for m in SOURCE.finditer(text)]
    return [name for _, name in sorted(found)]


def ancestors(node: str, parents: dict[str, set[str]]) -> set[str]:
    """Every node that a node depends on, at any depth."""
    found: set[str] = set()
    todo = [node]
    while todo:
        for parent in parents.get(todo.pop(), set()) - found:
            found.add(parent)
            todo.append(parent)
    return found


def read_together() -> list[tuple[str, set[str]]]:
    """Each test that reads more than one node, with the nodes that it reads: a singular test of
    dbt/tests, by its file, or a generic test of a YAML file, by the node that it is on and the ref
    or source in its arguments."""
    found = []
    for path in sorted((DBT / "tests").glob("*.sql")):
        nodes = set(referenced(path.read_text(encoding="utf-8")))
        if len(nodes) > 1:
            found.append((path.name, nodes))
    for path in sorted([*(DBT / "models").rglob("*.yml"), *SEEDS.glob("*.yml")]):
        text = path.read_text(encoding="utf-8")
        if not text.startswith(("models:", "seeds:")):
            assert not referenced(text), f"{path.name}: a test outside models or seeds"
            continue
        for node, block in blocks(text, 2).items():
            found += [(f"{path.name}: {node}", {node, other}) for other in referenced(block)]
    return found


def test_a_test_of_several_nodes_is_on_one_that_depends_on_the_others():
    # The transform selects the tests of each task as buildable: a test that reads more than one
    # node runs in the test task of the node that depends on all the others, after them, and its
    # failure stops the models below that node. A test of nodes none of which depends on the others
    # runs in no task, so one of them names the others: a ref, or a -- depends_on: line.
    sql = [*(DBT / "macros").rglob("*.sql"), *(DBT / "tests" / "generic").glob("*.sql")]
    hidden = [path.name for path in sql if referenced(path.read_text(encoding="utf-8"))]
    assert not hidden, f"a ref in a macro or a generic test is not seen here: {hidden}"
    parents = {
        path.stem: set(referenced(path.read_text(encoding="utf-8")))
        for path in (DBT / "models").rglob("*.sql")
    }
    checked = read_together()
    assert len(checked) >= 8, "the tests of the intermediate models against each other"
    for where, nodes in checked:
        assert any(nodes - {node} <= ancestors(node, parents) for node in nodes), (
            where,
            sorted(nodes),
        )


INTERMEDIATE = DBT / "models" / "intermediate"
# The critical tests of each intermediate model, every one an error: its key, which
# unique_combination checks, or unique for a key of one column; the columns that not_null checks;
# the relationships of a column to a column of another model.
INTERMEDIATE_TESTS: dict[str, tuple[list[str], list[str], dict[str, Any]]] = {
    "int_clients__resolved": (["client_id"], ["client_id", "client_name"], {}),
    "int_conversion_actions__resolved": (
        ["platform", "conversion_action_id"],
        ["is_primary"],
        {},
    ),
    # The views over which the core takes its dimensions and their versions (ADR-0036).
    "int_accounts__current": (ACCOUNT_KEY, [], {}),
    "int_campaigns__current": ([*ACCOUNT_KEY, "campaign_id"], [], {}),
    "int_ad_groups__current": ([*ACCOUNT_KEY, "ad_group_id"], ["campaign_id"], {}),
    "int_ads__current": ([*ACCOUNT_KEY, "ad_group_id", "ad_id"], ["campaign_id"], {}),
    # The checks of G1 and G1a, by load, account, reason and what they read (ADR-0035).
    "int_g1_failures": (
        ["source", "load_id", "account_id", "reason", "checked"],
        ["source", "account_id", "reason", "checked"],
        {},
    ),
    # The days of the windows that the facts of the core take (ADR-0038).
    "int_window_days": (["account_sk", "report_date"], [], {}),
    # The currencies of the listed accounts, which ops_rates reads (ADR-0042).
    "int_accounts__currencies": (
        ["source", "account_id", "currency"],
        ["source", "account_id"],
        {},
    ),
    # The rates of the file of the deployment, which ops_rates reads (ADR-0042).
    "int_rates__given": (["currency", "first_day"], ["currency", "first_day"], {}),
}
RELATIONSHIPS = r"^ +to: ref\('(\w+)'\)\n +field: (\w+)$"


def split(columns: str) -> list[str]:
    return [column.strip() for column in columns.split(",")]


def test_the_intermediate_models_have_their_critical_tests():
    # A test that is missing or a warning would pass every run of dbt, and the marts would add up
    # rows that it should have stopped (TestBehavior.BUILD of Cosmos).
    text = (INTERMEDIATE / "_intermediate__models.yml").read_text(encoding="utf-8")
    found = {path.stem for path in INTERMEDIATE.glob("*.sql")}
    assert found == set(INTERMEDIATE_TESTS), sorted(found ^ set(INTERMEDIATE_TESTS))
    described = blocks(text, 2)
    assert set(described) == set(INTERMEDIATE_TESTS)
    assert "severity" not in text, "no test of the intermediate models is a warning"
    for model, (key, not_null, related) in INTERMEDIATE_TESTS.items():
        block = described[model]
        columns = blocks(block, 6)
        tested = {name: column_tests(column) for name, column in columns.items()}
        unique = [split(part) for part in re.findall(UNIQUE, block, flags=re.MULTILINE)]
        if len(key) == 1:
            assert unique == [], model
            assert {c for c, tests in tested.items() if "unique" in tests} == set(key), model
        else:
            assert unique == [key], model
            assert not any("unique" in tests for tests in tested.values()), model
        assert {c for c, tests in tested.items() if "not_null" in tests} == set(not_null), model
        assert {
            column: re.search(RELATIONSHIPS, columns[column], flags=re.MULTILINE).groups()
            for column, tests in tested.items()
            if "relationships" in tests
        } == related, model
    categories = re.search(
        r"^ +values: \[(.*)\]$", described["int_conversion_actions__resolved"], re.M
    )
    assert categories, "the categories of conversion_category"
    assert [value.strip('"') for value in split(categories.group(1))] == [
        "purchase",
        "lead",
        "sign_up",
        "add_to_cart",
        "app_install",
        "other",
    ]


# The ad platforms of the model, whose staging the facts of ads of the core read.
AD_PLATFORMS = (
    "demo_search",
    "demo_social",
    "demo_video",
    "google_ads",
    "meta_ads",
    "tiktok_ads",
)
# The sources of web analytics of the model, whose staging the fact of sessions of the core reads.
WEB_PLATFORMS = ("demo_web", "ga4")
# The tests of the sums of G2: what each compares, the fact of the core, and the staging models.
G2_SUMS: list[tuple[str, str, Any]] = [
    *(
        (f"statistics_of_{level}s", f"ad_stats_{level}_daily", f"{level}_stats")
        for level in ("campaign", "ad_group", "ad")
    ),
    ("conversions_of_campaigns", "ad_conversions_campaign_daily", "campaign_conversions"),
]
G2_SUMS = [
    (what, fact, {f"stg_{code}__{kind}" for code in AD_PLATFORMS}) for what, fact, kind in G2_SUMS
] + [("sessions", "web_sessions_daily", {f"stg_{code}__sessions_daily" for code in WEB_PLATFORMS})]


def test_the_singular_tests_of_the_model_are_errors_unless_a_row_can_be_right():
    # Clicks above impressions, a missing day and lower levels above their parents can be right,
    # so they warn; so can primary actions that do not add up to
    # conversions_primary, as a campaign day that only the report of conversions of Google Ads
    # holds has no row of statistics (ADR-0036). They read the views of the marts.
    wanted = {
        "assert_clicks_within_impressions": ({"ad_stats_campaign_daily"}, True),
        "assert_every_day_of_an_account_has_statistics": ({"ad_stats_campaign_daily"}, True),
        "assert_primary_actions_add_up_to_the_conversions": (
            {"ad_conversions_campaign_daily", "ad_stats_campaign_daily"},
            True,
        ),
        # Reports of two levels loaded at different moments can disagree on recent days.
        "assert_ad_groups_add_up_to_no_more_than_their_campaigns": (
            {"ad_stats_campaign_daily", "ad_stats_ad_group_daily"},
            True,
        ),
        "assert_ads_add_up_to_no_more_than_their_ad_groups": (
            {"ad_stats_ad_group_daily", "ad_stats_ad_daily"},
            True,
        ),
        # A quarantine and the stop of a source are the run working as meant (ADR-0035): they warn,
        # and Ops shows them, as a test at error would stop the healthy accounts too (#188).
        "assert_no_account_is_in_quarantine": ({"int_g1_failures"}, True),
        "assert_no_source_is_stopped": ({"int_g1_failures"}, True),
        # An account that leaves the settings keeps its data (ADR-0044): it warns, with the
        # registry that sets the activity, over the facts as the runs before left them, which are
        # ancestors of the registry through G1a, so it runs in the task of dim_account. It is the
        # one warning of an account that no setting names, of the client unassigned (ADR-0024).
        "assert_every_account_with_data_is_in_the_settings": (
            {
                "dim_account",
                "source:core.ad_stats_campaign_daily",
                "source:core.web_sessions_daily",
            },
            True,
        ),
        # G3 (ADR-0035, ADR-0042): a day of the windows of the facts without a rate in the core
        # would have no amount in the reporting currency.
        "assert_the_core_has_a_rate_for_every_day_of_the_windows": (
            {"int_window_days", RATES_MODEL},
            False,
        ),
        # ADR-0042 (C7 of #227): a rate of the file of the deployment in a quote of which no
        # source gives a rate could not be converted.
        "assert_each_quote_of_the_file_of_rates_has_a_rate": (
            {
                "stg_settings__rates",
                "dim_account",
                RATES_MODEL,
                "stg_bank_of_italy__rates_daily",
                "stg_nbk__rates_daily",
                "stg_ecb__rates_daily",
                "stg_demo_fx__rates_daily",
            },
            False,
        ),
        # G2 (ADR-0035): a fact that does not hold the sums of staging lost or doubled rows.
        **{
            f"assert_the_core_holds_the_{what}_of_staging": (
                {f"core_{fact}", "int_window_days", *staged},
                False,
            )
            for what, fact, staged in G2_SUMS
        },
    }
    assert {path.stem for path in (DBT / "tests").glob("*.sql")} == set(wanted)
    for name, (reads, warns) in wanted.items():
        text = (DBT / "tests" / f"{name}.sql").read_text(encoding="utf-8")
        assert set(referenced(text)) == reads, name
        assert ("{{ config(severity='warn') }}" in text) is warns, name
        assert text.count("severity") == int(warns), name


def test_every_column_of_the_intermediate_models_takes_the_doc_block_of_its_name():
    # The intermediate models share their columns with staging and the marts, where columns of
    # one name say the same.
    docs = (DBT / "models" / "_docs.md").read_text(encoding="utf-8")
    written = set(re.findall(r"^\{% docs (\w+) %\}$", docs, flags=re.MULTILINE))
    text = (INTERMEDIATE / "_intermediate__models.yml").read_text(encoding="utf-8")
    for model, block in blocks(text, 2).items():
        columns = blocks(block, 6)
        assert columns, model
        for name, column in columns.items():
            description = re.search(r"^        description: (.*)$", column, flags=re.MULTILINE)
            assert description, (model, name)
            assert description.group(1) == f"'{{{{ doc(\"{name}\") }}}}'", (model, name)
            assert name in written, (model, name)


ECB = STAGING / "ecb"
# The columns of the CSV of the ECB, as dlt names them, which the load keeps as text (ecb.py).
ECB_COLUMNS = (
    "key",
    "freq",
    "currency",
    "currency_denom",
    "exr_type",
    "exr_suffix",
    "time_period",
    "obs_value",
)


def test_the_staging_of_the_ecb_reads_its_csv_through_its_shape_even_before_a_load():
    # The DAG of the rates starts paused, so a deployment with the demo alone never has the table:
    # the model reads an empty query of the same columns until a load writes it (ADR-0032).
    text = (ECB / "stg_ecb__rates_daily.sql").read_text(encoding="utf-8")
    comment, *_ = text.splitlines()
    assert comment.startswith("-- stg_ecb__rates_daily.sql: ")
    columns = dict(re.findall(r"'(\w+)': '([\w ]+)'", text))
    assert columns == dict.fromkeys((*ECB_COLUMNS, "_dlt_load_id"), "text")
    call = "{{ ecb_exr(newest_load(relation_or_empty(source('raw_ecb', 'rates_daily'), {"
    assert text.count(call) == 1
    assert text.rstrip().endswith("}), 'raw_ecb', ref('stg_loads__newest_days')), 'ecb') }}")
    macro = (DBT / "macros" / "shapes" / "ecb_exr.sql").read_text(encoding="utf-8")
    for column in ("time_period", "currency_denom", "currency", "obs_value"):
        assert column in macro
    assert "'{{ platform }}' as rate_source" in macro


def test_the_sources_of_the_ecb_are_the_tables_that_its_load_writes():
    text = (ECB / "_ecb__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_ecb"
    assert re.search(r"^    schema: raw_ecb$", text, flags=re.MULTILINE)
    pattern = r"^      - name: (\w+)\n        description:"
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == {
        "rates_daily",
        "_agoranomos_loads",
        "_dlt_loads",
    }


def test_the_staging_of_the_ecb_has_the_critical_tests_of_the_rates_of_the_demo():
    # The model of the rates of the ECB and that of the demo give the same columns, and the same
    # tests guard both.
    ecb = (ECB / "_ecb__models.yml").read_text(encoding="utf-8").split("    data_tests:", 1)[1]
    demo = (STAGING / "demo_fx" / "_demo_fx__models.yml").read_text(encoding="utf-8")
    assert ecb == demo.split("    data_tests:", 1)[1]
    assert "severity" not in ecb


def test_the_rates_take_no_rate_of_the_demo_once_a_real_source_has_one():
    # Never a fictional rate of the demo on a day on which a real source publishes none
    # (ADR-0032, ADR-0042): the demo is a candidate only while no source of the order has a rate,
    # in staging or in the core.
    rates = (DBT / "macros" / "rates.sql").read_text(encoding="utf-8")
    assert "{%- set links = chain + ['demo_fx'] -%}" in rates
    assert (
        "    {%- if code == 'demo_fx' %}\n        and not (select found from real)\n"
        "    {%- endif %}\n"
    ) in rates
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_ecb', 'ecb')," in loads
    assert "('raw_bank_of_italy', 'bank_of_italy')," in loads


NBK = STAGING / "nbk"
# The columns that the load of the NBK writes, every one text (nbk.py).
NBK_COLUMNS = ("date", "fullname", "title", "description", "quant", "index", "change")


def test_the_staging_of_the_nbk_reads_its_feed_through_its_shape_even_before_a_load():
    # The DAG of the rates of the NBK starts paused, so the model reads an empty query of the same
    # columns until a load writes the table (ADR-0042).
    text = (DAGS_PIPELINES / "nbk.py").read_text(encoding="utf-8")
    assert 'DAY_COLUMN = "date"\n' in text
    assert 'FIELDS = ("fullname", "title", "description", "quant", "index", "change")\n' in text
    text = (NBK / "stg_nbk__rates_daily.sql").read_text(encoding="utf-8")
    comment, *_ = text.splitlines()
    assert comment.startswith("-- stg_nbk__rates_daily.sql: ")
    columns = dict(re.findall(r"'(\w+)': '([\w ]+)'", text))
    assert columns == dict.fromkeys((*NBK_COLUMNS, "_dlt_load_id"), "text")
    call = "{{ nbk_rates(newest_load(relation_or_empty(source('raw_nbk', 'rates_daily'), {"
    assert text.count(call) == 1
    assert text.rstrip().endswith("}), 'raw_nbk', ref('stg_loads__newest_days')), 'nbk') }}")


def test_the_shape_of_the_nbk_gives_the_rates_of_one_tenge_and_the_tenge_of_one_unit():
    # rates_published reads the units of quote_currency for one unit of base_currency, so for the
    # base KZT the rate is quant over the price in tenge of quant units, with no rounding to eight
    # places; base_rate keeps the convention of the NBK, the tenge for one unit (ADR-0042).
    macro = (DBT / "macros" / "shapes" / "nbk_rates.sql").read_text(encoding="utf-8")
    assert "{% macro nbk_rates(relation, platform) %}" in macro
    assert "cast('KZT' as text) as base_currency," in macro
    assert "title as quote_currency," in macro
    assert "units / price as rate," in macro
    assert "price / units as base_rate," in macro
    assert "'{{ platform }}' as rate_source" in macro
    assert "to_date(\"date\", 'DD.MM.YYYY') as rate_date," in macro
    assert "where price > 0 and units > 0" in macro
    body = macro[macro.index("{% macro") :]
    assert "numeric(" not in body
    assert "round(" not in body
    # The direction in which rates_known divides: the rate of the reporting currency over that of
    # the currency, each the units for one unit of the base; the rate of the NBK from its price, as
    # a row of the core keeps it.
    rates = (DBT / "macros" / "rates.sql").read_text(encoding="utf-8")
    assert "r.amount / c.amount as rate_into_reporting_currency" in rates
    assert "b.rate / p.base_rate as amount," in rates
    assert "(case when {{ code }} = 'nbk' then 1 / {{ value }} else {{ value }} end)" in rates


def test_the_sources_of_the_nbk_are_the_tables_that_its_load_writes():
    text = (NBK / "_nbk__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_nbk"
    assert re.search(r"^    schema: raw_nbk$", text, flags=re.MULTILINE)
    pattern = r"^      - name: (\w+)\n        description:"
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == {
        "rates_daily",
        "_agoranomos_loads",
        "_dlt_loads",
    }


def test_the_staging_of_the_nbk_has_the_tests_of_the_rates_and_of_its_base_rate():
    nbk = (NBK / "_nbk__models.yml").read_text(encoding="utf-8").split("    data_tests:", 1)[1]
    ecb = (ECB / "_ecb__models.yml").read_text(encoding="utf-8").split("    data_tests:", 1)[1]
    base_rate = (
        "      - name: base_rate\n"
        "        description: '{{ doc(\"base_rate\") }}'\n"
        "        data_tests: [not_null, non_negative]\n"
    )
    assert base_rate in nbk
    assert nbk.replace(base_rate, "") == ecb
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_nbk', 'nbk')," in loads
    # The rates of the core and the check of G1 read the rates of the NBK, as those of every source
    # of the order (ADR-0042), and nothing else does.
    readers = sorted(
        path.relative_to(DBT).as_posix()
        for path in (DBT / "models").rglob("*.sql")
        if "stg_nbk__rates_daily" in path.read_text(encoding="utf-8")
    )
    assert readers == [
        "models/core/core_fx_rates_daily.sql",
        "models/intermediate/int_g1_failures.sql",
        "models/staging/nbk/stg_nbk__rates_daily.sql",
    ]


GOOGLE_ADS = STAGING / "google_ads"
# The staging models of Google Ads, each one call of a macro of the shape that demo_search mimics,
# over a table of raw_google_ads, through relation_or_empty, as the DAG starts paused (ADR-0032);
# the demo has no conversion actions of its own, which the connector alone reads.
GOOGLE_ADS_MODELS = {
    "campaign_stats": ("google_ads_stats", "campaign_stats"),
    "campaign_conversions": ("google_ads_conversions", "campaign_conversions"),
    "accounts": ("google_ads_customers", "customers"),
    "campaigns": ("google_ads_campaigns", "campaigns"),
    "ad_groups": ("google_ads_ad_groups", "ad_groups"),
    "ad_group_stats": ("google_ads_stats", "ad_group_stats", "ad_group"),
    "ad_group_conversions": ("google_ads_conversions", "ad_group_conversions", "ad_group"),
    "ads": ("google_ads_ads", "ads"),
    "ad_stats": ("google_ads_stats", "ad_stats", "ad"),
    "ad_conversions": ("google_ads_conversions", "ad_conversions", "ad"),
    "conversion_actions": ("google_ads_conversion_actions", "conversion_actions"),
    "account_totals": ("google_ads_totals", "customer_stats"),
}


def test_each_staging_model_of_google_ads_is_one_call_of_the_shape_that_the_demo_shares():
    found = {path.name for path in GOOGLE_ADS.glob("*.sql")}
    assert found == {f"stg_google_ads__{model}.sql" for model in GOOGLE_ADS_MODELS}
    for model, (macro, table, *level) in GOOGLE_ADS_MODELS.items():
        text = (GOOGLE_ADS / f"stg_google_ads__{model}.sql").read_text(encoding="utf-8")
        assert text.startswith(f"-- stg_google_ads__{model}.sql: "), model
        relation = f"relation_or_empty(source('raw_google_ads', '{table}'), {{"
        by_load = model in BY_LOAD
        reader = "newest_load" if by_load else "newest_list"
        assert text.count(f"{{{{ {macro}({reader}({relation}") == 1, model
        # The statistics of the connector carry all the conversions of Google, which those of
        # demo_search do not.
        everything = ["all_conversions=true"] if model.endswith("_stats") else []
        arguments = ", ".join(
            [
                "'google_ads'",
                *(f"'{name}'" for name in level),
                *everything,
                *converted("google_ads", model),
            ]
        )
        loads = "ref('stg_loads__newest_days')" if by_load else "ref('stg_loads__newest_lists')"
        end = f"}}), 'raw_google_ads', {loads}), {arguments}) }}}}"
        assert text.rstrip().endswith(end), model
        # No model names a seed, as none of the demo does: the checks of int_g1_failures read them.
        assert "depends_on" not in text, model
    macros = (DBT / "macros" / "shapes" / "google_ads_v26.sql").read_text(encoding="utf-8")
    assert "{% macro google_ads_customers(relation, platform) %}" in macros
    assert "{% macro google_ads_conversion_actions(relation, platform) %}" in macros
    assert "{% macro google_ads_totals(relation, platform) %}" in macros
    assert (
        "{% macro google_ads_stats(relation, platform, level='campaign', all_conversions=false,"
        " conversions=none) %}"
    ) in macros


def test_the_columns_of_the_empty_tables_of_google_ads_are_the_fields_of_its_queries():
    # The empty query of a table before the first load has the columns that dlt makes from the
    # fields of its query, so that the model builds the same before and after it.
    # The source hints a column for each field of its queries (google_ads.columns), and dlt is not
    # in the development environment, so the fields come from the text of the source.
    source = ast.parse((DAGS_PIPELINES / "google_ads.py").read_text(encoding="utf-8"))
    [fields] = [
        ast.literal_eval(node.value)
        for node in source.body
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "FIELDS"
    ]
    for model, (_, table, *_) in GOOGLE_ADS_MODELS.items():
        text = (GOOGLE_ADS / f"stg_google_ads__{model}.sql").read_text(encoding="utf-8")
        columns = set(re.findall(r"'(\w+)': '[\w ]+'", text))
        hinted = {field.strip().replace(".", "__") for field in fields[table].split(",")}
        # Every table appends, and staging reads each by its load.
        wanted = hinted | {"_dlt_load_id"}
        assert columns == wanted, (model, sorted(columns ^ wanted))


def test_the_staging_of_google_ads_has_the_tests_of_the_staging_of_demo_search():
    # The same macros give the same columns, and the same critical tests guard both. The
    # conversion actions and the totals of the accounts, which the demo does not have, come last.
    demo = (STAGING / "demo_search" / "_demo_search__models.yml").read_text(encoding="utf-8")
    text = (GOOGLE_ADS / "_google_ads__models.yml").read_text(encoding="utf-8")
    ads, actions = text.split("  - name: stg_google_ads__conversion_actions\n")
    actions, totals = actions.split("  - name: stg_google_ads__account_totals\n")
    assert "  - name: stg_" not in actions + totals
    # The totals name the account and the day as a fact does, which the join of the load
    # guarantees.
    tested = {
        name: column_tests(column)
        for name, column in blocks("    columns:\n" + totals.split("    columns:\n")[1], 6).items()
    }
    assert {name for name, tests in tested.items() if tests} == set(STATS_KEY[:3])

    def tests(text):
        return [
            line
            for line in text.replace("demo_search", "google_ads").splitlines()
            if "description" not in line and not line.startswith("      ")
        ]

    assert [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in ads.split("  - name: stg_")[1:]
    ] == [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in demo.replace("demo_search", "google_ads").split("  - name: stg_")[1:]
    ]
    assert tests(ads) == tests(demo)


def test_the_sources_of_google_ads_are_the_tables_that_its_load_writes():
    text = (GOOGLE_ADS / "_google_ads__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_google_ads"
    pattern = r"^      - name: (\w+)\n        description:"
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == {
        "_agoranomos_loads",
        "_dlt_loads",
        "customers",
        "campaigns",
        "campaign_stats",
        "campaign_conversions",
        "ad_groups",
        "ad_group_stats",
        "ad_group_conversions",
        "ads",
        "ad_stats",
        "ad_conversions",
        "conversion_actions",
        "customer_stats",
    }


def test_every_union_of_the_platforms_reads_google_ads_and_the_loads_show_it():
    unions = {
        "int_conversion_actions__resolved": "stg_google_ads__campaign_conversions",
        "int_accounts__current": [
            "stg_google_ads__accounts",
            "stg_google_ads__campaign_stats",
            "stg_demo_web__properties",
            "stg_demo_web__sessions_daily",
        ],
        "int_campaigns__current": ["stg_google_ads__campaigns", "stg_google_ads__campaign_stats"],
        "int_ad_groups__current": ["stg_google_ads__ad_groups", "stg_google_ads__ad_group_stats"],
        "int_ads__current": ["stg_google_ads__ads", "stg_google_ads__ad_stats"],
    }
    for model, staged in unions.items():
        text = (INTERMEDIATE / f"{model}.sql").read_text(encoding="utf-8")
        for name in [staged] if isinstance(staged, str) else staged:
            assert f"from {{{{ ref('{name}') }}}}" in text, (model, name)
    # And the conversion actions that the accounts list, which say which of them are primary.
    resolved = (INTERMEDIATE / "int_conversion_actions__resolved.sql").read_text(encoding="utf-8")
    assert "from {{ ref('stg_google_ads__conversion_actions') }}" in resolved
    # And what the core holds of an action that a list named before and that no list of this run
    # names, so that it does not lose its flag when it leaves the lists.
    assert "from {{ source('core', 'dim_conversion_action') }} as k" in resolved
    assert "where k.include_in_conversions_metric is not null" in resolved
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_google_ads', 'google_ads')," in loads


META_ADS = STAGING / "meta_ads"
# The staging models of Meta, each one call of a macro of the shape that demo_social mimics, over
# the tables of raw_meta_ads, through relation_or_empty, as the DAG starts paused (ADR-0050), with
# the level of a report where it is not that of campaigns; the totals of the accounts, which the
# demo does not have, the connector alone reads.
META_ADS_MODELS = {
    **{
        model: (
            macro,
            [table.replace("raw_demo_social", "raw_meta_ads") for table in tables],
            *level,
        )
        for model, (macro, tables, *level) in SHAPED["demo_social"].items()
    },
    "account_totals": ("meta_totals", ["insights_account"]),
}


def meta_ads_columns() -> dict[str, set[str]]:
    """The columns that dlt makes of the fields of each table of the load of Meta, as
    meta_ads.columns hints them: no column for the lists of actions, which become child tables.
    dlt is not in the development environment, so the fields come from the text of the source."""
    source = ast.parse((DAGS_PIPELINES / "meta_ads.py").read_text(encoding="utf-8"))
    constants: dict[str, Any] = {
        node.targets[0].id: node.value
        for node in source.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    named = {name: ast.literal_eval(constants[name]) for name in ("STATS", "ACTIONS", "ACCOUNT")}

    def fields(node):
        found = []
        for item in node.elts:
            if isinstance(item, ast.Starred):
                found += named[item.value.id]
            else:
                found.append(ast.literal_eval(item))
        return found

    tables = {
        ast.literal_eval(key): fields(value)
        for key, value in zip(constants["FIELDS"].keys, constants["FIELDS"].values, strict=True)
    }
    return {
        table: {name for name in names if name not in ("actions", "action_values")}
        for table, names in tables.items()
    }


def test_each_staging_model_of_meta_ads_is_one_call_of_the_shape_that_the_demo_shares():
    found = {path.name for path in META_ADS.glob("*.sql")}
    assert found == {f"stg_meta_ads__{model}.sql" for model in META_ADS_MODELS}
    for model, (macro, tables, *level) in META_ADS_MODELS.items():
        text = (META_ADS / f"stg_meta_ads__{model}.sql").read_text(encoding="utf-8")
        assert text.startswith(f"-- stg_meta_ads__{model}.sql: "), model
        relations = [f"relation_or_empty(source('raw_meta_ads', '{table}'), {{" for table in tables]
        by_load = model in BY_LOAD
        reader = "newest_load" if by_load else "newest_list"
        assert text.count(f"{{{{ {macro}({reader}({relations[0]}") == 1, model
        loads = "ref('stg_loads__newest_days')" if by_load else "ref('stg_loads__newest_lists')"
        assert f"}}), 'raw_meta_ads', {loads})" in text, model
        # The child tables of the actions follow the rows of their insights, in this order.
        assert [text.index(relation) for relation in relations] == sorted(
            text.index(relation) for relation in relations
        ), model
        assert text.count("relation_or_empty(") == len(tables), model
        arguments = ", ".join(
            ["'meta_ads'", *(f"'{name}'" for name in level), *converted("meta_ads", model)]
        )
        assert text.rstrip().endswith(f"), {arguments}) }}}}"), model
        assert "depends_on" not in text, model
    macros = (DBT / "macros" / "shapes" / "meta_v26.sql").read_text(encoding="utf-8")

    def shape(name):
        body = macros[macros.index(f"{{% macro {name}(") :]
        return body[: body.index("{% endmacro %}")]

    assert "{% macro meta_totals(relation, platform) %}" in macros
    totals = shape("meta_totals")
    # The clicks of the totals are the link clicks, as those of the campaigns are.
    assert "{{ to_count('inline_link_clicks') }} as total_clicks" in totals
    assert "{{ to_count('inline_link_clicks') }} as clicks" in shape("meta_stats")
    assert "_dlt_load_id as load_id" in totals


def test_a_row_of_meta_without_impressions_and_with_nothing_delivered_reads_zero():
    # The stand saw rows of the insights of the campaigns of Meta without impressions and clicks,
    # with spend "0", inline_link_clicks "0" and, on one day, a conversion, which kept the
    # account in quarantine with missing_measure once nonzero kept the row (#408). The shape reads
    # such a row as 0 impressions, and only such a row: one that lacks its impressions and has a
    # spend, a link click or a click keeps NULL for G1, which stays the same for every source.
    macros = (DBT / "macros" / "shapes" / "meta_v26.sql").read_text(encoding="utf-8")

    def shape(name):
        body = macros[macros.index(f"{{% macro {name}(") :]
        end = "{%- endmacro %}" if name == "meta_impressions" else "{% endmacro %}"
        return body[: body.index(end)]

    impressions = shape("meta_impressions")
    assert impressions.startswith("{% macro meta_impressions() -%}\n    case\n")
    assert (
        "        when {{ to_count('impressions') }} is null\n"
        "            and {{ to_number('spend') }} = 0\n"
        "            and {{ to_count('inline_link_clicks') }} = 0\n"
        "            and coalesce({{ to_count('clicks') }}, 0) = 0\n"
        "            then 0\n"
        "        else {{ to_count('impressions') }}\n"
        "    end\n"
    ) in impressions
    stats = shape("meta_stats")
    assert "    {{ meta_impressions() }} as impressions,\n" in stats
    assert "to_count('impressions')" not in stats
    # The totals of the account, the platform side of G0a, read the impressions as Meta sends
    # them; G0a counts a missing sum as zero on either side.
    assert "{{ to_count('impressions') }} as total_impressions" in shape("meta_totals")
    for other in ("google_ads_v26.sql", "tiktok_v1_3.sql"):
        text = (DBT / "macros" / "shapes" / other).read_text(encoding="utf-8")
        assert "{{ to_count('metrics__impressions') }} as impressions," in text, other
    # Every table of the insights that meta_stats reads has the columns of the rule, the fields
    # that the connector hints and the demo writes, so that a table whose loads had no row with
    # impressions still has the column.
    hinted = meta_ads_columns()
    demo = (DBT / "macros" / "demo_source.sql").read_text(encoding="utf-8")
    for table in ("insights_campaign", "insights_adset", "insights_ad"):
        assert {"impressions", "clicks", "inline_link_clicks", "spend"} <= hinted[table], table
        start = demo.index(f"'raw_demo_social.{table}': {{")
        columns = set(re.findall(r"'(\w+)': '[\w ]+'", demo[start : demo.index("},", start)]))
        assert {"impressions", "clicks", "inline_link_clicks", "spend"} <= columns, table
    # G1 still holds a missing impression of every source.
    metrics = macro_text("quarantine_fact_kinds")
    assert "{%- set metrics = ['impressions', 'clicks', 'spend'] -%}" in metrics


def test_the_columns_of_the_empty_tables_of_meta_ads_are_the_fields_of_its_requests():
    # The empty query of a table before the first load has the columns that dlt makes from the
    # fields of its request, with the load and the ID of each row, which the actions join; a child
    # table of actions has the columns that the macros read.
    hinted = meta_ads_columns()
    child = {"action_type", "value", "_dlt_parent_id", "_dlt_id"}
    for model, (_, tables, *_) in META_ADS_MODELS.items():
        text = (META_ADS / f"stg_meta_ads__{model}.sql").read_text(encoding="utf-8")
        for table in tables:
            start = text.index(f"relation_or_empty(source('raw_meta_ads', '{table}'), {{")
            body = text[start : text.index("})", start)]
            columns = set(re.findall(r"'(\w+)': '[\w ]+'", body))
            wanted = child if "__" in table else hinted[table] | {"_dlt_load_id", "_dlt_id"}
            assert columns == wanted, (model, table, sorted(columns ^ wanted))
            assert ("'date_start': 'date'" in body) is ("date_start" in wanted), (model, table)


def test_the_staging_of_meta_ads_has_the_tests_of_the_staging_of_demo_social():
    # The same macros give the same columns, and the same critical tests guard both. The totals of
    # the accounts, which the demo does not have, come last.
    demo = (STAGING / "demo_social" / "_demo_social__models.yml").read_text(encoding="utf-8")
    text = (META_ADS / "_meta_ads__models.yml").read_text(encoding="utf-8")
    ads, totals = text.split("  - name: stg_meta_ads__account_totals\n")
    tested = {
        name: column_tests(column)
        for name, column in blocks("    columns:\n" + totals.split("    columns:\n")[1], 6).items()
    }
    assert {name for name, tests in tested.items() if tests} == set(STATS_KEY[:3])

    def tests(text):
        return [
            line
            for line in text.replace("demo_social", "meta_ads").splitlines()
            if "description" not in line and not line.startswith("      ")
        ]

    assert [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in ads.split("  - name: stg_")[1:]
    ] == [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in demo.replace("demo_social", "meta_ads").split("  - name: stg_")[1:]
    ]
    assert tests(ads) == tests(demo)


def test_the_sources_of_meta_ads_are_the_tables_that_its_load_writes():
    # The tables of demo_social with the totals of the account, the child tables of the actions
    # of each level of insights, the journal and the loads of dlt.
    text = (META_ADS / "_meta_ads__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_meta_ads"
    assert re.search(r"^    schema: raw_meta_ads$", text, flags=re.MULTILINE)
    pattern = r"^      - name: (\w+)\n        description:"
    demo = (STAGING / "demo_social" / "_demo_social__sources.yml").read_text(encoding="utf-8")
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == {
        *re.findall(pattern, demo, flags=re.MULTILINE),
        "insights_account",
    }
    assert set(meta_ads_columns()) <= set(re.findall(pattern, text, flags=re.MULTILINE))


def test_every_union_of_the_platforms_reads_meta_ads_and_the_loads_show_it():
    unions = {
        "int_conversion_actions__resolved": ["stg_meta_ads__campaign_conversions"],
        "int_accounts__current": ["stg_meta_ads__accounts", "stg_meta_ads__campaign_stats"],
        "int_campaigns__current": ["stg_meta_ads__campaigns", "stg_meta_ads__campaign_stats"],
        "int_ad_groups__current": ["stg_meta_ads__ad_groups", "stg_meta_ads__ad_group_stats"],
        "int_ads__current": ["stg_meta_ads__ads", "stg_meta_ads__ad_stats"],
    }
    for model, staged in unions.items():
        text = (INTERMEDIATE / f"{model}.sql").read_text(encoding="utf-8")
        for name in staged:
            assert f"from {{{{ ref('{name}') }}}}" in text, (model, name)
        if model != "int_conversion_actions__resolved" and model != "int_accounts__current":
            assert "{{ newest_list_accounts(ref('stg_loads__newest_lists')) }}" in text, model
    totals = (DBT / "models" / "core" / "platform_totals_daily.sql").read_text(encoding="utf-8")
    assert "from {{ ref('stg_meta_ads__account_totals') }}" in totals
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_meta_ads', 'meta_ads')," in loads


def test_the_action_types_of_meta_ads_count_a_purchase_once():
    # ADR-0050: the action types of the seed come from the reference of AdsActionStats; the
    # purchases and the leads of the pixel are primary, and the grouped types that count the same
    # actions again are not, as for demo_social.
    rows = [r for r in seed_rows("seed_conversion_actions") if r["platform"] == "meta_ads"]
    primary = {r["conversion_action_id"] for r in rows if r["is_primary"] == "true"}
    assert primary == {
        "offsite_conversion.fb_pixel_purchase",
        "offsite_conversion.fb_pixel_lead",
    }
    found = {r["conversion_action_id"]: r["conversion_category"] for r in rows}
    for grouped in ("omni_purchase", "lead", "onsite_conversion.lead_grouped"):
        assert grouped in found, grouped
        assert grouped not in primary, grouped
    demo = {
        r["conversion_action_id"]: (r["conversion_category"], r["is_primary"])
        for r in seed_rows("seed_conversion_actions")
        if r["platform"] == "demo_social"
    }
    meta = {r["conversion_action_id"]: (r["conversion_category"], r["is_primary"]) for r in rows}
    assert {action: meta[action] for action in demo} == demo


TIKTOK_ADS = STAGING / "tiktok_ads"
# The staging models of TikTok, each one call of a macro of the shape that demo_video mimics, over
# the tables of raw_tiktok_ads, through relation_or_empty, as the DAG starts paused (ADR-0053), with
# the level of a report where it is not that of campaigns; the totals of the advertisers, which the
# demo does not have, the connector alone reads.
TIKTOK_ADS_MODELS = {
    **{
        model: (macro, tables, *level)
        for model, (macro, tables, *level) in SHAPED["demo_video"].items()
    },
    "account_totals": ("tiktok_totals", ["report_advertiser_daily"]),
}


def tiktok_ads_columns() -> dict[str, set[str]]:
    """The columns that dlt makes of the fields of each table of the load of TikTok, as the hints
    of tiktok_ads.py give them: the fields of each list, and for each report the advertiser, the ID
    dimension of its level and the day as dimensions__, and its metrics as metrics__. dlt is not in
    the development environment, so the fields come from the text of the source."""
    source = ast.parse((DAGS_PIPELINES / "tiktok_ads.py").read_text(encoding="utf-8"))
    constants: dict[str, Any] = {
        node.targets[0].id: node.value
        for node in source.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    named = {name: ast.literal_eval(constants[name]) for name in ("TOTALS", "CONVERSIONS")}

    def fields(node):
        if isinstance(node, ast.Name):
            return list(named[node.id])
        found = []
        for item in node.elts:
            if isinstance(item, ast.Starred):
                found += named[item.value.id]
            else:
                found.append(ast.literal_eval(item))
        return found

    hinted = {
        ast.literal_eval(key): set(ast.literal_eval(value))
        for key, value in zip(constants["FIELDS"].keys, constants["FIELDS"].values, strict=True)
    }
    for key, value in zip(constants["LEVELS"].keys, constants["LEVELS"].values, strict=True):
        dimension = ast.literal_eval(value.args[1])
        metrics = fields(value.args[5])
        hinted[ast.literal_eval(key)] = {
            "advertiser_id",
            f"dimensions__{dimension}",
            "dimensions__stat_time_day",
            *(f"metrics__{name}" for name in metrics),
        }
    return hinted


def test_each_staging_model_of_tiktok_ads_is_one_call_of_the_shape_that_the_demo_shares():
    found = {path.name for path in TIKTOK_ADS.glob("*.sql")}
    assert found == {f"stg_tiktok_ads__{model}.sql" for model in TIKTOK_ADS_MODELS}
    for model, (macro, tables, *level) in TIKTOK_ADS_MODELS.items():
        text = (TIKTOK_ADS / f"stg_tiktok_ads__{model}.sql").read_text(encoding="utf-8")
        assert text.startswith(f"-- stg_tiktok_ads__{model}.sql: "), model
        [table] = tables
        relation = f"relation_or_empty(source('raw_tiktok_ads', '{table}'), {{"
        by_load = model in BY_LOAD
        reader = "newest_load" if by_load else "newest_list"
        assert text.count(f"{{{{ {macro}({reader}({relation}") == 1, model
        loads = "ref('stg_loads__newest_days')" if by_load else "ref('stg_loads__newest_lists')"
        assert f"}}), 'raw_tiktok_ads', {loads})" in text, model
        assert text.count("relation_or_empty(") == 1, model
        arguments = ", ".join(
            ["'tiktok_ads'", *(f"'{name}'" for name in level), *converted("tiktok_ads", model)]
        )
        assert text.rstrip().endswith(f"), {arguments}) }}}}"), model
        assert "depends_on" not in text, model
    macros = (DBT / "macros" / "shapes" / "tiktok_v1_3.sql").read_text(encoding="utf-8")

    def shape(name):
        body = macros[macros.index(f"{{% macro {name}(") :]
        return body[: body.index("{% endmacro %}")]

    assert "{% macro tiktok_totals(relation, platform) %}" in macros
    totals = shape("tiktok_totals")
    # The clicks of the totals are the clicks (destination), as those of the campaigns are.
    assert "{{ to_count('metrics__clicks') }} as total_clicks" in totals
    assert "{{ to_count('metrics__clicks') }} as clicks" in shape("tiktok_stats")
    assert "{{ to_number('metrics__spend') }} as total_spend" in totals
    assert "advertiser_id as account_id" in totals
    assert "_dlt_load_id as load_id" in totals


def test_an_id_of_tiktok_that_does_not_fit_bigint_holds_its_advertiser_in_quarantine():
    # ADR-0036 and ADR-0053: TikTok writes every ID as a string, and the core keeps the IDs of the
    # campaigns, ad groups and ads as bigint. As the maintainer chose on 23 November 2026, an ID
    # that does not fit is never cut and stops neither the run nor the other advertisers: to_id
    # gives none for it, the lists leave its row out, and G1 reads the IDs in raw as they are and
    # holds the advertiser in quarantine with invalid_id (ADR-0035).
    numbers = (DBT / "macros" / "numbers.sql").read_text(encoding="utf-8")
    to_id = numbers[numbers.index("{% macro to_id(") : numbers.index("{% macro id_fits(")]
    assert "case when {{ id_fits(expression) }}\n" in to_id
    assert "then cast(cast(trim(cast({{ expression }} as text)) as bigint) as text)" in to_id
    fits = numbers[numbers.index("{% macro id_fits(") :]
    fits = fits[: fits.index("{%- endmacro %}")]
    assert "~ '^[0-9]{1,19}$'" in fits
    assert "as numeric) <= 9223372036854775807" in fits
    assert 9223372036854775807 == 2**63 - 1
    macros = (DBT / "macros" / "shapes" / "tiktok_v1_3.sql").read_text(encoding="utf-8")
    ids = re.findall(r"^    (.*) as (campaign_id|ad_group_id|ad_id),$", macros, flags=re.M)
    assert len(ids) == 12, ids
    cast = set()
    for expression, name in ids:
        found = re.fullmatch(r"\{\{ to_id\('(\w+)'\) \}\}", expression)
        assert found, (expression, name)
        cast.add(found.group(1))
    # Each list leaves out a row whose ID does not fit, so that its tests hold.
    for macro, where in (
        ("tiktok_campaigns", "where {{ id_fits('campaign_id') }}\n"),
        (
            "tiktok_ad_groups",
            "where {{ id_fits('campaign_id') }} and {{ id_fits('adgroup_id') }}\n",
        ),
        (
            "tiktok_ads",
            "where {{ id_fits('campaign_id') }} and {{ id_fits('adgroup_id') }} and "
            "{{ id_fits('ad_id') }}\n",
        ),
    ):
        body = macros[macros.index(f"{{% macro {macro}(") :]
        assert where in body[: body.index("{% endmacro %}")], macro
    # G1 reads every column that staging casts, in the lists and the reports of raw_tiktok_ads.
    read = returned("quarantine_raw_ids")["raw_tiktok_ads"]
    assert set(read) == {
        "campaigns",
        "adgroups",
        "ads",
        "report_campaign_daily",
        "report_adgroup_daily",
        "report_ad_daily",
    }
    assert {column for columns in read.values() for column in columns} == cast
    for table in read:
        assert table in tiktok_ads_columns(), table
        assert set(read[table]) <= tiktok_ads_columns()[table], table
    findings = macro_text("quarantine_raw_findings")
    assert "{%- for table, ids in quarantine_raw_ids().get(source_name, {}).items() -%}" in findings
    assert "~ id_fits('r.' ~ name) ~" in findings
    assert "'invalid_id',\n            coalesce(t.bad_ids > 0, false)," in findings


def test_the_columns_of_the_empty_tables_of_tiktok_ads_are_the_fields_of_its_requests():
    # The empty query of a table before the first load has the columns that dlt makes from the
    # fields of its request, with the load and the ID of each row, every one text.
    hinted = tiktok_ads_columns()
    for model, (_, [table], *_) in TIKTOK_ADS_MODELS.items():
        text = (TIKTOK_ADS / f"stg_tiktok_ads__{model}.sql").read_text(encoding="utf-8")
        start = text.index(f"relation_or_empty(source('raw_tiktok_ads', '{table}'), {{")
        body = text[start : text.index("})", start)]
        columns = dict(re.findall(r"'(\w+)': '([\w ]+)'", body))
        wanted = hinted[table] | {"_dlt_load_id", "_dlt_id"}
        assert set(columns) == wanted, (model, table, sorted(set(columns) ^ wanted))
        assert set(columns.values()) == {"text"}, (model, table)
    # The lists of demo_video have the columns of the lists of TikTok that the macros read.
    from agoranomos_pipelines.demo import video

    day = date(2026, 11, 1)
    for table, rows in (
        ("campaigns", video.campaigns(day)),
        ("adgroups", video.adgroups(day)),
        ("ads", video.ads(day)),
    ):
        for row in rows:
            assert set(row) <= hinted[table], table
            assert "secondary_status" in row, table


def test_the_demo_of_tiktok_sends_the_statuses_that_keep_its_states():
    # ADR-0053: the common state reads secondary_status for a deletion and operation_status for the
    # rest, so the campaigns, ad groups and ads of demo_video keep the states that they had: a
    # campaign active or paused by its operation_status, and an ad group or an ad of a paused
    # campaign active, as its own operation_status is ENABLE. None of them is deleted.
    from agoranomos_pipelines.demo import video

    macros = (DBT / "macros" / "shapes" / "tiktok_v1_3.sql").read_text(encoding="utf-8")
    deleted = macros[macros.index("{% macro tiktok_deleted() -%}") :]
    deleted = set(re.findall(r"'(\w+)'", deleted[: deleted.index("{%- endmacro %}")]))
    assert deleted == {
        "CAMPAIGN_STATUS_DELETE",
        "ADGROUP_STATUS_DELETE",
        "ADGROUP_STATUS_CAMPAIGN_DELETE",
        "AD_STATUS_DELETE",
        "AD_STATUS_CAMPAIGN_DELETE",
        "AD_STATUS_ADGROUP_DELETE",
    }
    seen = set()
    for days_back in range(0, 400, 7):
        day = date(2026, 11, 1) - timedelta(days=days_back)
        for row in [*video.campaigns(day), *video.adgroups(day), *video.ads(day)]:
            assert row["secondary_status"] not in deleted, row
            seen.add((row["operation_status"], row["secondary_status"]))
    assert seen <= {
        ("ENABLE", "CAMPAIGN_STATUS_ENABLE"),
        ("DISABLE", "CAMPAIGN_STATUS_DISABLE"),
        ("ENABLE", "ADGROUP_STATUS_DELIVERY_OK"),
        ("ENABLE", "ADGROUP_STATUS_CAMPAIGN_DISABLE"),
        ("ENABLE", "AD_STATUS_DELIVERY_OK"),
        ("ENABLE", "AD_STATUS_CAMPAIGN_DISABLE"),
    }, seen
    assert ("ENABLE", "CAMPAIGN_STATUS_ENABLE") in seen
    # A warehouse of an earlier release holds lists of the demo without secondary_status until the
    # next load of the demo, and staging reads it as none there.
    source = (DBT / "macros" / "demo_source.sql").read_text(encoding="utf-8")
    for table in ("campaigns", "adgroups", "ads"):
        assert f"    'raw_demo_video.{table}': ['secondary_status'],\n" in source, table


def test_the_staging_of_tiktok_ads_has_the_tests_of_the_staging_of_demo_video():
    # The same macros give the same columns, and the same critical tests guard both. The totals of
    # the advertisers, which the demo does not have, come last.
    demo = (STAGING / "demo_video" / "_demo_video__models.yml").read_text(encoding="utf-8")
    text = (TIKTOK_ADS / "_tiktok_ads__models.yml").read_text(encoding="utf-8")
    ads, totals = text.split("  - name: stg_tiktok_ads__account_totals\n")
    tested = {
        name: column_tests(column)
        for name, column in blocks("    columns:\n" + totals.split("    columns:\n")[1], 6).items()
    }
    assert {name for name, tests in tested.items() if tests} == set(STATS_KEY[:3])

    def tests(text):
        return [
            line
            for line in text.replace("demo_video", "tiktok_ads").splitlines()
            if "description" not in line and not line.startswith("      ")
        ]

    assert [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in ads.split("  - name: stg_")[1:]
        if "    data_tests:" in b
    ] == [
        b.split("    data_tests:", 1)[1].split("  - name:", 1)[0]
        for b in demo.replace("demo_video", "tiktok_ads").split("  - name: stg_")[1:]
        if "    data_tests:" in b
    ]
    assert tests(ads) == tests(demo)


def test_the_sources_of_tiktok_ads_are_the_tables_that_its_load_writes():
    # The tables of demo_video with the totals of the advertiser, the journal and the loads of dlt.
    text = (TIKTOK_ADS / "_tiktok_ads__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_tiktok_ads"
    assert re.search(r"^    schema: raw_tiktok_ads$", text, flags=re.MULTILINE)
    pattern = r"^      - name: (\w+)\n        description:"
    demo = (STAGING / "demo_video" / "_demo_video__sources.yml").read_text(encoding="utf-8")
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == {
        *re.findall(pattern, demo, flags=re.MULTILINE),
        "report_advertiser_daily",
    }
    assert set(tiktok_ads_columns()) <= set(re.findall(pattern, text, flags=re.MULTILINE))


def test_every_union_of_the_platforms_reads_tiktok_ads_and_the_loads_show_it():
    unions = {
        "int_conversion_actions__resolved": ["stg_tiktok_ads__campaign_conversions"],
        "int_accounts__current": ["stg_tiktok_ads__accounts", "stg_tiktok_ads__campaign_stats"],
        "int_campaigns__current": ["stg_tiktok_ads__campaigns", "stg_tiktok_ads__campaign_stats"],
        "int_ad_groups__current": ["stg_tiktok_ads__ad_groups", "stg_tiktok_ads__ad_group_stats"],
        "int_ads__current": ["stg_tiktok_ads__ads", "stg_tiktok_ads__ad_stats"],
    }
    for model, staged in unions.items():
        text = (INTERMEDIATE / f"{model}.sql").read_text(encoding="utf-8")
        for name in staged:
            assert f"from {{{{ ref('{name}') }}}}" in text, (model, name)
        if model != "int_conversion_actions__resolved" and model != "int_accounts__current":
            assert "{{ newest_list_accounts(ref('stg_loads__newest_lists')) }}" in text, model
    totals = (DBT / "models" / "core" / "platform_totals_daily.sql").read_text(encoding="utf-8")
    assert "from {{ ref('stg_tiktok_ads__account_totals') }}" in totals
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_tiktok_ads', 'tiktok_ads')," in loads


def test_the_conversion_actions_of_tiktok_ads_are_those_of_demo_video():
    # ADR-0053: the complete payments are primary, and the event that a campaign optimizes for is
    # not, as for demo_video.
    def actions(platform):
        return {
            r["conversion_action_id"]: (
                r["conversion_action_name"],
                r["conversion_category"],
                r["is_primary"],
            )
            for r in seed_rows("seed_conversion_actions")
            if r["platform"] == platform
        }

    assert actions("tiktok_ads") == actions("demo_video")
    assert actions("tiktok_ads")["complete_payment"][2] == "true"
    assert actions("tiktok_ads")["conversion"][2] == "false"


GA4 = STAGING / "ga4"
# The staging models of GA4, each one call of a macro of the shape that demo_web mimics, over the
# tables of raw_ga4, through relation_or_empty, as the DAG starts paused (ADR-0054).
GA4_MODELS = SHAPED["demo_web"]


def ga4_columns() -> dict[str, set[str]]:
    """The columns that dlt makes of the fields of each table of the load of GA4, as the hints of
    ga4.py give them: the fields of properties.get, and the property, the dimensions and the
    metrics of the report, each by the name that dlt gives it. dlt is not in the development
    environment, so the fields come from the text of the source."""
    source = ast.parse((DAGS_PIPELINES / "ga4.py").read_text(encoding="utf-8"))
    constants = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in source.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id in ("PROPERTY_FIELDS", "DIMENSIONS", "METRICS")
    }

    def snake(name):
        return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()

    return {
        "properties": {snake(name) for name in constants["PROPERTY_FIELDS"]},
        "report_sessions_daily": {
            snake(name) for name in ("property", *constants["DIMENSIONS"], *constants["METRICS"])
        },
    }


def test_each_staging_model_of_ga4_is_one_call_of_the_shape_that_the_demo_shares():
    found = {path.name for path in GA4.glob("*.sql")}
    assert found == {f"stg_ga4__{model}.sql" for model in GA4_MODELS}
    for model, (macro, [table]) in GA4_MODELS.items():
        text = (GA4 / f"stg_ga4__{model}.sql").read_text(encoding="utf-8")
        assert text.startswith(f"-- stg_ga4__{model}.sql: "), model
        relation = f"relation_or_empty(source('raw_ga4', '{table}'), {{"
        by_load = model in BY_LOAD
        reader = "newest_load" if by_load else "newest_list"
        assert text.count(f"{{{{ {macro}({reader}({relation}") == 1, model
        if by_load:
            assert "}), 'raw_ga4', ref('stg_loads__newest_days'))" in text, model
        else:
            # The name of a property holds its ID after properties/, as in demo_web.
            account = LIST_ACCOUNTS[("demo_web", model)]
            assert f"}}), 'raw_ga4', ref('stg_loads__newest_lists'), {account})" in text, model
        assert text.count("relation_or_empty(") == 1, model
        assert text.rstrip().endswith("), 'ga4') }}"), model
        assert "depends_on" not in text, model


def test_the_columns_of_the_empty_tables_of_ga4_are_the_fields_of_its_requests():
    # The empty query of a table before the first load has the columns that dlt makes from the
    # fields of its requests, with the load and the ID of each row, every one text; they are the
    # columns of the same table of demo_web.
    hinted = ga4_columns()
    demo = (DBT / "macros" / "demo_source.sql").read_text(encoding="utf-8")
    for model, (_, [table]) in GA4_MODELS.items():
        text = (GA4 / f"stg_ga4__{model}.sql").read_text(encoding="utf-8")
        start = text.index(f"relation_or_empty(source('raw_ga4', '{table}'), {{")
        body = text[start : text.index("})", start)]
        columns = dict(re.findall(r"'(\w+)': '([\w ]+)'", body))
        wanted = hinted[table] | {"_dlt_load_id", "_dlt_id"}
        assert set(columns) == wanted, (model, table, sorted(set(columns) ^ wanted))
        assert set(columns.values()) == {"text"}, (model, table)
        start = demo.index(f"    'raw_demo_web.{table}': {{")
        shown = set(re.findall(r"'(\w+)': '[\w ]+'", demo[start : demo.index("},", start)]))
        assert set(columns) == shown, (model, table, sorted(set(columns) ^ shown))


def test_the_staging_of_ga4_has_the_tests_of_the_staging_of_demo_web():
    # The same macros give the same columns, and the same critical tests guard both.
    demo = (STAGING / "demo_web" / "_demo_web__models.yml").read_text(encoding="utf-8")
    text = (GA4 / "_ga4__models.yml").read_text(encoding="utf-8")

    def tests(text):
        return [
            line
            for line in text.replace("demo_web", "ga4").splitlines()
            if "description" not in line and not line.startswith("      ")
        ]

    assert tests(text) == tests(demo)
    assert [line for line in text.splitlines() if "data_tests" in line] == [
        line for line in demo.splitlines() if "data_tests" in line
    ]


def test_the_sources_of_ga4_are_the_tables_that_its_load_writes():
    # The tables of demo_web, the journal and the loads of dlt.
    text = (GA4 / "_ga4__sources.yml").read_text(encoding="utf-8")
    [source] = re.findall(r"^  - name: (\w+)\n    description:", text, flags=re.MULTILINE)
    assert source == "raw_ga4"
    assert re.search(r"^    schema: raw_ga4$", text, flags=re.MULTILINE)
    pattern = r"^      - name: (\w+)\n        description:"
    demo = (STAGING / "demo_web" / "_demo_web__sources.yml").read_text(encoding="utf-8")
    assert set(re.findall(pattern, text, flags=re.MULTILINE)) == set(
        re.findall(pattern, demo, flags=re.MULTILINE)
    )
    assert set(ga4_columns()) <= set(re.findall(pattern, text, flags=re.MULTILINE))


def test_every_union_of_the_web_platforms_reads_ga4_and_the_loads_show_it():
    accounts = (INTERMEDIATE / "int_accounts__current.sql").read_text(encoding="utf-8")
    for name in ("stg_ga4__properties", "stg_ga4__sessions_daily"):
        assert f"from {{{{ ref('{name}') }}}}" in accounts, name
    core = (CORE / "core_web_sessions_daily.sql").read_text(encoding="utf-8")
    both = "[ref('stg_demo_web__sessions_daily'), ref('stg_ga4__sessions_daily')]"
    assert core.count(both) == 2
    g1 = G1.read_text(encoding="utf-8")
    assert "(ref('stg_ga4__properties'), 'property_id')" in g1
    assert g1.count("(ref('stg_ga4__properties'), 'property_id')") == 2
    assert "-- depends_on: {{ ref('stg_ga4__sessions_daily') }}" in g1
    keys = macro_text("quarantine_raw_keys")
    assert "    'raw_ga4': {'property': 'text', 'date': 'text'},\n" in keys
    loads = (DBT / "models" / "ops" / "ops_loads.sql").read_text(encoding="utf-8")
    assert "('raw_ga4', 'ga4')," in loads


PROJECT_FILE = DBT / "dbt_project.yml"
SNAPSHOTS = DBT / "snapshots"
SNAPSHOTS_FILE = SNAPSHOTS / "_snapshots.yml"
# The directories of models whose tests take the tag critical from dbt_project.yml, by the
# directory of their YAML file, as dbt gives the fqn of a generic test (dbt-core 1.12.6).
TAGGED_DIRECTORIES = ("staging", "marts")
TESTS_LINE = re.compile(r"^( +)data_tests:(?: \[(.*)\])?$")
TEST_ITEM = re.compile(r"^( +)- (\w+):?$")


def generic_tests(text: str) -> list[tuple[str, bool, bool]]:
    """The generic tests of a YAML file, in order: the name of each, whether its config tags it
    critical, and whether it is a warning. A list on the line of data_tests holds tests without a
    config; below it, each item is one test, with its body until the next line that is no deeper,
    and a comment between the items belongs to none."""
    lines = text.splitlines()
    found = []
    i = 0
    while i < len(lines):
        match = TESTS_LINE.match(lines[i])
        i += 1
        if not match:
            continue
        indent = len(match.group(1))
        if match.group(2) is not None:
            found += [(name.strip(), False, False) for name in match.group(2).split(",")]
            continue
        while i < len(lines):
            line = lines[i]
            depth = len(line) - len(line.lstrip(" "))
            if line.lstrip().startswith("#") and depth >= indent + 2:
                i += 1
                continue
            item = TEST_ITEM.match(line)
            if not item or depth != indent + 2:
                break
            i += 1
            body = []
            while i < len(lines) and len(lines[i]) - len(lines[i].lstrip(" ")) > indent + 2:
                body.append(lines[i])
                i += 1
            joined = "\n".join(body)
            found.append((item.group(2), "tags: [critical]" in joined, "severity: warn" in joined))
    return found


def test_every_test_that_blocks_carries_the_tag_critical_and_no_warning_does():
    # ADR-0038: the tag critical marks the tests that block, every test with the severity error,
    # for a run of them by hand, dbt build --select tag:critical (CONTRIBUTING.md). Tags add up
    # and none can be taken back, so a directory gives the tag only where every test of it blocks:
    # the staging models and the marts. The intermediate models and the dimensions of the core hold
    # a warning, and the YAML of the seeds and that of the snapshots lie outside models, so each of
    # their tests that blocks carries the tag in its own config, as does the singular test that
    # blocks.
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert "\ndata_tests:\n  agoranomos:\n" in project
    for directory in TAGGED_DIRECTORIES:
        assert f"\n    {directory}:\n      +tags: [critical]\n" in project, directory
    assert project.count("+tags: [critical]") == len(TAGGED_DIRECTORIES)
    counted = 0
    files = [*sorted((DBT / "models").rglob("*.yml")), SEEDS / "_seeds.yml", SNAPSHOTS_FILE]
    for path in files:
        relative = path.relative_to(DBT)
        by_directory = relative.parts[0] == "models" and relative.parts[1] in TAGGED_DIRECTORIES
        tests = generic_tests(path.read_text(encoding="utf-8"))
        counted += len(tests)
        for name, tagged, warns in tests:
            assert not (by_directory and tagged), (str(relative), name, "tagged twice")
            assert (by_directory or tagged) is (not warns), (str(relative), name)
    # The tests of the base package, as of December 2026: a parser that found fewer would pass a
    # test that lost its tag.
    assert counted == 478, counted
    for path in sorted((DBT / "tests").glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        tagged = "{{ config(tags=['critical']) }}" in text
        warns = "{{ config(severity='warn') }}" in text
        assert tagged is (not warns), path.name
        assert text.count("config(") == 1, path.name


# The tests of the views and tables of ops, the keys that the watcher, the cards of the Ops
# collection and ./agoranomos status read, by model: the columns of a unique_combination, or the
# column of a test of one column.
OPS_TESTS = {
    "ops_loads": [
        ("unique_combination", "platform, account_id"),
        ("not_null", "platform"),
        ("not_null", "account_id"),
    ],
    "ops_rates": [("unique", "rate_source")],
    "ops_history": [("unique_combination", "platform, account_id")],
    "ops_warehouse_tables": [("unique_combination", "schema_name, table_name")],
    "ops_quarantine": [("unique_combination", "platform, account_id, reason")],
    "ops_maintenance_steps": [
        ("not_null", "finished_at"),
        ("not_null", "task"),
        ("not_null", "target"),
    ],
    "ops_disk": [("unique", "measured_at"), ("not_null", "measured_at")],
    "ops_core_totals": [
        ("unique_combination", "checked_at, platform, account_id"),
        ("not_null", "checked_at"),
        ("not_null", "platform"),
        ("not_null", "account_id"),
    ],
}


def test_every_test_of_ops_checks_a_key_and_warns():
    # The views and tables of ops are reports: no model reads them, so a test of one that blocked
    # would stop nothing but its own task, and with it the acceptance of the loads of the run, which
    # waits for every task of dbt (ADR-0046). Each warns instead, and the Ops collection counts it
    # among the tests that warned. ops_transform_nodes and ops_transform_tests have none: their rows
    # are the records of elementary, up to 90 days of every run, which a test would read in each.
    # Nor has ops_restatements, which takes seconds to read on the profile of an agency, as it
    # reads the fact of the campaigns on each day that a load of the last 35 days replaced: its last
    # group by gives its key, which this test checks instead.
    restatements = (DBT / "models" / "ops" / "ops_restatements.sql").read_text(encoding="utf-8")
    assert restatements.endswith("\nfrom days\ngroup by source, kind, age_days\n")
    text = (DBT / "models" / "ops" / "_ops__models.yml").read_text(encoding="utf-8")
    found: dict[str, list[tuple[str, str]]] = {}
    for model, body in blocks(text, 2).items():
        lines = body.splitlines()
        for i, line in enumerate(lines):
            item = TEST_ITEM.match(line)
            if not item:
                continue
            name = item.group(2)
            if name == "unique_combination":
                columns = re.search(r"columns: \[(.*)\]", lines[i + 2]).group(1)
            else:
                column = next(
                    re.match(r" +- name: (\w+)$", lines[j])
                    for j in range(i, -1, -1)
                    if re.match(r" +- name: (\w+)$", lines[j])
                )
                columns = column.group(1)
            found.setdefault(model, []).append((name, columns))
    assert found == OPS_TESTS
    tests = generic_tests(text)
    assert len(tests) == sum(len(listed) for listed in OPS_TESTS.values())
    assert all(warns and not tagged for _, tagged, warns in tests)


def test_each_name_of_a_shape_goes_through_to_name():
    # A load writes an empty name as NULL, and a row of an earlier release can keep it: to_name
    # makes them one (ADR-0038), and keeps the type of the column, which nullif would change.
    macro = (DBT / "macros" / "names.sql").read_text(encoding="utf-8")
    assert "case when {{ expression }} <> '' then {{ expression }} end" in macro
    name = re.compile(r" as (observed_name|loaded_\w+_name|account_name|property_name)\b")
    for path in sorted((DBT / "macros" / "shapes").glob("*.sql")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if name.search(line):
                assert "to_name(" in line, (path.name, line)


CORE = DBT / "models" / "core"
# The migrations that create the dimensions and the registries of the core (ADR-0036).
DIMENSION_MIGRATIONS = ("0003_create_the_registries.sql", "0004_create_the_dimensions.sql")
# The journals of the core that a model writes, by their migration: the journal of quarantine,
# from the checks of G0a, G1 and G1a, and the totals of the platforms, which G0a checks the
# campaigns against (ADR-0035). The pin writes core.loads, and the models of the facts the journals
# of restatements in their hooks.
JOURNAL_MODELS = {"0006_create_the_journals.sql": {"account_quarantine", "platform_totals_daily"}}
# The models of the core that replace the days of the windows of a run, as the facts do, and so
# read nothing of their own table.
BY_WINDOW = {"platform_totals_daily"}
COMMENT = re.compile(
    r"^COMMENT ON (TABLE|COLUMN) core\.(\w+)(?:\.(\w+))? IS\n'((?:[^']|'')*)';$", flags=re.M
)
CREATE = re.compile(r"^CREATE TABLE core\.(\w+) \(\n(.*?)\n\);$", flags=re.M | re.S)
# The registries, with their surrogate key and the natural key on which the model merges.
REGISTRIES = {
    "dim_account": ("account_sk", ["platform", "account_id"]),
    "dim_conversion_action": ("conversion_action_sk", ["platform", "conversion_action_id"]),
}
# The views of staging over which the core takes the entities and their versions.
ENTITIES = {
    "dim_campaign": "int_campaigns__current",
    "dim_ad_group": "int_ad_groups__current",
    "dim_ad": "int_ads__current",
}
# The end of a version that holds (dbt_valid_to_current), in dbt_project.yml and in the tests of
# the versions.
CURRENT_TO = "\"'9999-12-31 00:00:00'::timestamp\""


def migration_tables(migrations: dict[str, set[str] | None]) -> dict[str, dict]:
    """The tables that the migrations create, of each migration those of its set, or all of them
    for none: for each table, its columns in order, its key, its natural key where it has one, and
    the comments of the table and of its columns."""
    tables: dict[str, dict] = {}
    for migration, kept in migrations.items():
        text = (MIGRATIONS / migration).read_text(encoding="utf-8")
        for name, body in CREATE.findall(text):
            if kept is not None and name not in kept:
                continue
            columns, key, unique = [], [], []
            for raw in body.splitlines():
                line = raw.strip().rstrip(",")
                if found := re.fullmatch(r"PRIMARY KEY \((.*)\)", line):
                    key = split(found.group(1))
                elif found := re.fullmatch(r"UNIQUE \((.*)\)", line):
                    unique = split(found.group(1))
                elif raw.startswith("  ") and not raw.startswith("   "):
                    column = re.match(r"(\w+) ", line)
                    if column and column.group(1) != "CHECK":
                        columns.append(column.group(1))
                        if " PRIMARY KEY" in line:
                            key = [column.group(1)]
            tables[name] = {"columns": columns, "key": key, "unique": unique, "comments": {}}
        for kind, table, column, body in COMMENT.findall(text):
            if table in tables:
                comment = body.replace("''", "'")
                tables[table]["comments"][None if kind == "TABLE" else column] = comment
    return tables


def dimension_tables() -> dict[str, dict]:
    """The tables of the migrations that the models of the core write by their names, the
    dimensions and registries and the journal of quarantine."""
    return migration_tables({**dict.fromkeys(DIMENSION_MIGRATIONS), **JOURNAL_MODELS})


# The rates of the core, which the model core_fx_rates_daily writes under the name of its table, as
# a mart has the name (ADR-0042), the migration that adds the second leg of a rate to it, and the
# one that describes the rates of the file of the deployment in it.
RATES_MIGRATION = "0007_create_the_rates.sql"
RATES_LEG_MIGRATION = "0010_add_the_second_leg_of_a_rate.sql"
RATES_FILE_MIGRATION = "0011_describe_the_rates_of_the_deployment.sql"
RATES_MODEL = "core_fx_rates_daily"
ADDED = re.compile(
    r"^ALTER TABLE core\.(\w+)\n  ADD COLUMN (\w+) ([a-z]+(?:\(\d+(?:,\d+)?\))?)", flags=re.M
)


def rates_table() -> dict:
    """The table of the rates of the core, as migration 0007 creates it and 0010 adds to it: its
    columns in order, its key, the types of the added columns, and the comments of the table and of
    its columns, those of 0010 in place of those of 0007, and those of 0011 in place of both."""
    table = migration_tables({RATES_MIGRATION: {"fx_rates_daily"}})["fx_rates_daily"]
    table["added"] = {}
    for migration in (RATES_LEG_MIGRATION, RATES_FILE_MIGRATION):
        text = (MIGRATIONS / migration).read_text(encoding="utf-8")
        for name, column, kind in ADDED.findall(text):
            if name == "fx_rates_daily":
                table["columns"].append(column)
                table["added"][column] = kind
        for kind, name, column, body in COMMENT.findall(text):
            if name == "fx_rates_daily":
                table["comments"][None if kind == "TABLE" else column] = body.replace("''", "'")
    return table


FACT_CREATE = re.compile(
    r"^CREATE TABLE core\.(\w+) \(\n(.*?)\n\) PARTITION BY RANGE \(report_date\);$",
    flags=re.M | re.S,
)
FACT_COLUMN = re.compile(r"^  (\w+) ([a-z]+(?:\(\d+(?:,\d+)?\))?)")
# A column that a later migration adds to a table, as the core changes by addition (ADR-0044).
ADD_COLUMN = re.compile(
    r"^ALTER TABLE core\.(\w+)\n  ADD COLUMN (\w+) ([a-z]+(?:\(\d+(?:,\d+)?\))?)", flags=re.M
)


def fact_tables() -> dict[str, dict]:
    """The facts of the core, as migration 0005 creates them and the later migrations add to
    them: for each, its columns in order with their types, without a collation, and the comments
    of the table and of its columns, the newest of each."""
    tables: dict[str, dict] = {}
    for path in sorted(MIGRATIONS.glob("*.sql")):
        if path.name < "0005":
            continue
        text = path.read_text(encoding="utf-8")
        for name, body in FACT_CREATE.findall(text):
            columns = {
                found.group(1): found.group(2)
                for found in map(FACT_COLUMN.match, body.splitlines())
                if found and found.group(1) not in ("PRIMARY", "CHECK", "UNIQUE")
            }
            tables[name] = {"columns": list(columns), "types": columns, "comments": {}}
        for table, column, data_type in ADD_COLUMN.findall(text):
            if table in tables:
                tables[table]["columns"].append(column)
                tables[table]["types"][column] = data_type
        for kind, table, column, body in COMMENT.findall(text):
            if table in tables:
                comment = body.replace("''", "'")
                tables[table]["comments"][None if kind == "TABLE" else column] = comment
    return tables


def folded(block: str, indent: int) -> str:
    """The description of an item of YAML whose keys are at indent, folded with >- as dbt reads it:
    its lines joined by spaces."""
    found = re.search(
        rf"^ {{{indent}}}description: >-\n((?: {{{indent + 2}}}.*\n?)+)", block, flags=re.M
    )
    assert found, block[:80]
    return " ".join(line.strip() for line in found.group(1).splitlines())


def model_config(text: str) -> str:
    """The text of the config() call of a model."""
    found = re.search(r"\{\{ config\((.*?)\) \}\}", text, flags=re.S)
    assert found, text[:80]
    return found.group(1)


def test_the_dimensions_of_the_core_merge_into_the_tables_of_the_migrations():
    # ADR-0036 and ADR-0038: incremental merge models, never a full refresh, that fail rather than
    # change their table, which only its owner may, and that write no comment, which needs the
    # ownership too (ADR-0035). A registry takes its key as coalesce(the key of the table,
    # nextval), as dbt writes every column, and the merge leaves the key out of what it updates.
    project = PROJECT_FILE.read_text(encoding="utf-8")
    section = (
        "\n    core:\n      +schema: core\n      +materialized: incremental\n"
        "      +incremental_strategy: merge\n      +full_refresh: false\n"
        "      +on_schema_change: fail\n      +persist_docs:\n        relation: false\n"
        "        columns: false\n"
    )
    assert section in project
    tables = dimension_tables()
    facts = {f"core_{fact}" for fact in fact_tables()}
    assert {path.stem for path in CORE.glob("*.sql")} == set(tables) | facts | {RATES_MODEL}
    for name, table in tables.items():
        text = (CORE / f"{name}.sql").read_text(encoding="utf-8")
        config = model_config(text)
        assert "materialized" not in config, name
        assert "source(" not in text, name
        assert ("from {{ this }}" in text) is (name not in BY_WINDOW), name
        if name in REGISTRIES:
            sk, natural = REGISTRIES[name]
            assert table["key"] == [sk], name
            assert table["unique"] == natural, name
            assert f"unique_key={natural!r}" in config, name
            assert f"merge_exclude_columns=[{sk!r}]" in config, name
            sequence = f"core.{name}_{sk}_seq"
            assert re.search(rf"coalesce\(\s*\w+\.{sk},\s*nextval\('{sequence}'\)\s*\)", text), name
        else:
            key = table["key"]
            wanted = repr(key[0]) if len(key) == 1 else repr(key)
            assert f"unique_key={wanted}" in config, name
            assert "nextval" not in text, name


def test_the_descriptions_of_the_core_are_the_comments_of_its_migrations():
    # The migrations describe the tables of the core in the warehouse, as persist_docs needs the
    # ownership of a table (ADR-0038): the YAML of each model says the same of the table and of
    # every column, so that dbt and the warehouse describe them alike.
    text = (CORE / "_core__models.yml").read_text(encoding="utf-8")
    tables = dimension_tables()
    # The models of the facts write into the tables of their alias, as the marts have their names.
    tables |= {f"core_{fact}": table for fact, table in fact_tables().items()}
    tables[RATES_MODEL] = rates_table()
    described = blocks(text, 2)
    assert set(described) == set(tables)
    for name, table in tables.items():
        block = described[name]
        assert folded(block, 4) == table["comments"][None], name
        columns = blocks(block, 6)
        assert list(columns) == table["columns"], name
        for column, item in columns.items():
            assert folded(item, 8) == table["comments"][column], (name, column)


def test_the_rates_of_the_core_merge_the_days_that_a_run_brings():
    # ADR-0042: a rate for each calendar day, currency of the accounts and reporting currency,
    # through the euro with no rounding and carried over a day without one with a flag, by an
    # incremental merge into the table of migration 0007 in the types of its columns, which writes
    # only the rows that changed. The ECB once it has a rate, in staging or in the core, so that a
    # run that reads no load of the ECB takes no rate of the demo.
    text = (CORE / f"{RATES_MODEL}.sql").read_text(encoding="utf-8")
    config = model_config(text)
    assert "alias='fx_rates_daily'" in config
    assert "unique_key=['rate_date', 'currency', 'reporting_currency']" in config
    table = rates_table()
    assert table["key"] == ["rate_date", "currency", "reporting_currency"]
    [(_, body)] = CREATE.findall((MIGRATIONS / RATES_MIGRATION).read_text(encoding="utf-8"))
    columns = {
        found.group(1): found.group(2)
        for found in map(FACT_COLUMN.match, body.splitlines())
        if found and found.group(1) not in ("PRIMARY", "CHECK", "UNIQUE")
    }
    columns |= table["added"]
    assert list(columns) == table["columns"]
    for column, kind in columns.items():
        assert re.search(rf" as {re.escape(kind)}\) as {column},?\n", text), column
    assert set(referenced(text)) == {
        "stg_bank_of_italy__rates_daily",
        "stg_nbk__rates_daily",
        "stg_ecb__rates_daily",
        "stg_demo_fx__rates_daily",
        "stg_loads__newest_days",
        "int_window_days",
        "dim_account",
        # The kind of each load, so that a load of the history fills only what the core lacks.
        "source:core.loads",
        # The rates of the file of the deployment, which go before the sources (C7 of #227).
        "stg_settings__rates",
        # The lists of the accounts that the run reads, whose currencies the core keeps, those
        # of an account in quarantine too.
        *ACCOUNT_LISTS,
    }
    assert "round(" not in text
    assert "published_on < rate_date as is_carried_forward" in text
    assert "{{ 'true' if var('recompute_rates') else 'false' }}" in text
    assert "\n  recompute_rates: false\n" in PROJECT_FILE.read_text(encoding="utf-8")
    rates = (DBT / "macros" / "rates.sql").read_text(encoding="utf-8")
    # The setting gives the order of the sources (ADR-0042), and the demo serves only without a
    # rate of one of them.
    assert "env_var('AGORANOMOS_RATES_SOURCE', 'auto')" in rates
    assert "'bank_of_italy': ['bank_of_italy', 'nbk', 'ecb']," in rates
    assert "'nbk': ['nbk', 'bank_of_italy', 'ecb']," in rates
    assert "'ecb': ['ecb']," in rates
    assert "select exists (select from publications where source <> 'demo_fx') as found" in rates
    # The rate of the reporting currency over that of the currency, each in the convention of the
    # first source: for the euro the units of a currency for one euro, for the tenge the tenge for
    # one unit, so that a published rate is divided once.
    assert "r.amount / c.amount as rate_into_reporting_currency" in rates
    assert "c.amount / r.amount as rate_into_reporting_currency" in rates
    assert "round(" not in rates
    # A load of the ECB reads the last 14 days again (ADR-0042), its window in the seed.
    ecb = {r["platform"]: r for r in seed_rows("seed_ad_platforms")}["ecb"]
    assert ecb["restatement_window_days"] == "14"


# The staging models of the lists of the accounts and of the properties, in the order in which the
# check of the rates, the rates of the core and the currencies of the listed accounts, which
# ops_rates reads, read them.
ACCOUNT_LISTS = [
    "stg_demo_search__accounts",
    "stg_demo_social__accounts",
    "stg_demo_video__accounts",
    "stg_google_ads__accounts",
    "stg_meta_ads__accounts",
    "stg_tiktok_ads__accounts",
    "stg_demo_web__properties",
    "stg_ga4__properties",
]


def test_the_check_of_the_rates_counts_the_days_as_the_rates_of_the_core_write_them():
    # ADR-0042 and ADR-0035: the model carries the first rate that a source published of a
    # currency to each day after it and gives none before it, and the check counts the days the
    # same way, so an account in a currency new to the core whose window starts before that of the
    # last load of the rates goes to quarantine for the days before, and never fails G3 and the run
    # for every account, as it did when the check counted such a currency on every day.
    body = macro_text("quarantine_rate_findings")
    assert "    select currency, min(published_on) as first_day\n    from known\n" in body
    assert "        and (f.first_day is null or d.day < f.first_day)\n" in body
    assert "not exists (select from sourced as s where s.currency = l.currency)" not in body
    # The detail names the days of a currency that a source has from a later day.
    assert "when u.currency not in (select currency from sourced) then ''" in body
    assert body.count("quarantine_days('u.day')") == 3
    # The check, the rates of the core and the currencies that ops_rates reads take the same
    # lists, those of G1.
    statement = next(s for s in hooks() if "quarantine_rate_findings([" in s)
    assert re.findall(r"ref\('(stg_\w+__(?:accounts|properties))'\)", statement) == ACCOUNT_LISTS
    for path in (CORE / f"{RATES_MODEL}.sql", INTERMEDIATE / "int_accounts__currencies.sql"):
        text = path.read_text(encoding="utf-8")
        lists = text[text.index("{%- set lists = [") :]
        lists = lists[: lists.index("] %}")]
        assert re.findall(r"ref\('(\w+)'\)", lists) == ACCOUNT_LISTS, path.name
    # The rates of the core keep the currencies of the accounts that the run reads, of one in
    # quarantine too, so that the core holds the rates that the run read of a new currency.
    model = (CORE / f"{RATES_MODEL}.sql").read_text(encoding="utf-8")
    assert "    from ({{ listed_currencies(lists) }}) as l\n" in model


def test_ops_names_the_days_of_an_account_in_quarantine_without_a_rate_once():
    # ADR-0042: the days of the loads of an account in quarantine with missing_rate that lack a rate
    # count among those of the source that the core holds the currency from, so its next load takes
    # the history again (agoranomos_pipelines/rates.py), and not among those of the facts.
    view = (DBT / "models" / "ops" / "ops_rates.sql").read_text(encoding="utf-8")
    assert {"int_g1_failures", "source:core.loads", "int_accounts__currencies"} <= set(
        referenced(view)
    )
    held = view[view.index("held_loads as (") : view.index("gaps_by_source as (")]
    assert "        where reason = 'missing_rate'\n" in held
    assert "    where p.status = 'pinned'\n        and p.outcome = 'loaded'\n" in held
    # A currency of which the core holds no rate, as one that no source publishes, names no day:
    # an inner lateral join, where the facts fall back on the first source.
    sources = held[held.index("held_sources as (") : held.index("held_missing as (")]
    assert "    join lateral (\n" in sources
    assert "left join lateral" not in sources
    assert "serving" not in sources
    # A day that a load of the history of that source has covered since the account was first
    # pinned names none, so the history comes once for it and not with every load.
    for line in (
        "            where a.source = s.source\n",
        "                and a.kind = 'history'\n",
        "                and a.status = 'accepted'\n",
        "                and a.pinned_at >= s.since\n",
        "                and d.day between a.window_from and a.window_to\n",
    ):
        assert line in held, line
    # Only the days that the check of the rates holds the account out for: before the first rate
    # of the currency that the core holds from a source of the order, and without a row of it. A
    # day after it, as the partial day of today beyond the last day of the table, would make each
    # load of the source take the whole history again, as no load of the history covers it.
    assert (
        "        select min(r.rate_date) as first_rate\n        from rates as r\n"
        "        where r.currency = h.currency\n"
        "            and r.rate_source in (select source from listed)\n"
    ) in sources
    missing = held[held.index("held_missing as (") :]
    assert "    where d.day < s.first_rate\n        and not exists (\n" in missing
    assert "select from rates as r where r.rate_date = d.day and r.currency = h.currency" in missing
    gaps = view[view.index("gaps as (") : view.index("off_the_file as (")]
    assert "held_missing" not in gaps
    by_source = view[view.index("gaps_by_source as (") : view.index("-- The rows:")]
    assert "        select source, day from held_missing\n" in by_source


def test_the_detail_of_a_missing_rate_names_the_demo_only_while_it_serves():
    # ADR-0042: on a deployment without the demo, whose sources have no rate yet, the detail of
    # missing_rate names the sources of the order, never demo_fx.
    rates = (DBT / "macros" / "rates.sql").read_text(encoding="utf-8")
    body = rates[rates.index("{% macro rates_named(") :]
    body = body[: body.index("{%- endmacro %}")]
    assert "    else 'the source of the rates, demo_fx'\n" not in body
    assert "    when exists (select from {{ staged['demo_fx'] }})\n" in body
    assert "        or exists (select from {{ rates }} where rate_source = 'demo_fx')\n" in body
    assert body.rstrip().endswith("    else '{{ named }}'\nend)")


def test_the_views_of_the_core_take_their_accounts_from_one_place():
    # The registry of accounts and the views of the entities take their accounts from
    # int_accounts__current, so that an account that stays out of the core in a run, as one in
    # quarantine, stays out of every dimension by one filter (ADR-0035, ADR-0036).
    registry = (CORE / "dim_account.sql").read_text(encoding="utf-8")
    assert "from {{ ref('int_accounts__current') }} as c" in registry
    # The filter: an account that the checks of this run hold, once the journal has recorded it.
    current = (INTERMEDIATE / "int_accounts__current.sql").read_text(encoding="utf-8")
    assert "-- depends_on: {{ ref('account_quarantine') }}\n" in current
    assert current.endswith(
        "where {{ not_in_quarantine(ref('int_g1_failures'), 'n.platform', 'n.account_id') }}\n"
    )
    for dimension, view in ENTITIES.items():
        text = (INTERMEDIATE / f"{view}.sql").read_text(encoding="utf-8")
        assert "from {{ ref('int_accounts__current') }} as a" in text, view
        assert "join {{ ref('dim_account') }} as d" in text, view
        # The accounts whose newest list this run reads, of every platform of the ads, and the
        # entities of the core that such a list no longer names (ADR-0036), from the table of
        # the newest lists, with its statistics (C8 of the audit of 24 November 2026).
        assert "lists as (\n    {{ newest_list_accounts(ref('stg_loads__newest_lists')) }}\n)" in (
            text
        ), view
        assert "newest_lists(" not in text, view
        # The accounts and the accounts of the lists join on one key, which the planner estimates
        # once, and never on the platform and the account apart.
        assert text.count("{{ account_key(") == 8, view
        assert "and a.account_id = " not in text, view
        assert "and l.account_id = " not in text, view
        assert f"from {{{{ source('core', '{dimension}') }}}} as k" in text, view
        assert "when l.account_id is not null then false" in text, view
        model = (CORE / f"{dimension}.sql").read_text(encoding="utf-8")
        assert f"from {{{{ ref('{view}') }}}}" in model, dimension


def test_the_versions_of_the_entities_are_snapshots_of_the_models_of_staging():
    # ADR-0036 and R1 (#187): snapshots with the strategy check on a list of columns, hard_deletes
    # ignore and dbt_valid_to_current, in core, which transformer owns and so describes; each
    # reads a model of staging and never a source, which fails while its table does not exist.
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert 'snapshot-paths: ["snapshots"]' in project
    section = (
        "\nsnapshots:\n  agoranomos:\n    +schema: core\n    +strategy: check\n"
        f"    +hard_deletes: ignore\n    +dbt_valid_to_current: {CURRENT_TO}\n"
        "    +persist_docs:\n      relation: true\n      columns: true\n"
    )
    assert section in project
    tables = dimension_tables()
    text = SNAPSHOTS_FILE.read_text(encoding="utf-8")
    described = blocks(text, 2)
    wanted = {f"{dimension}_versions": view for dimension, view in ENTITIES.items()}
    assert set(described) == set(wanted)
    assert {path.stem for path in SNAPSHOTS.glob("*.sql")} == set(wanted)
    meta = ["dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to"]
    for name, view in wanted.items():
        sql = (SNAPSHOTS / f"{name}.sql").read_text(encoding="utf-8")
        assert f"{{% snapshot {name} %}}" in sql, name
        assert "{% endsnapshot %}" in sql, name
        assert referenced(sql) == [view], name
        selected = re.findall(r" as (\w+),?$", sql, flags=re.M)
        block = described[name]
        key = tables[name.removesuffix("_versions")]["key"]
        assert f"      unique_key: [{', '.join(key)}]" in block, name
        check = re.search(r"check_cols:\s*\[(.*?)\]", block, flags=re.S)
        assert check, name
        checked = split(check.group(1))
        assert set(checked) <= set(selected) - set(key), name
        assert not any(column.endswith("_state") for column in checked), name
        assert set(blocks(block, 6)) == {*selected, *meta}, name
        assert f"            current_to: {CURRENT_TO}\n" in block, name
        assert f"            key_columns: [{', '.join(key)}]\n" in block, name
        assert f"            columns: [{', '.join([*key, 'dbt_valid_from'])}]\n" in block, name


# The common state of an entity by the status of each shape of an API (ADR-0036), within the values
# that the tables of the core allow.
STATES = {
    "google_ads_v26.sql": (
        "google_ads_state",
        {"ENABLED": "active", "PAUSED": "paused", "REMOVED": "removed"},
        ("campaign__status", "ad_group__status", "ad_group_ad__status"),
    ),
    "meta_v26.sql": (
        "meta_state",
        {"ACTIVE": "active", "PAUSED": "paused", "DELETED": "removed", "ARCHIVED": "removed"},
        ("status", "status", "status"),
    ),
}


def test_each_shape_maps_the_statuses_of_its_platform_to_the_common_state():
    migration = (MIGRATIONS / "0004_create_the_dimensions.sql").read_text(encoding="utf-8")
    allowed = re.findall(r"_state IN \((.*?)\)", migration)
    assert len(allowed) == 3
    assert {value for found in allowed for value in split(found)} == {
        "'active'",
        "'paused'",
        "'removed'",
        "'other'",
    }
    for file, (macro, mapping, statuses) in STATES.items():
        text = (DBT / "macros" / "shapes" / file).read_text(encoding="utf-8")
        body = text[text.index(f"{{% macro {macro}(status) -%}}") :]
        body = body[: body.index("{%- endmacro %}")]
        found = dict(re.findall(r"when '(\w+)' then '(\w+)'", body))
        assert found == mapping, file
        assert "        else 'other'\n" in body, file
        for level, status in zip(("campaign", "ad_group", "ad"), statuses, strict=True):
            line = f"    {{{{ {macro}('{status}') }}}} as {level}_state,\n"
            assert f"as {level}_status,\n{line}" in text, (file, level)
    # TikTok sends no DELETE in operation_status: a deletion shows in secondary_status, which
    # tiktok_deleted names value by value, and the rest follows operation_status (ADR-0053).
    text = (DBT / "macros" / "shapes" / "tiktok_v1_3.sql").read_text(encoding="utf-8")
    body = text[text.index("{% macro tiktok_state(secondary_status, operation_status) -%}") :]
    body = body[: body.index("{%- endmacro %}")]
    assert re.findall(r"when (.*) then '(\w+)'", body) == [
        ("{{ secondary_status }} in {{ tiktok_deleted() }}", "removed"),
        ("{{ operation_status }} = 'ENABLE'", "active"),
        ("{{ operation_status }} = 'DISABLE'", "paused"),
    ]
    assert "        else 'other'\n" in body
    arguments = "('secondary_status', 'operation_status')"
    for level in ("campaign", "ad_group", "ad"):
        assert (
            f"    {{{{ tiktok_status{arguments} }}}} as {level}_status,\n"
            f"    {{{{ tiktok_state{arguments} }}}} as {level}_state,\n"
        ) in text, level


QUARANTINE = DBT / "macros" / "quarantine.sql"
G1 = INTERMEDIATE / "int_g1_failures.sql"


def macro_text(name: str) -> str:
    """The body of a macro of macros/quarantine.sql."""
    text = QUARANTINE.read_text(encoding="utf-8")
    body = text[text.index(f"{{% macro {name}(") :]
    return body[: body.index("{%- endmacro %}")]


def returned(name: str) -> object:
    """The value that a macro of macros/quarantine.sql returns, a literal of lists and tuples of
    texts, with its variables set from the lists that it sets first."""
    body = macro_text(name)
    value = body[body.index("return(") + len("return(") : body.rindex(") -}}")]
    for variable, listed in re.findall(r"\{%- set (\w+) = (\[.*?\]) -%\}", body, flags=re.S):
        value = re.sub(rf"\b{variable}\b", listed, value)
    for jinja, python in (("true", "True"), ("false", "False"), ("none", "None")):
        value = re.sub(rf"\b{jinja}\b", python, value)
    return ast.literal_eval(value)


def g1_config() -> str:
    """The text of the config() call of int_g1_failures, whose hooks hold ) }} of their own."""
    text = G1.read_text(encoding="utf-8")
    return text[text.index("{{ config(\n") : text.index("\n) }}\n")]


def hooks() -> list[str]:
    """The statements of the post-hooks of int_g1_failures, in their order."""
    return re.findall(r'^        "(.*)",$', g1_config(), re.M)


# The measures of staging that the facts of the core take beyond those that the tests of staging
# checked (ADR-0036), by kind: those that a column NOT NULL of a fact takes, and those that a
# column of zero or more takes, which G1 checks too, so that one account cannot fail the write of a
# fact for all.
STATS_TAKEN: tuple[list[str], list[str]] = (
    [],
    [
        "platform_conversions",
        "platform_conversion_value",
        "all_conversions",
        "all_conversion_value",
    ],
)
ACTIONS_TAKEN = (
    ["platform_conversions"],
    [
        "platform_conversions",
        "platform_conversion_value",
        "all_conversions",
        "all_conversion_value",
    ],
)
CORE_TAKES = {
    **dict.fromkeys(("campaign_stats", "ad_group_stats", "ad_stats"), STATS_TAKEN),
    **dict.fromkeys(
        ("campaign_conversions", "ad_group_conversions", "ad_conversions"), ACTIONS_TAKEN
    ),
    "sessions_daily": (["engaged_sessions"], []),
}


def test_g1_checks_each_kind_of_facts_as_the_tests_of_staging_did():
    # ADR-0035: the keys, the IDs and the measures of the facts are checked for each account, so
    # that one account that fails holds out itself alone; the tests of staging checked them for all
    # accounts at once, and a failure stopped them all. The measures that the core takes besides
    # are checked as well, as a NULL or a value below zero in a column of a fact that refuses it
    # would fail its write for every account (ADR-0036).
    kinds = returned("quarantine_fact_kinds")
    assert set(kinds) == BY_ACCOUNT - {"accounts", "properties"}
    assert set(CORE_TAKES) == set(kinds)
    for kind, (account, key, ids, required, counted) in kinds.items():
        unique, not_null, non_negative = CHECKED[kind]
        needed, positive = CORE_TAKES[kind]
        assert set(unique) - {"platform"} == {"report_date", account, *key}, kind
        assert set(not_null) - {"report_date", "platform", account} | set(needed) == {
            *key,
            *ids,
            *required,
        }, kind
        assert set(non_negative) | set(positive) == set(counted), kind
    # The accounts and the properties: listed twice, and a currency and a time zone of the seeds.
    accounts = macro_text("quarantine_account_findings")
    for seed, field in IN_SEEDS.values():
        assert f"on {'c' if 'iso' in seed else 'z'}.{field} = l." in accounts, seed
    assert "where listings > 1" in accounts
    model = G1.read_text(encoding="utf-8")
    for seed, _ in IN_SEEDS.values():
        assert f"ref('{seed}')" in model, seed


def test_g1_runs_each_kind_of_data_in_a_statement_of_its_own():
    # R5 (#191): as one statement over the three levels, G1 held a dozen aggregates at once and was
    # the largest process of the database. Each statement of the hooks inserts the failures of one
    # kind, or of the raw tables of one source, into the table, then G0a, then G1a, then the rates,
    # then the stop, which reads what the others wrote, and the statistics of the table come last.
    config = g1_config()
    assert "materialized='incremental'" in config
    assert 'pre_hook=["{% if is_incremental() %}delete from {{ this }}{% endif %}"]' in config
    statements = hooks()
    assert statements[-1] == "analyze {{ this }}"
    kinds = list(returned("quarantine_fact_kinds"))
    by_kind = statements[: len(kinds)]
    for statement, kind in zip(by_kind, kinds, strict=True):
        assert statement.count("quarantine_insert(this, quarantine_attributed(") == 1, kind
        assert f"quarantine_fact_findings('{kind}', [" in statement, kind
        codes = WEB_PLATFORMS if kind == "sessions_daily" else [*SHAPED_ADS, *REAL_ADS]
        read = re.findall(r"ref\('(stg_\w+)'\)", statement)
        assert read == [*(f"stg_{code}__{kind}" for code in codes), *["stg_loads__newest_days"] * 2]
    raw, totals, collapse, sessions, rates, stop = statements[len(kinds) : -1]
    assert raw.startswith("{% for source_name in quarantine_raw_tables() %}")
    assert raw.count("quarantine_insert(") == 1
    assert (
        "quarantine_totals_findings([(ref('stg_google_ads__campaign_stats'), "
        "ref('stg_google_ads__account_totals')), (ref('stg_meta_ads__campaign_stats'), "
        "ref('stg_meta_ads__account_totals')), (ref('stg_tiktok_ads__campaign_stats'), "
        "ref('stg_tiktok_ads__account_totals'))], ref('stg_loads__newest_days'))"
    ) in totals
    assert "quarantine_collapse_findings([" in collapse
    assert "source('core', 'dim_account'), source('core', 'ad_stats_campaign_daily'))" in collapse
    # Web analytics has no spend: G1a finds a load of a property with no row where the core holds
    # sessions, before a window erases them.
    assert (
        "quarantine_collapse_findings([ref('stg_demo_web__sessions_daily'), "
        "ref('stg_ga4__sessions_daily')]"
    ) in sessions
    assert (
        "source('core', 'dim_account'), source('core', 'web_sessions_daily'), measure='sessions', "
        "checked='sessions_daily', account='property_id', fall=false)"
    ) in sessions
    # ADR-0042: the currency of an account with no rate, in the rates of the run or in the core,
    # before the stop, which counts it.
    assert "quarantine_rate_findings([" in rates
    assert (
        "{'bank_of_italy': ref('stg_bank_of_italy__rates_daily'), "
        "'nbk': ref('stg_nbk__rates_daily'), 'ecb': ref('stg_ecb__rates_daily'), "
        "'demo_fx': ref('stg_demo_fx__rates_daily')}, source('core', 'fx_rates_daily'), "
        "source('core', 'loads'), ref('stg_settings__rates'))"
    ) in rates
    # The stop counts the accounts of a source that the settings name, and so reads them.
    assert (
        "quarantine_stop_findings(this, source('core', 'loads'), "
        "ref('stg_settings__account_clients'))"
    ) in stop
    # dbt orders the model after what the statements read: a line depends_on, or a ref of its
    # query.
    model = G1.read_text(encoding="utf-8")
    query = model[model.index("\n) }}\n") :]
    for name in set(re.findall(r"ref\('(stg_\w+)'\)", config)):
        assert (
            f"-- depends_on: {{{{ ref('{name}') }}}}" in model
            or f"ref('{name}')" in query
            or name == "stg_loads__newest_days"
        ), name
    assert "-- depends_on: {{ source('core', 'fx_rates_daily') }}" in model


# The ad platforms of the demo, and the real ones.
SHAPED_ADS = ["demo_search", "demo_social", "demo_video"]
REAL_ADS = ["google_ads", "meta_ads", "tiktok_ads"]


def test_g1_reads_the_fact_tables_of_raw_of_each_source_that_names_an_account():
    # Rows outside the window of their load and a spend with more than six places are lost in
    # staging, which reads by window and rounds to numeric(18,6): the checks read raw as it is.
    from agoranomos_pipelines.demo import platforms

    tables = returned("quarantine_raw_tables")
    newest = (DBT / "macros" / "newest_load.sql").read_text(encoding="utf-8")
    named = {
        source
        for source, account in re.findall(
            r"^    '(raw_\w+)': \((none|'[^']*'|\"[^\"]*\"),", newest, re.M
        )
        if account != "none"
    }
    assert set(tables) == named
    for code in [*SHAPED_ADS, "demo_web"]:
        dataset = platforms.PLATFORMS[code].dataset
        assert [table for table, _, _ in tables[dataset]] == [
            fact.table for fact in platforms.PLATFORMS[code].facts
        ], code
    # The connectors of Google Ads and of Meta also load the totals of each account, which
    # demo_search and demo_social do not.
    assert tables["raw_google_ads"] == [
        *tables["raw_demo_search"],
        ("customer_stats", "metrics__cost_micros", True),
    ]
    assert tables["raw_meta_ads"] == [
        *tables["raw_demo_social"],
        ("insights_account", "spend", False),
    ]
    assert tables["raw_tiktok_ads"] == [
        *tables["raw_demo_video"],
        ("report_advertiser_daily", "metrics__spend", False),
    ]
    # The spend of each table, as the shape of its platform reads it.
    shapes = {
        "raw_demo_search": "google_ads_v26.sql",
        "raw_demo_social": "meta_v26.sql",
        "raw_demo_video": "tiktok_v1_3.sql",
        "raw_google_ads": "google_ads_v26.sql",
        "raw_meta_ads": "meta_v26.sql",
        "raw_tiktok_ads": "tiktok_v1_3.sql",
    }
    for dataset, shape in shapes.items():
        text = (DBT / "macros" / "shapes" / shape).read_text(encoding="utf-8")
        for table, spend, micros in tables[dataset]:
            if spend is not None:
                cast = "micros_to_number" if micros else "to_number"
                assert f"{{{{ {cast}('{spend}') }}}} as spend" in text, (dataset, table)
    assert all(spend is None for _, spend, _ in tables["raw_demo_web"])
    # GA4 has the tables of demo_web, and no totals (ADR-0054).
    assert tables["raw_ga4"] == tables["raw_demo_web"]


def test_g0a_checks_the_campaigns_of_an_account_against_its_totals_on_each_day():
    # ADR-0035: the impressions and spend of the rows of the campaigns of a load, summed by
    # account and day, against the totals that the platform gives for the account in the same
    # load, a day without a row on one side as zero, within the share of the platform in the vars:
    # a ten-thousandth for Google, whose last day of a window can change between its two requests,
    # and a hundredth for Meta, whose spend is an estimate on each row (ADR-0050), and for TikTok;
    # a load with no totals at all, as one of a connector before them, passes. The clicks are not
    # compared: the link clicks of a Meta account and the sum of its campaigns differ on a
    # healthy day.
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert (
        "\n  platform_totals_tolerance:\n    google_ads: 0.0001\n    meta_ads: 0.01\n"
        "    tiktok_ads: 0.01\n"
    ) in project
    text = macro_text("quarantine_totals_findings")
    assert "{%- set tolerances = var('platform_totals_tolerance', {}) -%}" in text
    assert "when w.source = '{{ platform }}' then {{ share | float }}" in text
    assert "join totalled as t\n        on t.source = d.source and t.load_id = d.load_id" in text
    for measure in ("impressions", "spend"):
        assert f"coalesce(c.{measure}, 0) as campaign_{measure}" in text, measure
        assert f"coalesce(a.{measure}, 0) as total_{measure}" in text, measure
        assert (
            f"abs(campaign_{measure} - total_{measure}) > share * abs(total_{measure})" in text
        ), measure
    assert "clicks" not in text
    assert "'totals_differ' as reason" in text
    assert "group by source, account_id, load_id" in text
    # The model of the core keeps the totals of the windows that the run writes, of the accounts
    # out of quarantine, with zero on a day that the load holds none of.
    model = (CORE / "platform_totals_daily.sql").read_text(encoding="utf-8")
    assert "{{ config(unique_key=['source', 'account_id', 'report_date']) }}" in model
    assert "from {{ ref('int_window_days') }} as d\njoin totalled as w\n" in model
    assert "from {{ ref('stg_google_ads__account_totals') }}" in model
    for measure in ("impressions", "clicks"):
        assert f"coalesce(t.{measure}, 0)::bigint as {measure}" in model, measure
    assert "coalesce(t.spend, 0)::numeric(18,6) as spend" in model
    shape = (DBT / "macros" / "shapes" / "google_ads_v26.sql").read_text(encoding="utf-8")
    assert "    _dlt_load_id as load_id\nfrom {{ relation }}" in shape


def test_the_facts_of_statistics_take_all_the_conversions_of_the_platform():
    # The connector of Google Ads reads metrics.all_conversions at each level, and the shapes of
    # the other platforms have none; the facts take them, and G2 compares them with staging. A row
    # with all_conversions alone stays in staging, which leaves out the rows of zeros.
    text = (DBT / "macros" / "facts.sql").read_text(encoding="utf-8")
    facts = text[text.index("{% macro fact_stats_rows(") :]
    facts = facts[: facts.index("{%- endmacro %}")]
    assert "cast(r.all_conversions as numeric(18,6)) as all_conversions" in facts
    assert "cast(r.all_conversion_value as numeric(18,6)) as all_conversion_value" in facts
    # No row is left out but those of a partial day, which only the campaigns take (ADR-0051).
    assert re.findall(r"\nwhere .*", facts) == ["\nwhere not d.is_partial_day"]
    google = (DBT / "macros" / "shapes" / "google_ads_v26.sql").read_text(encoding="utf-8")
    stats = google[google.index("{% macro google_ads_stats(") :]
    stats = stats[: stats.index("{% endmacro %}")]
    assert "'all_conversions', 'all_conversion_value'], conversions) %}" in stats
    for what in ("statistics_of_campaigns", "statistics_of_ad_groups", "statistics_of_ads"):
        test = (DBT / "tests" / f"assert_the_core_holds_the_{what}_of_staging.sql").read_text(
            encoding="utf-8"
        )
        assert (
            "'all_conversions': 'all_conversions', 'all_conversion_value': 'all_conversion_value'"
        ) in test, what
    for shape in ("meta_v26.sql", "tiktok_v1_3.sql"):
        text = (DBT / "macros" / "shapes" / shape).read_text(encoding="utf-8")
        assert "cast(null as numeric(18,6)) as all_conversions,\n" in text, shape


def test_a_campaign_day_with_a_conversion_keeps_its_row_of_statistics():
    # ADR-0036: a row whose measures are all zero is left out of staging, and a row with zero
    # impressions and a conversion stays. Meta counts its actions in a child table and none in the
    # statistics, so the stand S6 (#220) lost conversions_primary of two campaign days with a
    # purchase and no impressions, clicks or spend. The statistics of the campaigns of every
    # platform keep such a row through the distinct campaign days of their conversions; the ad
    # groups and the ads, whose conversions by action the core does not hold, by their measures.
    text = (DBT / "macros" / "numbers.sql").read_text(encoding="utf-8")
    macro = text[text.index("{% macro nonzero(") :]
    macro = macro[: macro.index("{%- endmacro %}")]
    assert macro.startswith("{% macro nonzero(measures, conversions=none) -%}\nselect reported.*")
    assert "select distinct platform, account_id, campaign_id, report_date\n" in macro
    for key in ("platform", "account_id", "campaign_id", "report_date"):
        assert f"converted.{key} = reported.{key}" in macro, key
    assert "or converted.report_date is not null" in macro
    for shape, macro in (
        ("google_ads_v26.sql", "google_ads_stats"),
        ("meta_v26.sql", "meta_stats"),
        ("tiktok_v1_3.sql", "tiktok_stats"),
    ):
        text = (DBT / "macros" / "shapes" / shape).read_text(encoding="utf-8")
        body = text[text.index(f"{{% macro {macro}(") :]
        body = body[: body.index("{% endmacro %}")]
        assert "conversions=none) %}" in body.splitlines()[0], shape
        assert "], conversions) %}" in body, shape
    for code in (*SHAPED_ADS, "google_ads", "meta_ads", "tiktok_ads"):
        for level in ("campaign", "ad_group", "ad"):
            text = (STAGING / code / f"stg_{code}__{level}_stats.sql").read_text(encoding="utf-8")
            wanted = f"conversions=ref('stg_{code}__campaign_conversions')"
            assert (wanted in text) is (level == "campaign"), (code, level)
            assert text.count("conversions=ref(") == int(level == "campaign"), (code, level)


def test_the_reasons_of_quarantine_are_one_list():
    reasons = returned("quarantine_reasons")
    yaml = (INTERMEDIATE / "_intermediate__models.yml").read_text(encoding="utf-8")
    [values] = re.findall(r"^                values: \[(\"load_failed\".*)\]$", yaml, re.M)
    assert [value.strip().strip('"') for value in values.split(",")] == reasons
    docs = (DBT / "models" / "_docs.md").read_text(encoding="utf-8")
    block = docs[docs.index("{% docs reason %}") :]
    block = block[: block.index("{% enddocs %}")]
    assert re.findall(r"\b([a-z]+(?:_[a-z]+)+)\b", block)[: len(reasons)] == reasons
    text = QUARANTINE.read_text(encoding="utf-8")
    body = text[text.index("{%- endmacro %}") :]
    for reason in reasons:
        assert f"'{reason}'" in body, reason


def test_g1a_and_the_stop_of_a_source_follow_adr_0035():
    # G1a against the core as the runs before left it, by load, with a threshold in the vars; the
    # stop by a filter in SQL, strictly more than half of the accounts of the source, and a
    # warning, not a test at error, which would stop the healthy sources too (#188).
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert "\n  quarantine_spend_fall: 0.5\n" in project
    collapse = macro_text("quarantine_collapse_findings")
    assert "{%- if fall %}\n        or read < held * (1 - {{ var('quarantine_spend_fall') }})" in (
        collapse
    )
    assert "case when read_days = 0 then 'empty_window' else 'spend_fall' end" in collapse
    assert "measure='spend', checked='campaign_stats',\n    account='account_id', fall=true" in (
        collapse
    )
    assert "group by w.source, w.account_id, w.load_id" in collapse
    stop = macro_text("quarantine_stop_findings")
    assert "where status = 'pinned'" in stop
    # The accounts of a source are those that the settings name and those of its pinned loads: a
    # run whose pinned accounts of a source are only those that earlier runs held counts them
    # against all its accounts, and a new source that no setting names yet by its pinned ones.
    accounts = stop[stop.index("accounts as (") : stop.index("counted as (")]
    assert "from {{ settings }}" in accounts
    assert "\n    union\n    select source, account_id\n    from pinned\n" in accounts
    assert "where held * 2 > accounts" in stop
    # Only the pinned accounts of a stopped source get the reason: the others have no load to hold.
    assert stop.rstrip().endswith("from stopped as s\njoin pinned as p\n    on p.source = s.source")
    sources = (STAGING / "loads" / "_loads__sources.yml").read_text(encoding="utf-8")
    tables = re.findall(r"^      - name: (\w+)\n", sources, flags=re.M)
    assert tables == [
        "loads",
        "dim_account",
        "dim_campaign",
        "dim_ad_group",
        "dim_ad",
        "dim_conversion_action",
        "ad_stats_campaign_daily",
        "ad_stats_campaign_daily_restatements",
        "web_sessions_daily",
        "fx_rates_daily",
    ]
    for name in ("assert_no_account_is_in_quarantine", "assert_no_source_is_stopped"):
        text = (DBT / "tests" / f"{name}.sql").read_text(encoding="utf-8")
        assert "{{ config(severity='warn') }}" in text, name


def test_the_journal_of_quarantine_keeps_the_first_finding_of_each_load():
    # A load stays pinned until the core accepts it, so every run checks it again: the merge takes
    # only the loads, accounts and reasons that the journal does not hold yet, with the run of dbt
    # that found them and when.
    text = (CORE / "account_quarantine.sql").read_text(encoding="utf-8")
    assert "from {{ ref('int_g1_failures') }}\n    where load_id is not null\n" in text
    assert "left join existing as q\n" in text
    assert text.rstrip().endswith("where q.source is null")
    assert "'{{ invocation_id }}'::uuid as invocation_id" in text
    assert "now()::timestamptz as found_at" in text
    ops = (DBT / "models" / "ops" / "ops_quarantine.sql").read_text(encoding="utf-8")
    assert referenced(ops) == ["int_g1_failures", "account_quarantine", "source:core.loads"]


FACT_MACROS = DBT / "macros" / "facts.sql"


def facts_macro(name: str) -> str:
    """The body of a macro of macros/facts.sql."""
    text = FACT_MACROS.read_text(encoding="utf-8")
    body = text[text.index(f"{{% macro {name}(") :]
    return body[: body.index("{%- endmacro %}")]


def facts_returned(name: str) -> object:
    """The value that a macro of macros/facts.sql returns, as returned() reads one of
    macros/quarantine.sql."""
    body = facts_macro(name)
    value = body[body.index("return(") + len("return(") : body.rindex(") -}}")]
    for variable, listed in re.findall(r"\{%- set (\w+) = (\[.*?\]) -%\}", body, flags=re.S):
        value = re.sub(rf"\b{variable}\b", listed, value)
    for jinja, python in (("true", "True"), ("false", "False"), ("none", "None")):
        value = re.sub(rf"\b{jinja}\b", python, value)
    return ast.literal_eval(value)


def fact_config(fact: str) -> tuple[str, str]:
    """The text of the config() call of the model of a fact, whose hooks hold ) }} of their own,
    and the text of the model after it."""
    text = (CORE / f"core_{fact}.sql").read_text(encoding="utf-8")
    end = text.index("\n) }}\n")
    return text[text.index("{{ config(\n") : end], text[end + len("\n) }}\n") :]


# The facts whose rows can be of a partial day, of a load of the kind intraday (ADR-0051).
PARTIAL_DAY_FACTS = {"ad_stats_campaign_daily"}

# The lower bound of the windows of a run, as SQL that PostgreSQL computes when a statement runs.
WINDOW_START = (
    "(select min(window_from) from core.loads where status = 'pinned' and outcome = 'loaded')"
)
# The upper bound, which the tests of the facts and of their views read up to (#444).
WINDOW_END = (
    "(select max(window_to) from core.loads where status = 'pinned' and outcome = 'loaded')"
)


def test_the_facts_of_the_core_replace_whole_days_of_the_windows():
    # ADR-0038 and R5 (#191): the standard delete+insert by account and day, with the lower bound
    # of the windows in incremental_predicates, into the table of the migration under its name,
    # and the hooks in the transaction of the model: the thaw first, the journal of restatements of
    # a fact of statistics, and the empty days last. No hook before_begin, which makes dbt commit
    # before it, so that the hooks and the write commit one by one, and no partition from a model:
    # the pin makes them.
    journals = {
        name.removesuffix("_restatements")
        for name in re.findall(
            r"^CREATE TABLE core\.(\w+_restatements) \(",
            (MIGRATIONS / "0006_create_the_journals.sql").read_text(encoding="utf-8"),
            flags=re.M,
        )
    }
    facts = fact_tables()
    assert len(facts) == 5
    assert journals < set(facts)
    grains = facts_returned("fact_grains")
    assert set(grains) == set(facts)
    for fact in facts:
        config, body = fact_config(fact)
        assert f"    alias='{fact}',\n" in config, fact
        assert "    incremental_strategy='delete+insert',\n" in config, fact
        assert "    unique_key=['account_sk', 'report_date'],\n" in config, fact
        predicate = (
            "    incremental_predicates=['DBT_INTERNAL_DEST.report_date >= ' ~ window_start()],\n"
        )
        assert predicate in config, fact
        assert "post_hook" not in config, fact
        assert "before_begin" not in config, fact
        [rows] = re.findall(r"^\{\{ (fact_\w+_rows\(.*\)) \}\}$", body, flags=re.M)
        hooks = re.findall(r'^        "\{\{ (\w+)\((.*)\) \}\}",$', config, flags=re.M)
        days = "ref('int_window_days')"
        wanted = [("fact_thaw", days)]
        if fact in journals:
            wanted.append(("fact_restatements", f"{rows}, {days}"))
        wanted.append(("fact_empty_days", f"{rows}, {days}"))
        assert hooks == wanted, fact
        # The grain of the fact: its key between the account and the day, its other IDs and its
        # measures, which with the currency and the load are its columns, and its journal; the
        # facts that take a partial day have its flag too (ADR-0051).
        key, others, measures, journal = grains[fact]
        columns = ["account_sk", *key, *others, "report_date", *measures, "currency", "load_sk"]
        columns += ["is_partial_day"] if fact in PARTIAL_DAY_FACTS else []
        assert sorted(columns) == sorted(facts[fact]["columns"]), fact
        assert journal is (fact in journals), fact


def test_the_rows_of_a_fact_take_the_columns_and_the_types_of_its_table():
    # A model casts to the exact types of its table (ADR-0038): a wider type would make dbt drop
    # the column with cascade, which only the lack of the right stops, and on_schema_change fail
    # stops a model whose columns differ.
    facts = fact_tables()
    macros = {
        "ad_stats_campaign_daily": ("fact_stats_rows", ["campaign_id"]),
        "ad_stats_ad_group_daily": ("fact_stats_rows", ["campaign_id", "ad_group_id"]),
        "ad_stats_ad_daily": ("fact_stats_rows", ["campaign_id", "ad_group_id", "ad_id"]),
        "ad_conversions_campaign_daily": ("fact_conversions_rows", []),
        "web_sessions_daily": ("fact_sessions_rows", []),
    }
    assert set(macros) == set(facts)
    cast = re.compile(r"^    cast\(.*? as ([\w(),]+)\) as (\w+|\{\{ id \}\}),?$", flags=re.M)
    for fact, (macro, ids) in macros.items():
        _, body = fact_config(fact)
        assert f"{{{{ {macro}(" in body, fact
        found = []
        for kind, column in cast.findall(facts_macro(macro)):
            # The flag of the partial day goes only into the campaigns (ADR-0051).
            if column == "is_partial_day" and fact not in PARTIAL_DAY_FACTS:
                continue
            found += [(id_, kind) for id_ in ids] if column == "{{ id }}" else [(column, kind)]
        assert found == list(facts[fact]["types"].items()), fact
        # The rows join the days of the windows on their key of one column.
        assert "on d.day_key = {{ window_day_key('r.platform', " in facts_macro(macro), fact


def test_the_window_of_the_facts_is_a_subquery_on_the_pinned_loads():
    # R5 (#191): dbt renders a config and the where of a test when it parses the project, with no
    # database, and refuses a macro of the project in the where of a test; a subquery on
    # core.loads in their text lets PostgreSQL prune the partitions when the statement runs.
    assert facts_macro("window_start").split("-%}", 1)[1].strip() == WINDOW_START
    assert facts_macro("window_end").split("-%}", 1)[1].strip() == WINDOW_END
    text = (CORE / "_core__models.yml").read_text(encoding="utf-8")
    conditions = re.findall(r"^( +)where: >-\n((?:\1  .*\n)+)", text, flags=re.M)
    assert len(conditions) == 10, len(conditions)
    for _, lines in conditions:
        assert (
            " ".join(line.strip() for line in lines.splitlines())
            == f"report_date between {WINDOW_START} and {WINDOW_END}"
        )
    # The bound of the freeze is that of the trigger of each fact, so that a fact lifts it when it
    # is to replace a row of a frozen month, as a load of history that comes again does.
    migration = (MIGRATIONS / "0005_create_the_facts.sql").read_text(encoding="utf-8")
    bounds = set(re.findall(r"WHEN \(OLD\.report_date < (.*)\)$", migration, flags=re.M))
    assert bounds == {facts_macro("frozen_before").split("-%}", 1)[1].strip()}
    thaw = facts_macro("fact_thaw")
    assert "select set_config('agoranomos.thaw', pg_current_xact_id()::text, true)" in thaw
    assert "where f.report_date < {{ frozen_before() }}" in thaw


def test_the_days_of_the_windows_leave_out_the_accounts_in_quarantine():
    # ADR-0035: a fact keeps the days of an account that the checks hold, and of a source that
    # stops, as they were: the one table of the days of the windows leaves them out, and every
    # model of a fact, its hooks and its tests read the days from it.
    text = (INTERMEDIATE / "int_window_days.sql").read_text(encoding="utf-8")
    assert referenced(text) == [
        "stg_loads__newest_days",
        "dim_account",
        "source:core.loads",
        "int_g1_failures",
    ]
    assert text.endswith(
        "where {{ not_in_quarantine(ref('int_g1_failures'), 'd.source', 'd.account_id') }}\n"
    )
    assert 'post_hook=["analyze {{ this }}"]' in text
    for fact in fact_tables():
        config, body = fact_config(fact)
        assert set(re.findall(r"ref\('(int_\w+)'\)", config + body)) == {"int_window_days"}, fact


def test_the_pin_makes_the_months_of_the_journals_of_restatements():
    # A model of a fact writes its journal with the moment of its transaction: the pin makes the
    # current month and the next of each journal, in UTC, before the tasks of dbt.
    text = PIN.read_text(encoding="utf-8")
    assert "{%- if fact_grains()[fact][3] -%}" in text
    assert """{%- do journals.append("('" ~ fact ~ "_restatements')") -%}""" in text
    assert (
        "cross join generate_series(\n    date_trunc('month', now() at time zone 'UTC'),\n"
        "    date_trunc('month', now() at time zone 'UTC') + interval '1 month',\n"
    ) in text


def test_g2_compares_every_fact_with_staging_and_its_entities_with_their_dimensions():
    # ADR-0035: the sums of staging and of the core by account and day over the windows, and the
    # share of the rows of a fact whose entity has no row in its dimension, after the write; both
    # are errors, which the tests of each fact run after it, in its task.
    assert {fact for _, fact, _ in G2_SUMS} == set(fact_tables())
    for what, fact, staged in G2_SUMS:
        test = (DBT / "tests" / f"assert_the_core_holds_the_{what}_of_staging.sql").read_text(
            encoding="utf-8"
        )
        assert f"{{{{ fact_sums_differ(ref('core_{fact}'), [" in test, what
        assert set(referenced(test)) == {f"core_{fact}", "int_window_days", *staged}, what
    text = (CORE / "_core__models.yml").read_text(encoding="utf-8")
    described = blocks(text, 2)
    dimensions = {
        "ad_stats_campaign_daily": ("[account_sk, campaign_id]", "dim_campaign"),
        "ad_stats_ad_group_daily": ("[account_sk, ad_group_id]", "dim_ad_group"),
        "ad_stats_ad_daily": ("[account_sk, ad_group_id, ad_id]", "dim_ad"),
        "ad_conversions_campaign_daily": ("[account_sk, campaign_id]", "dim_campaign"),
    }
    for fact in fact_tables():
        block = described[f"core_{fact}"]
        if fact in dimensions:
            columns, dimension = dimensions[fact]
            assert (
                "      - few_without_a_dimension:\n          arguments:\n"
                f"            columns: {columns}\n            to: ref('{dimension}')\n"
                f"            to_columns: {columns}\n"
            ) in block, fact
        else:
            assert "few_without_a_dimension" not in block, fact
    project = PROJECT_FILE.read_text(encoding="utf-8")
    assert "\n  dimensionless_share: 0.001\n" in project


def test_each_fact_of_the_core_checks_that_its_table_is_partitioned():
    # ADR-0038, ADR-0062: a test of each fact, in its task after the write, finds its table in
    # pg_class with relkind p, as the migration made it, and fails the run otherwise: a table that
    # dbt made itself, as a full refresh would, has no partitions.
    test = (DBT / "tests" / "generic" / "partitioned.sql").read_text(encoding="utf-8")
    assert "{% test partitioned(model) %}" in test
    assert "c.relkind = 'p'" in test
    assert "n.nspname = '{{ model.schema }}'" in test
    assert "c.relname = '{{ model.identifier }}'" in test
    text = (CORE / "_core__models.yml").read_text(encoding="utf-8")
    described = blocks(text, 2)
    item = "      - partitioned:\n          config:\n            tags: [critical]\n"
    found = {name for name, block in described.items() if "      - partitioned:\n" in block}
    assert found == {f"core_{fact}" for fact in fact_tables()}
    for name in found:
        assert item in described[name], name
        assert described[name].count("- partitioned:") == 1, name


def test_a_partial_day_is_a_day_of_the_campaigns_only_and_no_restatement():
    # ADR-0051: the day of a load of the kind intraday is partial, a day of the fact of campaigns
    # alone, whose rows carry the flag; no other fact reads it, so none empties it, and the journal
    # of restatements skips a partial row that a whole load replaces.
    days = (INTERMEDIATE / "int_window_days.sql").read_text(encoding="utf-8")
    assert "    (l.kind = 'intraday')::boolean as is_partial_day,\n" in days
    assert facts_returned("partial_day_facts") == sorted(PARTIAL_DAY_FACTS)
    where = facts_macro("fact_days_where")
    assert "{%- if fact not in partial_day_facts() %} and not is_partial_day{% endif %}" in where
    assert "where {{ fact_days_where(fact) }}) as days" in facts_macro("fact_days")
    assert "    where {{ fact_days_where(fact.identifier) }}\n" in facts_macro("fact_sums_differ")
    stats = facts_macro("fact_stats_rows")
    assert (
        "    {%- if level == 'campaign' %},\n"
        "    cast(d.is_partial_day as boolean) as is_partial_day\n"
        "    {%- endif %}\n"
    ) in stats
    assert "{%- if level != 'campaign' %}\nwhere not d.is_partial_day\n{%- endif %}\n" in stats
    for macro in ("fact_conversions_rows", "fact_sessions_rows"):
        assert facts_macro(macro).rstrip().endswith("where not d.is_partial_day"), macro
    assert (
        "    {%- if this.identifier in partial_day_facts() %}\n    and not f.is_partial_day\n"
    ) in facts_macro("fact_restatements")


def test_g1a_leaves_out_the_loads_of_the_current_day_and_g0a_checks_only_loads_with_totals():
    # ADR-0051: G1a skips a load of the kind intraday, and the partial rows of the core do not
    # count in what it holds; G0a checks a load against the totals of the same load, which a load
    # of the current day does not bring, so it checks none of them as the code stands.
    collapse = macro_text("quarantine_collapse_findings")
    assert "        and load_kind <> 'intraday'\n),\n\nheld as (" in collapse
    assert (
        "        {%- if facts.identifier in partial_day_facts() %}\n"
        "        and not f.is_partial_day\n        {%- endif %}\n"
    ) in collapse
    totals = macro_text("quarantine_totals_findings")
    assert "join totalled as t\n        on t.source = d.source and t.load_id = d.load_id" in totals
    assert "kind" not in totals
    # An intraday load takes no list: an account that a run reads from such loads alone is known
    # when the core holds it from a list before, and else unknown_account, as any account.
    accounts = macro_text("quarantine_account_findings")
    assert (
        "            d.load_kind <> 'intraday'\n            or not exists (\n"
        "                select\n                from {{ accounts }} as k\n"
        "                where k.platform = d.source and k.account_id = d.account_id "
        "and not k.is_stub\n"
    ) in accounts
    model = G1.read_text(encoding="utf-8")
    assert (
        "        source('core', 'loads'),\n        source('core', 'dim_account'),\n    ),\n"
    ) in model
