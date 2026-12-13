"""Tests of the metrics of the marts in Metabase and of their terms in the glossary
(metabase/metrics.py, ADR-0034), against the stand-in of Metabase."""

import json
import re
from pathlib import Path

import content as ct
import metabase_init as mi
import metadata as md
import metrics as mx
import pytest
from metabase_stand_in import FakeClock, FakeMetabase, serve

MARTS_YAML = Path(__file__).resolve().parents[2] / "dbt" / "models" / "marts" / "_marts__models.yml"
CURRENCY = "{{ env_var('AGORANOMOS_REPORTING_CURRENCY', 'USD') }}"
COLUMNS = ("clicks", "impressions", "spend_reporting", "conversions", "conversion_value_reporting")
CTR = {
    "name": "CTR",
    "description": "Click-through rate.",
    "numerator": "clicks",
    "denominator": "impressions",
    "format": "percent",
}
CPM = {
    "name": "CPM",
    "description": "Cost per mille.",
    "numerator": "spend_reporting",
    "denominator": "impressions",
    "scale": 1000,
    "format": "currency",
    "currency": "EUR",
}


SCOPE = "Over every campaign."


def export(
    *metrics, table="ad_stats_campaign_daily", level="Campaigns", scope=SCOPE, columns=COLUMNS
):
    """An export of the dbt project with one mart that declares these KPIs at a level."""
    declared = {"metric_level": level, "metric_scope": scope, "metrics": list(metrics)}
    return {
        "format": md.FORMAT,
        "models": [
            {
                "schema": "marts",
                "name": table,
                "description": "",
                "meta": {"metabase": declared},
                "columns": [{"name": c, "description": "", "meta": {}} for c in columns],
            }
        ],
        "sources": [],
    }


def both(*exports):
    """The marts of several exports in one."""
    return {**exports[0], "models": [m for e in exports for m in e["models"]]}


def written(tmp_path, document):
    path = tmp_path / "metadata.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return str(path)


@pytest.fixture
def metabase():
    state = FakeMetabase(FakeClock())
    state.set_up("admin@example.com", "Secret-password-1")
    state.mart_known = True
    state.databases = [
        {"id": 1, "name": "agoranomos warehouse", "details": {"host": "warehouse-db"}}
    ]
    server = serve(state, "X-Metabase-Session")
    client = mi.Metabase(state.url)
    client.session = "session-from-login"
    yield state, client
    server.shutdown()
    server.server_close()


# The six KPIs of ADR-0034 by their anchors in the YAML, which the marts of ad groups and ads
# take, in order.
SHARED = ("ctr", "cpc", "cpm", "cost_per_conversion", "conversion_rate", "roas")


def test_the_campaign_mart_declares_the_kpis_of_adr_0034_and_the_others_take_them():
    # The six KPIs, each the sum of one column over the sum of another, money in the reporting
    # currency (docs/reference/describe-the-marts.md), declared once and taken by the marts of
    # ad groups and ads at their own levels; the three of the primary conversion actions are of the
    # campaigns alone, as conversions_primary and conversion_value_primary_reporting are none below
    # them (ADR-0037, ADR-0056).
    text = MARTS_YAML.read_text(encoding="utf-8")
    block = text.split("          metric_level: Campaigns\n", 1)[1].split("    data_tests:", 1)[0]
    found = [
        (m.group(1), m.group(2), m.group(3), m.group(4), m.group(5))
        for m in re.finditer(
            r"- (?:&(\w+)\n\s+)?name: (.+)\n(?:.*\n)*?\s+numerator: (\w+)\n"
            r"\s+denominator: (\w+)\n(?:\s+scale: \d+\n)?\s+format: (\w+)",
            block,
        )
    ]
    assert found == [
        ("ctr", "CTR", "clicks", "impressions", "percent"),
        ("cpc", "CPC", "spend_reporting", "clicks", "currency"),
        ("cpm", "CPM", "spend_reporting", "impressions", "currency"),
        (
            "cost_per_conversion",
            "Cost per Conversion",
            "spend_reporting",
            "conversions",
            "currency",
        ),
        ("conversion_rate", "Conversion Rate", "conversions", "clicks", "percent"),
        ("roas", "ROAS", "conversion_value_reporting", "spend_reporting", "number"),
        (None, "Cost per Primary Conversion", "spend_reporting", "conversions_primary", "currency"),
        (None, "Primary Conversion Rate", "conversions_primary", "clicks", "percent"),
        (
            None,
            "Primary ROAS",
            "conversion_value_primary_reporting",
            "spend_reporting",
            "number",
        ),
    ]
    assert block.count(f'currency: "{CURRENCY}"') == 4
    assert "scale: 1000" in block
    levels = re.findall(r"^          metric_level: (.+)\n          metric_scope: >-\n", text, re.M)
    assert levels == ["Campaigns", "Ad Groups", "Ads"]
    shared = "          metrics: [" + ", ".join(f"*{a}" for a in SHARED) + "]\n"
    assert text.count(shared) == 2
    # Primary ROAS is of the campaigns alone, and says that the platforms attribute by their own
    # models, so a sum over platforms can count one purchase more than once; ROAS says that it
    # has no value on Meta and TikTok (ADR-0056).
    assert text.count("            - name: Primary ROAS\n") == 1
    primary = block.split("- name: Primary ROAS\n", 1)[1].split("numerator:", 1)[0]
    primary = " ".join(primary.split())
    assert "the value of one purchase more than once" in primary
    roas = " ".join(block.split("name: ROAS\n", 1)[1].split("numerator:", 1)[0].split())
    assert "It has no value on Meta" in roas
    assert "and on TikTok, whose metric has no value" in roas


def test_a_metric_names_two_columns_of_its_mart_and_a_format():
    [metric] = mx.declared(export(CTR))
    assert (metric.table, metric.slug, metric.scale, metric.currency) == (
        "ad_stats_campaign_daily",
        "ctr",
        1,
        None,
    )
    # Every metric is named with the level of its mart, and described by its scope first.
    assert metric.name == "CTR (Campaigns)"
    assert metric.described == "Over every campaign. Click-through rate."
    assert mx.declared(export({**CTR, "name": "Cost per Conversion"}))[0].slug == (
        "cost_per_conversion"
    )
    for wrong, problem in (
        ({"numerator": "spend"}, "the numerator is a column of the mart"),
        ({"description": ""}, "the description is text"),
        ({"name": "!"}, "the name is text with a letter or a digit"),
        ({"scale": 0}, "the scale is a whole number from 1"),
        ({"format": "money"}, "the format is one of percent, currency, number"),
        ({"currency": "EUR"}, "a metric of the format currency has a currency"),
        ({"formula": "x"}, "a metric has the keys"),
    ):
        with pytest.raises(md.MetadataError, match=re.escape(problem)):
            mx.declared(export({**CTR, **wrong}))
    with pytest.raises(md.MetadataError, match="a metric of the format currency"):
        mx.declared(export({**CPM, "currency": None}))
    with pytest.raises(md.MetadataError, match="the same name"):
        mx.declared(export(CTR, CTR))
    with pytest.raises(md.MetadataError, match="has a metric_level and a metric_scope"):
        mx.declared(export(CTR, scope=""))
    ads = export(CTR, table="ad_stats_ad_daily", level="campaigns")
    with pytest.raises(md.MetadataError, match="the same metric_level"):
        mx.declared(both(export(CTR), ads))


def test_a_metric_is_a_ratio_of_sums_with_no_breakout():
    [ctr, cpm] = mx.declared(export(CTR, CPM))
    fields = {
        ("ad_stats_campaign_daily", "clicks"): (11, "type/BigInteger"),
        ("ad_stats_campaign_daily", "impressions"): (12, "type/BigInteger"),
        ("ad_stats_campaign_daily", "spend_reporting"): (13, "type/Decimal"),
    }
    assert mx.query_of(ctr, 7, fields) == {
        "source-table": 7,
        "aggregation": [
            [
                "aggregation-options",
                [
                    "/",
                    ["sum", ["field", 11, {"base-type": "type/BigInteger"}]],
                    ["sum", ["field", 12, {"base-type": "type/BigInteger"}]],
                ],
                {"name": "ctr", "display-name": "CTR"},
            ]
        ],
    }
    assert mx.query_of(cpm, 7, fields)["aggregation"][0][1][0] == "*"
    assert mx.query_of(cpm, 7, fields)["aggregation"][0][1][2] == 1000
    assert mx.settings_of(ctr) == {
        "column_settings": {'["name","ctr"]': {"decimals": 2, "number_style": "percent"}}
    }
    assert mx.settings_of(cpm)["column_settings"]['["name","cpm"]'] == {
        "decimals": 2,
        "number_style": "currency",
        "currency": "EUR",
    }


def test_a_metric_of_a_mart_with_partial_days_takes_whole_days_only():
    # ADR-0051: a metric and a card of the dashboard of one period give one number, so a metric of
    # the statistics of the campaigns leaves out the rows of a day still in progress; a mart
    # without the column has no partial day, and its metrics no filter.
    [ctr] = mx.declared(export(CTR, columns=(*COLUMNS, "is_partial_day")))
    fields = {
        ("ad_stats_campaign_daily", "clicks"): (11, "type/BigInteger"),
        ("ad_stats_campaign_daily", "impressions"): (12, "type/BigInteger"),
        ("ad_stats_campaign_daily", "is_partial_day"): (14, "type/Boolean"),
    }
    assert ctr.whole_days
    query = mx.query_of(ctr, 7, fields)
    assert query["filter"] == ["=", ["field", 14, {"base-type": "type/Boolean"}], False]
    [plain] = mx.declared(export(CTR))
    assert query["aggregation"] == mx.query_of(plain, 7, fields)["aggregation"]
    [ads] = mx.declared(export(CTR, table="ad_stats_ad_daily", level="Ads"))
    assert not ads.whole_days
    assert "filter" not in mx.query_of(ads, 7, {(ads.table, c): f for (_, c), f in fields.items()})
    # Of the marts of the KPIs, only the statistics of the campaigns have the column.
    text = MARTS_YAML.read_text(encoding="utf-8")
    models = re.split(r"^  - name: ", text, flags=re.M)[1:]
    having = sorted(m.split("\n", 1)[0] for m in models if "      - name: is_partial_day\n" in m)
    assert having == ["ad_stats_campaign_daily"]


def test_the_view_of_the_definitions_makes_its_rows_by_the_rules_of_the_metrics():
    # ADR-0043: marts.metric_definitions takes its rows from the same YAML, through a macro of dbt
    # that writes the rules of this module once more in Jinja: the slug of the KPI, the name of the
    # metric with its level, a ratio of sums times the scale, and the whole days of a mart with
    # PARTIAL_DAY. The stack test of the view holds its rows to the metrics of Metabase; this one
    # keeps the two copies of the rules side by side.
    macro = (MARTS_YAML.parents[2] / "macros" / "metric_definitions.sql").read_text(
        encoding="utf-8"
    )
    view = (MARTS_YAML.parent / "metric_definitions.sql").read_text(encoding="utf-8")
    assert "{{ metric_definitions() }}" in view
    assert "ref(" not in view
    assert "source(" not in view
    assert "modules.re.sub('[^a-z0-9]+', '_', kpi.lower()).strip('_')" in macro
    [cost] = mx.declared(export({**CTR, "name": "Cost per Conversion"}, level="Ads"))
    assert (cost.slug, cost.name) == ("cost_per_conversion", "Cost per Conversion (Ads)")
    assert "kpi ~ ' (' ~ level ~ ')'" in macro
    assert f"{mx.PARTIAL_DAY!r} in mart.columns".replace('"', "'") in macro
    assert f" filter (where not {mx.PARTIAL_DAY})" in macro
    assert "' as numeric) / nullif(sum(' ~ metric.get('denominator') ~ ')' ~ only" in macro
    assert "('' if scale == 1 else ' * ' ~ scale)" in macro
    assert "metric.get('scale', 1)" in macro
    assert "metric.get('format', 'number')" in macro
    assert set(mx.FORMATS) == {"percent", "currency", "number"}
    assert '["percent", "currency", "number"]' in MARTS_YAML.read_text(encoding="utf-8")


def test_the_metrics_and_their_terms_come_once_and_an_edit_goes_back(metabase, tmp_path):
    state, client = metabase
    registry = ct.Registry(tmp_path / "content.json")
    path = written(tmp_path, export(CTR, CPM))
    found = []
    ids = mx.ensure(client, registry, path, 1, found.append)
    cards = {card["name"]: card for card in state.cards.values()}
    assert set(cards) == {"CTR (Campaigns)", "CPM (Campaigns)"}
    assert {card["type"] for card in cards.values()} == {"metric"}
    ctr = cards["CTR (Campaigns)"]
    assert ctr["dataset_query"]["query"]["source-table"] == state.mart["id"]
    assert ctr["description"] == "Over every campaign. Click-through rate."
    # The column of its value is the KPI alone: a card shows the level around it.
    assert ctr["dataset_query"]["query"]["aggregation"][0][2]["display-name"] == "CTR"
    assert ids["ad_stats_campaign_daily.ctr"] == ctr["id"]
    # Each creation is one line, in order; the lock-down of the collections says its own.
    assert [line for line in found if line.startswith("created: ")] == [
        'created: collection agoranomos "agoranomos"',
        'created: collection metrics "Metrics"',
        'created: metric metrics/ad_stats_campaign_daily.ctr "CTR (Campaigns)"',
        'created: metric metrics/ad_stats_campaign_daily.cpm "CPM (Campaigns)"',
        'created: term "CTR" of the glossary',
        'created: term "CPM" of the glossary',
    ]
    level = "whose descriptions say what each level covers."
    assert [(e["term"], e["definition"]) for e in state.glossary] == [
        (
            "CTR",
            "Click-through rate. Metabase computes it over the statistics of each level as "
            f"CTR (Campaigns), {level}",
        ),
        (
            "CPM",
            "Cost per mille. Metabase computes it over the statistics of each level as "
            f"CPM (Campaigns), {level}",
        ),
    ]
    # A second start changes nothing; an edit of the query, of the name or of a term goes back.
    again = []
    mx.ensure(client, registry, path, 1, again.append)
    assert again == []
    ctr["dataset_query"]["query"]["aggregation"][0][1][0] = "*"
    ctr["name"] = "Click rate"
    state.glossary[0]["definition"] = "Something else."
    edits = []
    mx.ensure(client, registry, path, 1, edits.append)
    assert edits == [
        'revert of an edit: metric metrics/ad_stats_campaign_daily.ctr name: "Click rate" -> '
        '"CTR (Campaigns)"',
        "revert of an edit: metric metrics/ad_stats_campaign_daily.ctr query",
        'revert of an edit: term "CTR" of the glossary definition',
    ]
    assert ctr["dataset_query"]["query"]["aggregation"][0][1][0] == "/"
    assert state.glossary[0]["definition"].startswith("Click-through rate. Metabase computes")


def test_the_metrics_of_a_mart_that_metabase_does_not_show_wait(metabase, tmp_path):
    state, client = metabase
    state.mart_known = False
    registry = ct.Registry(tmp_path / "content.json")
    found = []
    mx.ensure(client, registry, written(tmp_path, export(CTR)), 1, found.append)
    assert state.cards == {}
    assert found[0] == (
        "waiting: the metrics of marts.ad_stats_campaign_daily, which Metabase does not show "
        "yet, come at a start after the first run of the transform"
    )
    # Its term is in the glossary already, as the definition does not need the mart.
    assert [e["term"] for e in state.glossary] == ["CTR"]


def test_a_kpi_of_several_marts_is_one_term_with_the_names_of_its_metrics():
    ads = export(CTR, table="ad_stats_ad_daily", level="Ads", scope="Over the ads.")
    groups = export(CTR, table="ad_stats_ad_group_daily", level="Ad Groups", scope="Over groups.")
    metrics = mx.declared(both(export(CTR), groups, ads))
    assert sorted(m.name for m in metrics) == ["CTR (Ad Groups)", "CTR (Ads)", "CTR (Campaigns)"]
    assert mx.glossary(metrics) == {
        "CTR": "Click-through rate. Metabase computes it over the statistics of each level as "
        "CTR (Ad Groups), CTR (Ads) and CTR (Campaigns), whose descriptions say what each level "
        "covers."
    }
    other = export({**CTR, "description": "Another rate."}, table="ad_stats_ad_daily", level="Ads")
    with pytest.raises(md.MetadataError, match="two descriptions"):
        mx.glossary(mx.declared(both(export(CTR), other)))


def test_the_week_starts_on_monday_unless_an_admin_chose_another_day(metabase):
    state, client = metabase
    found = []
    mi.ensure_week_start(client, found.append)
    assert state.settings["start-of-week"] == "monday"
    assert found == ["set: the first day of the week of Metabase, monday"]
    state.settings["start-of-week"] = "saturday"
    mi.ensure_week_start(client, found.append)
    assert state.settings["start-of-week"] == "saturday"
    assert len(found) == 1
