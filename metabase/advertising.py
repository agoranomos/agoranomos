"""The dashboard Advertising of agoranomos: one dashboard with the tabs Overview, Platforms,
Campaigns, Ad groups and ads, and Conversions, which metabase-init keeps in the collection
agoranomos / Advertising as the code says, on every start, with or without the demo, and demo-init
after the first run of the transform (content.py, ADR-0018, ADR-0034).

Its questions are native SQL on the marts, each with the filters of the dashboard that its mart
has: the period, the time grouping of a chart over time, the client, and, on the marts of the ad
platforms, the platform, the account and the campaign, which the client, the platform and the
account limit as linked filters, on the fields of the statistics of the campaigns in every
question, and, on the statistics of the campaigns, the state of the campaign, which limits the
campaigns that the filter of the campaign offers (ADR-0037). The time grouping changes how a
question groups its days, as a template tag of the type temporal-unit, and filters nothing. A KPI
is the ratio of sums that the marts declare for the metrics of Metabase (metrics.py), written into
the SQL from the same declaration, so every card computes it as the metric does. The overview
leads with the KPIs, each compared with the period before by the grouping of time, then the card of
today, the trend, the platforms, the clients and the top campaigns; a click on a campaign opens the
tab of ad groups and ads with the filter of the campaign set. Its card of the loads reads the view
ops.ops_loads, as the Ops collection does (ops.py).

A day still in progress in its account, which only a load of the kind intraday took, is a partial
day, whose rows the statistics of the campaigns mark with is_partial_day, and no other mart has
(ADR-0051). The card Today, as of the load, reads those rows alone, with the time of their load and
every filter of its mart but the period; every other question on the statistics of the campaigns
leaves them out, so that a period, a KPI and its comparison take whole days, as the metrics do
(metrics.py).

The conversions of the statistics of the campaigns are those of the primary conversion actions of
the deployment, conversions_primary, which every platform has, Meta included, and their ROAS is
the value of the same actions, Primary ROAS, which Meta and TikTok report too (ADR-0056). The tab
of the platforms shows beside them the own metric of conversions of each platform, conversions,
its value and its ROAS, as its account shows them. The statistics of the ad groups and of the ads
have only the metric of the platform: their conversions of the primary actions are a module
(ADR-0036).

The questions need the fields of the marts for their filters: until Metabase shows the marts,
before the first run of the transform, the dashboard waits, and a later start makes it.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

import content
import metadata
import metrics
import ops

ADVERTISING_KEY = "advertising"
ADVERTISING_NAME = "Advertising"
ADVERTISING_DESCRIPTION = (
    "The advertising of the business on every ad platform: the dashboard Advertising, with its "
    "KPIs, platforms, campaigns, ad groups and ads, and conversions."
)
DASHBOARD = "advertising"
DASHBOARD_NAME = "Advertising"
DASHBOARD_DESCRIPTION = (
    "The spend, the results and the KPIs of the ad platforms in the reporting currency: an "
    "overview, then the platforms, the campaigns, the ad groups and ads, and the conversions by "
    "action, for the period, the client, the platform, the account and the campaign of its filters."
)
OVERVIEW, PLATFORMS, CAMPAIGNS, AD_GROUPS_AND_ADS, CONVERSIONS = TABS = (
    "Overview",
    "Platforms",
    "Campaigns",
    "Ad groups and ads",
    "Conversions",
)

MART_SCHEMA = metrics.MART_SCHEMA
AD_STATS = "ad_stats_campaign_daily"
AD_GROUP_STATS = "ad_stats_ad_group_daily"
AD_STATS_OF_ADS = "ad_stats_ad_daily"
AD_CONVERSIONS = "ad_conversions_campaign_daily"
WEB_SESSIONS = "web_sessions_daily"
# The mart whose metrics give the KPIs, and their slugs: the marts of ad groups and of ads declare
# the same ones.
KPI_MART = AD_STATS
KPIS = (
    "ctr",
    "cpc",
    "cpm",
    "cost_per_conversion",
    "conversion_rate",
    "roas",
    "cost_per_primary_conversion",
    "primary_conversion_rate",
    "primary_roas",
)

# The filters of the questions, by the names of their template tags: their display names, the type
# of their widget, and the column of the mart that each is on. A dashboard filter of the same slug
# sets each of them. The time grouping is no filter of rows: it groups the days of report_date.
FILTERS = {
    "period": ("Period", "date/all-options", "report_date"),
    "unit": ("Time grouping", content.TEMPORAL_UNIT, "report_date"),
    "client": ("Client", "string/=", "client_name"),
    "platform": ("Platform", "string/=", "platform_name"),
    "account": ("Account", "string/=", "account_name"),
    "campaign": ("Campaign", "string/=", "campaign_name"),
    "state": ("Campaign state", "string/=", "campaign_state"),
}
# The filters of the dashboard. The period starts as the 12 weeks before this one and the grouping
# as the week, which starts on Monday (metabase_init.WEEK_START): each KPI then compares the last
# whole week with the one before. The account offers the accounts of the client and the platform
# that the filters name, and the campaign those of the account and of the state too. The state of a
# campaign, active, paused, removed or other, is the same word on every platform, which says its
# status in words of its own (ADR-0036); it has no value until a person picks one, so the spend of
# a removed campaign counts in every total.
DASHBOARD_FILTERS = (
    content.DashboardFilter("period", "Period", "date/all-options", "date", "past12weeks"),
    content.DashboardFilter(
        "unit", "Time grouping", content.TEMPORAL_UNIT, "temporal-unit", "week"
    ),
    content.DashboardFilter("client", "Client", "string/=", "string"),
    content.DashboardFilter("platform", "Platform", "string/=", "string"),
    content.DashboardFilter(
        "account", "Account", "string/=", "string", filtering=("client", "platform")
    ),
    content.DashboardFilter("state", "Campaign state", "string/=", "string"),
    content.DashboardFilter(
        "campaign",
        "Campaign",
        "string/=",
        "string",
        filtering=("client", "platform", "account", "state"),
    ),
)
# The filters that the rows of each mart can take. The sessions of web analytics have a client,
# but no platform, account or campaign of an ad platform of their own; the state of a campaign is
# a column of the statistics of the campaigns alone, so the questions of the other marts do not
# take it, and Metabase shows the filter only on the tabs of the questions that do.
AD_FILTERS = ("period", "client", "platform", "account", "campaign")
MART_FILTERS = {
    AD_STATS: (*AD_FILTERS, "state"),
    AD_GROUP_STATS: AD_FILTERS,
    AD_STATS_OF_ADS: AD_FILTERS,
    AD_CONVERSIONS: AD_FILTERS,
    WEB_SESSIONS: ("period", "client"),
}
# The partial days (ADR-0051): the column of the statistics of the campaigns that marks the rows of
# a day still in progress, which no other mart has, and the filters of the card of today, those of
# its mart but the period, as the day of each account is its current one.
PARTIAL_DAY = metrics.PARTIAL_DAY
PARTIAL_MARTS = frozenset({AD_STATS})
TODAY_FILTERS = tuple(name for name in MART_FILTERS[AD_STATS] if name != "period")
# The filters that link: in every question, each is on the field of its column in the statistics
# of the campaigns, and the SQL of a question on another mart names its own column through the
# alias of the tag. Metabase 0.64.1 finds the values of a linked filter for each field of the
# filter, and filters them by each field of the filters that limit it: by a field of another table
# through a join along the foreign keys, in either direction (chain_filter.clj at the tag v0.64.1).
# With the fields of each mart, the campaigns of one mart would join every other mart through the
# clients, row by row, which ran into the statement timeout of metabase_reader on the demo (checked
# on the stand, October 2026); with the fields of one mart, the values come with no join. 0.64.4
# and 0.64.7 keep that join from multiplying rows (metabase/metabase#83955 and #87098), which this
# layout does not need either way. The statistics, unlike the mart ad_campaigns, offer only the
# campaigns that have some.
LINKED_FILTERS = ("client", "platform", "account", "campaign")
LINKED_MART = AD_STATS

# The types that Metabase 0.64.1 gives the columns of the answers, each time that it computes their
# metadata (read on the stand in October 2026): the contracts of the marts fix the types of the
# columns that the questions return as they are, the day stays a date when no grouping of time is
# set, and every sum or ratio is numeric in PostgreSQL.
TEXT = ("type/Text", "text")
NUMBER = ("type/Decimal", "numeric")
COLUMN_TYPES = {
    "report_date": ("type/Date", "date"),
    "is_primary": ("type/Boolean", "bool"),
    **dict.fromkeys(
        (
            "platform_name",
            "client_name",
            "account_name",
            "campaign_name",
            "ad_group_name",
            "ad_name",
            "campaign_state",
            "ad_group_state",
            "ad_state",
            "conversion_action_name",
            "conversion_category",
            "attribution_setting",
        ),
        TEXT,
    ),
    **{name: ops.COLUMN_TYPES[name] for name in ("platform", "account_id")},
    **{name: ops.COLUMN_TYPES[name] for name in ("last_day_loaded", "last_loaded_at")},
}
# The semantic types that Metabase 0.64.1 gives the columns of the answers by their names
# (src/metabase/analyze/classifiers/name.clj at the tag v0.64.1): a decimal whose name ends in rate
# is a share, and one whose name has cost is a cost.
SEMANTIC_TYPES = {
    "conversion_rate": "type/Share",
    "cost_per_conversion": "type/Cost",
    "primary_conversion_rate": "type/Share",
    "cost_per_primary_conversion": "type/Cost",
}
# The titles of the columns that no mart has: those of the loads, as the Ops collection gives them.
OTHER_TITLES = {
    name: ops.TITLES[name] for name in ("account_id", "last_day_loaded", "last_loaded_at")
}
OTHER_TITLES["platform"] = "Platform Code"
# Money in the reporting currency, and the decimals of the other numbers of the marts.
MONEY = frozenset(
    {"spend_reporting", "conversion_value_reporting", "conversion_value_primary_reporting"}
)
DECIMALS = {"conversions": 0, "conversions_primary": 0, "all_conversions": 0, "key_events": 0}

# The texts of the cards of text, as facts for people and AI clients.
ABOUT = (
    "**About these numbers.** Money is in the reporting currency. The platforms still change the "
    "statistics of the last days, above all the conversions, which they date by the click, so a "
    "recent day can rise after it first shows. The conversions are those of the primary conversion "
    "actions of this deployment, as each platform counts them, so a sum across platforms can count "
    "one conversion more than once; the tab Platforms shows beside them the conversions in the own "
    "metric of each platform, as its account shows them. The value of the conversions, and so "
    "ROAS, is that of the primary actions too, which Meta and TikTok report, and each platform "
    "credits a conversion by its own attribution model and windows, so a ROAS across platforms can "
    "count the value of one purchase more than once; the tab Platforms shows beside it the ROAS of "
    "the own metric of each platform, none on Meta and TikTok. The key events come from web "
    "analytics, which dates each by its event and credits it to one source, so they differ from "
    "the conversions of the platforms. Every card but Today, as of the load, counts the days that "
    "a whole load took: a day still in progress shows on that card alone."
)
WITHOUT_PERFORMANCE_MAX = (
    "The ad groups and the ads come from reports of their own of each platform. Performance Max "
    "campaigns of Google have neither, so the totals of this tab leave them out and can be lower "
    "than those of the campaigns. Their conversions are the own metric of conversions of each "
    "platform, as its account shows them, and none on Meta: the conversions of the primary actions "
    "at these levels are a module that is not built yet."
)
ATTRIBUTION = (
    "**How the conversions are attributed.** Each platform credits a conversion to its own ads, "
    "by the attribution setting of the conversion action, and dates it by the click or the view "
    "that led to it. The totals of the dashboard count the primary actions only; this table shows "
    "every action, primary or not: its conversions are those that the own metric of the platform "
    "counts, 0 on Google for an action that the metric leaves out, and all of them are those of "
    "every conversion of the action, which the primary conversions add up."
)


# Every conversion of an action: all_conversions, where the platform has the metric, and else
# conversions, which then counts every conversion of the action, as conversions_primary adds them
# up for the primary actions (dbt/models/marts/ad_stats_campaign_daily.sql).
ALL_CONVERSIONS = "sum(coalesce(all_conversions, conversions)) AS all_conversions"


def sql(*lines: str) -> str:
    return "\n".join(line for line in lines if line)


def where(mart: str, *, today: bool = False) -> str:
    """The WHERE clause of a question on a mart: the days that it takes, and the template tag of
    each of its filters, which Metabase replaces. On the statistics of the campaigns, a question
    takes the whole days, or, for the card of today, the partial days alone."""
    names = TODAY_FILTERS if today else MART_FILTERS[mart]
    conditions = [f"{{{{{name}}}}}" for name in names]
    if mart in PARTIAL_MARTS:
        conditions.insert(0, PARTIAL_DAY if today else f"NOT {PARTIAL_DAY}")
    return "WHERE " + " AND ".join(conditions)


def totals(*columns: str) -> list[str]:
    """The sum of each column, under its own name."""
    return [f"sum({column}) AS {column}" for column in columns]


def ratio(metric: metrics.Declared) -> str:
    """The SQL of a KPI, as its metric computes it: the sum of its numerator divided by the sum of
    its denominator, times its scale, with no value where the sum of the denominator is 0."""
    scale = f" * {metric.scale}" if metric.scale != 1 else ""
    return f"sum({metric.numerator}) / nullif(sum({metric.denominator}), 0){scale} AS {metric.slug}"


def over_time(mart: str, *selected: str, by: str = "") -> str:
    """A question of a mart over time: its columns by the time grouping, and by a column."""
    group = ", ".join(["{{unit}}", *([by] if by else [])])
    return sql(
        "SELECT " + ", ".join(["{{unit}} AS report_date", *([by] if by else []), *selected]),
        f"FROM {MART_SCHEMA}.{mart}",
        where(mart),
        f"GROUP BY {group}",
        f"ORDER BY {group}",
    )


def grouped(
    mart: str,
    keys: tuple[str, ...],
    selected: list[str],
    order: str,
    limit: int = 0,
    today: bool = False,
) -> str:
    """A question of a mart by some of its columns, in an order: of the whole days, or with today
    of the partial days alone."""
    return sql(
        "SELECT " + ", ".join([*keys, *selected]),
        f"FROM {MART_SCHEMA}.{mart}",
        where(mart, today=today),
        f"GROUP BY {', '.join(keys)}",
        f"ORDER BY {order}",
        f"LIMIT {limit}" if limit else "",
    )


# The card Ads: the IDs that its sums are grouped by first, and the marts of the entities that
# then give their names, each with its alias and the IDs that it is joined on.
AD_IDS = ("platform", "account_id", "campaign_id", "ad_group_id", "ad_id")
AD_NAMES = (
    ("c", "ad_campaigns", ("platform", "account_id", "campaign_id"), ("campaign_name",)),
    ("g", "ad_groups", ("platform", "account_id", "ad_group_id"), ("ad_group_name",)),
    ("a", "ads", ("platform", "account_id", "ad_group_id", "ad_id"), ("ad_name", "ad_state")),
)


def grouped_by_ids(mart: str, sums: tuple[str, ...], selected: list[str], order: str) -> str:
    """A question of the statistics of the ads by the names and the state of their campaign, ad
    group and ad, as grouped() by those columns would give it, but grouped by the IDs first and
    then named. The view of ads takes the IDs from the fact and the names from the dimensions,
    so the first grouping reads no dimension when no filter names one: the planner drops their
    joins, and only the sums of each ad, not each of its days, meet the names. Each name comes
    from the mart of its entity on the same IDs as the view joins it, so a row has the same name
    as in the view, none where the view has none, and each total is the same."""
    names = [f"{alias}.{column}" for alias, _, _, columns in AD_NAMES for column in columns]
    joins = [
        f"LEFT JOIN {MART_SCHEMA}.{entity} AS {alias} ON "
        + " AND ".join(f"{alias}.{key} = s.{key}" for key in keys)
        for alias, entity, keys, _ in AD_NAMES
    ]
    return sql(
        "WITH s AS (",
        "SELECT " + ", ".join([*AD_IDS, *totals(*sums)]),
        f"FROM {MART_SCHEMA}.{mart}",
        where(mart),
        f"GROUP BY {', '.join(AD_IDS)}",
        ")",
        "SELECT " + ", ".join([*names, *selected]),
        "FROM s",
        *joins,
        f"GROUP BY {', '.join(names)}",
        f"ORDER BY {order}",
    )


def questions(kpis: Mapping[str, metrics.Declared]) -> tuple[dict[str, Any], ...]:
    """The questions of the dashboard, by tab and in the order of its cards, with their place on
    its grid of 24 columns, from the KPIs that the marts declare, by their slugs. key is the key of
    a question in the package, which the registry of the content keeps; mart is the mart that it
    reads, whose display names give the titles of its columns, and whose filters it takes, unless
    filters names its own; and columns are the columns of the answer, in their order. A card of
    text has a text and no key. The descriptions say what each counts, as facts for people and AI
    clients."""
    ctr, cpc, cpm = kpis["ctr"], kpis["cpc"], kpis["cpm"]
    cpa, rate, roas = kpis["cost_per_conversion"], kpis["conversion_rate"], kpis["roas"]
    # The KPIs of the primary actions, of the statistics of the campaigns alone: their ROAS stands
    # where the cards of the campaigns show a ROAS, and the tab of the platforms shows both
    # (ADR-0056).
    cpp, prate = kpis["cost_per_primary_conversion"], kpis["primary_conversion_rate"]
    proas = kpis["primary_roas"]
    # The statistics of the campaigns, with the conversions of the primary actions, and those of
    # the ad groups and the ads, with the metric of the platform.
    results = [*totals("spend_reporting", "impressions", "clicks", "conversions_primary")]
    measures = (
        "spend_reporting",
        "impressions",
        "clicks",
        "conversions_primary",
        "ctr",
        "cpc",
        cpp.slug,
        proas.slug,
    )
    kpi_sql = [ratio(k) for k in (ctr, cpc, cpp, proas)]
    lower_results = [*totals("spend_reporting", "impressions", "clicks", "conversions")]
    lower_measures = (
        "spend_reporting",
        "impressions",
        "clicks",
        "conversions",
        "ctr",
        "cpc",
        cpa.slug,
        "roas",
    )
    lower_kpi_sql = [ratio(k) for k in (ctr, cpc, cpa, roas)]
    # The columns that the totals and the KPIs of the card Ads add up, which it sums by ad first.
    lower_sums = tuple(
        dict.fromkeys(
            [
                "spend_reporting",
                "impressions",
                "clicks",
                "conversions",
                *(c for k in (ctr, cpc, cpa, roas) for c in (k.numerator, k.denominator)),
            ]
        )
    )

    def trend(key: str, name: str, description: str, mart: str, column: str, select: str, at: int):
        return {
            "tab": OVERVIEW,
            "key": key,
            "name": name,
            "description": description + " Each period of the time grouping, the last compared "
            "with the one before.",
            "display": "smartscalar",
            "mart": mart,
            "columns": ("report_date", column),
            "query": over_time(mart, select),
            "layout": {"row": 3 * (at // 4), "col": 6 * (at % 4), "size_x": 6, "size_y": 3},
        }

    return (
        trend(
            "spend",
            "Spend",
            "The spend of the ad accounts, in the reporting currency.",
            AD_STATS,
            "spend_reporting",
            "sum(spend_reporting) AS spend_reporting",
            0,
        ),
        trend(
            "conversions",
            "Conversions",
            "The conversions of the primary conversion actions of the deployment, as the "
            "platforms count them.",
            AD_STATS,
            "conversions_primary",
            "sum(conversions_primary) AS conversions_primary",
            1,
        ),
        trend(
            "cost-per-conversion",
            "Cost per conversion",
            cpp.description,
            AD_STATS,
            cpp.slug,
            ratio(cpp),
            2,
        ),
        trend("roas", "ROAS", proas.description, AD_STATS, proas.slug, ratio(proas), 3),
        trend(
            "clicks",
            "Clicks",
            "The clicks on the ads that led to the site.",
            AD_STATS,
            "clicks",
            "sum(clicks) AS clicks",
            4,
        ),
        trend("ctr", "CTR", ctr.description, AD_STATS, ctr.slug, ratio(ctr), 5),
        trend("cpc", "CPC", cpc.description, AD_STATS, cpc.slug, ratio(cpc), 6),
        trend(
            "key-events",
            "Key events of web analytics",
            "The key events of the sessions of web analytics, which no ad platform counts: none "
            "where the deployment has no source of web analytics.",
            WEB_SESSIONS,
            "key_events",
            "sum(key_events) AS key_events",
            7,
        ),
        {
            "tab": OVERVIEW,
            "key": "today",
            "name": "Today, as of the load",
            "description": (
                "The spend, in the reporting currency, the clicks and the impressions of each "
                "account on its partial days: its current day, in its time zone, and the day "
                "before until the daily load takes it, as the newest load of the current day read "
                "them, and when that load ended. A partial day has no conversions, and the other "
                "cards leave it out until a whole load replaces it. Empty while no load of the "
                "current day has come."
            ),
            "display": "table",
            "mart": AD_STATS,
            "filters": TODAY_FILTERS,
            "columns": (
                "report_date",
                "platform_name",
                "account_name",
                "spend_reporting",
                "clicks",
                "impressions",
                "last_loaded_at",
            ),
            "query": grouped(
                AD_STATS,
                ("report_date", "platform_name", "account_name"),
                [
                    *totals("spend_reporting", "clicks", "impressions"),
                    "max(loaded_at) AS last_loaded_at",
                ],
                "report_date DESC, spend_reporting DESC",
                today=True,
            ),
            "layout": {"row": 6, "col": 0, "size_x": 24, "size_y": 5},
        },
        {
            "tab": OVERVIEW,
            "key": "trend",
            "name": "Spend and conversions over time",
            "description": (
                "The spend, in the reporting currency, and the conversions of the primary "
                "conversion actions of the deployment, by the time grouping."
            ),
            "display": "combo",
            "mart": AD_STATS,
            "columns": ("report_date", "spend_reporting", "conversions_primary"),
            "visualization_settings": {
                "graph.dimensions": ["report_date"],
                "graph.metrics": ["spend_reporting", "conversions_primary"],
                "series_settings": {
                    "spend_reporting": {"display": "bar", "color": content.SERIES_COLOR},
                    "conversions_primary": {"display": "line", "axis": "right"},
                },
            },
            "query": over_time(AD_STATS, *totals("spend_reporting", "conversions_primary")),
            "layout": {"row": 11, "col": 0, "size_x": 16, "size_y": 6},
        },
        {
            "tab": OVERVIEW,
            "text": ABOUT,
            "layout": {"row": 11, "col": 16, "size_x": 8, "size_y": 6},
        },
        {
            "tab": OVERVIEW,
            "key": "platforms",
            "name": "Platforms",
            "description": (
                "The spend, the conversions of the primary conversion actions and their KPIs on "
                "each platform."
            ),
            "display": "table",
            "mart": AD_STATS,
            "columns": (
                "platform_name",
                "spend_reporting",
                "conversions_primary",
                cpp.slug,
                proas.slug,
            ),
            "query": grouped(
                AD_STATS,
                ("platform_name",),
                [*totals("spend_reporting", "conversions_primary"), ratio(cpp), ratio(proas)],
                "spend_reporting DESC",
            ),
            "layout": {"row": 17, "col": 0, "size_x": 12, "size_y": 6},
        },
        {
            "tab": OVERVIEW,
            "key": "clients",
            "name": "Spend by client",
            "description": (
                "The spend of the ad accounts of each client, in the reporting currency."
            ),
            "display": "row",
            "mart": AD_STATS,
            "columns": ("client_name", "spend_reporting"),
            "visualization_settings": {
                "graph.dimensions": ["client_name"],
                "graph.metrics": ["spend_reporting"],
            },
            "query": grouped(
                AD_STATS, ("client_name",), totals("spend_reporting"), "spend_reporting DESC"
            ),
            "layout": {"row": 17, "col": 12, "size_x": 12, "size_y": 6},
        },
        {
            "tab": OVERVIEW,
            "key": "top-campaigns",
            "name": "Top campaigns by spend",
            "description": (
                "The ten campaigns with the most spend, with their conversions of the primary "
                "conversion actions and KPIs. A click on a campaign opens its ad groups and ads."
            ),
            "display": "table",
            "mart": AD_STATS,
            "columns": (
                "campaign_name",
                "platform_name",
                "spend_reporting",
                "conversions_primary",
                cpp.slug,
                proas.slug,
            ),
            "query": grouped(
                AD_STATS,
                ("campaign_name", "platform_name"),
                [*totals("spend_reporting", "conversions_primary"), ratio(cpp), ratio(proas)],
                "spend_reporting DESC",
                limit=10,
            ),
            "click": content.Click("campaign_name", AD_GROUPS_AND_ADS, "campaign"),
            "layout": {"row": 23, "col": 0, "size_x": 16, "size_y": 7},
        },
        {
            "tab": OVERVIEW,
            "key": "loads",
            "name": "Last loads",
            "description": (
                "The last day that a load took for each account of each source, the rates of "
                "currencies among them, in the time zone of the account, and when that load ran."
            ),
            "display": "table",
            "mart": None,
            "columns": ("platform", "account_id", "last_day_loaded", "last_loaded_at"),
            "query": sql(
                "SELECT platform, account_id, last_day_loaded, last_loaded_at",
                "FROM ops.ops_loads",
                "ORDER BY last_loaded_at, platform, account_id",
            ),
            "layout": {"row": 23, "col": 16, "size_x": 8, "size_y": 7},
        },
        {
            "tab": PLATFORMS,
            "key": "by-platform",
            "name": "Results by platform",
            "description": (
                "The statistics and every KPI of each platform: the conversions of the primary "
                "conversion actions of the deployment and their value, and the conversions in the "
                "own metric of the platform and their value, as its account shows them, none on "
                "Meta and no value on TikTok, with the KPIs of each, ROAS among them."
            ),
            "display": "table",
            "mart": AD_STATS,
            "columns": (
                "platform_name",
                "spend_reporting",
                "impressions",
                "clicks",
                "conversions_primary",
                "conversions",
                "conversion_value_primary_reporting",
                "conversion_value_reporting",
                *(k.slug for k in (ctr, cpc, cpm, cpp, prate, proas, cpa, rate, roas)),
            ),
            "query": grouped(
                AD_STATS,
                ("platform_name",),
                [
                    *results,
                    *totals(
                        "conversions",
                        "conversion_value_primary_reporting",
                        "conversion_value_reporting",
                    ),
                    *(ratio(k) for k in (ctr, cpc, cpm, cpp, prate, proas, cpa, rate, roas)),
                ],
                "spend_reporting DESC",
            ),
            "layout": {"row": 0, "col": 0, "size_x": 24, "size_y": 5},
        },
        {
            "tab": PLATFORMS,
            "key": "spend-by-platform",
            "name": "Spend by platform over time",
            "description": (
                "The spend of each platform, in the reporting currency, by the time grouping."
            ),
            "display": "area",
            "mart": AD_STATS,
            "columns": ("report_date", "platform_name", "spend_reporting"),
            "visualization_settings": {
                "graph.dimensions": ["report_date", "platform_name"],
                "graph.metrics": ["spend_reporting"],
                "stackable.stack_type": "stacked",
            },
            "query": over_time(AD_STATS, *totals("spend_reporting"), by="platform_name"),
            "layout": {"row": 5, "col": 0, "size_x": 12, "size_y": 6},
        },
        {
            "tab": PLATFORMS,
            "key": "conversions-by-platform",
            "name": "Conversions by platform over time",
            "description": (
                "The conversions of the primary conversion actions of the deployment on each "
                "platform, by the time grouping."
            ),
            "display": "line",
            "mart": AD_STATS,
            "columns": ("report_date", "platform_name", "conversions_primary"),
            "visualization_settings": {
                "graph.dimensions": ["report_date", "platform_name"],
                "graph.metrics": ["conversions_primary"],
            },
            "query": over_time(AD_STATS, *totals("conversions_primary"), by="platform_name"),
            "layout": {"row": 5, "col": 12, "size_x": 12, "size_y": 6},
        },
        {
            "tab": CAMPAIGNS,
            "key": "campaigns",
            "name": "Campaigns",
            "description": (
                "Every campaign with its state, its statistics, the conversions of the primary "
                "conversion actions and KPIs, by platform and account. A click on a campaign opens "
                "its ad groups and ads."
            ),
            "display": "table",
            "mart": AD_STATS,
            "columns": (
                "platform_name",
                "account_name",
                "campaign_name",
                "campaign_state",
                *measures,
            ),
            "query": grouped(
                AD_STATS,
                ("platform_name", "account_name", "campaign_name", "campaign_state"),
                [*results, *kpi_sql],
                "spend_reporting DESC",
            ),
            "click": content.Click("campaign_name", AD_GROUPS_AND_ADS, "campaign"),
            "layout": {"row": 0, "col": 0, "size_x": 24, "size_y": 12},
        },
        {
            "tab": AD_GROUPS_AND_ADS,
            "text": WITHOUT_PERFORMANCE_MAX,
            "layout": {"row": 0, "col": 0, "size_x": 24, "size_y": 2},
        },
        {
            "tab": AD_GROUPS_AND_ADS,
            "key": "ad-groups",
            "name": "Ad groups",
            "description": (
                "Every ad group with its state, its statistics and KPIs, by platform and "
                "campaign, with the conversions in the own metric of the platform."
            ),
            "display": "table",
            "mart": AD_GROUP_STATS,
            "columns": (
                "platform_name",
                "campaign_name",
                "ad_group_name",
                "ad_group_state",
                *lower_measures,
            ),
            "query": grouped(
                AD_GROUP_STATS,
                ("platform_name", "campaign_name", "ad_group_name", "ad_group_state"),
                [*lower_results, *lower_kpi_sql],
                "spend_reporting DESC",
            ),
            "layout": {"row": 2, "col": 0, "size_x": 24, "size_y": 8},
        },
        {
            "tab": AD_GROUPS_AND_ADS,
            "key": "ads",
            "name": "Ads",
            "description": (
                "Every ad with its state, its statistics and KPIs, by campaign and ad group, with "
                "the conversions in the own metric of the platform."
            ),
            "display": "table",
            "mart": AD_STATS_OF_ADS,
            "columns": ("campaign_name", "ad_group_name", "ad_name", "ad_state", *lower_measures),
            "query": grouped_by_ids(
                AD_STATS_OF_ADS,
                lower_sums,
                [*lower_results, *lower_kpi_sql],
                "spend_reporting DESC",
            ),
            "layout": {"row": 10, "col": 0, "size_x": 24, "size_y": 8},
        },
        {
            "tab": CONVERSIONS,
            "key": "by-action",
            "name": "Conversions by action",
            "description": (
                "The conversions of each conversion action, primary or not, with its category "
                "and the attribution setting of its platform: all of them, and those that the own "
                "metric of the platform counts, with their value."
            ),
            "display": "table",
            "mart": AD_CONVERSIONS,
            "columns": (
                "platform_name",
                "conversion_action_name",
                "conversion_category",
                "is_primary",
                "attribution_setting",
                "all_conversions",
                "conversions",
                "conversion_value_reporting",
            ),
            "query": grouped(
                AD_CONVERSIONS,
                (
                    "platform_name",
                    "conversion_action_name",
                    "conversion_category",
                    "is_primary",
                    "attribution_setting",
                ),
                [ALL_CONVERSIONS, *totals("conversions", "conversion_value_reporting")],
                "all_conversions DESC",
            ),
            "layout": {"row": 0, "col": 0, "size_x": 16, "size_y": 8},
        },
        {
            "tab": CONVERSIONS,
            "text": ATTRIBUTION,
            "layout": {"row": 0, "col": 16, "size_x": 8, "size_y": 8},
        },
        {
            "tab": CONVERSIONS,
            "key": "by-category",
            "name": "Conversions by category over time",
            "description": (
                "Every conversion of every conversion action, primary or not, by its category "
                "and the time grouping."
            ),
            "display": "bar",
            "mart": AD_CONVERSIONS,
            "columns": ("report_date", "conversion_category", "all_conversions"),
            "visualization_settings": {
                "graph.dimensions": ["report_date", "conversion_category"],
                "graph.metrics": ["all_conversions"],
                "stackable.stack_type": "stacked",
            },
            "query": over_time(AD_CONVERSIONS, ALL_CONVERSIONS, by="conversion_category"),
            "layout": {"row": 8, "col": 0, "size_x": 12, "size_y": 6},
        },
        {
            "tab": CONVERSIONS,
            "key": "key-events-over-time",
            "name": "Key events of web analytics over time",
            "description": (
                "The key events of the sessions of web analytics by the time grouping, beside the "
                "conversions of the platforms: none where the deployment has no source of web "
                "analytics."
            ),
            "display": "line",
            "mart": WEB_SESSIONS,
            "columns": ("report_date", "key_events"),
            "visualization_settings": {
                "graph.dimensions": ["report_date"],
                "graph.metrics": ["key_events"],
            },
            "query": over_time(WEB_SESSIONS, *totals("key_events")),
            "layout": {"row": 8, "col": 12, "size_x": 12, "size_y": 6},
        },
    )


def filters_of(question: Mapping[str, Any]) -> tuple[str, ...]:
    """The filters of a question: its own, as the card of today has, or else those of its mart,
    and the time grouping when it groups by it."""
    mart = question.get("mart")
    names = question.get("filters", MART_FILTERS.get(mart or "", ()))
    if "{{unit}}" in question["query"]:
        names = ("period", "unit", *names[1:])
    return names


def column_titles(
    marts: metadata.Metadata, mart: str | None, kpis: Mapping[str, metrics.Declared]
) -> dict[str, str]:
    """The titles of the columns of a question: the display names of the columns of its mart in
    the effective metadata, the KPIs by name, and the columns of the loads."""
    table = marts.effective.get((MART_SCHEMA, mart)) if mart else None
    columns = table.columns if table is not None else ()
    titles = {column.name: column.display_name for column in columns if column.display_name}
    return {**OTHER_TITLES, **titles, **{k.slug: k.kpi for k in kpis.values()}}


def column_format(
    name: str, kpis: Mapping[str, metrics.Declared], currency: str | None
) -> dict[str, Any]:
    """How a column shows its numbers: a KPI as its metric shows it, money in the reporting
    currency, and a count with the decimals of DECIMALS. Metabase formats the column of a native
    question only from the settings of the question, as it is linked to no field."""
    if name in kpis:
        return dict(metrics.settings_of(kpis[name])["column_settings"][content.column_key(name)])
    if name in MONEY and currency:
        return {"number_style": "currency", "currency": currency}
    if name in DECIMALS:
        return {"decimals": DECIMALS[name]}
    return {}


def visualization_settings(
    question: Mapping[str, Any],
    titles: Mapping[str, str],
    kpis: Mapping[str, metrics.Declared],
    currency: str | None,
) -> dict[str, Any]:
    """The settings of a question: the title and the format of each of its columns, and for a chart
    the titles of its axes and the color of its series when it has one."""
    settings = copy.deepcopy(question.get("visualization_settings", {}))
    columns = {}
    for name in question["columns"]:
        shown = column_format(name, kpis, currency)
        if name in titles:
            shown = {"column_title": titles[name], **shown}
        if shown:
            columns[content.column_key(name)] = shown
    if columns:
        settings["column_settings"] = columns
    dimensions = settings.get("graph.dimensions") or [None]
    chart_metrics = settings.get("graph.metrics") or [None]
    # A chart of several metrics names them in its legend and gives its y axis no title: Metabase
    # 0.64.1 would put that one title on both of its axes, and without it each axis takes the title
    # of its own metric (checked on a stack, October 2026).
    several = len(chart_metrics) > 1
    named = (dimensions[0], None if several else chart_metrics[0])
    for key, name in zip(content.AXIS_TITLES, named, strict=True):
        if name is not None and name in titles:
            settings[key] = titles[name]
    if several:
        series = settings.setdefault("series_settings", {})
        for name in chart_metrics:
            if name in titles:
                series.setdefault(name, {})["title"] = titles[name]
    if len(dimensions) == 1 and len(chart_metrics) == 1 and chart_metrics[0] is not None:
        settings["series_settings"] = {chart_metrics[0]: {"color": content.SERIES_COLOR}}
    return settings


def answer_columns(question: Mapping[str, Any]) -> tuple[content.Column, ...]:
    """The columns of the answer of a question, with the types that Metabase gives them."""
    return tuple(
        content.Column(c, *COLUMN_TYPES.get(c, NUMBER), SEMANTIC_TYPES.get(c))
        for c in question["columns"]
    )


def question_filters(
    question: Mapping[str, Any], fields: metrics.Fields
) -> tuple[content.Filter, ...]:
    """The filters of a question, each on the field of its column in the mart that the question
    reads, or, for a filter that links, in the statistics of the campaigns, with the column of
    the question as its alias on another mart (waiting() has checked that Metabase shows the
    field)."""
    filters = []
    for name in filters_of(question):
        display_name, widget_type, column = FILTERS[name]
        mart = field_mart(name, question["mart"])
        alias = column if mart != question["mart"] else ""
        filters.append(
            content.Filter(name, display_name, widget_type, *fields[(mart, column)], alias=alias)
        )
    return tuple(filters)


def field_mart(name: str, mart: str) -> str:
    """The mart whose field a filter of a question on a mart is on."""
    return LINKED_MART if name in LINKED_FILTERS else mart


def waiting(fields: metrics.Fields) -> list[str]:
    """The marts whose fields for the filters Metabase does not show yet, before the first run of
    the transform."""
    needed = {
        (field_mart(name, mart), FILTERS[name][2])
        for mart, names in MART_FILTERS.items()
        for name in names
    }
    return sorted(
        {f"{MART_SCHEMA}.{mart}" for mart, column in needed if (mart, column) not in fields}
    )


def kpis_of(document: Mapping[str, Any]) -> dict[str, metrics.Declared]:
    """The KPIs that the mart of the campaigns declares, by their slugs, each one that the
    dashboard shows."""
    found = {m.slug: m for m in metrics.declared(document) if m.table == KPI_MART}
    absent = [slug for slug in KPIS if slug not in found]
    if absent:
        raise metadata.MetadataError(
            f"{MART_SCHEMA}.{KPI_MART} declares no metric {', '.join(absent)}, which the "
            "dashboard Advertising shows: see the metrics of docs/reference/describe-the-marts.md"
        )
    return found


def reporting_currency(marts: metadata.Metadata) -> str | None:
    """The reporting currency of the marts, as the metadata gives it to the money of the column
    spend_reporting: metadata-export renders it from AGORANOMOS_REPORTING_CURRENCY."""
    table = marts.effective.get((MART_SCHEMA, AD_STATS))
    columns = {c.name: c for c in table.columns} if table is not None else {}
    column = columns.get("spend_reporting")
    return column.currency if column is not None else None


def advertising_package(
    marts: metadata.Metadata,
    kpis: Mapping[str, metrics.Declared],
    fields: metrics.Fields,
) -> content.Package:
    """The dashboard Advertising as a package of the content."""
    currency = reporting_currency(marts)
    shipped, placements = [], []
    for q in questions(kpis):
        if "text" in q:
            placements.append(content.Placement(None, **q["layout"], tab=q["tab"], text=q["text"]))
            continue
        shipped.append(
            content.Question(
                key=q["key"],
                name=q["name"],
                description=q["description"],
                display=q["display"],
                query=q["query"],
                columns=answer_columns(q),
                visualization_settings=visualization_settings(
                    q, column_titles(marts, q["mart"], kpis), kpis, currency
                ),
                filters=question_filters(q, fields),
            )
        )
        placements.append(
            content.Placement(q["key"], **q["layout"], tab=q["tab"], click=q.get("click"))
        )
    return content.Package(
        key=ADVERTISING_KEY,
        name=ADVERTISING_NAME,
        description=ADVERTISING_DESCRIPTION,
        questions=tuple(shipped),
        dashboards=(
            content.Dashboard(
                DASHBOARD,
                DASHBOARD_NAME,
                DASHBOARD_DESCRIPTION,
                tuple(placements),
                DASHBOARD_FILTERS,
                TABS,
            ),
        ),
    )


def ensure(
    metabase: content.Client,
    registry: content.Registry,
    marts: metadata.Metadata,
    export_path: str,
    database_id: int,
    log: content.Log,
) -> dict[str, int]:
    """The dashboard Advertising in agoranomos / Advertising, as the code says; the IDs of its
    questions and its dashboard by key, none while it waits for the marts."""
    _, fields = metrics.shown_marts(metadata.metadata_of(metabase, database_id))
    absent = waiting(fields)
    if absent:
        log(
            f"waiting: the dashboard Advertising, whose filters need {', '.join(absent)}, which "
            "Metabase does not show yet, comes at a start after the first run of the transform"
        )
        return {}
    kpis = kpis_of(metadata.read_export(export_path))
    return content.ensure_package(
        metabase, registry, advertising_package(marts, kpis, fields), database_id, log
    )
