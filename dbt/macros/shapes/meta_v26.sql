{#- The shape of the Meta Marketing API v26.0, as dlt loads its insights at the levels of
    campaigns, ad sets and ads: the lists actions and action_values become the child tables
    <insights>__actions and <insights>__action_values, joined to their row by _dlt_parent_id, with
    the windows of attribution as columns whose names start with an underscore, such as
    _7d_click (ADR-0025; the windows stay in raw). The macros serve the demo platform demo_social
    and the connector of Meta, meta_ads, which calls v27.0, in which no field that they read
    changed (ADR-0050). Each takes the relation of a raw table and the code of its platform. -#}

{#- The IDs of a row of the insights of a level, campaign, ad_group (an ad set of Meta) or ad, after
    those of the account and the campaign, with the name of the level that the row carried when
    it was loaded; prefix names the table of the insights. -#}
{% macro meta_level(level, prefix='') %}
    {%- if level == 'campaign' %}
    {{ to_name(prefix ~ 'campaign_name') }} as loaded_campaign_name,
    {%- elif level == 'ad_group' %}
    {{ prefix }}adset_id as ad_group_id,
    {{ to_name(prefix ~ 'adset_name') }} as loaded_ad_group_name,
    {%- elif level == 'ad' %}
    {{ prefix }}adset_id as ad_group_id,
    {{ prefix }}ad_id,
    {{ to_name(prefix ~ 'ad_name') }} as loaded_ad_name,
    {%- else %}
    {{ exceptions.raise_compiler_error('a level is campaign, ad_group or ad, not ' ~ level) }}
    {%- endif %}
{%- endmacro %}

{#- The impressions of a row of the insights. The reference of the insights of the Marketing API
    says nothing of a field that a row lacks (as of November 2026), and Meta sends a row with no
    impressions and no clicks: the stand saw such a row of the campaigns of one account on each of
    27 days of October 2026, with spend "0" and inline_link_clicks "0", one of them with a
    conversion. Such a row reads as 0 impressions, as nothing on it was delivered. A row that lacks
    its impressions and has a spend, a link click or a click keeps NULL, which G1 holds in
    quarantine with missing_measure (ADR-0035), and G0a, against the totals of the account, stays
    the guard against a real loss. -#}
{% macro meta_impressions() -%}
    case
        when {{ to_count('impressions') }} is null
            and {{ to_number('spend') }} = 0
            and {{ to_count('inline_link_clicks') }} = 0
            and coalesce({{ to_count('clicks') }}, 0) = 0
            then 0
        else {{ to_count('impressions') }}
    end
{%- endmacro %}

{#- The statistics of a level by day. Meta counts no conversion in them, so the campaigns pass
    conversions, the staging model of their conversions, and a campaign day whose impressions,
    clicks and spend are zero stays when one of its actions has a count or a value (nonzero). -#}
{% macro meta_stats(relation, platform, level='campaign', conversions=none) %}
{%- call nonzero(['impressions', 'clicks', 'spend', 'platform_conversions', 'platform_conversion_value'], conversions) %}
select
    cast(date_start as date) as report_date,
    '{{ platform }}' as platform,
    account_id,
    campaign_id,
    {{- meta_level(level) }}
    {{ meta_impressions() }} as impressions,
    {#- Clicks to the site: the clicks of Meta count every click (ADR-0025). -#}
    {{ to_count('inline_link_clicks') }} as clicks,
    {{ to_number('spend') }} as spend,
    {#- Meta has no metric of conversions of its own: it counts each action apart. #}
    cast(null as numeric(18,6)) as platform_conversions,
    cast(null as numeric(18,6)) as platform_conversion_value,
    cast(null as numeric(18,6)) as all_conversions,
    cast(null as numeric(18,6)) as all_conversion_value
from {{ relation }}
{%- endcall %}
{% endmacro %}

{#- The totals of an account by day, from the insights at the level of the account, which Meta
    sums over every campaign, ad set and ad of the account, active, archived or deleted: the
    platform side of G0a (ADR-0035, ADR-0050), for the connector of Meta, which reads them in a
    request of their own; the demo has none. Clicks are the link clicks, as meta_stats takes them,
    which G0a does not compare, as Meta counts them apart at the two levels. load_id is the load
    of the row, as core.platform_totals_daily keeps it. -#}
{% macro meta_totals(relation, platform) %}
select
    cast(date_start as date) as report_date,
    '{{ platform }}' as platform,
    account_id,
    {{ to_count('impressions') }} as total_impressions,
    {{ to_count('inline_link_clicks') }} as total_clicks,
    {{ to_number('spend') }} as total_spend,
    _dlt_load_id as load_id
from {{ relation }}
{% endmacro %}

{#- Each action of each row, with the count and the value of the default attribution of the
    account, which value holds. -#}
{% macro meta_conversions(insights, actions, action_values, platform, level='campaign') %}
{%- call nonzero(['conversions', 'conversion_value', 'platform_conversions', 'platform_conversion_value', 'all_conversions', 'all_conversion_value']) %}
with counted as (
    select _dlt_parent_id as parent_id, action_type, {{ to_number('value') }} as conversions
    from {{ actions }}
),
valued as (
    select _dlt_parent_id as parent_id, action_type, {{ to_number('value') }} as conversion_value
    from {{ action_values }}
),
joined as (
    select
        coalesce(c.parent_id, v.parent_id) as parent_id,
        coalesce(c.action_type, v.action_type) as action_type,
        coalesce(c.conversions, 0) as conversions,
        coalesce(v.conversion_value, 0) as conversion_value
    from counted as c
    full outer join valued as v on v.parent_id = c.parent_id and v.action_type = c.action_type
)
select
    cast(i.date_start as date) as report_date,
    '{{ platform }}' as platform,
    i.account_id,
    i.campaign_id,
    {%- if level != 'campaign' %}
    i.adset_id as ad_group_id,
    {%- endif %}
    {%- if level == 'ad' %}
    i.ad_id,
    {%- endif %}
    j.action_type as conversion_action_id,
    j.action_type as conversion_action_name,
    cast(null as text) as platform_category,
    i.attribution_setting,
    j.conversions,
    j.conversion_value,
    j.conversions as platform_conversions,
    j.conversion_value as platform_conversion_value,
    cast(null as numeric(18,6)) as all_conversions,
    cast(null as numeric(18,6)) as all_conversion_value
from joined as j
join (select * from {{ insights }}) as i on i._dlt_id = j.parent_id
{%- endcall %}
{% endmacro %}

{% macro meta_accounts(relation, platform) %}
select
    '{{ platform }}' as platform,
    account_id,
    {{ to_name('name') }} as account_name,
    currency,
    timezone_name as time_zone,
    cast(null as text) as manager_account_id,
    cast(account_status as text) as account_status
from {{ relation }}
{% endmacro %}

{#- The common state of a campaign, an ad set or an ad of Meta, from its status, which the API names
    status and configured_status (ADR-0036): ACTIVE is active, PAUSED paused, and DELETED and
    ARCHIVED removed, as an archived object no longer runs and ADR-0036 counts it among the removed
    ones; any other value is other (the reference of the campaign of the Marketing API, as of
    November 2026). -#}
{% macro meta_state(status) -%}
    case {{ status }}
        when 'ACTIVE' then 'active'
        when 'PAUSED' then 'paused'
        when 'DELETED' then 'removed'
        when 'ARCHIVED' then 'removed'
        else 'other'
    end
{%- endmacro %}

{#- The campaigns of the newest list of each account (newest_list), with the load of the list. -#}
{% macro meta_campaigns(relation, platform) %}
select
    '{{ platform }}' as platform,
    account_id,
    id as campaign_id,
    {{ to_name('name') }} as observed_name,
    status as campaign_status,
    {{ meta_state('status') }} as campaign_state,
    objective as campaign_type,
    _dlt_load_id as load_id
from {{ relation }}
{% endmacro %}

{#- The ad sets, the ad groups of Meta, of the newest list of each account (newest_list), with the
    load of the list. Their type is their optimization goal. -#}
{% macro meta_ad_groups(relation, platform) %}
select
    '{{ platform }}' as platform,
    account_id,
    campaign_id,
    id as ad_group_id,
    {{ to_name('name') }} as observed_name,
    status as ad_group_status,
    {{ meta_state('status') }} as ad_group_state,
    optimization_goal as ad_group_type,
    _dlt_load_id as load_id
from {{ relation }}
{% endmacro %}

{#- The ads of the newest list of each account (newest_list), with the load of the list: an ad of
    Meta has no type. -#}
{% macro meta_ads(relation, platform) %}
select
    '{{ platform }}' as platform,
    account_id,
    campaign_id,
    adset_id as ad_group_id,
    id as ad_id,
    {{ to_name('name') }} as observed_name,
    status as ad_status,
    {{ meta_state('status') }} as ad_state,
    cast(null as text) as ad_type,
    _dlt_load_id as load_id
from {{ relation }}
{% endmacro %}
