{#- The definitions of the metrics, as rows written into the text of the view
    marts.metric_definitions (ADR-0043): one row for each metric that a mart of the base package
    declares under config: meta: metabase: metrics: in its YAML, the one source of the metrics
    that metabase-init keeps in Metabase (metabase/metrics.py). The macro reads them from the graph
    of dbt when the view is built, with the env_var() of the reporting currency rendered as dbt
    renders the YAML, so the rows change with the definition of the view, when marts-init builds
    the views again (marts_view.sql). dbt runs nothing when it parses the project, and the rows are
    then none.

    The rules that make a row of a declaration are those of metrics.py: the name is the KPI in
    lower case with underscores, as the column of its value in Metabase; the metric of Metabase is
    named <KPI> (<level>); its value is the sum of the numerator over the sum of the denominator,
    times the scale, over the whole days where the mart has is_partial_day (ADR-0051). The formula
    leaves out the partial days through FILTER, so that one expression gives the number of the
    metric of Metabase in any query of the mart; the cast keeps a ratio of two sums of integers
    from an integer division, and the scale multiplies the ratio, as Metabase computes it.
    tests/stack/test_metrics.py holds the rows to the metrics of Metabase. -#}
{% macro metric_definitions() -%}
    {%- set columns = [
        ('mart', 'text'), ('metric_name', 'text'), ('display_name', 'text'),
        ('metabase_metric_name', 'text'), ('metric_level', 'text'), ('metric_scope', 'text'),
        ('description', 'text'), ('sql_formula', 'text'), ('numerator', 'text'),
        ('denominator', 'text'), ('scale', 'bigint'), ('unit', 'text'),
        ('value_currency', 'text'), ('excludes_partial_days', 'boolean'),
    ] -%}
    {%- set rows = [] -%}
    {%- if execute -%}
        {%- set marts = graph.nodes.values()
            | selectattr('resource_type', 'equalto', 'model')
            | selectattr('package_name', 'equalto', project_name)
            | selectattr('schema', 'equalto', 'marts')
            | sort(attribute='name') -%}
        {%- for mart in marts -%}
            {%- set metabase = (mart.config.meta or {}).get('metabase') or {} -%}
            {%- set level = (metabase.get('metric_level') or '').split() | join(' ') -%}
            {%- set scope = (metabase.get('metric_scope') or '').split() | join(' ') -%}
            {%- set whole = 'is_partial_day' in mart.columns -%}
            {%- set only = ' filter (where not is_partial_day)' if whole else '' -%}
            {%- for metric in metabase.get('metrics') or [] -%}
                {%- set kpi = (metric.get('name') or '').split() | join(' ') -%}
                {%- set scale = metric.get('scale', 1) | int -%}
                {%- set unit = metric.get('format', 'number') -%}
                {%- set formula = 'cast(sum(' ~ metric.get('numerator') ~ ')' ~ only
                    ~ ' as numeric) / nullif(sum(' ~ metric.get('denominator') ~ ')' ~ only
                    ~ ', 0)' ~ ('' if scale == 1 else ' * ' ~ scale) -%}
                {%- do rows.append([
                    mart.name,
                    modules.re.sub('[^a-z0-9]+', '_', kpi.lower()).strip('_'),
                    kpi,
                    kpi ~ ' (' ~ level ~ ')',
                    level,
                    scope,
                    (metric.get('description') or '').split() | join(' '),
                    formula,
                    metric.get('numerator'),
                    metric.get('denominator'),
                    scale,
                    unit,
                    metric.get('currency') if unit == 'currency' else none,
                    whole,
                ]) -%}
            {%- endfor -%}
        {%- endfor -%}
    {%- endif -%}
    {%- if rows | length == 0 %}
select
    {%- for name, type in columns %}
    cast(null as {{ type }}) as {{ name }}{% if not loop.last %},{% endif %}
    {%- endfor %}
where false
    {%- else %}
select * from (values
    {%- for row in rows %}
    (
        {%- for value in row -%}
        {%- set type = columns[loop.index0][1] -%}
        {%- if value is none -%}
        cast(null as {{ type }})
        {%- elif type == 'boolean' -%}
        {{ 'true' if value else 'false' }}
        {%- elif type == 'bigint' -%}
        cast({{ value | int }} as bigint)
        {%- else -%}
        cast('{{ value | string | replace("'", "''") }}' as text)
        {%- endif -%}
        {%- if not loop.last %}, {% endif -%}
        {%- endfor -%}
    ){% if not loop.last %},{% endif %}
    {%- endfor %}
) as v (
    {%- for name, type in columns -%}
    {{ name }}{% if not loop.last %}, {% endif %}
    {%- endfor -%}
)
    {%- endif %}
{%- endmacro %}
