{#- ADR-0038, ADR-0062: fails unless the table of the model is partitioned, relkind p in pg_class,
    with one row that names it. A fact of the core is a table that a migration creates, partitioned
    by month of its day (ADR-0036), and that dbt only writes into; a table that dbt made itself, as
    a full refresh would, has no partitions, and a missing one fails too. On each fact, in the task
    that writes it, after the write. -#}
{% test partitioned(model) %}
select '{{ model.schema }}.{{ model.identifier }}' as relation
where not exists (
    select
    from pg_class as c
    inner join pg_namespace as n on n.oid = c.relnamespace
    where n.nspname = '{{ model.schema }}'
        and c.relname = '{{ model.identifier }}'
        and c.relkind = 'p'
)
{% endtest %}
