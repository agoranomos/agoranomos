-- The definitions of the metrics of the marts, a view (ADR-0043): one row for each metric that a
-- mart declares in the YAML of dbt, written into the text of the view when it is built
-- (macros/metric_definitions.sql).
{{ metric_definitions() }}
