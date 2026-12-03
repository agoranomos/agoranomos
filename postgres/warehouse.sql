-- The warehouse instance (ADR-0003). This file creates the roles and schemas of the data layers:
-- loader is for dlt, which is to load the raw_<source> schemas (ADR-0004), transformer for dbt,
-- which is to read them and build staging, marts and ops (ADR-0005, ADR-0029), metabase_reader
-- reads marts and the views of the Ops collection in ops, and ai_reader, the role of MCP Toolbox,
-- reads marts only (ADR-0007, ADR-0030, ADR-0043). migrator owns the schema core, whose tables the
-- migrations of postgres/migrations create (ADR-0035, ADR-0044). No role but the superuser can create a
-- schema, so this file creates every schema that the pipelines are to write. db-init runs it on every start, so each statement is safe to repeat.

-- ALTER ROLE below carries a password in its text, and pg_stat_statements keeps the text of utility
-- statements in clear, for the Ops collection to read. This session leaves them out; only a superuser
-- can change the setting, and it ends with the session.
SET pg_stat_statements.track_utility = off;

-- The passwords come from the environment of db-init, never from a command line, where other users of a
-- Linux host could read them. Export the variables when you run this file by hand.
\getenv loader_password WAREHOUSE_LOADER_PASSWORD
\getenv transformer_password WAREHOUSE_TRANSFORMER_PASSWORD
\getenv metabase_reader_password METABASE_READER_PASSWORD
\getenv backup_password BACKUP_DB_PASSWORD
\getenv ai_reader_password AI_READER_PASSWORD
\getenv warehouse_mcp WAREHOUSE_MCP

-- Run again, this file would print a notice for every object that exists already.
SET client_min_messages = warning;

-- A start can come while a run of the transform writes, and a GRANT or a REVOKE below on all the
-- tables of a schema fails with "tuple concurrently updated" when a node of the run renames,
-- replaces or drops one of them at the same moment. Each node that writes holds the advisory lock
-- of dbt/macros/marts_init.sql, shared, in the transaction in which it writes, so this session
-- takes it, exclusive, as marts-init does, and keeps it until the file ends: it waits for the nodes
-- that write now, at most 11 minutes, and says so, and the nodes that come after it wait for it.
-- The key is that of marts_init_lock().
SELECT pg_try_advisory_lock(1634168690) AS locked \gset
\if :locked
\else
\echo 'db-init: waiting for the run of the transform that writes now'
SET lock_timeout = '11min';
SELECT pg_advisory_lock(1634168690) AS locked \gset
RESET lock_timeout;
\endif

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
-- The extension gives PUBLIC its views and the functions behind them, which show the calls and the
-- timings of every statement. Only the superuser reads them, as the Ops collection is to do.
REVOKE SELECT ON public.pg_stat_statements, public.pg_stat_statements_info FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION public.pg_stat_statements(boolean), public.pg_stat_statements_info()
FROM PUBLIC;

-- PUBLIC gets no CONNECT or TEMPORARY on the databases that take connections (template0 takes
-- none): each role gets CONNECT on warehouse below, and no more.
REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
REVOKE ALL ON DATABASE postgres, template1 FROM PUBLIC;
-- No session of the warehouse compiles a query with JIT. The models of dbt are views over views,
-- and the code that JIT compiled for one of their tests took more memory than the test itself:
-- four of them at a time took warehouse-db past its memory limit
-- (docs/reference/system-requirements.md). The line runs on every start, for new sessions.
ALTER DATABASE warehouse SET jit = off;

-- ALTER ROLE keeps every attribute that it does not name, so the statements below name LOGIN and
-- each attribute that would give a role more power: one given by hand, such as CREATEDB, is gone
-- after the next start.
SELECT 'CREATE ROLE loader' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'loader') \gexec
SELECT format(
  'ALTER ROLE loader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
  :'loader_password'
) \gexec
SELECT 'CREATE ROLE transformer'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'transformer') \gexec
SELECT format(
  'ALTER ROLE transformer WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
  :'transformer_password'
) \gexec
SELECT 'CREATE ROLE metabase_reader'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'metabase_reader') \gexec
SELECT format(
  'ALTER ROLE metabase_reader WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
  :'metabase_reader_password'
) \gexec
-- ai_reader signs in only while the MCP server of the warehouse is on (WAREHOUSE_MCP in .env):
-- off, the role keeps its grants and cannot sign in, so the switch and the role are two limits.
SELECT 'CREATE ROLE ai_reader' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ai_reader') \gexec
SELECT format(
  'ALTER ROLE ai_reader WITH %s NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
  CASE WHEN :'warehouse_mcp' = 'true' THEN 'LOGIN' ELSE 'NOLOGIN' END,
  :'ai_reader_password'
) \gexec
GRANT CONNECT ON DATABASE warehouse TO loader, transformer, metabase_reader, ai_reader;

-- backup takes the backups (ADR-0020). On this instance it connects to warehouse only, and it may
-- read every table there (pg_read_all_data), the hashes of the passwords of the roles in pg_authid
-- among them. It writes nothing: no other grant, and sessions that start read-only. The members of
-- pg_read_all_data may select from the views of pg_stat_statements, but the functions behind them
-- are revoked from PUBLIC above and not given to backup, so it reads no statistics of the statements.
SELECT 'CREATE ROLE backup' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'backup') \gexec
SELECT format(
  'ALTER ROLE backup WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
  :'backup_password'
) \gexec
GRANT pg_read_all_data TO backup;
GRANT CONNECT ON DATABASE warehouse TO backup;
ALTER ROLE backup SET default_transaction_read_only = on;

-- migrator owns the schema core and what the migrations create in it (ADR-0035, ADR-0038,
-- ADR-0044): db-init applies each migration as the superuser with SET ROLE migrator
-- (postgres/migrate.sql), so it needs no password and cannot sign in, and no role is made a
-- member of it. It is given no privilege: the ownership is all that it has. As for the roles
-- above, the statement names each attribute that would give it more power, and also takes away a
-- password given by hand.
SELECT 'CREATE ROLE migrator' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'migrator') \gexec
ALTER ROLE migrator WITH NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD NULL;

-- The fictional platforms of the demo (ADR-0025), which replace the one demo account of v0.1: dlt
-- appends the rows of each load of a platform to raw_demo_<platform>, its facts and the lists of
-- its entities (ADR-0038). Each source keeps its staging schema raw_<source>_staging, empty since
-- every table appends, which dlt kept the versions of the entities (scd2) through up to v0.4: dlt
-- asks for it after every load, to empty it, and a source without one would log a failure of that
-- each time (dlt 1.32.0). loader owns both; transformer may read the first.
CREATE SCHEMA IF NOT EXISTS raw_demo_search AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_demo_search_staging AUTHORIZATION loader;
ALTER SCHEMA raw_demo_search OWNER TO loader;
ALTER SCHEMA raw_demo_search_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_demo_search TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_demo_search TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_demo_search GRANT SELECT ON TABLES TO transformer;
CREATE SCHEMA IF NOT EXISTS raw_demo_social AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_demo_social_staging AUTHORIZATION loader;
ALTER SCHEMA raw_demo_social OWNER TO loader;
ALTER SCHEMA raw_demo_social_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_demo_social TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_demo_social TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_demo_social GRANT SELECT ON TABLES TO transformer;
CREATE SCHEMA IF NOT EXISTS raw_demo_video AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_demo_video_staging AUTHORIZATION loader;
ALTER SCHEMA raw_demo_video OWNER TO loader;
ALTER SCHEMA raw_demo_video_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_demo_video TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_demo_video TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_demo_video GRANT SELECT ON TABLES TO transformer;
CREATE SCHEMA IF NOT EXISTS raw_demo_web AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_demo_web_staging AUTHORIZATION loader;
ALTER SCHEMA raw_demo_web OWNER TO loader;
ALTER SCHEMA raw_demo_web_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_demo_web TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_demo_web TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_demo_web GRANT SELECT ON TABLES TO transformer;
CREATE SCHEMA IF NOT EXISTS raw_demo_fx AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_demo_fx_staging AUTHORIZATION loader;
ALTER SCHEMA raw_demo_fx OWNER TO loader;
ALTER SCHEMA raw_demo_fx_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_demo_fx TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_demo_fx TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_demo_fx GRANT SELECT ON TABLES TO transformer;
-- The reference rates of the euro of the European Central Bank (ADR-0032), which dlt appends to
-- raw_ecb, with raw_ecb_staging beside it, as a platform has it. loader owns both; transformer may
-- read the first.
CREATE SCHEMA IF NOT EXISTS raw_ecb AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_ecb_staging AUTHORIZATION loader;
ALTER SCHEMA raw_ecb OWNER TO loader;
ALTER SCHEMA raw_ecb_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_ecb TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_ecb TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_ecb GRANT SELECT ON TABLES TO transformer;
-- The exchange rates of the Bank of Italy against the euro (ADR-0042), which dlt appends to
-- raw_bank_of_italy, with raw_bank_of_italy_staging beside it, as for the ECB. loader owns both;
-- transformer may read the first.
CREATE SCHEMA IF NOT EXISTS raw_bank_of_italy AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_bank_of_italy_staging AUTHORIZATION loader;
ALTER SCHEMA raw_bank_of_italy OWNER TO loader;
ALTER SCHEMA raw_bank_of_italy_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_bank_of_italy TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_bank_of_italy TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_bank_of_italy GRANT SELECT ON TABLES TO transformer;
-- The Google Ads accounts of the deployment (ADR-0032), whose facts and lists of campaigns, ad
-- groups, ads and conversion actions dlt appends to raw_google_ads, with raw_google_ads_staging
-- beside it, empty, as a platform has it. loader owns both; transformer may read the first.
CREATE SCHEMA IF NOT EXISTS raw_google_ads AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_google_ads_staging AUTHORIZATION loader;
ALTER SCHEMA raw_google_ads OWNER TO loader;
ALTER SCHEMA raw_google_ads_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_google_ads TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_google_ads TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_google_ads GRANT SELECT ON TABLES TO transformer;
-- The Meta ad accounts of the deployment (ADR-0050), whose insights and lists of campaigns, ad sets
-- and ads dlt appends to raw_meta_ads, with raw_meta_ads_staging beside it, empty, as a platform
-- has it. loader owns both; transformer may read the first, as for Google Ads.
CREATE SCHEMA IF NOT EXISTS raw_meta_ads AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_meta_ads_staging AUTHORIZATION loader;
ALTER SCHEMA raw_meta_ads OWNER TO loader;
ALTER SCHEMA raw_meta_ads_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_meta_ads TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_meta_ads TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_meta_ads GRANT SELECT ON TABLES TO transformer;
-- The TikTok advertisers of the deployment (ADR-0053), whose reports and lists of campaigns, ad
-- groups and ads dlt appends to raw_tiktok_ads, with raw_tiktok_ads_staging beside it, empty, as a
-- platform has it. loader owns both; transformer may read the first, as for Meta.
CREATE SCHEMA IF NOT EXISTS raw_tiktok_ads AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_tiktok_ads_staging AUTHORIZATION loader;
ALTER SCHEMA raw_tiktok_ads OWNER TO loader;
ALTER SCHEMA raw_tiktok_ads_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_tiktok_ads TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_tiktok_ads TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_tiktok_ads GRANT SELECT ON TABLES TO transformer;
-- The GA4 properties of the deployment (ADR-0054), whose properties and reports of sessions dlt
-- appends to raw_ga4, with raw_ga4_staging beside it, empty, as a platform has it. loader owns
-- both; transformer may read the first, as for Meta.
CREATE SCHEMA IF NOT EXISTS raw_ga4 AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_ga4_staging AUTHORIZATION loader;
ALTER SCHEMA raw_ga4 OWNER TO loader;
ALTER SCHEMA raw_ga4_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_ga4 TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_ga4 TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_ga4 GRANT SELECT ON TABLES TO transformer;
-- The official rates of the tenge of the National Bank of Kazakhstan (ADR-0042), which dlt appends
-- to raw_nbk, with raw_nbk_staging beside it, as for the ECB. loader owns both; transformer may read
-- the first.
CREATE SCHEMA IF NOT EXISTS raw_nbk AUTHORIZATION loader;
CREATE SCHEMA IF NOT EXISTS raw_nbk_staging AUTHORIZATION loader;
ALTER SCHEMA raw_nbk OWNER TO loader;
ALTER SCHEMA raw_nbk_staging OWNER TO loader;
GRANT USAGE ON SCHEMA raw_nbk TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_nbk TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_nbk GRANT SELECT ON TABLES TO transformer;
-- The settings of the model of the deployment (ADR-0024): the first task of the transform loads
-- them with dlt into raw_settings, replacing each table in place, so the schema needs no staging
-- schema. loader owns it; transformer may read it, and metabase_reader may not.
CREATE SCHEMA IF NOT EXISTS raw_settings AUTHORIZATION loader;
ALTER SCHEMA raw_settings OWNER TO loader;
GRANT USAGE ON SCHEMA raw_settings TO transformer;
GRANT SELECT ON ALL TABLES IN SCHEMA raw_settings TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_settings GRANT SELECT ON TABLES TO transformer;
-- loader waits at most a minute for a lock, so a blocked load fails, and is tried again (ADR-0004).
ALTER ROLE loader SET lock_timeout = '1min';

-- transformer owns staging and marts, the schemas that dbt builds, and ops, where dbt builds the
-- tables of elementary and the views of the Ops collection (ADR-0029).
CREATE SCHEMA IF NOT EXISTS staging AUTHORIZATION transformer;
CREATE SCHEMA IF NOT EXISTS marts AUTHORIZATION transformer;
CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION transformer;
ALTER SCHEMA staging OWNER TO transformer;
ALTER SCHEMA marts OWNER TO transformer;
ALTER SCHEMA ops OWNER TO transformer;
-- elementary writes into its tables through temporary tables on PostgreSQL, as dbt does for an
-- incremental model (ADR-0029). A temporary table lives in the session that made it and goes with it.
GRANT TEMPORARY ON DATABASE warehouse TO transformer;
-- dbt renames a table that it rebuilds, which waits for its readers, and the readers that come later
-- wait behind it. transformer waits at most a minute for a lock, so a blocked run fails and the mart
-- keeps its data.
ALTER ROLE transformer SET lock_timeout = '1min';

-- The schema core, the layer that keeps the data for good (ADR-0035), is migrator's, so that
-- transformer, which is to write into its tables, can drop neither the schema nor a table of
-- migrator in it: the owner of a schema may drop every object in it. The migrations create its
-- tables after this file, as migrator (db-init.sh). transformer may enter it and create the tables
-- of its snapshots, which are its own; loader may enter it, to read the one table that a migration
-- grants it, core.loads, from which a load starts the window of an account (ADR-0038);
-- metabase_reader and ai_reader get nothing, as the views that they are to read run with the
-- rights of their owner. The schema is created here and not in a migration, as no role but the
-- superuser can create a schema, and every start sets its owner again and gives back a grant that
-- was taken away by hand.
CREATE SCHEMA IF NOT EXISTS core AUTHORIZATION migrator;
ALTER SCHEMA core OWNER TO migrator;
GRANT USAGE, CREATE ON SCHEMA core TO transformer;
GRANT USAGE ON SCHEMA core TO loader;

-- The demo of v0.1: one fictional ad account in raw_demo, which dlt merged through
-- raw_demo_staging, the view staging.stg_demo__ad_stats_daily and the mart marts.ad_spend_daily.
-- The model of v0.2 replaces them (ADR-0025), so a warehouse of v0.1 loses them on its first
-- start of v0.2, and these statements find nothing on every later start. CASCADE drops what a
-- person built on them, as each rebuild of dbt did in v0.1. DROP TABLE and DROP VIEW fail on a
-- relation of the other kind, IF EXISTS or not, which would stop db-init on every start: so each
-- runs only on the kind that v0.1 made, and a view of the name of the mart that a person made
-- since, for the questions of v0.1, stays.
SELECT 'DROP TABLE marts.ad_spend_daily CASCADE'
WHERE EXISTS (SELECT FROM pg_tables WHERE schemaname = 'marts' AND tablename = 'ad_spend_daily') \gexec
SELECT 'DROP VIEW staging.stg_demo__ad_stats_daily CASCADE'
WHERE EXISTS (
  SELECT FROM pg_views WHERE schemaname = 'staging' AND viewname = 'stg_demo__ad_stats_daily'
) \gexec
DROP SCHEMA IF EXISTS raw_demo_staging CASCADE;
DROP SCHEMA IF EXISTS raw_demo CASCADE;

-- Metabase reads marts, and in ops the views of the Ops collection. Its sessions start read-only,
-- against accidental writes; the barrier itself is that the role has no write grant. dbt creates the views of marts as transformer, so the
-- default privileges that give Metabase the new views, which those on tables cover, are those of transformer.
ALTER ROLE metabase_reader SET default_transaction_read_only = on;
-- A query of Metabase that runs longer than five minutes is canceled, so that a dashboard or a
-- question cannot hold the warehouse, and Metabase holds at most 20 connections: more than the 15
-- of its pool (MB_JDBC_DATA_WAREHOUSE_MAX_CONNECTION_POOL_SIZE), and few enough that it cannot take
-- the connections that the pipelines need. Both lines run on every start, so that an existing
-- role gets them, and a value changed by hand goes back.
ALTER ROLE metabase_reader SET statement_timeout = '5min';
ALTER ROLE metabase_reader CONNECTION LIMIT 20;
-- The marts are views over the core, each a plain join that PostgreSQL flattens into a query, so
-- that a filter reaches the index of a fact (ADR-0037). A view of ads joins nine relations, and a
-- question that joins two views has more than the 8 that the planner reorders by default; above
-- the limit it plans each view apart, in the order of its text. The roles that read the marts get
-- 12, the setting of ADR-0037; it changes how a query is planned, and no right.
ALTER ROLE metabase_reader SET from_collapse_limit = 12;
ALTER ROLE metabase_reader SET join_collapse_limit = 12;
GRANT USAGE ON SCHEMA marts TO metabase_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO metabase_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA marts GRANT SELECT ON TABLES TO metabase_reader;
-- An earlier version of this file gave the same as postgres: an upgraded warehouse drops it.
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA marts REVOKE SELECT ON TABLES FROM metabase_reader;
-- In ops, Metabase reads the views of the Ops collection only: dbt grants SELECT on each of them as
-- it builds them (the grants of models/ops in dbt_project.yml), and on no table of elementary.
GRANT USAGE ON SCHEMA ops TO metabase_reader;

-- MCP Toolbox reads marts as ai_reader, and no other schema (ADR-0007, ADR-0030, ADR-0043): the
-- views of marts read the core as their owner, transformer, so the role sees the data that they
-- show and no more. Its sessions start read-only, a statement that runs longer than a minute is
-- canceled, so is a transaction left open for a minute, and it holds at most three connections: an
-- AI client sends one statement at a time, and the pipelines keep theirs. As for metabase_reader,
-- the barrier itself is that the role has no write grant, and these lines run on every start.
ALTER ROLE ai_reader SET default_transaction_read_only = on;
ALTER ROLE ai_reader SET statement_timeout = '1min';
ALTER ROLE ai_reader SET idle_in_transaction_session_timeout = '1min';
-- A transaction ends after two minutes whatever it runs: twice the statement timeout, for the one
-- statement at a time that an AI client sends. work_mem is 4MB, the lowest value of the formula of
-- the warehouse (ADR-0040), so that the role never gets more for a sort or a hash than the
-- instance gives at its smallest, and less than it at a larger limit (ADR-0043).
ALTER ROLE ai_reader SET transaction_timeout = '2min';
ALTER ROLE ai_reader SET work_mem = '4MB';
ALTER ROLE ai_reader CONNECTION LIMIT 3;
-- As for metabase_reader, the planner of a question over the views of the marts reorders up to 12
-- relations (ADR-0037).
ALTER ROLE ai_reader SET from_collapse_limit = 12;
ALTER ROLE ai_reader SET join_collapse_limit = 12;
GRANT USAGE ON SCHEMA marts TO ai_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO ai_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA marts GRANT SELECT ON TABLES TO ai_reader;
-- An earlier version of this file let the role read staging too, whose views stand over a raw
-- layer that is erased after each acceptance, so that an agent would read empty tables
-- (ADR-0043). An upgraded warehouse loses what it gave there: the schema, the tables and views in
-- it, and the default privileges of transformer; and every start takes back such a grant given by
-- hand.
REVOKE ALL ON SCHEMA staging FROM ai_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA staging FROM ai_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA staging REVOKE ALL ON TABLES FROM ai_reader;
