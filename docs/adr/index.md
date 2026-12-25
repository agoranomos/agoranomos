# Architecture decision records

An architecture decision record (ADR) captures one significant decision: the context, the options that were considered, the choice that was made and its consequences. Together the records explain why agoranomos is built the way it is. [ADR-0001](0001-record-architecture-decisions.md) describes which decisions are recorded and how.

## Format

Records follow the [MADR 4.0](https://adr.github.io/madr/) format (Markdown Architectural Decision Records). Each record is one Markdown file named `NNNN-title.md`, with a short metadata block (status, date, decision-makers) and these sections:

- **Context and Problem Statement**: what needs deciding and why.
- **Decision Drivers**: the forces and concerns that matter.
- **Considered Options**: the alternatives that were weighed.
- **Decision Outcome**: the chosen option and its consequences, good and bad.
- **More Information**: evidence, links and when to revisit the decision.

## Statuses

The `status` in the metadata block of a record is one of these words, written in lowercase.

| Status | Meaning |
|---|---|
| proposed | The decision is under discussion. |
| accepted | The decision is in force. |
| rejected | The proposal was considered and declined. The record stays, so that the question is not reopened without its context. |
| deprecated | The decision no longer applies, and no other record replaces it. |
| superseded | A newer record replaced the decision. The status is `superseded`, and a line `Superseded by [ADR-0123](0123-title.md).` under the title names the new record. |

## Accepted records keep their decision

An accepted record keeps its decision. Its status, the implementation status of what it decided (such as an "In place" or "Planned" list), factual corrections and editorial fixes may be edited, and the pull request says which. These edits leave the `date` unchanged: it is the day the decision was made or last changed. A changed decision needs a new ADR that supersedes the old one. The old record keeps its text. Its status becomes `superseded`, and one line under its title points to the new record; nothing else changes. That way the history of why things changed stays readable. A new record may also supersede a part of an accepted record, which keeps its status `accepted` and gets one line under its title for each such record, `Superseded in part by [ADR-0123](0123-title.md): <the part>, as <why>. The rest of this record stays accepted.` ([ADR-0061](0061-supersede-a-part-of-a-record.md)).

A superseded record starts like this:

```markdown
---
status: superseded
date: 2026-10-02
decision-makers: Andrei Gromov
---

# Title of the old decision

Superseded by [ADR-0123](0123-title-of-the-new-decision.md).
```

## All records

agoranomos is pre-alpha. A record states a decision, and the components it describes arrive release by release.

| ADR | Title | Status | Date |
|---|---|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | accepted | 2026-10-04 |
| [0002](0002-orchestrate-with-airflow-3.md) | Orchestrate with Apache Airflow 3 | accepted | 2026-10-02 |
| [0003](0003-two-postgres-instances.md) | Run two PostgreSQL instances | accepted | 2026-10-02 |
| [0004](0004-ingest-with-dlt.md) | Ingest data with dlt | accepted | 2026-10-02 |
| [0005](0005-transform-with-dbt-core.md) | Transform data with dbt Core | accepted | 2026-10-02 |
| [0006](0006-metabase-as-bi.md) | Use Metabase as the BI layer | accepted | 2026-10-02 |
| [0007](0007-ai-access-via-mcp-read-only.md) | Give AI clients least-privilege access through MCP | accepted | 2026-10-02 |
| [0008](0008-apache-2-and-dco.md) | License under Apache-2.0 with DCO sign-off | accepted | 2026-10-02 |
| [0009](0009-documentation.md) | Write documentation with Zensical and Diátaxis | accepted | 2026-10-02 |
| [0010](0010-multi-arch-and-memory-budget.md) | Support amd64 and arm64 within a memory budget | accepted | 2026-10-02 |
| [0011](0011-local-and-server-modes.md) | Support local and server modes | accepted | 2026-10-02 |
| [0012](0012-python-and-tooling.md) | Use Python 3.13 and a pinned toolchain | accepted | 2026-10-02 |
| [0013](0013-keep-extensions-apart-from-the-base-package.md) | Keep extensions apart from the base package | accepted | 2026-10-05 |
| [0014](0014-start-the-stack-with-one-script.md) | Start the stack with one script and a generated .env file | accepted | 2026-10-05 |
| [0015](0015-run-localexecutor-by-default.md) | Run LocalExecutor by default | accepted | 2026-10-05 |
| [0016](0016-keep-the-metadata-of-the-marts-as-code.md) | Keep the metadata of the marts as code, with a deployment's overrides in extensions | accepted | 2026-10-07 |
| [0017](0017-set-ai-access-in-metabase-by-levels.md) | Set the access of AI clients in Metabase by levels | accepted | 2026-10-10 |
| [0018](0018-keep-the-content-of-the-package-in-metabase-as-code.md) | Keep the content of the package in Metabase as code, and view-only | accepted | 2026-10-10 |
| [0019](0019-open-only-metabase-in-server-mode.md) | Open only Metabase to the internet in server mode, through Caddy | accepted | 2026-10-09 |
| [0020](0020-back-up-the-databases-every-day.md) | Back up the databases every day with pg_dump, into a folder of the host | accepted | 2026-10-09 |
| [0021](0021-leave-the-outgoing-traffic-of-metabase-open.md) | Leave the outgoing traffic of Metabase open, and close what relays it without a sign-in | accepted | 2026-10-09 |
| [0022](0022-budget-the-memory-by-variant-and-mode.md) | Budget the memory by variant and mode | accepted | 2026-10-09 |
| [0023](0023-give-the-network-of-the-stack-ipv6.md) | Give the network of the stack IPv6, so that Metabase sees the address of each client | accepted | 2026-10-11 |
| [0024](0024-one-deployment-is-one-business.md) | One deployment is one business, and clients group its ad accounts | accepted | 2026-10-12 |
| [0025](0025-model-advertising-statistics-once.md) | Model advertising statistics once, at the grain of a campaign and a day | superseded | 2026-10-12 |
| [0027](0027-load-the-dbt-project-into-cosmos-from-a-manifest.md) | Load the dbt project into Cosmos from a manifest | accepted | 2026-10-12 |
| [0028](0028-build-each-node-of-dbt-with-its-tests-in-one-task.md) | Build each node of dbt with its tests in one task | superseded | 2026-10-19 |
| [0029](0029-record-the-runs-of-dbt-with-elementary-and-show-them-in-ops.md) | Record the runs of dbt with elementary in the schema ops, and show them in the Ops collection | accepted | 2026-10-20 |
| [0030](0030-ship-three-mcp-servers-in-v0-3-0-with-the-stdio-servers-in-local-mode.md) | Ship three MCP servers in v0.3.0, with the stdio servers in local mode only | accepted | 2026-10-21 |
| [0031](0031-register-and-revoke-the-oauth-clients-of-metabase-with-the-script.md) | Register and revoke the OAuth clients of Metabase with the script, and close the rest at the proxy | accepted | 2026-10-21 |
| [0032](0032-connect-google-ads-first-with-the-reference-rates-of-the-ecb.md) | Connect Google Ads first, with the reference rates of the European Central Bank | accepted | 2026-10-29 |
| [0033](0033-support-claude-chatgpt-and-gemini-first.md) | Support Claude, ChatGPT and Gemini first among AI clients | accepted | 2026-10-29 |
| [0034](0034-define-a-basic-data-set-and-the-modules-of-an-extended-one.md) | Define a basic data set of the marts and the dashboards, and the modules of an extended one | accepted | 2026-10-29 |
| [0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md) | Keep four layers of data, and erase the raw layer once the core has accepted a load | accepted | 2026-10-31 |
| [0036](0036-model-the-core-as-narrow-facts-and-versioned-dimensions.md) | Model the core as narrow facts by grain, with dimensions that keep their versions | accepted | 2026-10-31 |
| [0037](0037-serve-the-marts-as-views-over-the-core.md) | Serve the marts as views over the core | accepted | 2026-10-31 |
| [0038](0038-load-by-copy-and-write-the-core-by-whole-days.md) | Load with COPY into the raw layer, and write the core by whole days of an account | accepted | 2026-10-31 |
| [0039](0039-run-one-dbt-build-in-the-watcher-mode.md) | Run one dbt build in the watcher mode of Cosmos, with a DAG of maintenance | accepted | 2026-10-31 |
| [0040](0040-size-the-stack-by-profiles-and-derive-the-settings-of-postgresql.md) | Size the stack by profiles, and derive the settings of PostgreSQL from its memory limit | accepted | 2026-10-31 |
| [0041](0041-run-an-agency-as-one-deployment.md) | Run an agency as one deployment | accepted | 2026-11-01 |
| [0042](0042-take-the-rates-from-the-bank-of-italy-and-the-national-bank-of-kazakhstan.md) | Take the exchange rates from the Bank of Italy and the National Bank of Kazakhstan | accepted | 2026-10-31 |
| [0043](0043-define-the-metrics-in-the-warehouse-and-give-agents-tools-over-the-marts.md) | Define the metrics in the warehouse, and give agents tools over the marts | accepted | 2026-10-31 |
| [0044](0044-keep-the-core-for-good-and-change-it-by-migrations.md) | Keep the core for good, change it by migrations, and back it up before each one | accepted | 2026-10-31 |
| [0045](0045-send-alerts-from-airflow-through-apprise.md) | Send alerts from Airflow through Apprise | accepted | 2026-10-31 |
| [0046](0046-pin-the-loads-before-the-transform-and-accept-them-before-the-cleanup.md) | Pin the loads before the transform, and accept them before the cleanup | accepted | 2026-11-01 |
| [0047](0047-leave-amcheck-out-of-the-maintenance.md) | Leave amcheck out of the maintenance of the warehouse | accepted | 2026-11-10 |
| [0048](0048-count-the-one-shot-jobs-that-can-run-at-the-same-time.md) | Count the one-shot jobs that can run at the same time in the memory budget | accepted | 2026-11-10 |
| [0049](0049-keep-jit-off-for-the-transform-at-the-limit-of-one-server.md) | Keep JIT off for the transform at the limit of one server | accepted | 2026-11-12 |
| [0050](0050-connect-meta-with-an-app-and-a-system-user-of-the-deployment.md) | Connect Meta with an app and a system user of the deployment | accepted | 2026-11-14 |
| [0051](0051-take-the-current-day-as-a-load-of-the-kind-intraday.md) | Take the current day as a load of the kind intraday in the one transform | accepted | 2026-11-14 |
| [0052](0052-run-each-stack-test-once-on-a-pull-request.md) | Run each stack test once on a pull request, and every one in every combination on main | accepted | 2026-11-18 |
| [0053](0053-connect-tiktok-with-an-app-of-the-deployment.md) | Connect TikTok with an app of the deployment | accepted | 2026-11-20 |
| [0054](0054-connect-ga4-with-a-service-account-of-the-deployment.md) | Connect GA4 with a service account of the deployment | accepted | 2026-11-20 |
| [0055](0055-read-each-day-at-the-end-of-its-window-and-keep-the-loads.md) | Read each day at the end of its window, and keep the daily loads for good | accepted | 2026-11-24 |
| [0056](0056-count-roas-by-the-value-of-the-primary-actions.md) | Count ROAS by the value of the primary conversion actions | accepted | 2026-11-26 |
| [0057](0057-keep-the-default-channel-group-in-the-key-of-the-sessions.md) | Keep the default channel group in the key of the sessions of web analytics | accepted | 2026-11-26 |
| [0059](0059-upgrade-from-the-previous-minor-release-only.md) | Upgrade from the previous minor release only | accepted | 2026-11-26 |
| [0060](0060-compare-impressions-and-spend-in-g0a.md) | Compare the impressions and the spend in G0a, and give Google Ads a share of its own | accepted | 2026-12-03 |
| [0061](0061-supersede-a-part-of-a-record.md) | Supersede a part of a record, and keep the rest of it accepted | accepted | 2026-12-11 |
| [0062](0062-enforce-contracts-on-the-marts-alone.md) | Enforce the contracts of dbt on the marts alone, and test each fact for its partitions | proposed | 2026-12-13 |
| [0063](0063-give-the-script-a-json-output-and-exit-codes-for-agents.md) | Give the script a JSON output and exit codes for agents | accepted | 2026-12-13 |
