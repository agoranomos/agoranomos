<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/hero-dark.svg">
    <img alt="agoranomos: ads in. answers out." src="docs/assets/readme/hero-light.svg" width="100%">
  </picture>
</p>

<p align="center">
  <b>Open-source marketing BI out of the box.</b><br>
  The goal: ad platforms → a PostgreSQL warehouse of your own → Metabase dashboards → questions in Claude, ChatGPT or Gemini through MCP.<br>
  Today: one command, <code>./agoranomos up</code>, starts the stack and its dashboards on your machine, with demo data. Your data stays yours.
</p>

<p align="center">
  <a href="#status-and-roadmap"><img alt="Status: pre-alpha" src="docs/assets/readme/badge-status.svg" height="24"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="docs/assets/readme/badge-license.svg" height="24"></a>
  <a href="docs/reference/system-requirements.md"><img alt="Runs on amd64 and arm64" src="docs/assets/readme/badge-platforms.svg" height="24"></a>
  <a href="docs/explanation/architecture.md"><img alt="Stack: Apache Airflow, dlt, dbt, PostgreSQL, Metabase" src="docs/assets/readme/badge-stack.svg" height="24"></a>
</p>

<p align="center">
  <a href="#quick-start"><b>Quick start</b></a> ·
  <a href="docs/how-to/see-the-demo.md"><b>Demo</b></a> ·
  <a href="docs/explanation/architecture.md"><b>Architecture</b></a> ·
  <a href="docs/adr/index.md"><b>Decisions</b></a> ·
  <a href="#status-and-roadmap"><b>Roadmap</b></a> ·
  <a href="README.ru.md"><b>Русский</b></a>
</p>

> [!WARNING]
> **Pre-alpha.** Local mode and server mode, with its backups, run from the latest release, and the demo goes end to end, from a demo source to a dashboard. AI access runs: the MCP servers of Metabase, of the warehouse and of Airflow, the skills for coding agents and the guide [Talk to your data](docs/how-to/talk-to-your-data.md). The first connectors to real sources, Google Ads, Meta, TikTok and GA4, are in place: the long-running test stand of the project loads real Google Ads accounts since 24 November 2026, real Meta accounts since 25 November and real GA4 properties since 26 November, and no load of TikTok has reached a real advertiser yet. More sources come next.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/demo-dashboard-dark.png">
    <img alt="The dashboard Advertising in Metabase on the demo data: its tabs and filters, the spend, the conversions and the other KPIs of the last 12 weeks, and the spend, the clicks and the impressions of the current day as of its load" src="docs/assets/readme/demo-dashboard.png" width="100%">
  </picture>
</p>
<p align="center"><sub>The dashboard Advertising on the demo data, which the first start builds from a demo source through dlt, dbt and Metabase. No accounts or keys needed.</sub></p>

## Why agoranomos

AI assistants can already reach ad platforms through connectors to their live APIs. That works for a one-off question, and it leaves three gaps:

| No history of your own | No common model | No dashboards |
|---|---|---|
| A live API shows the data as the platform holds it today. Nothing is stored on your side, so there is nothing to compare against when the platform restates numbers as attribution matures. | Each platform has its own names, metrics, currencies and time zones. Without one model across platforms, the same question can get a different answer each time it is asked. | An answer in a chat is not a dashboard that a whole team can open every morning. |

agoranomos is meant to close these gaps: it keeps the history in a warehouse you own, models the data once, puts dashboards on top and gives AI clients access to the modeled data instead of the raw platform APIs.

## How it works

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/pipeline-dark.svg">
    <img alt="The pipeline: demo data, dlt, the PostgreSQL warehouse with the layers raw, staging, core and marts, Metabase and the MCP servers run today, and Airflow runs the load and the dbt build. dbt builds staging from raw and writes the permanent core, and the marts are views over the core. The connectors of Google Ads, Meta, TikTok and GA4 are in place: the long-running test stand of the project loads real Google Ads and Meta accounts and GA4 properties with them, and no load of TikTok has reached a real advertiser yet. The Claude apps and Claude Code reach the data through the MCP servers: the one built into Metabase and, in local mode, the read-only servers of the warehouse and of Airflow. The connectors of more ad platforms, of CRM and of files, the MCP server of dbt and the AI clients ChatGPT, Gemini and Kimi are planned. Metabase and the AI clients, which people work with, are framed in blue" src="docs/assets/readme/pipeline-light.svg" width="100%">
  </picture>
</p>

Data moves in one direction, from ad platforms to dashboards and AI clients, and every step is code that runs on infrastructure you control. The diagram is the target design. Solid lines show what runs today: the colored ones carry data, and the thin gray ones are Airflow starting a step. Dashed lines are planned, and components arrive release by release. A blue frame marks what people work with: Metabase and the AI clients. Claude is the AI client checked today, in its apps and in Claude Code. ChatGPT and Gemini, which with Claude are the most used AI assistants, come next, and Kimi is planned too ([ADR-0033](docs/adr/0033-support-claude-chatgpt-and-gemini-first.md)).

| Step | Tool | What it does |
|---|---|---|
| **Load** | [dlt](https://dlthub.com/) | Pulls data from ad platform APIs, web analytics, CRM systems and files into PostgreSQL. The planned sources include Google, Meta, TikTok, Microsoft Advertising, LinkedIn and GA4. Today the connectors of Google Ads, of Meta, of TikTok and of GA4 are in place, and the long-running test stand of the project loads real accounts and properties with each of them but TikTok. The demo runs end to end: it needs no accounts or keys and loads 18 months of synthetic statistics of a fictional business, on four fictional platforms in the shapes of the APIs of Google Ads, Meta, TikTok and GA4. |
| **Transform** | [dbt Core](https://docs.getdbt.com/) | Turns the raw tables into one unified model of advertising statistics, with a description of every model and column and tests that guard the marts. Today it builds that model from the demo and from the accounts of Google Ads, of Meta and of TikTok and the properties of GA4 that a deployment connects, keeps it in a permanent core, and serves the marts as views over it, with money in the currency of each ad account and in one reporting currency: [The data model](docs/reference/data-model.md) describes its marts, such as `ad_stats_campaign_daily`. |
| **Orchestrate** | [Apache Airflow](https://airflow.apache.org/) | Schedules the loads and the dbt build. Today the demo runs this way: the first start loads the demo history once, a daily load brings each new day at 09:17 UTC, a short cycle brings the current day so far every 3 hours, and the dbt build starts when each of the five sources has loaded, and after each short cycle. The accounts of Google Ads, Meta and TikTok that a deployment connects get the same short cycle of their current day. No step refreshes Metabase after the build: the marts are views over the core, and a question shows the new data once its answer leaves the cache of Metabase ([ADR-0037](docs/adr/0037-serve-the-marts-as-views-over-the-core.md)). |
| **Explore** | [Metabase](https://www.metabase.com/) | Serves dashboards, metrics and a glossary from the final layer of the warehouse. Today there are the dashboards Advertising and Web analytics, the dashboard of the demo, the Ops collection about the pipeline itself, and the metrics of the marts with their terms in the glossary. |
| **Ask** | [MCP](https://modelcontextprotocol.io/) | AI clients reach the same data through MCP servers: the one built into Metabase, and servers for Airflow, the warehouse and dbt. Those of Metabase, Airflow and the warehouse shipped in v0.3.0, and that of dbt comes later ([Talk to your data](docs/how-to/talk-to-your-data.md)). An example question: "How much did we spend on each platform last week?" |

The [architecture overview](docs/explanation/architecture.md) describes every part, and the [decision records](docs/adr/index.md) say why each was chosen.

## Quick start

You need Docker with at least 6 GB of memory (8 GB recommended), git, and free ports 8080 and 3000 on `127.0.0.1`.

<!-- x-release-please-start-version -->

```bash
git clone --branch v0.7.0 https://github.com/agoranomos/agoranomos.git
cd agoranomos
./agoranomos up
```

<!-- x-release-please-end -->

`--branch` takes the tag of the latest release, so git says that the checkout is in a detached `HEAD`: that is expected. To work on agoranomos itself, clone without `--branch`, which gives the `main` branch.

`up` creates `.env` with new secrets, checks the machine, builds the Airflow image, starts the stack and waits until every service is healthy and the demo is ready. The first start takes a few minutes, and up to half an hour on a slow machine, where the first transform of the demo takes most of it. Then:

| Service | Address | What to open |
|---|---|---|
| Metabase | <http://127.0.0.1:3000> | The collections **agoranomos / Advertising** and **agoranomos / Web analytics** with their dashboards **Advertising** and **Web analytics**, and the collection **agoranomos / Demo** and its dashboard **Advertising overview (demo)** |
| Airflow | <http://127.0.0.1:8080> | The DAGs `agoranomos_demo_history`, `agoranomos_demo_daily`, `agoranomos_demo_intraday` and `agoranomos_transform` |

`./agoranomos credentials` shows the addresses, the user names and the settings of `.env` that hold the passwords, and never prints a password; `./agoranomos down` stops the stack while the data stays. The tutorial [Run agoranomos locally with demo data](docs/tutorials/run-locally-with-demo-data.md) walks through the demo step by step, and [Run agoranomos locally](docs/how-to/run-locally.md) covers Windows, updates, memory and troubleshooting.

## Principles

- **Your data stays yours.** The warehouse is PostgreSQL on infrastructure you control, and the history stays there. agoranomos needs no LLM account or key of its own: you use the AI client you already have, and it sees only what the MCP servers let it read. Whatever an AI client reads to answer a question is sent to that client's AI provider and handled under that provider's terms.
- **Least privilege by default.** Each MCP server is limited by its own control, so one mistake does not open everything. In Metabase, each deployment sets by levels how much AI clients may do, from running saved questions up to building dashboards with a BI developer and writing SQL on the marts; the dashboards of the package and the warehouse cannot be changed at any level ([ADR-0017](docs/adr/0017-set-ai-access-in-metabase-by-levels.md)). A new installation starts at the level `build`, and `./agoranomos ai set off` turns the built-in MCP server of Metabase off. In local mode, the MCP server of the warehouse reads the marts as a read-only role, and that of Airflow reads the pipelines and their logs and starts nothing; each has a switch of its own ([ADR-0030](docs/adr/0030-ship-three-mcp-servers-in-v0-3-0-with-the-stdio-servers-in-local-mode.md)). Campaign names and ad texts can carry instructions written by anyone, so agoranomos treats them as untrusted data, and these limits reduce the damage if an AI client follows them anyway. See [ADR-0007](docs/adr/0007-ai-access-via-mcp-read-only.md).
- **Local and server modes.** Local mode is for engineers on their own machine, with ports published on `127.0.0.1` only. Server mode is for teams and for business users who connect from AI apps such as Claude: Caddy puts Metabase on HTTPS, on ports 80 and 443 only, and Airflow stays behind an SSH tunnel ([ADR-0019](docs/adr/0019-open-only-metabase-in-server-mode.md), [Deploy on a server](docs/how-to/deploy-on-a-server.md)). The `ops` profile backs up the databases every day ([ADR-0020](docs/adr/0020-back-up-the-databases-every-day.md), [Back up and restore](docs/how-to/back-up-and-restore.md)), and AI clients reach the Metabase MCP server over HTTPS with OAuth ([ADR-0011](docs/adr/0011-local-and-server-modes.md), [Talk to your data](docs/how-to/talk-to-your-data.md)).
- **amd64 and arm64, in 8 GB.** Both architectures are supported targets, Apple Silicon included. 8 GB of RAM available to Docker is recommended (12 GB for the CeleryExecutor variant) and 6 GB is the minimum, and every service has a memory limit measured on the demo ([System requirements](docs/reference/system-requirements.md), [ADR-0010](docs/adr/0010-multi-arch-and-memory-budget.md), [ADR-0022](docs/adr/0022-budget-the-memory-by-variant-and-mode.md)).

## Who it is for

- **Implementers**: analysts, freelancers, small agencies and data engineers who set up marketing analytics for their clients or for themselves. They get a stack of standard open-source parts that they can read, change and run, documentation to maintain it without its author, and every significant decision recorded in the open. Their coding agents work with the stack through MCP servers: Claude Code with the `.mcp.json` and the skills of the repository. Codex and Antigravity, the agents of ChatGPT and Gemini, are planned, and other agents, such as GitHub Copilot and Cursor, can run the same commands, which are not checked with them.
- **Business owners and marketers**, who want to see in one place what their advertising delivers across all platforms, and to ask about it in plain language in the AI app they already use, without writing SQL. They get agoranomos through a specialist who runs it for them, or through a hosted version that is planned for later.

## Status and roadmap

| Phase | Release and status | What it delivers |
|---|---|---|
| 0. Foundation | none<br>✅ Done | The name, repository, license and structure, the tooling (uv, ruff, prek), the CI and documentation skeletons, and the first architecture decision records. |
| 1. Platform | v0.1.0<br>✅ Released | A Docker Compose stack with two PostgreSQL instances, Airflow 3.3 (the LocalExecutor by default; the CeleryExecutor variant adds a Valkey broker and a separate worker) and Metabase, in local and server modes, both covered by CI (server mode adds Caddy with automatic TLS and scheduled backups); secrets initialization; preflight checks; every service healthy, with a smoke test in CI; and one path end to end on demo data: a demo source (dlt) → raw → dbt (through Cosmos) → marts → a Metabase dashboard created from code. Local mode, server mode, the backups and the demo path run today, and server mode has been checked on a real server (a Hetzner Cloud CAX21, with a certificate of Let's Encrypt, in October 2026). Phase 1 was released as v0.1.0 on 11 October 2026. |
| 2. Data model on demo data | v0.2.0<br>✅ Released | The full demo generator, with four fictional platforms in the shapes of real APIs, a source of exchange rates and a daily load; the unified model of advertising statistics in marts; two demo dashboards, of the advertising and of web analytics, with filters; the Ops collection, with a dashboard about the health of the pipeline that elementary records; and the tutorial "Run agoranomos locally with demo data". Phase 2 was released as v0.2.0 on 21 October 2026. |
| 3. AI layer | v0.3.0<br>✅ Released | Three MCP servers: the Metabase MCP server over HTTPS with OAuth for the Claude apps and other remote clients (ChatGPT is not checked yet), and, in local mode, MCP Toolbox and the Airflow MCP server; database roles; a ready-made `.mcp.json`; skills for coding agents; and the guide "Talk to your data". dbt-mcp, the fourth server, comes in a later release ([ADR-0030](docs/adr/0030-ship-three-mcp-servers-in-v0-3-0-with-the-stdio-servers-in-local-mode.md)). Phase 3 was released as v0.3.0 on 28 October 2026, the first public release, together with the documentation site, <https://agoranomos.dev>. Through the Claude apps, the MCP server of Metabase answers questions, and saves them where the level of AI access and the scopes that the person grants allow it, as [Talk to your data](docs/how-to/talk-to-your-data.md#which-scopes-to-tick) explains. |
| 4. Real connectors | v0.4 and later<br>In progress | Google Ads and the reference rates of the ECB in v0.4.0, and then one data source per minor release: Meta in v0.6.0, from the load and its history by quarters to the marts, and in v0.6.0 too the exchange rates of the Bank of Italy and of the National Bank of Kazakhstan, in an order that the deployment sets, with the ECB after them ([ADR-0042](docs/adr/0042-take-the-rates-from-the-bank-of-italy-and-the-national-bank-of-kazakhstan.md)). Since 24 November 2026 the long-running test stand of the project loads real Google Ads accounts and the rates of the three banks, and since 25 November real Meta accounts. v0.6.0 also loads the current day of Google Ads and of the demo every 3 hours, which the card Today, as of the load, of the dashboard Advertising shows ([ADR-0051](docs/adr/0051-take-the-current-day-as-a-load-of-the-kind-intraday.md)). v0.7.0 brings the connectors of TikTok and of GA4, each from the load and its history by quarters to the marts; the stand loads real GA4 properties since 26 November 2026, and no load of TikTok has reached a real advertiser yet ([ADR-0053](docs/adr/0053-connect-tiktok-with-an-app-of-the-deployment.md), [ADR-0054](docs/adr/0054-connect-ga4-with-a-service-account-of-the-deployment.md)). v0.7.0 also loads the current day of Meta and of TikTok every 3 hours, as that of Google Ads, counts ROAS by the value of the primary conversion actions, which Meta and TikTok report too ([ADR-0056](docs/adr/0056-count-roas-by-the-value-of-the-primary-actions.md)), marks with `is_final` each row of a fact in the marts that no daily load takes again ([The data model](docs/reference/data-model.md#the-marts)), and the rates that a deployment gives in `extensions/model/rates.toml`, such as agreed ones, go before every source ([Manage clients and accounts](docs/how-to/manage-clients-and-accounts.md#give-your-own-rates)). Before the first real account, v0.5.0 rebuilds the warehouse around a permanent core: the raw layer keeps each load until the core accepts it, an account whose data fails its checks waits in quarantine while the others go on, and the marts are views over the core under the same names ([ADR-0035](docs/adr/0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md), [The data model](docs/reference/data-model.md)). |
| 5. Operations | v0.x<br>In progress | v0.5.0 brings alerts through Apprise of failed runs, accounts in quarantine or late, backups and the disk, a daily maintenance of the warehouse, a backup before each migration of the core, and a weekly test of the upgrade from the previous release ([Watch the pipeline](docs/how-to/watch-the-pipeline.md)). v0.6.0 adds to the Ops collection the card Restatements by age of the day, which shows how much each platform changes the days that the loads take again. v0.7.0 adds alerts of a source of rates whose last rate is old, of days of the facts without a rate, and of a short cycle of the current day that stopped ([What an alert says](docs/how-to/watch-the-pipeline.md#what-an-alert-says)). Planned: verified restores, an upgrade runbook, and more observability with elementary: its report and its tests of anomalies. |
| Stable | v1.0.0<br>Planned | A stable contract for the configuration and the data models. |

The roadmap gives the order of the work, not dates. Versions are 0.x until the configuration and the data model are stable.

## Documentation

The documentation is Markdown in [`docs/`](docs/), built with [Zensical](https://zensical.org/) and organized after [Diátaxis](https://diataxis.fr/): tutorials, how-to guides, reference and explanation, plus the [architecture decision records](docs/adr/index.md). English is its primary language; this README is also [in Russian](README.ru.md), and the key pages are to follow.

| Page | What it covers |
|---|---|
| [Run agoranomos locally with demo data](docs/tutorials/run-locally-with-demo-data.md) | A first tour: start the stack, read the demo dashboards and trace their data to the pipeline |
| [Architecture overview](docs/explanation/architecture.md) | What each part does and how they fit together |
| [Run agoranomos locally](docs/how-to/run-locally.md) | Start, stop, update and troubleshoot the stack |
| [Deploy on a server](docs/how-to/deploy-on-a-server.md) | Put Metabase on the internet over HTTPS, with daily backups |
| [Back up and restore](docs/how-to/back-up-and-restore.md) | Take, schedule and copy backups, and restore them |
| [See the demo](docs/how-to/see-the-demo.md) | What the first start builds and where to look at it |
| [Connect Google Ads](docs/how-to/connect-google-ads.md), [Meta](docs/how-to/connect-meta.md), [TikTok](docs/how-to/connect-tiktok.md) and [GA4](docs/how-to/connect-ga4.md) | Load the accounts of each platform and the properties of GA4 every day, with their history |
| [Watch the pipeline](docs/how-to/watch-the-pipeline.md) | The Ops collection, the daily maintenance of the warehouse and the alerts |
| [Talk to your data](docs/how-to/talk-to-your-data.md) | Connect Claude or another AI client through MCP, and keep a session safe |
| [Command line](docs/reference/command-line.md) and [Configuration](docs/reference/configuration.md) | Every command of `./agoranomos` and every setting of `.env` |
| [The data model](docs/reference/data-model.md) | The layers of the warehouse, the marts with their grain and keys, and the upgrades from earlier releases |

The site, <https://agoranomos.dev>, describes the latest release and is published with each one. To read the documentation of the main branch, use [uv](https://docs.astral.sh/uv/): run `uv sync` and `uv run zensical serve`, then open <http://localhost:8000>.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) describes how to set up the environment, how to make a change (Conventional Commits, DCO sign-off) and how significant decisions are recorded. Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report security vulnerabilities privately, as [SECURITY.md](SECURITY.md) describes. AI coding agents should read [AGENTS.md](AGENTS.md).

## License

agoranomos is licensed under the [Apache License 2.0](LICENSE). The third-party software that the stack runs keeps its own licenses. The Fira Sans and Fira Code fonts of the documentation site, in `docs/assets/fonts/`, are under the SIL Open Font License 1.1, and the license texts are next to them: [Fira Sans](docs/assets/fonts/OFL-FiraSans.txt) and [Fira Code](docs/assets/fonts/OFL-FiraCode.txt). Mermaid, which draws the diagrams of the documentation site, is served from `docs/assets/javascripts/` under the MIT License, and its license text is next to it: [Mermaid](docs/assets/javascripts/LICENSE-mermaid.txt). The Code of Conduct is adapted from the Contributor Covenant 3.0 and is licensed under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).

## About the name

The name comes from the *agoranomoi* (singular: *agoranomos*), the market officials of ancient Athens. They made sure that the goods on sale were genuine and unadulterated (Aristotle, [*Constitution of the Athenians*, chapter 51](https://www.perseus.tufts.edu/hopper/text?doc=Perseus%3Atext%3A1999.01.0046%3Achapter%3D51)). agoranomos tries to do the same for marketing numbers: one way of measuring every platform, and code that anyone can read, so that you can check that the numbers you rely on are genuine.

<br>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/mark-dark.svg">
    <img alt="" src="docs/assets/readme/mark-light.svg" width="36">
  </picture>
  <br>
  <sub><b>ads in. answers out.</b></sub>
</p>
