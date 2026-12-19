# System requirements

agoranomos runs on any machine with Docker that has the resources below ([ADR-0010](../adr/0010-multi-arch-and-memory-budget.md), with [ADR-0022](../adr/0022-budget-the-memory-by-variant-and-mode.md) and [ADR-0048](../adr/0048-count-the-one-shot-jobs-that-can-run-at-the-same-time.md) for the memory). `./agoranomos preflight` checks them before every start ([Command line](command-line.md#preflight)).

| Resource | Minimum | Recommended |
|---|---|---|
| Memory available to Docker | 6 GB | 8 GB |
| CPUs available to Docker | 2 | 4 |
| Free disk for Docker | 10 GB | 20 GB |
| CPU architecture | arm64, or x86-64 with x86-64-v2 | |
| Docker Engine | 25.0; 28.0 in server mode | |
| Docker Compose | 2.24 | 5.4 or newer |

Docker runs as root, the default of Docker Engine: rootless Docker and `userns-remap`, which map the users of containers to other users of the host, are not supported with the backups, which would belong to another user ([Configuration](configuration.md#backups)).

The CPUs set how long the first start takes, as its longest step, the first transform of the demo, runs dbt over every model: on 3 November 2026 it took 10.4 to 11.3 minutes after a history of 68 seconds on a laptop with an Intel Core i5-3230M of 2012, 2 cores and 4 threads (x86-64, Ubuntu 24.04, 7.6 GiB), and on 7 November 2026, with the dimensions and the versions of the core, 14.1 minutes after a history of 59 seconds, and the first start with the build of the image about 20.5 minutes. `demo-init` waits up to 30 minutes for it ([See the demo](../how-to/see-the-demo.md)).

On macOS, Docker Desktop sets the memory, CPUs and disk of its virtual machine in Settings → Resources → Advanced. Windows is supported through WSL2: run the commands of agoranomos in a WSL2 terminal, with the checkout in the Linux file system of WSL, not under `/mnt/c`, where by default `chmod` cannot make `.env` readable only by its owner ([Run agoranomos locally](../how-to/run-locally.md#before-you-begin)). With WSL2, Docker Desktop leaves the memory and the CPUs to WSL, which gives its virtual machine half of the memory of Windows and all of its logical processors by default: `memory=` and `processors=` in the `[wsl2]` section of `.wslconfig`, in the Windows user folder, change them, and `wsl --shutdown`, run in PowerShell, restarts WSL with them. `.wslconfig` does not exist by default: create it (as of October 2026, Docker's and Microsoft's documentation). Docker reports a little less memory than its machine has, so preflight counts 5,632 MiB as 6 GB, 7,680 MiB as 8 GB and 11,776 MiB as 12 GB.

The CeleryExecutor variant needs more: its broker and its worker come on top of the services of the default variant, and 12 GB of memory for Docker is recommended for it, which `preflight` checks ([ADR-0022](../adr/0022-budget-the-memory-by-variant-and-mode.md)); the minimum stays 6 GB.

## Profiles

The resources above and the defaults of `.env.example` are those of one business. [ADR-0040](../adr/0040-size-the-stack-by-profiles-and-derive-the-settings-of-postgresql.md) names two larger scales, an agency, which runs one deployment for all its clients and which only its staff read ([ADR-0041](../adr/0041-run-an-agency-as-one-deployment.md)), and the limit of one server, each with its server and its limit of `warehouse-db`, from which `./agoranomos` derives the settings of PostgreSQL ([Configuration](configuration.md#the-settings-of-postgresql-of-the-warehouse)). The block "Agency profile" of `.env.example` holds the limits of an agency, commented out: set each of its lines in `.env` in place of the same setting, and run `./agoranomos up`.

| Profile | Accounts | Rows of ads a day | Data over 36 months | Active queries | Server | `WAREHOUSE_DB_MEMORY` | Limits in server mode | How it is known |
|---|---|---:|---:|---:|---|---:|---:|---|
| One business, the defaults | 10 to 20 | Up to 6,400 | 1.6 GB, measured | 8 | 8 GB, 4 vCPUs | 384 MiB | 7,680 MiB | Measured: the defaults of `.env.example`, from the demo and the stack tests, and the warehouse on synthetic data (ADR-0040) |
| Agency | About 25 active a day, up to 200 in all | 15,000 | 5.2 GB, by proportion from 1.9 GB over 400 days | 20 | 16 GB, 8 vCPUs | 3 GiB | 10,368 MiB | Measured on synthetic data over 400 days, on a server of 2 cores and 4 threads (below); a server of 8 vCPUs is not measured |
| The limit of one server | 200 active | 80,000 | 30 to 35 GB of data, estimated, and the disk below | 20 | 32 GB, 8 vCPUs | 16 GiB | About 24 GiB, estimated | An estimate: the transform was measured at this density on 24 months (R5, #191), the cards over 100 days (below), and the full 36 months on a server with a cloud disk are not measured (R6, #192) |

The sum of the limits counts every service of server mode at its limit and the largest group of one-shot jobs that can run at the same time, as the budget of each variant does ([Memory limits](#memory-limits)): the agency adds 2,688 MiB of `warehouse-db` to the 7,680 MiB of one business. A unit test checks that the block "Agency profile" raises only settings of `.env.example`, and that its limits fit the 16 GB of its server, less the 512 MiB that Docker keeps, in both variants and in local and server mode.

### The agency on synthetic data

`tests/stack/synthetic.py` writes the core of a running stack at the density of a profile, and `tests/stack/test_profile.py` measures it through the API of Metabase ([How to measure](#how-to-measure)). The data of the agency: 200 accounts, of which 25 have statistics on every day, each with 45 campaigns, 225 ad groups and 600 ads, and three conversion actions a day on each campaign, so 15,000 rows of ads, 5,625 of ad groups, 1,125 of campaigns and 3,375 of conversions a day; over the 400 days to 11 November 2026, 6.0 million rows of ads, and 1.9 GB of warehouse. The generator wrote it in 289 seconds. The dashboard Advertising reads its default filters, the 12 weeks before this one by week.

It ran on the test server of the project, an Intel Core i5-3230M of 2012 with 2 cores and 4 threads (x86-64, Ubuntu 24.04, 7.6 GiB, Docker Engine 29.0.2), on 11 November 2026, in local mode without the demo, with the LocalExecutor, `WAREHOUSE_DB_MEMORY=3g` and the other limits at their defaults. The load of the host over a minute was 0.6 to 2.3 before each measurement of Metabase, and 4.2 before the run of the transform, which came right after a start, with nothing else in Docker but a database of another project that stood idle.

**The cards.** Each of the 22 cards of questions ran four times with the default filters and the cache of Metabase off, so that each run queried the warehouse; the table gives the median of each card, the time of the call to the API of Metabase. The first measurement, on 11 November 2026, found five cards above the threshold of 2 seconds of [ADR-0037](../adr/0037-serve-the-marts-as-views-over-the-core.md), with `conversions_primary` of the view of the campaigns a subquery in its select list. On 12 November 2026 the same data ran again in two series with that view, before and after a start of the stack again, and in three with the view that looks the column up by a `LEFT JOIN LATERAL`, two of them after a start of the stack again. The medians of the series of each view differ by at most 0.4 seconds, and the table gives the first two series of each, in bold above 2 seconds:

| Tab | Card | Subquery, first series | Subquery, second series | Lateral join, first series | Lateral join, second series |
|---|---|---:|---:|---:|---:|
| Overview | Spend | 0.24 s | 0.30 s | 0.27 s | 0.29 s |
| Overview | Conversions | 1.79 s | 1.87 s | 1.73 s | 1.73 s |
| Overview | Cost per conversion | 1.89 s | 1.91 s | 1.82 s | 1.81 s |
| Overview | ROAS | 0.28 s | 0.28 s | 0.29 s | 0.29 s |
| Overview | Clicks | 0.20 s | 0.21 s | 0.20 s | 0.19 s |
| Overview | CTR | 0.22 s | 0.21 s | 0.20 s | 0.20 s |
| Overview | CPC | 0.24 s | 0.26 s | 0.27 s | 0.26 s |
| Overview | Key events of web analytics | 0.10 s | 0.15 s | 0.10 s | 0.13 s |
| Overview | Spend and conversions over time | 1.92 s | 1.88 s | 1.77 s | 1.79 s |
| Overview | Platforms | **3.39 s** | **3.43 s** | 1.64 s | 1.64 s |
| Overview | Spend by client | 0.21 s | 0.22 s | 0.20 s | 0.21 s |
| Overview | Top campaigns by spend | **4.02 s** | **3.96 s** | **2.21 s** | **2.20 s** |
| Overview | Last loads | 0.07 s | 0.06 s | 0.07 s | 0.06 s |
| Platforms | Results by platform | **5.00 s** | **5.02 s** | 1.71 s | 1.73 s |
| Platforms | Spend by platform over time | 0.27 s | 0.28 s | 0.27 s | 0.31 s |
| Platforms | Conversions by platform over time | 1.82 s | 1.85 s | 1.70 s | 1.72 s |
| Campaigns | Campaigns | **3.97 s** | **4.36 s** | **2.29 s** | **2.33 s** |
| Ad groups and ads | Ad groups | 1.64 s | 1.57 s | 1.61 s | 1.59 s |
| Ad groups and ads | Ads | **3.89 s** | **3.97 s** | **3.98 s** | **4.06 s** |
| Conversions | Conversions by action | 0.61 s | 0.63 s | 0.62 s | 0.61 s |
| Conversions | Conversions by category over time | 0.45 s | 0.42 s | 0.43 s | 0.42 s |
| Conversions | Key events of web analytics over time | 0.09 s | 0.11 s | 0.10 s | 0.11 s |

The card ROAS of these series divided `conversion_value_reporting`, a column of the fact, by the spend. Since [ADR-0056](../adr/0056-count-roas-by-the-value-of-the-primary-actions.md) it divides `conversion_value_primary_reporting`, which the same `LEFT JOIN LATERAL` as `conversions_primary` gives, so it reads the conversions by action as the card Cost per conversion does, and the tables Platforms, Top campaigns by spend, Results by platform and Campaigns read both sums in that one lookup. The profile of an agency has not measured that form yet, so the times of the card ROAS above are those of the own metric of the platforms.

The load of the host over a minute was 0.7 and 4.1 before the two series with the subquery, and 4.8, 5.9 and 1.4 before the three with the lateral join, the higher ones right after a start of the stack; the third series, at 1.4, gave the same medians as the others within 0.05 seconds. Two causes make the cards above the threshold, as `EXPLAIN ANALYZE` of the queries that Metabase sends shows, run as `metabase_reader` runs them, with PostgreSQL 18.6:

- **The conversions of the primary actions.** As a subquery in the select list, `conversions_primary` ran for each row of the view that a question reads, and again for each place where the question names the column, about 1.6 seconds each time over the 94,500 rows of campaigns of the 12 weeks: Platforms, Top campaigns by spend and Campaigns name it twice, Results by platform three times. The view now looks it up by a `LEFT JOIN LATERAL` in the key of the conversions by action, once for each row however often a question names it, about 13 microseconds a row on this server, 1.2 to 1.5 seconds for the 12 weeks; the planner leaves the join out of a question that does not read the column. PostgreSQL passes the columns of the row to such a subquery as parameters that it does not let a parallel worker take (`is_parallel_safe` in `src/backend/optimizer/util/clauses.c` at the tag REL_18_6), so the lookups run in the leader, one of the two processes that a query has at 3 GiB. The cards that name the column take 1.6 to 1.8 seconds, and Top campaigns by spend and Campaigns, which also sort the rows by the names of their campaigns, 2.2 to 2.3 seconds, still above the threshold.
- **The grain of the ads.** The card Ads groups the 1.26 million rows of ads of the 12 weeks by ad, with no filter required, as ADR-0037 expected: 3.9 to 4.1 seconds, of which the joins of the rows with their dimensions and rates take 2.9 seconds and the grouping 1.6, in one process, as the planner expects a group for each row. On the runners of the workflow Profile the card took 1.37 to 2.66 seconds from 18 November to 3 December 2026, over the threshold on 18 November, at 2.66, and on 3 December, at 2.03. Since 3 December 2026 the card sums the view by the IDs of each ad first, which the view takes from the fact, and names the 15,000 sums from the marts of campaigns, ad groups and ads, and the platforms of the views are one row for each platform, so that the planner leaves out the joins with the accounts, the platforms and the dimensions that the sums do not read: in one run, `EXPLAIN ANALYZE` without the timing of each node gave 1.14 seconds of the database for the card in this form and 1.27 for the grouping by the names, and the card took 1.11 seconds through Metabase, against 1.41 and 1.58 seconds for the grouping by the names in a run before the change, on a runner as fast by the other cards. A slower runner gave 1.61 seconds in another run: the runners differ by up to half in these times, and the card Ads now takes about twice the time of the card Ad groups of the same run, where it took 2.8 to 2.9 times that time before. The grouping by the IDs takes about half of the time of the database, as the marts give the IDs as text.

Two other forms of the view were measured on the same data and left aside, by the time of the database in `EXPLAIN ANALYZE`, the median of three runs. A join to the primary conversions grouped by the key of the row answers each of these cards in about 1.65 seconds, but it sums the whole history of the conversions for every question that reads the column, as PostgreSQL carries no filter of a period across a join: 1.26 seconds for the campaigns of one client over 7 days, against 11 milliseconds with the subquery and 8 with the lateral join, and more with each month of history. A lateral join by account and day, whose row holds the primary conversions of all the campaigns of the account and which the planner can keep in a Memoize for the other campaigns of the same account and day, answers the cards with no filter in 0.55 to 0.92 seconds, but it computes that row again for each row of campaigns when the planner leaves the Memoize out, as it did with the filter of one client: 0.58 to 1.03 seconds for the cards of the campaigns of one client, against 0.06 to 0.08 seconds with the lateral join by row and 0.07 to 0.17 with the subquery.

A card above the threshold moves to an aggregate by ADR-0037, and the stack test of the cards fails on it: what the three cards above it need, an aggregate or a change of the core, is a decision of its own. These times come from a CPU of 2012 with four threads, and those of a server of 8 vCPUs are not measured.

**The other measurements**, in the same two series:

| What | First series | Second series |
|---|---|---|
| The values of the linked filters of the campaigns and of the accounts, at their first use, with no filter and with each of five clients | 0.20 to 0.54 s | 0.21 to 0.61 s |
| 20 clients at once, each opening the overview three times for a client, 780 queries with the cache of Metabase: median, 95th percentile and longest query | 0.82, 3.09 and 4.55 s, no failure | 0.98, 2.57 and 5.50 s, no failure |
| The same: an overview of 13 cards, one after another, median and longest | 12.4 and 24.9 s | 13.4 and 23.4 s |

During the 20 clients the load of the host rose from 1.6 to 11, which those clients made on its four threads.

**The scan of the values of fields.** Metabase 0.64.1 scans only the fields whose values it holds already, which it makes when a filter first asks for them, and skips the others (`src/metabase/sync/field_values.clj` at the tag v0.64.1, the same at v0.64.9.1, v0.64.11.2 and v0.64.12). On these stacks no filter of such a field had been opened, so the scans of the two series made no query, and their 1.1 and 1.8 seconds measured nothing. The test therefore first asks for the values of every field of the marts that is a list, 96 fields ([Describe the marts](describe-the-marts.md)), as the filters of the dashboards ask for them over time, and then runs the scan, which reads the fields of each mart in one query. In a third run, on 12 November 2026, at the density of the agency and with the load of the host at 1.5 before it, the scan took 68.0 seconds and probed 84 fields in 12 queries, one for each mart that has such fields; their values were there already, from a run at the density of the limit just before, so asking for them took 3.0 seconds and was no first use. The scan reads every row of each view, so its time follows the rows of the whole history and not those of a day: by proportion, about 3 minutes for the 36 months of an agency and about 14 minutes for those of the limit, both estimates.

**A run of the transform** beside the core of the agency took 789 seconds, and succeeded, against 812 seconds for the first run on the empty model before the generator: the raw layer held no load, so the run wrote no window of the profile, and its time does not grow with the core. R5 (#191) measured the write of windows at the density of the limit.

**The lists of a whole load.** The run above reads no load, and a load of the short cycle takes no list ([ADR-0051](../adr/0051-take-the-current-day-as-a-load-of-the-kind-intraday.md)), so the test of the lists measures the models that read the lists of the newest load of each account ([How to measure](#how-to-measure)): a whole load of the six ad platforms with the lists of the 200 accounts, 1,125 campaigns, 5,625 ad groups and 15,000 ads of the agency, beside a journal of 86,733 loads, the history that the maintenance keeps. It ran in the workflow Profile on 26 November 2026, on `ubuntu-24.04` on amd64 with 4 CPUs and 15.7 GB, in local mode without the demo, with `WAREHOUSE_DB_MEMORY=3g`, in run 45851486871 (commit 426225e), with the load of the host at 2.5 to 3.1. The time of each node comes from the records of elementary, a model with its tests:

| | No load | First whole load | Second whole load |
|---|---:|---:|---:|
| The run, in Airflow | 415 s | 434 s | 428 s |
| The nodes of dbt, summed | 65 s | 153 s | 155 s |
| `int_ads__current` with its tests | 0.34 s | 0.60 s | 0.63 s |
| `int_ad_groups__current` with its tests | 0.35 s | 0.44 s | 0.43 s |
| `int_campaigns__current` with its tests | 0.27 s | 0.27 s | 0.29 s |
| The 24 staging models of the lists with their tests | 18.5 s | 18.0 s | 18.0 s |
| `dim_ad` and `dim_ad_versions` | 1.1 s | 1.2 s | 1.2 s |

The models that read the lists take with a whole load what they take with none. Read with the second load pinned, each of the 24 staging models of the lists answers in at most 17 milliseconds, its join with the newest load of each account, the table `stg_loads__newest_lists`, a hash join. The first runs of this test, 45787713883 and 45799074062 on the same day, before that table, when the current campaigns, ad groups and ads were views, found `int_ads__current` at 33.6 to 34.5 seconds with its tests and `dim_ad` with `dim_ad_versions` at 30.2 to 34.2: the planner took the lists for 6 rows where they held 15,000 and joined the ads with them by a nested loop, 15,000 loops that dropped 225 million rows, so the time grew with the square of the ads, and a run read the view four times ([The raw layer](data-model.md#the-raw-layer)). The nodes of dbt that remain above the run with no load are the tests of the views of the facts by window, which read the facts and not the lists: 3 to 19 seconds each with a whole load against 0.1 with none, although the window held no row, as they read every day from the first day of the windows to the current day.

**The memory**, the peaks of `scripts/memory_report.py` over the measurements:

| Service | Limit | The generator | Metabase, first series | The transform | Metabase, second series |
|---|---:|---:|---:|---:|---:|
| `warehouse-db` | 3,072 MiB | 918 MiB | 980 MiB | 165 MiB | 596 MiB |
| `metabase` | 2,176 MiB | 1,328 MiB | 1,345 MiB | 1,496 MiB | 1,531 MiB |
| `airflow-scheduler`, the tasks | 1,280 MiB | 439 MiB | 428 MiB | 943 MiB | 431 MiB |
| Every running service | 8,704 MiB | 3,817 MiB | 3,938 MiB | 3,697 MiB | 3,695 MiB |

No process was stopped at a limit and no container restarted. So the profile raises only `WAREHOUSE_DB_MEMORY`: Metabase with 20 clients at once peaked at 1,531 MiB, which the formula of [Memory limits](#memory-limits) turns into 1,920 MiB, below its default of 2,176 MiB, where [ADR-0040](../adr/0040-size-the-stack-by-profiles-and-derive-the-settings-of-postgresql.md) had estimated 3 GiB, and the tasks peaked at 943 MiB of their 1,280 MiB. A larger limit of the database is the decision of ADR-0040, which these numbers do not test: at 980 MiB the warehouse of 1.9 GB used a third of it, and the 36 months of an agency, 5.2 GB by proportion, would use more of its cache.

### The density of the limit on synthetic data

The same stack, on the same server and with the same limits, `WAREHOUSE_DB_MEMORY=3g` among them, held the density of the limit: 200 accounts with statistics on every day, each with 30 campaigns, 150 ad groups and 400 ads, so 80,000 rows of ads a day, over the 100 days to 11 November 2026, 8.0 million rows of ads and 2.5 GB of warehouse, which the generator wrote in 389 seconds. The limit asks for 16 GiB of `warehouse-db` and a server of 32 GB, which the server of 7.6 GiB cannot give, so these times are those of the density of the limit with the memory of an agency. The cards ran as for the agency, on 11 November 2026 in two series with the subquery, before and after a start of the stack again, the load of the host 1.6 to 1.7 before them, and on 12 November 2026 in one series with each form of the view:

| Tab | Card | Subquery, first series | Subquery, second series | Subquery, again | Lateral join |
|---|---|---:|---:|---:|---:|
| Overview | Spend | 0.95 s | 0.77 s | 0.76 s | 0.76 s |
| Overview | Conversions | **9.02 s** | **8.98 s** | **8.93 s** | **8.50 s** |
| Overview | Cost per conversion | **9.40 s** | **9.35 s** | **9.26 s** | **9.10 s** |
| Overview | ROAS | 0.96 s | 0.85 s | 0.90 s | 0.89 s |
| Overview | Clicks | 0.50 s | 0.48 s | 0.51 s | 0.53 s |
| Overview | CTR | 0.53 s | 0.49 s | 0.49 s | 0.53 s |
| Overview | CPC | 0.80 s | 0.79 s | 0.80 s | 0.79 s |
| Overview | Key events of web analytics | 0.10 s | 0.10 s | 0.10 s | 0.13 s |
| Overview | Spend and conversions over time | **9.31 s** | **9.43 s** | **9.23 s** | **9.16 s** |
| Overview | Platforms | **16.74 s** | **16.78 s** | **16.56 s** | **8.63 s** |
| Overview | Spend by client | 0.60 s | 0.56 s | 0.59 s | 0.57 s |
| Overview | Top campaigns by spend | **19.98 s** | **20.04 s** | **19.79 s** | **9.24 s** |
| Overview | Last loads | 0.07 s | 0.07 s | 0.07 s | 0.06 s |
| Platforms | Results by platform | **24.60 s** | **24.43 s** | **24.13 s** | **8.88 s** |
| Platforms | Spend by platform over time | 0.93 s | 0.88 s | 0.83 s | 0.84 s |
| Platforms | Conversions by platform over time | **9.04 s** | **9.18 s** | **9.01 s** | **8.67 s** |
| Campaigns | Campaigns | **19.92 s** | **20.11 s** | **19.81 s** | **12.48 s** |
| Ad groups and ads | Ad groups | **8.87 s** | **8.74 s** | **8.54 s** | **8.58 s** |
| Ad groups and ads | Ads | **29.50 s** | **27.08 s** | **29.66 s** | **29.46 s** |
| Conversions | Conversions by action | **2.87 s** | **2.74 s** | **2.68 s** | **2.69 s** |
| Conversions | Conversions by category over time | 1.75 s | 1.74 s | 1.70 s | 1.67 s |
| Conversions | Key events of web analytics over time | 0.12 s | 0.09 s | 0.14 s | 0.09 s |

Eleven of the 22 cards are above 2 seconds in every series, with either form of the view. With `conversions_primary` a subquery in the select list of the view of the campaigns, the causes are those of the agency, with 5.3 times the rows: each mention of the column cost about 8 seconds over the 504,000 rows of campaigns of the 12 weeks, and the card Ads groups 6.7 million rows of ads. On 12 November 2026, with the load of the host at 1.9 and 1.6 before the two series, the subquery gave the same times again, and with the lateral join the cards that named the column twice or three times take what those that name it once take, 8.5 to 9.3 seconds, and Campaigns 12.5, as the lookups of the 504,000 rows take about 8 seconds in the one process that runs them; the same eleven cards stay above the threshold. A join to the primary conversions grouped by the key of the row took 2.6 to 3.8 seconds of the database for these cards over the 100 days, as it sums all of them, and its time grows with the months of history, where that of the lateral join follows the rows of the period. The values of the linked filters at their first use took 0.20 to 0.83 seconds. The first use of the values of the 96 fields that are a list took 81.1 seconds, and the scan after it 78.0 seconds, which probed 84 fields in 12 queries, with the load of the host at 5.7 before it, two minutes after a start. Metabase peaked at 1,330 MiB and `warehouse-db` at 926 MiB, with no process stopped at a limit.

### The disk of the limit

The estimate of 30 to 35 GB of data at the limit leaves out what a run of the transform needs on the disk beside the data. R5 (#191) measured a real `dbt build` of a window of 90 days at the density of the limit, on 24 months of data with a limit of 4 GiB, on the NVMe of a Mac, on 1 and 3 November 2026:

- **The WAL.** A window of 90 days wrote 9.3 to 12.0 GiB of WAL, 1.3 to 3.4 GiB of it for the tests and the temporary tables that only read, as the checksums of the pages make the first read of a page after a write write it to the WAL. `pg_wal` therefore fills up to `max_wal_size` between checkpoints, a soft limit that a heavy write can pass: 8 GB at the limit of 16 GiB ([Configuration](configuration.md#the-settings-of-postgresql-of-the-warehouse)).
- **The temporary files.** 8.1 to 9.1 GiB in a run, up to 2.6 GiB at once.
- **The free space of the partitions of the window.** About 1.3 GB, which the partitions keep until the next run rewrites them.

So the warehouse at the limit takes about 30 to 35 GB of data, 8 GB of WAL, 2.6 GiB of temporary files at once and 1.3 GB of free space, about 42 to 47 GB, before the backups, which [Back up and restore](../how-to/back-up-and-restore.md) counts at about 82 GB at the limit. The full 36 months, 147 million rows of ads, and a cloud disk are not measured: all these numbers come from 24 months on an NVMe.

## The short cycle of the current day

Every `AGORANOMOS_INTRADAY_HOURS` hours, 3 by default, the short cycle loads the current day of each account of Google Ads, of Meta and of TikTok, and of `demo_search` with the demo, and each such load starts a full run of the transform, or the loads of one cycle, which start at the same minute, start one or two, as dear in orchestration as a daily run, however few rows it writes ([ADR-0051](../adr/0051-take-the-current-day-as-a-load-of-the-kind-intraday.md), [Configuration](configuration.md#google-ads)). Eight cycles a day are eight more runs of the transform, in the hours when people read.

Measured on the runners of GitHub, which the stack tests and the workflow Profile use ([How to measure](#how-to-measure)), on 19 November 2026:

- **The demo.** The stack test `tests/stack/test_demo_intraday.py` in server mode, on `ubuntu-24.04-arm` with 4 CPUs and 15.9 GB (Stack run 44590000799). A run of the transform that read only a load of the short cycle of `demo_search`, of yesterday and today, took 429 s for its 124 tasks, with the daily load of `demo_search` beside it after its pin, and the next run, which read that daily load with its window of 90 days, took 419 s. While the first ran, the tasks peaked at 947 MiB of the 1,280 of `airflow-scheduler` and `warehouse-db` at 156 MiB of its 384. elementary added 1,409,024 and 1,384,448 bytes to `ops` for the two runs, all of the growth of the schema.
- **The agency.** The workflow Profile on its synthetic core, 6,000,000 rows of ads over the 400 days to 18 November 2026, on `ubuntu-24.04` on amd64 with 4 CPUs and 15.7 GB, in local mode without the demo, with `WAREHOUSE_DB_MEMORY=3g` (run 44590011318). A run of the transform that read only a load of the short cycle of the two accounts of `demo_search` took 427 s, against 354 s for a run that read no load beside the same core. In that step the tasks peaked at 937 MiB of the 1,280 of `airflow-scheduler` and `warehouse-db` at 932 MiB of its 3,072, and the run added 1,482,752 bytes to `ops`, all of them in the tables of elementary. The cards of the tab Overview, run one after another with the cache of Metabase off, answered 5.03 queries a second before the run, with a median of 0.08 s and a 95th percentile of 0.59 s, and 3.52 while it ran, with 0.11 s and 0.71 s: 30% fewer. B7 ([#199](https://github.com/agoranomos/agoranomos/issues/199)) measured a loss of 30 to 70% of the transactions a second of eight clients of `pgbench` that read the views beside a `dbt build` of a window of 90 days, at the density of the limit of one server ([ADR-0036](../adr/0036-model-the-core-as-narrow-facts-and-versioned-dimensions.md)): another measure on another density, so the two compare only roughly, and the loss here is at the low end of that one.

Before the short cycle, a run of the transform took 160 s for the demo on a Mac (October 2026), 239 s for a project of the size of the demo over empty tables on a Mac (R1, 1 November 2026), and 789 to 812 s on the test server of B16 (11 and 12 November 2026); elementary added about 1.1 MB to `ops` for each run in v0.4 ([ADR-0044](../adr/0044-keep-the-core-for-good-and-change-it-by-migrations.md)). The time of a run is mostly that of the orchestration of its tasks, about the same on the demo and on the core of the agency, as R1 found over empty tables: the watcher mode of [ADR-0039](../adr/0039-run-one-dbt-build-in-the-watcher-mode.md), which waits for the measurements of the transform on the long-running stand, is what would lower it. At the default period of 3 hours, the eight runs of the short cycle take about 57 minutes a day, each well within its period. The block "Agency profile" of `.env.example` keeps the cycle off until the watcher mode lowers the cost of a run, as ADR-0051 decides.

## Memory limits

Every service has a memory limit, with no swap ([Configuration](configuration.md#memory-limits)). On the recommended memory, 8 GB or 12 GB for the CeleryExecutor variant, a limit keeps a service that runs short of memory from taking it from the others: the kernel stops a process of that service when the service reaches its limit, and the other services go on. On the minimum of 6 GB the limits do less, as the end of this section says.

The limits are set from measurements made on 8 and 10 October 2026, that of `warehouse-db` from measurements up to 9 November 2026, that of `airflow-triggerer` from measurements up to 19 October 2026, that of `marts-init` from measurements of 10 November 2026, those of `airflow-apiserver`, of the scheduler of the LocalExecutor and of `metadata-export` from the stack tests in CI of 30 November 2026 ([CI, the stack tests of 30 November 2026](#ci-the-stack-tests-of-30-november-2026)), and those of `airflow-dag-processor` and of `airflow-worker` from the stack tests in CI from 30 November to 12 December 2026 ([CI, the stack tests from 30 November to 12 December 2026](#ci-the-stack-tests-from-30-november-to-12-december-2026)), as follows:

- A service that runs all the time gets 1.25 times its highest peak, rounded up to a multiple of 128 MiB, and at least 256 MiB.
- A one-shot setup job gets 1.5 times its highest peak, rounded up to a multiple of 128 MiB, and at least 128 MiB: it runs for seconds, and a sample can miss the moment of its peak.
- The peaks are the highest of every measurement, with the limits or without them: a peak under a limit is never higher than without it, so this can only raise a limit. They come from measurements on a Mac (arm64) at the first start, during the stack tests and idle, and in CI on amd64 and arm64 during the stack tests, each in both variants. The one-shot jobs are measured at the first start, and in CI at the starts of the restores of the backups. `db-init` mostly ends before a sample catches it, and gets the minimum.
- Metabase gives half of its limit to the heap of Java (`-XX:MaxRAMPercentage=50`). The other half holds what Java needs besides the heap, about 0.5 GiB for Metabase 0.64.1. Metabase 0.64.9.1, with a newer Clojure, peaked at 1,468 MiB of its limit of 2,176 MiB in the stack tests in CI on 30 November 2026, with no process stopped ([CI, the stack tests of 30 November 2026](#ci-the-stack-tests-of-30-november-2026)); what it needs besides the heap is not measured apart. Its limit is at least 2,048 MiB.

| Service | Highest peak | Where | Limit |
|---|---:|---|---:|
| `warehouse-db` | 263 MiB in a run of the transform with ten loads of the history in raw, as the second run of the stack tests then read, measured on 9 November 2026, before v0.5.0, when the intermediate model `int_ad_stats__unioned` built the statistics of the campaigns, there as a table; the formula keeps it at 384 MiB. With that model a view, 341 to 359 MiB in the first run of the stack tests on `main` (CI, 7 and 9 November 2026) and its limit in the second, where the kernel stopped a backend. v0.5.0 writes the statistics into the facts of the core, and has no such model; in the stack test of the short cycle of the current day, 156 MiB (CI, arm64, 19 November 2026, [above](#the-short-cycle-of-the-current-day)). 305 MiB in the stack tests of the model of advertising statistics, with JIT off and a task of `dbt build` for each node, with its limit of 384 MiB (19 October 2026); 239 MiB on a Mac in a successful run of the transform with a task for each node and one for its tests (82 of 82 tasks in 140 seconds, with its limit of 256 MiB) | The laptop with the Intel Core i5-3230M, x86-64, 9 November 2026 | 384 MiB, since 19 October 2026 |
| `platform-db` | 321 MiB in the stack tests and the restore of Metabase into the running stack (276 MiB in the first measurements, and 256 MiB in CI on amd64 in the stack tests of server mode) | Mac, 11 October 2026 | 512 MiB |
| `airflow-apiserver` | 451 MiB in the stack tests of the CeleryExecutor (CI, arm64, 30 November 2026, in a pull request), which the formula keeps at 640 MiB; 445 MiB in the stack tests of the CeleryExecutor, and 434 MiB in those of server mode (30 November 2026); 377 MiB in the stack tests of server mode (CI, amd64, 20 October 2026; 356 MiB on a Mac) | CI, arm64, 30 November 2026 | 640 MiB, since December 2026 |
| `airflow-dag-processor` | 550 MiB in the stack tests of server mode, in the weekly run of the Stack workflow on `main` of 7 December 2026, where it reached its limit of 640 MiB since its start, page cache included, with no process stopped, and 549 MiB in the same tests on 8 December 2026; 525 MiB in those of local mode on amd64 (10 December 2026). 464 MiB in the stack tests of local mode without the demo, in the runs of the Stack workflow of 4 November 2026, where it also reached its limit of 512 MiB since its start and the kernel stopped two of its processes, and up to 436 MiB in the other modes; it renders the transform DAG from the manifest of dbt ([ADR-0027](../adr/0027-load-the-dbt-project-into-cosmos-from-a-manifest.md)), which has grown since October with the ad groups and the ads ([ADR-0034](../adr/0034-define-a-basic-data-set-and-the-modules-of-an-extended-one.md)). 379 MiB in a restore of the backups on empty volumes, and 368 MiB in the stack tests, from 13 to 21 October 2026; 522 MiB before, with `dbt ls` and the health check of that time (CI, amd64, 8 October 2026) | CI, arm64, 7 December 2026 | 768 MiB, since December 2026 |
| `airflow-triggerer` | 350 MiB in the stack tests of the model, with its limit of 512 MiB (CI, amd64, 20 October 2026), and 344 MiB in the runs of the Stack workflow on main from 12 to 19 October 2026, with the health check of 12 October 2026; 467 MiB before it, with the old health check (CI, amd64, 8 October 2026) | CI, amd64, 12 October 2026 | 512 MiB, since 19 October 2026 |
| The tasks with LocalExecutor: `airflow-scheduler` | 1,050 MiB in the stack tests of server mode (CI, arm64, 10 December 2026), which the formula keeps at 1,408 MiB; 1,032 MiB in the stack tests of server mode, and 1,029 MiB in those of local mode (30 November 2026); 976 MiB in the stack tests of the alerts and of the quarantine, with Apprise in the scheduler for the alerts (Mac, 7 November 2026); 964 to 974 MiB in CI and 916 MiB on the laptop with the Intel Core i5-3230M in a run of the transform of the demo, with the pool `dbt` at 2 slots (13 November 2026) | CI, arm64, 10 December 2026 | 1,408 MiB, since December 2026 |
| The tasks with CeleryExecutor: `airflow-worker` | 1,260 MiB in the stack tests, in the run of the Stack workflow on `main` of 8 December 2026, where it reached its limit of 1,536 MiB since its start, page cache included, with no process stopped; 1,250 MiB in the stack tests of a pull request on arm64 (3 December 2026). 1,223 MiB in the stack tests (CI, arm64, 30 November 2026), which the formula kept at 1,536 MiB; 1,160 to 1,175 MiB in CI and 1,113 to 1,128 MiB on the laptop with the Intel Core i5-3230M in a run of the transform of the demo, with the pool `dbt` at 2 slots and `AIRFLOW_WORKER_CONCURRENCY` at 4 (13 November 2026); 963 MiB with its limit of 1,152 MiB (CI, amd64, 8 October 2026) | CI, arm64, 8 December 2026 | 1,664 MiB, since December 2026 |
| `metabase` | 1,720 MiB | CI, amd64 | 2,176 MiB |
| `airflow-scheduler`, with CeleryExecutor only | 435 MiB in the stack tests (CI, amd64, 3 December 2026); 434 MiB in the stack tests (CI, arm64, 30 November 2026); 422 MiB, with its limit of 512 MiB (CI, amd64, 10 October 2026); 322 MiB in the stack tests of the alerts, with Apprise in it (Mac, 7 November 2026) | CI, amd64, 3 December 2026 | 640 MiB |
| `broker`, with CeleryExecutor only | 41 MiB | Mac | 256 MiB, the minimum |
| `proxy`, in server mode | 77 MiB in the stack tests of server mode on a Mac (39 MiB in a synthetic test of 20,000 requests); 20 MiB in the stack tests of the server job, in CI on amd64 on 10 October 2026 | Mac, 11 October 2026 | 256 MiB, the minimum |
| `ai`, with the ai profile, in local mode | 223 MiB for one session of each of its two MCP servers at once, with Toolbox returning the biggest mart of the demo, 27,776 rows, in three runs (Mac, 27 October 2026); 85 MiB for astro-airflow-mcp and 181 MiB for Toolbox, each alone, which add up to 266 MiB ([ADR-0030](../adr/0030-ship-three-mcp-servers-in-v0-3-0-with-the-stdio-servers-in-local-mode.md)) | x86_64, 21 October 2026 | 384 MiB |
| `backup`, with the ops profile | 66 MiB with its page cache, for a dump of 162 MB; with the 1.3 MB of dumps of the demo, 2 MiB in the stack tests on the Mac (11 October 2026) and 4 MiB in the stack tests of the server job, CI amd64, 11 October 2026 | Mac, 8 October 2026 | 256 MiB, the minimum |
| `db-init` | 5 MiB in a restore of the backups on empty volumes (CI, amd64, 9 December 2026); 3 MiB, the one sample that caught it, in a restore of the backups (CI, amd64, 20 October 2026) | CI, amd64, 9 December 2026 | 128 MiB, the minimum |
| `airflow-init` | 226 MiB in the stack tests of local mode (CI, amd64 and arm64, 3 to 7 December 2026); 225 MiB in the stack tests of the CeleryExecutor (30 November 2026); 192 MiB in a restore of the backups on empty volumes (CI, amd64, 17 October 2026; 189 MiB on a Mac at the first start) | CI, December 2026 | 384 MiB |
| `metadata-export` | 173 MiB in the stack tests and the restores of the backups, in every mode and variant (CI, December 2026); 171 MiB in the same (30 November 2026); 151 MiB in a restore of the backups, with the packages of the dbt project (CI, amd64, 20 October 2026; 128 MiB on a Mac before them) | CI, December 2026 | 384 MiB, since December 2026 |
| `marts-init` | 184 MiB at the first start, which builds the views of the marts with what they read on a new warehouse, 414 nodes of dbt in 25 seconds (179 MiB in such a build that failed); 170 MiB when it builds the views of the marts alone, at a later start | Mac, 10 November 2026 | 384 MiB |
| `metabase-init` | 22 MiB | CI, 30 November 2026 | 128 MiB, the minimum |
| `demo-init` | 24 MiB | CI, amd64, 6 and 7 December 2026 | 128 MiB, the minimum |

Until 13 November 2026 the worker took the limit of the scheduler of the LocalExecutor, `AIRFLOW_TASKS_MEMORY`, from the service of `compose.yaml` that it extends. At its peak of that day, 1,175 MiB in a run of the transform of the demo, it had 105 MiB of those 1,280 MiB left for a load beside the transform, and the formula gives it 1,536 MiB. One setting of 1,536 MiB for both would take the limits of the default variant in server mode to 7,808 MiB, past its budget of 7,680 MiB (below), so the worker has a setting of its own, `AIRFLOW_WORKER_MEMORY`, and the scheduler of the LocalExecutor kept 1,280 MiB, which the formula gave its peaks of the same day, until its peak of 1,032 MiB of 30 November 2026 raised it to 1,408 MiB. The peak of the worker of 1,260 MiB of 8 December 2026 raised its own limit to 1,664 MiB.

A restore runs inside the memory limit of the database that it restores ([`restore`](command-line.md#restore)). With the demo data, whose dumps are 1.3 MB, the restore of `metabase` into the running stack took `platform-db` to 154 MiB and `warehouse-db` to 50 MiB, and the restore of all three databases on empty volumes took them to 138 MiB and 49 MiB (Mac, 11 October 2026). In CI on amd64 on 11 October 2026, the restore of Metabase into the running stack took `platform-db` to 251 MiB and `warehouse-db` to 61 MiB, and the restore on empty volumes took them to 134 MiB and 54 MiB; on the Hetzner CAX21 on the same day, 227 MiB and 52 MiB, and 131 MiB and 48 MiB. The restore of all three databases on empty volumes took 91 seconds there. All of them are below the limits of 512 MiB and 384 MiB. A restore of a warehouse of several GB takes more memory in `warehouse-db`: raise `WAREHOUSE_DB_MEMORY` before it.

`warehouse-db` compiles no query with JIT: `db-init` sets `jit = off` on the database `warehouse` on every start. The tests of the intermediate models of dbt read views over views, and with JIT the code compiled for each of them took more memory than the test itself. On the Mac on 16 October 2026, with the history of the demo platforms, the six tests of `int_fx_rates__filled`, four at a time as dbt runs them, took `warehouse-db` to about 510 MiB with JIT, past its limit of 256 MiB, and to 160 MiB without it. Without JIT, a whole run of the transform of the model, 82 of 82 tasks in 140 seconds, still took it to 239 MiB, close to that limit. Its limit is 384 MiB since 19 October 2026, by the formula above: the stack tests in CI, with a task of `dbt build` for each node, took it to 305 MiB of it the same day, which the formula keeps at 384 MiB. Since November 2026 the staging models of the facts read the newest load of each account and day (ADR-0038), a join that each of them adds: on the Mac on 4 November 2026, each test of `int_fx_rates__filled` as a view held 37 MiB in its backend with one load of the history in raw, against 32 to 33 MiB before, and 43 MiB with four, so four at a time took `warehouse-db` past its limit, and the kernel stopped a backend. `int_fx_rates__filled` was a table from then on, as the statistics of ad groups and of ads were: each of its tests held about 1 MiB, and whole runs of the transform with five to eight loads of the history in raw peaked at 174 to 184 MiB of anonymous memory in the container, beside 147 MiB of shared memory. The core of v0.5 brought the tasks of its checks, dimensions and versions, and in November 2026 the second run of the stack tests on `main`, whose tests of the transform load the history again, took `warehouse-db` to its limit, and the kernel stopped a backend or the background writer: no run accepted a load then, so raw held every load of the history since the first start, as it no longer does since the acceptance and the cleanup of the raw layer ([ADR-0046](../adr/0046-pin-the-loads-before-the-transform-and-accept-them-before-the-cleanup.md)). The largest backends were those of the tests of `int_ad_stats__unioned`, then a view, which each computed the statistics of every platform again, four at a time. On the laptop with the Intel Core i5-3230M on 9 November 2026, with ten loads of the history in raw, about as many as that second run reads, the test of a missing day, which reads the model twice in one statement, held 76 MiB of memory of its own, against 48 MiB with one load, and the four tests at once took the container to 365 MiB, 209 MiB of it anonymous beside 147 MiB of shared memory, with 19 MiB of page cache left; on a Mac with 17 loads, the kernel stopped one of them. `int_ad_stats__unioned` was a table from then until v0.5.0: with the same ten loads, a run of the transform peaked at 257 MiB in `memory_report.py` and 263 MiB in samples of the cgroup, with at most 59 MiB of anonymous memory, and its largest backend, the build of `int_ad_stats_ad__unioned`, held 51 MiB. Part of a peak of `warehouse-db` in `docker stats` is the active page cache of the files of the database, which the kernel takes back before it stops a process: 50 MiB of that peak of 263 MiB, while the memory that stays, anonymous, shared and of the kernel, peaked at 214 MiB with the table, against 317 to 364 MiB with the view. In v0.5 the marts are views over the core, and the rates are `core.fx_rates_daily`, with none of those models.

A load reaches `warehouse-db` by `COPY` since November 2026 ([ADR-0038](../adr/0038-load-by-copy-and-write-the-core-by-whole-days.md)), which reads a file row by row, so the size of a file no longer counts. On the Mac on 1 November 2026, from an empty volume and with its limit of 384 MiB, the history of the demo, 228,295 rows in 26 seconds, took `warehouse-db` to 131 MiB in `docker stats`, and the largest backend of `loader` to 3.5 MiB of memory of its own. As statements of `INSERT`, in files of 5,000 rows, the same rows had taken 34 seconds, 166 MiB and 47.9 MiB.

The settings of PostgreSQL of `warehouse-db` follow its limit, so that the server fits it ([ADR-0040](../adr/0040-size-the-stack-by-profiles-and-derive-the-settings-of-postgresql.md); [Configuration](configuration.md#the-settings-of-postgresql-of-the-warehouse) has the table): `shared_buffers` is a quarter of the limit, at least 128 MB, and `effective_cache_size` two thirds of it, as the page cache of the files of the database counts in the limit of the container and never grows past it; `work_mem` is the limit divided by 192, from 4 to 32 MB, `maintenance_work_mem` the limit divided by 12, from 64 to 512 MB, and `autovacuum_work_mem` half of that; autovacuum has two workers below 1 GiB and three from there, a query no parallel worker below 1 GiB, one below 16 GiB and two from there, and the `/dev/shm` of the container, which the parallel workers of a query share, is a sixth of the limit, from 64 MB to 1 GB. The worst case of these values fits the limit, which a unit test checks for 384 MiB, 1.5 GiB, 3 GiB and 16 GiB: `shared_buffers`, about 26 MiB of the other shared memory (the buffers of the WAL, the locks and the rest), for each active query a backend of 2 MiB that holds up to twice `work_mem`, for a hash, and the same for each of its parallel workers, one `maintenance_work_mem` for the build of an index, and `autovacuum_work_mem` for each worker of autovacuum, with the eight active queries of one business below 1 GiB and the 20 of an agency from there. For 384 MiB that is 128 + 26 + 8 × (2 + 2 × 4) + 64 + 2 × 32, about 360 MiB, and the rest of the limit stays for the page cache; for 3 GiB it is about 2,800 MiB of 3,072. A value set in `.env` goes before the formula and out of this sum.

Each variant has a budget for the sum of its limits, so that on the recommended memory every service at its limit at the same time fits what Docker reports ([ADR-0022](../adr/0022-budget-the-memory-by-variant-and-mode.md)): 7,680 MiB, 8 GB, for the default variant, and 11,776 MiB, 12 GB, for the CeleryExecutor variant. The services that run all the time count at their limits. The one-shot jobs count with the largest group of them that can run at the same time ([ADR-0048](../adr/0048-count-the-one-shot-jobs-that-can-run-at-the-same-time.md)): Compose starts a service that waits for a job to complete only once the job has ended, so two jobs of which one waits for the other, directly or through other services, never run at once. Today that group is two jobs of 384 MiB, 768 MiB of the 1,536 MiB of the six jobs: `airflow-init` with `marts-init`, or `airflow-init` with `metadata-export`. `db-init` comes before `airflow-init` and `marts-init`, `metadata-export` before `marts-init`, `metabase-init` after `marts-init` and `metadata-export`, and `demo-init` after every other job. Until December 2026 `marts-init` waited for `db-init` alone, and the group was `airflow-init`, `marts-init` and `metadata-export`, 1,024 MiB with the limit of 256 MiB of `metadata-export`; `marts-init` now waits for `metadata-export` too, which it needs nothing of, so that the limit of 384 MiB of `metadata-export` and the larger limits of `airflow-apiserver` and of the scheduler of the LocalExecutor fit the budget. The path of Metabase, `metabase-init` after Metabase, `metadata-export` and `marts-init`, waits for no job of Airflow, so in server mode a failed `airflow-init` leaves the dashboards reachable. In the stack tests of 30 November 2026 this order would have made a first start, which waits for Metabase to become healthy, at most 0.2 seconds longer, and a later start, with Metabase running, 11 seconds longer on average and at most 15, about the time of `metadata-export`. The limits then add up to 7,552 MiB in the default variant in local mode, with the 384 MiB of the container `ai`, which leaves 128 MiB, and to 8,704 MiB in the CeleryExecutor variant, which leaves 3,072 MiB. Server mode runs no container `ai` and adds the proxy and the backups, 256 MiB each: 7,680 MiB in the default variant, its whole budget, and 8,832 MiB in the CeleryExecutor variant, which leaves 2,944 MiB. The default variant reaches its budget in server mode since December 2026, when the limit of `airflow-dag-processor` went from 640 to 768 MiB, so a limit that grows there needs room first: other limits lowered from new measurements by the same formula, a one-shot job that waits for another, or another budget by an ADR that supersedes ADR-0022. A unit test reads what each service waits for from `compose.yaml` and checks the sum for the defaults of both variants, in local and in server mode.

On the minimum of 6 GB, 5,632 MiB as Docker reports it, the limits do not keep the services apart: in local mode, the limits of the services of the default variant that run all the time add up to 6,784 MiB with the container `ai`, more than that, so services that reach their limits at the same time can still run the whole machine out of memory. What holds there is that the highest measured peaks of the services of the default variant add up to at most 5,400 MiB with the 266 MiB of the container `ai`, which fits. In server mode, with the proxy and the backup service, the limits add up to 6,912 MiB and the highest peaks, with the 77 MiB of the proxy and the 66 MiB of the backup service, to at most 5,277 MiB, which fits as well. For the CeleryExecutor variant, 12 GB of memory for Docker is recommended, and 6 GB stays the minimum, as for the default variant.

## Measured memory

The newest measurements of every service, with the versions that `main` pins in December 2026, are in [CI, the stack tests of 30 November 2026](#ci-the-stack-tests-of-30-november-2026) and [CI, the stack tests from 30 November to 12 December 2026](#ci-the-stack-tests-from-30-november-to-12-december-2026), at the end of this section. The tables of the Mac and of the Hetzner CAX21 before it are older: those of the Mac were measured on 8 October 2026, with Airflow 3.3.2, Metabase 0.64.1, PostgreSQL 18.6 and Valkey 9.1.2 and with the default limits, on a Mac with Apple Silicon (arm64) in Docker Desktop 4.93.0 (Docker Engine 29.8.1, Docker Compose 5.5.1), with 7,935 MiB of memory and 4 CPUs as Docker reports them. Each variant started from empty volumes (first start), then ran the stack tests, then stood idle for 10 minutes. Every peak stays below its limit, and no process was killed and no container restarted.

These tables were measured with the limits of 8 October 2026; the limits of `airflow-scheduler`, in both variants, of `airflow-worker`, of `airflow-apiserver` and of `metadata-export` have grown since, as the table above says.

The peaks of `airflow-dag-processor` and `airflow-triggerer` in these tables, and in those of 11 October 2026 below, include the health checks of the two services of that time, which ran `airflow jobs check` every 30 seconds: it starts Airflow in the container, which took about 146 MiB and more than a second of CPU each time. Since 12 October 2026 the check reads the metadata database without Airflow, in about 25 MiB and 0.03 seconds of CPU. On the same Mac, idle for 10 minutes before and after that change, the peak of `airflow-dag-processor` went from 423 to 388 MiB and that of `airflow-triggerer` from 440 to 335 MiB. The limits stay as they are until new measurements in CI. Those of `airflow-triggerer` came: in the 54 tables of the 12 runs of the Stack workflow on main from 12 to 19 October 2026, on amd64 and arm64, in both variants and in local and server mode, its peak was 306 to 344 MiB, and 372 MiB since its start, so its limit is 512 MiB since 19 October 2026, which makes room for that of `warehouse-db`. Those of `airflow-dag-processor` came on 21 October 2026: in the 93 tables of the 32 runs of the Stack workflow from 13 to 21 October 2026, on amd64 and arm64, in both variants and in local and server mode, it peaked at 416 MiB at most while it still ran `dbt ls`, and at 379 MiB since it renders the transform DAG from the manifest of dbt, in a restore of the backups on empty volumes, and 368 MiB in the stack tests. No process was stopped at a limit and no container restarted in any of the tables. Its limit is 512 MiB since 21 October 2026; with its page cache, it reached 507 MiB since its start, which the kernel takes back before it stops a process.

The same holds for `airflow-worker` with the CeleryExecutor. In v0.1.5 and before, its health check ran `celery inspect ping` with the Celery app of Airflow every 30 seconds, which starts Airflow in the container too. The memory of a health check counts toward the limit of its container, so the peaks of `airflow-worker` on this page can include one that ran during the tasks. The check now pings the worker through the broker with Celery alone, without Airflow, and still fails when the worker does not answer within 5 seconds. On the same Mac on 14 October 2026, with the CeleryExecutor:

- In 10 runs of each in the worker, the old check took 1.22 to 1.41 seconds of CPU, reached 144 MiB, and raised the memory of the container by 120 MiB while it ran. The new check took 0.16 to 0.20 seconds of CPU, reached 39 MiB, and raised it by 27 MiB.
- Idle for 10 minutes, the worker used 4.6 % of a CPU with the old check and 1.0 % with the new one.
- Over the stack tests, the worker peaked at 918 MiB with the old check, and at 949 and 896 MiB in two runs with the new one. These peaks come from the tasks. A check adds to them only when it runs at the same moment as the peak.

On 13 October 2026 the transform DAG moved from `dbt ls` to a manifest of the dbt project, and its tasks of dbt to a pool of two ([ADR-0027](../adr/0027-load-the-dbt-project-into-cosmos-from-a-manifest.md)). On the same Mac, with the demo project of two models, a stack of v0.1.5 moved to that change and then ran the stack tests, in the default variant and with the CeleryExecutor. `airflow-dag-processor` no longer starts `dbt ls`: it parsed the transform DAG in 0.08 to 0.27 seconds, where `dbt ls` had taken 1.3 to 2.8, and, idle for 10 minutes, peaked at 242 MiB in the default variant and 330 MiB with the CeleryExecutor, against the 388 MiB of 12 October 2026 above; its highest peak was 342 MiB, in the stack tests with the CeleryExecutor. A successful run of the transform took 8 to 13 seconds instead of 17, with a median task of dbt of 1.7 to 2.6 seconds instead of 3.3; the four tasks of the demo form one chain, so one ran at a time. In the stack tests, the container of the tasks peaked at 617 MiB (`airflow-scheduler`, default variant) and 883 MiB (`airflow-worker`, CeleryExecutor); across all these measurements, `airflow-triggerer` peaked at 341 MiB and `warehouse-db` at 78 MiB. `metadata-export`, which now also copies the manifest, peaked at 114 to 117 MiB, and at 131 MiB with its page cache. Every peak is below its limit, and the limits stay as they are.

CI measures the stack in the same way in every run of the stack tests, on the GitHub-hosted runners `ubuntu-24.04` (amd64) and `ubuntu-24.04-arm` (arm64), and adds the table to the summary of each job of the Stack workflow. On a push to `main`, in the weekly run and in a manual one, each job of local mode with the demo and of server mode runs one of the three parts of the stack tests (`tests/stack/parts.py`) on a stack of its own, so the peak of a service in all the stack tests of a combination is the highest in the tables of its three parts. On a pull request each job runs a share of the files ([ADR-0052](../adr/0052-run-each-stack-test-once-on-a-pull-request.md)), so its table shows the peaks of that share only. As of October 2026, the tables with the limits on this page come from the Mac; the CI peaks in the table of the limits above come from runs without limits, except those of `airflow-triggerer`, the tasks and the Celery scheduler, which come from runs with the limits of October 2026; those of `warehouse-db` and `airflow-triggerer` come from runs with their limits of 19 October 2026, and those of 13 to 21 October 2026 from runs with the limits of their time. Those of 13 November 2026 come from runs with the limits of that day.

"Since start" counts the page cache too, most of which the kernel takes back before it stops a process, so it can come close to a limit without harm. Without limits, `platform-db` reached 389 MiB since its start, most of it page cache, which was more than its earlier limit of 384 MiB; with the limit, the kernel keeps less page cache for it. With that limit, the stack tests of 11 October 2026 showed 384 MiB since the start and a peak of 321 MiB, which is why the limit is 512 MiB now.

### Mac arm64, local, first start (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 314 MiB | 367 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 402 MiB | 515 MiB | 0 | 0 |
| airflow-init | 384 MiB | 185 MiB | n/a | n/a | 0 |
| airflow-scheduler | 1152 MiB | 514 MiB | 584 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 390 MiB | 456 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | 20 MiB | n/a | n/a | 0 |
| metabase | 2176 MiB | 1308 MiB | 1312 MiB | 0 | 0 |
| metabase-init | 128 MiB | 19 MiB | n/a | n/a | 0 |
| metadata-export | 256 MiB | 72 MiB | n/a | n/a | 0 |
| platform-db | 384 MiB | 149 MiB | 235 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 45 MiB | 99 MiB | 0 | 0 |
| **Running services, total** | **5888 MiB** | **3123 MiB** | | | |

### Mac arm64, local, the stack tests (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 323 MiB | 399 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 500 MiB | 554 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 1152 MiB | 629 MiB | 682 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 424 MiB | 457 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1322 MiB | 1333 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 384 MiB | 155 MiB | 258 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 53 MiB | 107 MiB | 0 | 0 |
| **Running services, total** | **5888 MiB** | **3406 MiB** | | | |

### Mac arm64, local, idle (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 333 MiB | 399 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 404 MiB | 554 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 1152 MiB | 419 MiB | 682 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 424 MiB | 457 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1333 MiB | 1340 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 384 MiB | 160 MiB | 272 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 50 MiB | 119 MiB | 0 | 0 |
| **Running services, total** | **5888 MiB** | **3122 MiB** | | | |

### Mac arm64, celery, first start (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 319 MiB | 371 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 424 MiB | 484 MiB | 0 | 0 |
| airflow-init | 384 MiB | 185 MiB | n/a | n/a | 0 |
| airflow-scheduler | 512 MiB | 305 MiB | 349 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 364 MiB | 399 MiB | 0 | 0 |
| airflow-worker | 1152 MiB | 741 MiB | 848 MiB | 0 | 0 |
| broker | 256 MiB | 40 MiB | 41 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | 20 MiB | n/a | n/a | 0 |
| metabase | 2176 MiB | 1299 MiB | 1307 MiB | 0 | 0 |
| metabase-init | 128 MiB | 19 MiB | n/a | n/a | 0 |
| metadata-export | 256 MiB | 123 MiB | n/a | n/a | 0 |
| platform-db | 384 MiB | 150 MiB | 236 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 46 MiB | 99 MiB | 0 | 0 |
| **Running services, total** | **6656 MiB** | **3688 MiB** | | | |

### Mac arm64, celery, the stack tests (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 334 MiB | 401 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 398 MiB | 535 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 512 MiB | 391 MiB | 451 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 438 MiB | 471 MiB | 0 | 0 |
| airflow-worker | 1152 MiB | 870 MiB | 1050 MiB | 0 | 0 |
| broker | 256 MiB | 35 MiB | 43 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1314 MiB | 1321 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 384 MiB | 156 MiB | 261 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 51 MiB | 102 MiB | 0 | 0 |
| **Running services, total** | **6656 MiB** | **3987 MiB** | | | |

### Mac arm64, celery, idle (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 335 MiB | 401 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 419 MiB | 535 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 512 MiB | 318 MiB | 451 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 439 MiB | 472 MiB | 0 | 0 |
| airflow-worker | 1152 MiB | 688 MiB | 1050 MiB | 0 | 0 |
| broker | 256 MiB | 39 MiB | 43 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1320 MiB | 1324 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 384 MiB | 161 MiB | 273 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 54 MiB | 123 MiB | 0 | 0 |
| **Running services, total** | **6656 MiB** | **3772 MiB** | | | |

On 11 October 2026 the stack also ran in server mode on a Hetzner Cloud CAX21, the reference server of the project (arm64, 4 vCPUs, 8 GB; Ubuntu 26.04, Docker Engine 29.9.0, Docker Compose 5.6.0, 7,720 MiB of memory as Docker reports it, no swap), set up as [Deploy on a server](../how-to/deploy-on-a-server.md) says, with a certificate of Let's Encrypt and the default limits of that day. It ran the stack tests, with the memory report around them: the pytest summary of that run was lost, and a repeat run passed (519 passed and 9 skipped, the skips being the CeleryExecutor variant and the opt-in restore tests). It then stood idle for 10 minutes. Every peak stays below its limit, and no process was killed and no container restarted.

### Hetzner CAX21 arm64, server mode, the stack tests (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 339 MiB | 383 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 435 MiB | 591 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 1280 MiB | 707 MiB | 774 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 431 MiB | 469 MiB | 0 | 0 |
| backup | 256 MiB | 6 MiB | 23 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1445 MiB | 1671 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 512 MiB | 245 MiB | 290 MiB | 0 | 0 |
| proxy | 256 MiB | 31 MiB | 37 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 62 MiB | 100 MiB | 0 | 0 |
| **Running services, total** | **6656 MiB** | **3702 MiB** | | | |

### Hetzner CAX21 arm64, server mode, idle (aarch64)

| Service | Limit | Peak | Since start | OOM kills | Restarts |
|---|---:|---:|---:|---:|---:|
| airflow-apiserver | 512 MiB | 339 MiB | 383 MiB | 0 | 0 |
| airflow-dag-processor | 768 MiB | 529 MiB | 615 MiB | 0 | 0 |
| airflow-init | 384 MiB | n/a | n/a | n/a | 0 |
| airflow-scheduler | 1280 MiB | 455 MiB | 774 MiB | 0 | 0 |
| airflow-triggerer | 640 MiB | 432 MiB | 469 MiB | 0 | 0 |
| backup | 256 MiB | 5 MiB | 23 MiB | 0 | 0 |
| db-init | 128 MiB | n/a | n/a | n/a | 0 |
| demo-init | 128 MiB | n/a | n/a | n/a | 0 |
| metabase | 2176 MiB | 1451 MiB | 1671 MiB | 0 | 0 |
| metabase-init | 128 MiB | n/a | n/a | n/a | 0 |
| metadata-export | 256 MiB | n/a | n/a | n/a | 0 |
| platform-db | 512 MiB | 258 MiB | 290 MiB | 0 | 0 |
| proxy | 256 MiB | 30 MiB | 37 MiB | 0 | 0 |
| warehouse-db | 256 MiB | 64 MiB | 100 MiB | 0 | 0 |
| **Running services, total** | **6656 MiB** | **3562 MiB** | | | |

### CI, the stack tests of 30 November 2026

Run [46438973818](https://github.com/agoranomos/agoranomos/actions/runs/46438973818) of the Stack workflow, the weekly run on `main` of 30 November 2026, at commit `428967b`, with Airflow 3.4.0, Metabase 0.64.9.1, PostgreSQL 18.6 and Valkey 9.2.0 (9.2.1 since 3 December 2026, 9.2.2 since 13 December 2026), and with the limits of this page. Its 19 jobs of the stack ran the stack tests in local mode with the LocalExecutor and with the CeleryExecutor and in server mode, each on amd64 and on arm64 in three parts, and in local mode without the demo on amd64, and wrote 30 tables, with those of the restores in server mode and of the short cycle of the demo. Each peak is the highest of a service in the tables of its mode or variant; "Since start" is the highest in all of them, and n/a marks a service that does not run there or that no sample caught. No process was stopped at a limit and no container restarted.

| Service | Limit | Peak, local mode | Peak, server mode | Peak, CeleryExecutor | Since start |
|---|---:|---:|---:|---:|---:|
| ai | 384 MiB | 85 MiB | n/a | 85 MiB | 89 MiB |
| airflow-apiserver | 512 MiB | 426 MiB | 434 MiB | 445 MiB | 512 MiB |
| airflow-dag-processor | 640 MiB | 433 MiB | 429 MiB | 451 MiB | 546 MiB |
| airflow-init | 384 MiB | 195 MiB | 204 MiB | 225 MiB | n/a |
| airflow-scheduler, LocalExecutor | 1280 MiB | 1029 MiB | 1032 MiB | n/a | 1280 MiB |
| airflow-scheduler, CeleryExecutor | 640 MiB | n/a | n/a | 434 MiB | 477 MiB |
| airflow-triggerer | 512 MiB | 260 MiB | 260 MiB | 271 MiB | 316 MiB |
| airflow-worker | 1536 MiB | n/a | n/a | 1223 MiB | 1536 MiB |
| backup | 256 MiB | n/a | 14 MiB | n/a | 26 MiB |
| broker | 256 MiB | n/a | n/a | 9 MiB | 9 MiB |
| db-init | 128 MiB | 3 MiB | n/a | 2 MiB | n/a |
| demo-init | 128 MiB | 22 MiB | 23 MiB | 23 MiB | n/a |
| marts-init | 384 MiB | 180 MiB | 179 MiB | 181 MiB | n/a |
| metabase | 2176 MiB | 1408 MiB | 1468 MiB | 1468 MiB | 1564 MiB |
| metabase-init | 128 MiB | 22 MiB | 22 MiB | 22 MiB | n/a |
| metadata-export | 256 MiB | 171 MiB | 171 MiB | 170 MiB | n/a |
| platform-db | 512 MiB | 220 MiB | 224 MiB | 234 MiB | 367 MiB |
| proxy | 256 MiB | n/a | 16 MiB | n/a | 19 MiB |
| warehouse-db | 384 MiB | 224 MiB | 223 MiB | 211 MiB | 384 MiB |

Three services peaked above the highest peak from which their limit was set ([Memory limits](#memory-limits)): `airflow-apiserver` at 445 MiB, against 377 MiB, the scheduler of the LocalExecutor at 1,032 MiB, against 976 MiB, and `airflow-worker` at 1,223 MiB, against 1,175 MiB. "Since start" reached the limit of the scheduler of the LocalExecutor, of `airflow-worker`, of `airflow-apiserver` and of `warehouse-db`, which counts the page cache that the kernel takes back before it stops a process. By the formula, the first two of the three peaks raise the limit of `airflow-apiserver` to 640 MiB and that of the scheduler of the LocalExecutor to 1,408 MiB, and `airflow-worker` keeps 1,536 MiB; `metadata-export`, at 171 MiB against 151 MiB, goes from 256 MiB to 384 MiB, so `marts-init` waits for it to keep the budget ([Memory limits](#memory-limits)). The column Limit gives the limits of the run. The 11 jobs of the stack that passed in the runs of the Stack workflow on `main` of 3 December 2026, which newer pushes cancelled before the other jobs ended, peaked above this table only in `metabase`, at 1,474 MiB, and `warehouse-db`, at 226 MiB, below the peaks from which their limits are set.

### CI, the stack tests from 30 November to 12 December 2026

The runs of the Stack workflow that passed from 30 November to 12 December 2026 and ran the stack: 12 on `main`, the weekly runs of 30 November and 7 December 2026 among them, and 61 of pull requests, with the jobs that passed in run [48865755463](https://github.com/agoranomos/agoranomos/actions/runs/48865755463) on `main` of 11 December 2026, whose other jobs failed on Docker Hub before their tables. Their 662 jobs of the stack wrote 1,091 tables, with Airflow 3.4.0, Metabase 0.64.9.1, PostgreSQL 18.6 and Valkey 9.2.0 to 9.2.2, and with the limits of their time: those of [the table of 30 November 2026](#ci-the-stack-tests-of-30-november-2026) until 3 December 2026, and then 640 MiB for `airflow-apiserver`, 1,408 MiB for the scheduler of the LocalExecutor and 384 MiB for `metadata-export`. A job of a pull request runs a share of the files ([ADR-0052](../adr/0052-run-each-stack-test-once-on-a-pull-request.md)), and one on `main` a part of them. Each peak is the highest of a service in the tables of the jobs of its mode or variant; "Since start" is the highest in all of them, and n/a marks a service that does not run there or that no sample caught. No process was stopped at a limit and no container restarted. The column Limit gives the defaults with the two limits that these peaks raise, below.

| Service | Limit | Peak, local mode | Peak, server mode | Peak, CeleryExecutor | Since start |
|---|---:|---:|---:|---:|---:|
| ai | 384 MiB | 89 MiB | n/a | 91 MiB | 93 MiB |
| airflow-apiserver | 640 MiB | 444 MiB | 439 MiB | 451 MiB | 512 MiB |
| airflow-dag-processor | 768 MiB | 525 MiB | 550 MiB | 478 MiB | 640 MiB |
| airflow-init | 384 MiB | 226 MiB | 206 MiB | 225 MiB | n/a |
| airflow-scheduler, LocalExecutor | 1408 MiB | 1048 MiB | 1050 MiB | n/a | 1408 MiB |
| airflow-scheduler, CeleryExecutor | 640 MiB | n/a | n/a | 435 MiB | 481 MiB |
| airflow-triggerer | 512 MiB | 260 MiB | 260 MiB | 271 MiB | 316 MiB |
| airflow-worker | 1664 MiB | n/a | n/a | 1260 MiB | 1536 MiB |
| backup | 256 MiB | n/a | 15 MiB | n/a | 28 MiB |
| broker | 256 MiB | n/a | n/a | 9 MiB | 12 MiB |
| db-init | 128 MiB | 4 MiB | 5 MiB | 3 MiB | n/a |
| demo-init | 128 MiB | 24 MiB | 24 MiB | 23 MiB | n/a |
| marts-init | 384 MiB | 184 MiB | 184 MiB | 182 MiB | n/a |
| metabase | 2176 MiB | 1563 MiB | 1532 MiB | 1530 MiB | 1639 MiB |
| metabase-init | 128 MiB | 22 MiB | 22 MiB | 22 MiB | n/a |
| metadata-export | 384 MiB | 173 MiB | 173 MiB | 173 MiB | n/a |
| platform-db | 512 MiB | 237 MiB | 236 MiB | 251 MiB | 376 MiB |
| proxy | 256 MiB | n/a | 18 MiB | n/a | 22 MiB |
| warehouse-db | 384 MiB | 236 MiB | 233 MiB | 235 MiB | 385 MiB |

Two services peaked high enough that the formula raises their limits ([Memory limits](#memory-limits)): `airflow-dag-processor` at 550 MiB of its 640 MiB, in server mode on arm64 in the weekly run [47839085912](https://github.com/agoranomos/agoranomos/actions/runs/47839085912) of 7 December 2026, which gives 768 MiB, and `airflow-worker` at 1,260 MiB of its 1,536 MiB, on arm64 in run [47985553869](https://github.com/agoranomos/agoranomos/actions/runs/47985553869) on `main` of 8 December 2026, which gives 1,664 MiB. The other peaks above those of the table of the limits, of `airflow-apiserver`, of both schedulers and of four one-shot jobs, leave their limits as they are by the formula, and so does `metabase`, at 1,563 MiB. "Since start" reached the limits of the DAG processor, of the worker, of the scheduler of the LocalExecutor and of `airflow-apiserver`, at 512 MiB before 3 December 2026, which counts the page cache that the kernel takes back before it stops a process; for `warehouse-db` it read 385 MiB in 16 tables, as `memory.peak` of its cgroup counts it, with no process stopped.

## When a service reaches its limit

A task that writes 4 GiB of memory, more than the limit of the service that runs the tasks, ran on the same Mac with the default limits, on 8 October 2026:

- With the CeleryExecutor, the kernel stopped the task process in `airflow-worker`. The task failed within a second, and its log in Airflow says `Process terminated by signal. Likely out of memory error (OOM).`, with the signal `-9` (`SIGKILL`). The worker went on.
- With the LocalExecutor, the same happened in `airflow-scheduler`, in each of five runs: the task failed within a second, and the scheduler went on.
- Each time, the other services went on, and `agoranomos_selfcheck` succeeded right after.

The kernel stopped the task first because agoranomos makes each task process the first that the kernel stops at the memory limit, on a host with Yama (below). A plugin of Airflow in the image, `airflow/plugins/agoranomos_oom.py`, writes 1000, the highest value, to `/proc/self/oom_score_adj` of each task process as the task starts, and the child processes of the task, such as dbt, inherit it. The scheduler, the worker and the other services keep 0, except two children of the scheduler that go between the tasks and the scheduler (below). Without the plugin, the kernel stops the process that uses the most memory, and with the LocalExecutor that can be the scheduler itself, as Airflow's documentation warns ([ADR-0015](../adr/0015-run-localexecutor-by-default.md)): in one of two such runs before the plugin, it did. Docker restarted the container, and the task stayed running in Airflow until the new scheduler reset it as orphaned five minutes later and ran it again, as a second try although the task had no retries.

The plugin works only on a host whose kernel restricts ptrace with Yama, such as Ubuntu, which is the usual case on a server. Airflow marks the process of each task so that the other processes of its user cannot read its memory, and for such a process the kernel gives the files of the process in `/proc` to root. So for the write the plugin lifts that mark for the time of two system calls and puts it back, before any code of the DAG runs, and only where Yama keeps the other processes of the user out: `/proc/sys/kernel/yama/ptrace_scope` reads 1, 2 or 3, and a process that is not an ancestor of the task cannot open its memory in the meantime. Docker Desktop on macOS has no Yama: its kernel has no such file (checked on 9 October 2026), and the same may hold for Docker Desktop on Windows. On a host without Yama, the plugin leaves the task as it is and writes one line to the log of the task, which says that the task keeps its place at the memory limit. There the kernel can still stop the scheduler, as it did before the plugin: write tasks that are safe to run twice, and run heavy tasks on the CeleryExecutor ([Run the tasks on a separate worker](../how-to/run-locally.md#run-the-tasks-on-a-separate-worker)).

The five runs with the LocalExecutor above were made on a Mac, with a version of the plugin that lifted the mark on every host, before it was limited to hosts with Yama. On that Mac the plugin now leaves the task as it is. On 11 October 2026 the runs were repeated on an Ubuntu server, where the plugin acts: a Hetzner CAX21 (arm64, 8 GB) with Ubuntu 26.04 and Linux 7.0, Docker Engine 29.9.0 and Docker Compose 5.6.0, in server mode with the default limits. The kernel stopped the task each time, but in 5 of 39 runs it then stopped the scheduler too, a few milliseconds later, and Docker restarted the container; the task ran again when the new scheduler reset it as orphaned, five minutes later. With `AIRFLOW_PARALLELISM=2`, it happened in 2 of 10 of these runs.

The cause is in the kernel. Since Linux 7.0 ([commit a72f73c4dd9b](https://github.com/torvalds/linux/commit/a72f73c4dd9b)), the kernel no longer sees a process that it has stopped once the process starts to exit. So while the task still frees its memory, which took up to a tenth of a second in these runs, the container stays at its limit, and a process that asks for memory then makes the kernel stop a second one: the largest of those that keep 0, which is the scheduler. In the runs where the log of the kernel tells which process it was, it was an `airflow` command that `docker compose exec` had just started in the container, but any process of the container can be one.

So on a host with Yama, the plugin also ranks two children of the scheduler between the tasks and the scheduler: serve-logs at 800 and the health check of the scheduler at 700. The kernel stops them before the scheduler, and the stack works without them: the API server reads the log of a finished task from the volume of the logs that the Airflow containers share, and asks serve-logs only for the log of a task that runs. Without the health check, `./agoranomos status` shows `airflow-scheduler` as unhealthy, and the tasks go on, but the next `./agoranomos up` stops on it, naming the scheduler: `up` waits for a healthy scheduler and does not restart a container that runs. The scheduler starts each of them once, so they cover the first two such rounds in its life, and a third one restarts the scheduler, as before. To get them back, run `docker compose restart airflow-scheduler` in the checkout when no task runs, since a restart of the scheduler runs its tasks again. The LocalExecutor workers keep 0, like the scheduler: an idle worker that the kernel stops while it holds the lock of the queue from which the workers take their tasks leaves the other workers waiting for that lock, and no task runs until the scheduler restarts, as a run on the same server showed. In 48 runs with these ranks, the kernel stopped a second process 5 times: serve-logs 3 times, the health check once, and the scheduler once, after both had been stopped. `agoranomos_selfcheck` succeeded after each series of runs.

The plugin does not help when the scheduler itself goes over its limit, or restarts for another reason. As of Airflow 3.4.1 (December 2026), a restart of the scheduler runs again every task that was running in it, whatever its retries, so every task has to be safe to run twice, as the tasks of the demo are. With the CeleryExecutor, the scheduler has a container of its own, so a task at its limit cannot stop it, and a restart of the scheduler does not run the tasks of the worker again: on the Celery stand of the project, on 3 December 2026, the new scheduler adopted the two tasks that ran on the worker, which ended at their first try. A restart of the worker gives the tasks that run on it a minute before Docker kills the container, where Docker's default is 10 seconds, and a task that needs more is killed, stays running in Airflow until the scheduler fails it for want of a heartbeat, five minutes later, and is not run again unless it has retries. A task also failed when the API server, through which it reports to Airflow, was away for more than about 7 seconds while the task called it, as when the API server restarted at its limit of 512 MiB on that stand, which is likely but was not confirmed in the log of the kernel, and came back after 15.5 seconds ([ADR-0015](../adr/0015-run-localexecutor-by-default.md)). A task now tries each call for longer, from 7 seconds to about 2 minutes, and on that stand the tasks that ended while the API server did not answer for 67 seconds still recorded their success ([Configuration](configuration.md#settings-fixed-in-composeyaml)).

The memory report shows such a kill in the column OOM kills and a restart in Restarts, `docker inspect` of the container says `"OOMKilled": true`, and the stack test `test_no_service_ran_out_of_memory_or_restarted` fails.

When it happens to a service that runs all the time, raise its limit in `.env`, for a task `AIRFLOW_TASKS_MEMORY` with the LocalExecutor and `AIRFLOW_WORKER_MEMORY` with the CeleryExecutor, and run `./agoranomos up` ([Configuration](configuration.md#memory-limits)). With the LocalExecutor, up to `AIRFLOW_PARALLELISM` tasks run in the scheduler at the same time, and with the CeleryExecutor up to `AIRFLOW_WORKER_CONCURRENCY` in the worker, 4 by default each: raise the limit with them, and for pipelines heavier than the demo. Each limit that you raise needs memory on the machine as well ([Memory limits](#memory-limits)).

The one-shot setup jobs have their limits fixed in `compose.yaml`, with no setting in `.env`. A job that reaches its limit usually exits with the code 137, and its log ends without an error of its own, or is empty. A job that does its work in a child process can exit with another code and say so in its log instead: `metadata-export`, for example, reports that `dbt ls` exited with -9, the signal that the kernel sends at the limit. When other services wait for the job, such as for `airflow-init`, `docker compose up` stops first and names it: `service "airflow-init" didn't complete successfully: exit 137`. Otherwise `up` names it and adds that exit code 137 means that it was killed, most often because it reached its memory limit ([Command line](command-line.md#up)). `./agoranomos status` shows such a job as `Exited (137)`, and `docker inspect` says `"OOMKilled": true`. Then raise its `mem_limit` and `memswap_limit` in `compose.yaml`, both to the same value, run `./agoranomos up`, and report it in an issue, so that its limit grows in agoranomos too.

## How to measure

`scripts/memory_report.py` samples every container of the stack while a command runs, about twice a second, and prints a table: the limit of each service, its highest sample (the memory of the container without the page cache that the kernel can take back), its highest use since the container started (from its cgroup, page cache included), and how many of its processes the kernel killed at the limit. In the root of the checkout, with the stack running:

```bash
uv run python scripts/memory_report.py --title "Local, the stack tests" -- uv run pytest tests/stack
uv run python scripts/memory_report.py --title "Local, idle" --seconds 600
```

CI does the same in every run of the stack tests, and adds the table to the summary of the job.

In the table, `n/a` means that there is nothing to read: a one-shot job that has exited, or a machine without cgroup v2. `unread` means that `docker inspect` or `docker exec` failed for that container, for example because it stopped while the table was made, as a container that the kernel stopped at its limit can: the rest of the table still comes out, and when the limit of a running service is `unread`, so is the total of the limits. A line of `docker stats` that cannot be read is left out, and a note under the table says how many were, such as `1 line of docker stats could not be read and was left out.` The peaks then come from fewer samples, so they can be a little lower than the real ones.

To measure a profile, start a stack without the demo, `COMPOSE_PROFILES=core` in `.env`, with the limits of the profile, and build the model and start it again as the job without the demo of the workflow Stack does, so that Metabase shows the marts and the dashboard Advertising. Then write the synthetic data and measure, in the root of the checkout:

```bash
uv run python tests/stack/synthetic.py generate agency        # or limit; --days for another period
AGORANOMOS_PROFILE=agency AGORANOMOS_PROFILE_REPORT=profile.md \
    uv run python scripts/memory_report.py --title "Agency, Metabase" \
    -- uv run pytest tests/stack/test_profile.py -m "not transform"
AGORANOMOS_PROFILE=agency uv run python scripts/memory_report.py --title "Agency, the transform" \
    -- uv run pytest tests/stack/test_profile.py -m transform -k "not short_cycle and not whole_load"
AGORANOMOS_PROFILE=agency uv run python scripts/memory_report.py --title "Agency, the short cycle" \
    -- uv run pytest tests/stack/test_profile.py -m transform -k short_cycle
AGORANOMOS_PROFILE=agency uv run python scripts/memory_report.py --title "Agency, the lists" \
    -- uv run pytest tests/stack/test_profile.py -m transform -k whole_load
uv run python tests/stack/synthetic.py remove
```

The tests append their tables to the file of `AGORANOMOS_PROFILE_REPORT`. The test of the cards fails when the median of a card is above 2 seconds, the threshold of [ADR-0037](../adr/0037-serve-the-marts-as-views-over-the-core.md). The cache of Metabase is off while the cards run, and back to its policy after. The run of the transform gives every account the client of the settings of the model, and the test gives the synthetic accounts theirs back. The test of the short cycle first gives the rates of the profile the days through tomorrow in UTC, as the model carries no synthetic rate over the current day, and `remove` deletes them with the others. It loads yesterday of the two accounts of `demo_search` and runs the transform, then loads their current day as the short cycle of the demo does and times the run of the transform that reads it alone, with the cards of the tab Overview one after another before it and while it runs; the two accounts stay in the core, which `remove` leaves. The test of the lists gives the journal of the loads the accepted loads that the maintenance keeps for every synthetic account, one of the kind `window` a day back to 13 months and one of the kind `intraday` every 3 hours over 14 days on Google Ads and `demo_search`, and runs the transform with no load beside it; then it writes a whole load of every ad platform in raw, as a connector or the demo writes it, with the lists of the accounts, campaigns, ad groups and ads of every synthetic account and a window of the day before the period, on which the core holds no statistics, so that the run writes no fact, and which gets a synthetic rate, as the test of G3 asks for one on every day of a window, and runs the transform twice, the first time as the first run that sees these lists and the second with the same lists again, as a daily load gives them. Before the second run it pins that load as the pin does, builds `stg_loads__newest_lists` with dbt as the run builds it after its pin, and reads each view of staging that reads the lists by `EXPLAIN ANALYZE`, as `transformer`. It takes the time of each node of dbt from the records of elementary, a model with its tests, and fails when a list reads fewer rows than the load wrote or an account goes to quarantine. `remove` deletes the rows of the whole loads in raw too, and leaves the tables of raw that it made, empty. With the demo, the stack test of the short cycle, `tests/stack/test_demo_intraday.py`, times the run of a cycle with the daily load of `demo_search` beside it, samples the memory of each container while it runs, and measures the bytes that elementary adds to `ops`; it runs the cycle by hand, so it needs `AGORANOMOS_INTRADAY_HOURS=0` in `.env`, as the workflow Stack sets, and skips otherwise. `remove` deletes every row that the generator wrote, and the partitions that it made. The workflow Profile does all of this but the removal on a runner of GitHub, which it then throws away, every Wednesday, and by hand with a profile and a number of days, and adds the tables to the summary of its job (`.github/workflows/profile.yml`).
