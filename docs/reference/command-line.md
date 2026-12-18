# Command line

`./agoranomos`, in the root of the checkout, sets up, checks and runs the stack ([ADR-0014](../adr/0014-start-the-stack-with-one-script.md)). It needs Docker and the standard tools of macOS, Linux or WSL2, and it works from any directory, because it finds the checkout from its own path.

```bash
./agoranomos <command> [options]
```

It exits with 0 when the command succeeds and with 1 when it fails, and it prints errors and warnings to standard error. `up`, `preflight`, `status` and `restore` exit with other codes for some failures ([Exit codes](#exit-codes)), `metadata diff` and `ai diff` have exit codes of their own ([`metadata`](#metadata)), and `update` has one more and passes on the code of `up` ([`update`](#update)). With `--json`, `up`, `status` and `preflight` print their result as one JSON document, for an agent or a script ([Output for agents](#output-for-agents)).

## `init`

Creates `.env` from `.env.example` if there is none, readable only by its owner (mode 600). It then adds every setting that `.env.example` has and `.env` lacks, which is how a new release brings new settings, and generates every secret that is empty. It never changes a value that is set, so running it again changes nothing. A `.env` from before the levels of AI access in Metabase gets the level `off`, and not the `build` of a new installation, and `init` says how to turn AI access on ([Configuration](configuration.md#ai-access-in-metabase)). It puts the user ID and the group ID of the person who runs it into `AGORANOMOS_UID` and `AGORANOMOS_GID`, where they are `auto`, and creates the backups folder, open to its owner only ([ADR-0020](../adr/0020-back-up-the-databases-every-day.md)). It also creates the extensions folder with its `dags`, `metadata` and `model` subfolders ([ADR-0013](../adr/0013-keep-extensions-apart-from-the-base-package.md)). [Configuration](configuration.md) describes the settings.

`./agoranomos init --server <domain>` also turns server mode on ([ADR-0019](../adr/0019-open-only-metabase-in-server-mode.md)): it sets `AGORANOMOS_SITE_URL=https://<domain>`, adds the `server` and `ops` profiles to `COMPOSE_PROFILES`, and, where they are not set, sets `AGORANOMOS_IPV6=true` (IPv6 on the network of the stack, [ADR-0023](../adr/0023-give-the-network-of-the-stack-ipv6.md)), `METABASE_PASSWORD_COMPLEXITY=strong-enough` and `METABASE_SESSION_TIMEOUT` to 24 hours ([Configuration](configuration.md#server-mode)). The domain is the name alone, such as `bi.example.com`, and its A record, and its AAAA record if it has one, must point at the server before `up` can get a certificate. For a name that Let's Encrypt issues no certificate for, such as one under `.localhost`, it adds a hint to set `AGORANOMOS_TLS=internal` for a test. It also says that a Metabase set up before this release keeps its public links, which are on by default, and to check Admin > Settings > Public sharing ([Configuration](configuration.md#public-links)). Running it again changes nothing, also in a `.env` that you edited: it writes a line only when its value changes. A plain `init`, which `up` runs, adds `AGORANOMOS_IPV6=true` to a `.env` that lists the `server` profile and lacks the setting, and says so.

## `preflight`

Checks that this machine can run the stack. Each problem is reported with what to do about it:

| Check | Stops when | Warns when |
|---|---|---|
| Docker Engine | it is missing, not running, or older than 25.0 | — |
| Docker Engine, in server mode | it is older than 28.0.0 | — |
| `AGORANOMOS_IPV6` in `.env` | it is neither `true` nor `false`, or it is `true` and Docker Engine is older than 27.0.1 | — |
| Docker Compose | the plugin is missing or older than 2.24 | it is 2.37 or 2.38, or older than 5.4 with the containerd image store |
| CPU architecture | it is neither arm64 nor x86-64 with x86-64-v2 | — |
| Memory available to Docker | below 6 GB | below 8 GB, and below 12 GB with the CeleryExecutor variant |
| CPUs available to Docker | fewer than 2 | fewer than 4 |
| Free disk for Docker (Linux) | below 10 GB | below 20 GB |
| Ports `AIRFLOW_PORT` and `METABASE_PORT` | a port is in use and the stack is not running | — |
| Ports 80 and 443, in server mode | a port is in use and the stack is not running | — |
| The site, in server mode | `AGORANOMOS_SITE_URL` is not `https://` and a domain name, `AGORANOMOS_TLS` is neither `acme` nor `internal`, or with `acme` the name cannot get a certificate of Let's Encrypt, such as `agoranomos.localhost` | — |
| The folders of `AGORANOMOS_BACKUP_DIR` and `AGORANOMOS_EXTENSIONS_DIR` | a value is not an absolute path and does not start with `./`, `../` or `~/` (`~/` is your home folder): Compose would read it as the name of a volume | — |
| The backups, with the `ops` profile | `AGORANOMOS_UID` is 0 (or all zeros), `AGORANOMOS_UID` or `AGORANOMOS_GID` is not a number, a `BACKUP_KEEP_*` setting is not a whole number, `BACKUP_KEEP_DAILY` is 0 (or all zeros), or, on Linux, the backups folder exists and belongs to another user than `AGORANOMOS_UID`: the service runs as that user and cannot write into a folder of mode 700 that another user owns | On macOS, the backups folder belongs to another user than `AGORANOMOS_UID` (Docker Desktop maps the owner of a shared folder, so the service can write there) |
| The time of the backup, `BACKUP_TIME` and `BACKUP_TZ` in `.env`, in every mode | `BACKUP_TIME` is not `HH:MM`, or `BACKUP_TZ` is not a time zone of the machine: the backup service of the `ops` profile would stop at its start, and the DAGs of the short cycle of the current day, which keep their runs an hour from the backup in every mode, would not import | — |
| Server mode without the `ops` profile | — | `COMPOSE_PROFILES` lists `server` and not `ops`: the stack runs without backups, and `./agoranomos init --server <domain>` turns them on |
| `METABASE_ADMIN_PASSWORD` in `.env`, with `METABASE_PASSWORD_COMPLEXITY=strong-enough` | it is set and has fewer than 15 characters: a new Metabase would refuse it at the first start, and for one that is set up already, `metabase-init` never changes the password of its admin, so first change it in Metabase (Account settings) to at least 15 characters (with the stack stopped, `docker compose up -d metabase` in this folder starts Metabase alone, with the databases it needs and without the proxy, at `127.0.0.1` on `METABASE_PORT`, which on a server you reach through an SSH tunnel), then put the same value in `.env` | — |
| `METABASE_SESSION_KEY` in `.env` | it has fewer than 16 characters, with which Metabase does not start | — |
| `METABASE_SCAN_TIME` in `.env` | it is not a whole hour as `HH:00`: Metabase starts a daily scan at the start of an hour | — |
| AI access in Metabase, `METABASE_AI_*` and `METABASE_MCP*` in `.env` | the level is not one that this release offers, the default level is not a level from `answers` up or is higher than the level, or the switches do not follow the level: `./agoranomos ai set` sets them right ([`ai`](#ai)) | — |
| The MCP servers of the warehouse and of Airflow, `WAREHOUSE_MCP`, `AIRFLOW_MCP` and the `ai` profile in `.env` | a switch is not `true` or `false`, server mode lists `ai` or has a switch on, or `ai` is listed while both switches are off: `./agoranomos ai warehouse\|airflow on\|off` sets them right ([`ai`](#ai)) | — |
| The rates, `AGORANOMOS_RATES_SOURCE` and `AGORANOMOS_REPORTING_CURRENCY` in `.env` | the source is not `auto`, `bank_of_italy`, `nbk` or `ecb`, or the reporting currency is not one that its sources give: EUR or a currency of the ECB with `ecb`, a currency of the Bank of Italy or of the National Bank of Kazakhstan otherwise | — |
| `GOOGLE_ADS_LOGIN_CUSTOMER_ID` in `.env` | it is neither empty nor the ten digits of a manager account, without hyphens | — |
| `GOOGLE_ADS_SERVICE_ACCOUNT_KEY` and `GA4_SERVICE_ACCOUNT_KEY` in `.env` | the key is neither empty, nor base64 on one line with its padding, as [`google-ads connect`](#google-ads) and [`ga4 connect`](#ga4) write it, nor JSON from `{` to `}`; the message never shows it | — |
| Meta, `META_ADS_*` in `.env` | the token or the App Secret is not one word of printable ASCII without spaces, quotes or angle brackets, the App ID is not digits, the App ID and the App Secret do not come together, or they come without the token | — |
| TikTok, `TIKTOK_ADS_ACCESS_TOKEN` in `.env` | the token holds a space, a quote, a `$`, a `#`, a backslash, a backtick, an angle bracket or a character outside ASCII | — |
| `AGORANOMOS_INTRADAY_HOURS` in `.env` | it is not 0, 1, 2, 3, 4, 6, 8, 12 or 24 | — |
| The settings of PostgreSQL of the warehouse, `WAREHOUSE_DB_*` in `.env` but `WAREHOUSE_DB_MEMORY` | a value that is set is not a number with a unit such as `MB`, `GB` or `min` where the setting takes one, or, for `WAREHOUSE_DB_SHM_SIZE`, not a memory size with `m` or `g`: the server would not start on it ([Configuration](configuration.md#the-settings-of-postgresql-of-the-warehouse)) | — |
| Each `*_MEMORY` setting in `.env` | it is not empty and not a number with the unit `k`, `m` or `g`, in either case, such as `2048m` or `2g`: Compose would read a number alone as bytes; or it is smaller than 6 MiB, the smallest memory limit that Docker accepts | — |
| A comment after an empty value in `.env` | a setting has a space or a tab and then `#` after its `=`, as in `KEY= # note`: Compose trims the blanks and reads `# note` as the value, a secret or the session key of Metabase among them; a `#` right after the `=`, as in `KEY=#abc`, is a value and no problem | — |

A Docker Compose that is 2.37 or 2.38, or older than 5.4 with the containerd image store, does not keep track of the image that `./agoranomos up` builds for Airflow ([docker/compose#13047](https://github.com/docker/compose/issues/13047), [docker/compose#13636](https://github.com/docker/compose/issues/13636)). The Airflow containers then restart at every start, or get an updated image only at the next one. The stack works, so preflight only warns: update Docker Compose to 5.4 or newer.

Ports are checked with `ss`, `netstat` and `lsof`, whichever of them are installed: a port counts as in use when any of them lists a listener on it. Without any of them, preflight warns that it cannot check the ports.

Docker reports a little less memory than its VM or machine has, so a machine or VM with 8 GB passes without a warning for the default variant, and one with 12 GB for the CeleryExecutor variant. Preflight takes the CeleryExecutor variant to be the one whose `COMPOSE_FILE` lists `compose.celery.yaml`.

`--force` turns the stops on memory, CPUs and disk into warnings. Use it only if you accept that the stack may run slowly or fail.

When it stops, on Docker or on a problem of the table, it exits with 3, and with 2 on an option that it does not take ([Exit codes](#exit-codes)). `--json` prints the result as a JSON document, with the number of problems and what Docker reported ([Output for agents](#output-for-agents)).

## `up`

Prints [the banner](#the-banner), runs `init` and `preflight`, stops the stack first, once, when the network that exists lacks the label of `AGORANOMOS_IPV6` or has another value or the other IPv6 setting, which every existing stack meets at the first `up` after the release that added the label; before the stop it builds and pulls the images and, with `AGORANOMOS_IPV6=true`, makes a test network with IPv6 and removes it, so that a failure of one of them leaves the stack running ([Configuration](configuration.md#server-mode)), starts the stack with `docker compose up --detach`, and waits until every long-running service is healthy and every one-shot setup job has finished. Before that `docker compose up`, it starts the two databases, or finds them running, and compares the migrations of the core of the checkout with those that the warehouse has applied, as `status` does ([Configuration](configuration.md#the-migrations-of-the-core)): when some wait and the warehouse holds data, a table outside the schemas of PostgreSQL, it says so and takes a backup by hand as [`backup`](#backup) does, whose manifest names them, before `db-init` applies them ([ADR-0044](../adr/0044-keep-the-core-for-good-and-change-it-by-migrations.md)). A new warehouse has applied none, holds no data and gets no backup. When the backup fails, or the warehouse cannot say what it has applied or whether it holds data, `up` stops before `db-init` runs, with the databases running and the rest of the stack as it was, and says why; the next `up` takes the backup again. When no migration waits, it asks the warehouse nothing more ([Back up and restore](../how-to/back-up-and-restore.md#the-backup-before-a-migration-of-the-core)). Among the jobs, `metadata-export` exports the metadata of the dbt project, and `metabase-init` applies it to the marts in Metabase ([`metadata`](#metadata)); `metadata-export` also writes the manifest of the project, from which Cosmos renders the transform DAG, so the scheduler and the DAG processor of Airflow, and with the CeleryExecutor the worker, start after it ([Configuration](configuration.md#settings-fixed-in-composeyaml)). When dbt cannot read the project, `metadata-export` fails with the error of dbt in its log, and `up` stops. After `db-init`, `marts-init` builds the views of the marts again as `transformer`, and computes the rates of the core in a new reporting currency, and `metabase-init` starts after it, so that Metabase describes the views of the release ([Configuration](configuration.md#the-views-of-the-marts)); when dbt fails there, `up` names `marts-init`, and `./agoranomos logs marts-init` shows the lines of dbt. It builds the Airflow image from `airflow/Dockerfile` first: the first start downloads the base image, the Python packages, from PyPI and GitHub, and the packages of the dbt project, through hub.getdbt.com, and takes a few minutes, and later starts take the image from the cache of Docker in seconds. With the `demo` profile, it also waits for the one-shot `demo-init` job, which runs the demo pipeline on the first start, the history of the demo and the transform that follows it, and creates the demo dashboard. It waits at most 15 minutes, and up to 40 minutes from the start of the wait while `demo-init` is the only job that has not ended, as its first run of the transform can take more than ten minutes on a slow machine; `AGORANOMOS_WAIT_TIMEOUT` and `AGORANOMOS_DEMO_WAIT_TIMEOUT` change the two ([Variables of the shell](configuration.md#variables-of-the-shell)). It stops early when a service fails, naming it and the command that shows its logs; when the service exited with the code 137, the line adds that it was killed, most often because it reached its memory limit ([System requirements](system-requirements.md#when-a-service-reaches-its-limit)). A one-shot job that other services wait for, such as `airflow-init`, stops `docker compose up` itself when it fails, and the line of Docker Compose names it, such as `service "airflow-init" didn't complete successfully: exit 137`. When the stack is up, it prints the addresses of Airflow and Metabase, and that [`credentials`](#credentials) shows how to sign in, and it ends with a line about the MCP servers of the warehouse and of Airflow, which says which of them are on, and one about AI access in Metabase ([`ai`](#ai)), which says how to turn it on while it is off, and above `off` names the groups of the setup and how many people each has. Before these lines it shows the warnings of `marts-init`, such as the days whose rates the core cannot give in a new reporting currency, which the next load of the rates takes again ([The data model](data-model.md#the-rates)), and the warnings about AI access, such as a subscription that sends outside Metabase or an admin account that holds a token of an OAuth client, which do not stop the start ([Configuration](configuration.md#ai-access-in-metabase)). At `off` it deletes every OAuth client of Metabase, with its tokens, also when the demo failed, and says how many; when it cannot, it says so after the stack is up and exits with 5. In server mode it prints the site, and Airflow on `127.0.0.1` of the server with the SSH command of the tunnel; with `AGORANOMOS_TLS=acme` it then checks, for about a minute, that the site answers with a certificate that the machine trusts, and warns when it does not: the A record of the domain does not point at the server yet, the ports 80 and 443 are closed, or `AGORANOMOS_ACME_CA` is the staging directory. Caddy waits longer and longer between its tries for a certificate; after a fix of the A record or of the firewall, `docker compose restart proxy` makes it try again at once. A `backup` service that is unhealthy, because it has no good backup in the last 26 hours, or that is restarting or has exited, does not stop the wait either: `up` warns, names `./agoranomos logs backup`, and goes on. A failed `demo-init` alone does not stop the wait, because the rest of the stack works without the demo: `up` names it and the command that shows its logs, waits until the rest of the stack is up, prints the addresses, says that the stack is up and the demo is not ready, and exits with 5. Running it again on a running stack keeps the data and the secrets; it runs the one-shot setup jobs again, which is how a changed password reaches PostgreSQL and Metabase. It waits only for the services of the profiles in `COMPOSE_PROFILES`: the container that a service of another profile left behind, such as `demo-init` after you set `COMPOSE_PROFILES=core`, does not count, and `status` still shows it; `down` with that profile on removes it. The exceptions are the proxy of server mode, the `backup` service and the container `ai`: after `preflight`, `up` stops and removes a `proxy` container that server mode left behind when `server` is out of `COMPOSE_PROFILES`, a `backup` container when `ops` is out, and an `ai` container when `ai` is out, and says so, because Compose leaves them running, the old Caddy would go on serving Metabase on ports 80 and 443 with the rules of local mode, the old service would go on taking backups, and the old container would go on holding the passwords of its servers. The volume `caddy-data`, with the certificates, and the backups stay. `--force` is passed to `preflight`.

It exits with 3 when `preflight` stops, with 4 when the stack did not start, because `docker compose up` failed, a service failed or the wait ran out, and with 5 when the stack is up but the demo is not ready or the OAuth clients are not deleted ([Exit codes](#exit-codes)). It reads nothing from its standard input and asks nothing, so an agent or a script runs it as a person does. `--json` prints the result as a JSON document, with the services as the last look of the wait found them and the addresses of Airflow and Metabase ([Output for agents](#output-for-agents)).

## `update`

`./agoranomos update <tag>` updates the checkout to the release of that tag and starts it. Without a tag, on a branch that follows a remote branch, such as `main`, it moves the branch forward to that remote branch, as `git pull --ff-only` does. The services of Airflow, the worker of the CeleryExecutor among them, mount the DAGs, the dbt project and the extensions folder from the checkout, the container `ai` the files of `ai/`, and `backup` the file `postgres/backup.sh`. Between a `git checkout` and `up` they would run the files of the new release with the images of the old one, against a core without the migrations of the new release ([#504](https://github.com/agoranomos/agoranomos/issues/504)). `update` stops them first, and starts them again with the new release.

Before it changes anything, it checks the following, and stops with a line that says what to do:

- `.env` exists, and the checkout is the root of a git clone without changes to tracked files. Untracked and ignored files do not count, such as `.env`, the extensions folder and the backups folder, and `update` never touches them.
- It runs `git fetch --tags`. When that fails, it warns and goes on with the tags and branches that the checkout has.
- The tag exists, or the branch follows a remote branch and has no commits that the remote branch lacks.
- The tag or the remote branch is ahead of the checkout: the commit of the checkout is among its ancestors. `update` only goes forward, as an earlier release stops on the migrations of the core that a later one applied. To go back from an upgrade, restore the backup that you took before it ([Go back from an upgrade](../how-to/back-up-and-restore.md#go-back-from-an-upgrade)).
- git can move the checkout. An untracked file in the place of a file of the release would stop it, and `git read-tree -n` makes the move without writing anything, so `update` names that file.
- While `platform-db` runs, no DAG run is running in Airflow, and none is queued for a DAG that is not paused. The stop of the scheduler stops the tasks that it runs with the LocalExecutor, and the stop of the worker those that still run a minute later. `update` lists up to five of these runs. With `--stop-runs` it stops them with the services, after a warning that names them: a task that runs then stops, and its run can fail. A run that a schedule starts in the moment between this look and the stop stops too.

Then it stops, with `docker compose stop`, the services of `COMPOSE_PROFILES` and `COMPOSE_FILE` that run all the time and mount files of the checkout or of the extensions folder: `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer`, `airflow-worker`, `ai` and `backup`. The databases, the broker of the CeleryExecutor, Metabase and, in server mode, the proxy keep running, so the dashboards stay up. The Airflow UI and the MCP servers of the warehouse and of Airflow are down until `up` starts them again. It moves the checkout to the tag, which leaves it on no branch, as `git checkout <tag>` does, or the branch forward, and runs the [`init`](#init) of the new release. When that `init` changes `.env`, by adding settings or generating secrets, `update` stops there with the services still stopped, so that you can look at the new settings before the release starts ([Update to a new release](../how-to/run-locally.md#update-to-a-new-release)), and says to run `./agoranomos up`, which starts them. `--yes` goes on to `up` without that stop. Otherwise it runs the [`up`](#up) of the new release, with `--force` if you gave it. That `up` takes the backup before the migrations of the core, builds the images and runs the setup jobs. The `init` and the `up` of the new release run as programs of their own, since the shell still runs the script of the release that you come from. With the `ops` profile, the `backup` service is stopped while `up` takes its backup before the migrations, so a container of its own takes it, and its manifest records the images of the new release ([The backup before a migration of the core](../how-to/back-up-and-restore.md#the-backup-before-a-migration-of-the-core)).

When something stops it after it has stopped the services, such as a failure of git or of `init`, or Ctrl-C, it says so and what to run. `./agoranomos update <tag>` again finds the checkout at the tag and goes on, and `./agoranomos up` starts the stack with the checkout as it is. The script of v0.7.0 and older has no `update`: run the one of the release that you update to, as [Update to a new release](../how-to/run-locally.md#update-to-a-new-release) shows.

| Option | What it does |
|---|---|
| `--force` | Passed to `up`, and so to `preflight`. |
| `--stop-runs` | Stops the services of Airflow while DAG runs are running or queued, with their tasks. |
| `--yes` | Goes on to `up` when `init` changed `.env`, without the stop for a look at the settings. |

| Exit code | When |
|---|---|
| 0 | The `up` of the new release succeeded. |
| 1 | `update` stopped on an error, before or after the stop of the services, as its last line says. |
| 10 | `init` changed `.env`, and `update` left the start of the new release to `up`, without `--yes`. |
| Other | The code of `up`, once `update` runs it. |

## `metadata`

`./agoranomos metadata diff` shows what the next `up` would change in the metadata of the marts in Metabase: the display names, descriptions and semantic types that the dbt project and the overrides of the deployment give the tables and fields of the marts ([Configuration](configuration.md#the-metadata-of-the-marts)). It runs `metabase-init` in a container of its own, which prints one line for each change, and changes nothing. It needs Metabase to be running, and it reads the export that the last `up` made: after a change to the dbt project, run `up` first, and run it first after an update that changes the network of the stack too: until then `metadata diff` exits with 2 and says so, since Compose cannot run it on the old network.

It exits with 0 when Metabase shows what the code says, with 1 when there is something to change, and with 2 when the check could not run, also when Docker Compose could not start its container, with one line that says why.

## `credentials`

Shows where to sign in to Airflow and Metabase and as whom: the address of each, with the ports of `.env`, the user name `admin` of Airflow, the email of the admin of Metabase (`AGORANOMOS_ADMIN_EMAIL`), and the settings of `.env` that hold the two passwords, `AIRFLOW_ADMIN_PASSWORD` and `METABASE_ADMIN_PASSWORD`. It never prints a password, so that none lands in the scrollback of a terminal, in a log or on a shared screen: open `.env`, which only you can read, or the password manager that keeps its copy. It needs `.env`, and it does not need the stack to run. In server mode it names the site of Metabase, `AGORANOMOS_SITE_URL`, and Airflow on `127.0.0.1` of the server, which you reach through an SSH tunnel, such as `ssh -L 8080:127.0.0.1:8080 <user>@<server>`.

## `ai`

Shows the AI access in Metabase ([ADR-0017](../adr/0017-set-ai-access-in-metabase-by-levels.md)), as [Configuration](configuration.md#ai-access-in-metabase) describes:

- the highest level that the deployment allows, `METABASE_AI_LEVEL`;
- the level that every account gets, `METABASE_AI_DEFAULT_LEVEL`;
- the two switches that follow the level, `METABASE_MCP` and `METABASE_MCP_SQL`;
- the levels that this release offers;
- in local mode, the MCP servers of the warehouse and of Airflow, each on or off, and their switches `WAREHOUSE_MCP` and `AIRFLOW_MCP`;
- above `off`, the groups of the setup and how many people each has, which Metabase knows: while Metabase does not run, it says that they show while it runs.

When the settings do not agree, it shows them, then exits with 1 and prints the line that `preflight` would print. It needs `.env`, and it does not need the stack to run.

`./agoranomos ai diff` shows what the next `up` would change in the permissions of the level: the groups and the collections that it would create, and each permission that it would set. It runs `metabase-init` in a container of its own, which prints one line for each change, and changes nothing; a group or a collection that it would create has no line of its permissions yet, and the `up` that creates it prints them. It needs Metabase to be running, and the settings to agree. It exits as [`metadata diff`](#metadata) does: with 0 when Metabase has the permissions of the level, with 1 when there is something to change, and with 2 when the check could not run.

`./agoranomos ai set <level> [--default <level>]` writes the level, the default level and the two switches that follow the level into `.env`, and `./agoranomos up` applies them. Without `--default`, the default level stays as it is, with two exceptions:

- one higher than the new level comes down to it, and `ai set` says so;
- a value that is not a level becomes `explore`, or the new level when that is not `off`.

It refuses a word that is not a level, and a level that this release does not offer, and says why: this release offers `off`, `answers`, `explore` and `build`. It writes a line only when its value changes.
`ai set off` also deletes every OAuth client of the MCP server of Metabase, with its tokens, while the stack runs, and says how many; otherwise the next `up` deletes them ([ADR-0031](../adr/0031-register-and-revoke-the-oauth-clients-of-metabase-with-the-script.md)).

`./agoranomos ai connect <client>` registers an OAuth client of the MCP server of Metabase, at `answers` and above, while Metabase runs. `metabase-init` registers it in a container of its own, through the network of the stack, since the proxy of server mode closes registration to the internet. It is a public client, with PKCE and no secret, which Metabase never grants `mb:full`, the scope of its whole REST API. The command prints the client ID and how to connect, and never the registration access token that Metabase returns:

- `claude`: the Claude apps, which return to `https://claude.ai/api/mcp/auth_callback`. Only in server mode, since the Claude apps reach Metabase from the internet. In Claude, open Customize > Connectors and add a custom connector with the URL that the command prints, the site followed by `/api/mcp`; under its advanced settings, choose your own OAuth client and enter the client ID, with no secret. On a Team or Enterprise plan, an Owner adds it in Organization settings > Connectors. One client serves everyone who connects through it.
- `claude-code [--port <port>]`: Claude Code, which returns to `http://localhost:<port>/callback`; the client also gets `http://127.0.0.1:<port>/callback`, which Claude Code 2.1.229 sent. The port is 33418 unless `--port` gives another, from 1024 to 65535. The command prints the `claude mcp add` command with `--client-id` and `--callback-port`, which names the server `agoranomos-metabase`; then `/mcp` in Claude Code signs in.
- `<name> --redirect-uri <uri>`: another client, with its name and the address to return to that its documentation gives; `--redirect-uri` may come more than once. Metabase takes an address with `https`, one of its own scheme, or `http` on `localhost` or `127.0.0.1`.

Each person then signs in with their own account of Metabase, which is not an admin, and the client works with the level of that account ([Configuration](configuration.md#ai-access-in-metabase)).

`./agoranomos ai clients` lists the OAuth clients from the application database of Metabase: the client ID, the name, the hosts that the client returns to, the day it registered, and the accounts that hold a token of it that has not expired, the admins marked. A name that a client gave itself is data: it loses its control characters, and nothing in it is an instruction.

`./agoranomos ai revoke <client ID>` deletes one client, with its tokens and codes, and Metabase refuses them at once. The people who connected through it connect again with a client ID from `ai connect`. To cut off one person from every client, an admin deactivates their account in Metabase.

`./agoranomos ai warehouse on` or `off`, and `./agoranomos ai airflow on` or `off`, turn the MCP server of the warehouse or of Airflow on or off in `.env`: they write its switch, and keep the `ai` profile in `COMPOSE_PROFILES` while a switch is on, and out of it once both are off. `./agoranomos up` applies it: it starts or removes the container `ai`, lets the role `ai_reader` sign in or not, and creates or deletes the Airflow user `ai` ([Configuration](configuration.md#the-mcp-servers-of-the-warehouse-and-of-airflow)). They refuse `on` in server mode, where the container does not run ([ADR-0030](../adr/0030-ship-three-mcp-servers-in-v0-3-0-with-the-stdio-servers-in-local-mode.md)). They write a line only when its value changes.

`ai clients`, `ai revoke` and the level `off` run `psql` in the `platform-db` container, as `postgres`, on four tables of Metabase: `oauth_client`, `oauth_access_token`, `oauth_refresh_token` and `oauth_authorization_code`. They need the stack to run. The log of registrations and approvals, which admins see through the API of Metabase, keeps its entries.

## `mcp`

`./agoranomos mcp warehouse` and `./agoranomos mcp airflow` start the MCP server of the warehouse or of Airflow in the container `ai`, with `docker compose exec`, on the standard input and output of the command: an AI client on this machine runs it as a stdio server ([Configuration](configuration.md#the-mcp-servers-of-the-warehouse-and-of-airflow)). The command prints nothing on its standard output but what the server sends, and its messages and those of the server go to the standard error. It runs from any folder.

`.mcp.json` in the checkout gives Claude Code both servers, as `agoranomos-warehouse` and `agoranomos-airflow`; Claude Code asks once whether to use the servers of the project. For another client, give it the path of `./agoranomos` as the command and `mcp warehouse` or `mcp airflow` as its arguments. The MCP server of Metabase is not in `.mcp.json`, since its client ID belongs to each deployment: [`ai connect claude-code`](#ai) prints the command that adds it.

It refuses in server mode, while the switch of the server is off or `COMPOSE_PROFILES` does not list `ai`, and while the container `ai` does not run, and says what to do. It needs `.env`.

## `google-ads`

`./agoranomos google-ads connect <key file>` writes the key of the service account of Google Ads into `.env`, as `GOOGLE_ADS_SERVICE_ACCOUNT_KEY`, from the JSON file that Google Cloud made for it, and checks what the key reaches ([ADR-0032](../adr/0032-connect-google-ads-first-with-the-reference-rates-of-the-ecb.md), [Connect Google Ads](../how-to/connect-google-ads.md#4-put-the-accounts-and-the-key-into-the-settings)). It sends the file on the standard input of a command in the container of the Airflow scheduler, which reaches the internet, so the key is never an argument of a command, which other users of the machine could read. There the command checks that the file is the key of a service account, gets an access token for it with the scope of the Google Ads API, and asks the Google Ads API v26 one question, one operation of the quota: without `GOOGLE_ADS_LOGIN_CUSTOMER_ID`, the accounts that the service account is a user of (`customers:listAccessibleCustomers`); with it, the accounts below that manager account, which are no manager themselves (`customer_client`, through `googleAds:searchStream`). The manager account comes from `.env`, so set it before.

It then writes the key alone into `.env`, as base64 of the file on one line, which `.env` and Docker Compose take as it is, and says whether it replaced a key that was there. It shows how many accounts the key reaches, which accounts of `google_ads` in `extensions/model/clients.toml` it reaches, which of them it does not, whose loads would fail, and how many more it reaches that the file does not name, which the load leaves out: IDs and counts only. It never prints the key, nor a name or a message of Google, which are data. Run `./agoranomos up` after it, which gives the key to the container that runs the tasks, and delete the key file once you no longer need it.

It needs `.env` and a running stack. It refuses a file that it cannot read, a `GOOGLE_ADS_LOGIN_CUSTOMER_ID` that is not ten digits, and a file that is not the key of a service account, larger than 64 KiB, not JSON or without `client_email`, `private_key` or `token_uri`. When Google refuses the sign-in, it gives the code of OAuth, such as `invalid_grant`; when the Google Ads API refuses the question, its HTTP code and the names of its error codes, such as `403 PERMISSION_DENIED`; and it writes nothing.

## `ga4`

`./agoranomos ga4 connect <key file>` does the same for GA4: it writes the key of the service account into `.env`, as `GA4_SERVICE_ACCOUNT_KEY`, in the same form ([ADR-0054](../adr/0054-connect-ga4-with-a-service-account-of-the-deployment.md), [Connect GA4](../how-to/connect-ga4.md#4-put-the-properties-and-the-key-into-the-settings)). It gets an access token with the scope `analytics.readonly`, which the load asks for too, and asks the Google Analytics Admin API v1beta for the properties that the service account reaches (`accountSummaries.list`, every page), which also shows that the project has turned that API on. It compares them with the properties of `ga4` in `extensions/model/clients.toml`, as `google-ads connect` does with the accounts, and refuses and fails in the same cases. With the key of the service account of Google Ads, run both commands with the same file.

## `tiktok`

`./agoranomos tiktok connect` exchanges the `auth_code` of TikTok for the long-term token of the deployment and writes the token into `.env`, as `TIKTOK_ADS_ACCESS_TOKEN` ([ADR-0053](../adr/0053-connect-tiktok-with-an-app-of-the-deployment.md), [Connect TikTok](../how-to/connect-tiktok.md)). It asks for the app ID, the secret of the app and the `auth_code`, one after another, and on a terminal shows nothing that you paste; from a pipe it reads them as three lines. It sends them, on the standard input of a command in the container of the Airflow scheduler, which reaches the internet, to `POST /open_api/v1.3/oauth2/access_token/` once, as TikTok accepts a code once and for an hour at most. None of the three, nor the token, is ever an argument of a command, which other users of the machine could read, or printed.

It then writes the token alone into `.env`, and says whether it replaced one that was there; the app ID and the secret stay out of `.env`, as no load needs them. It shows how many advertisers the token reaches, which advertisers of `tiktok_ads` in `extensions/model/clients.toml` it reaches, which of them it does not, whose loads would fail, and how many more it reaches that the file does not name, which the load leaves out. Run `./agoranomos up` after it, which gives the token to the container that runs the tasks.

It needs `.env` and a running stack, and refuses a value of the wrong form before it sends anything: an app ID that is not digits, a secret with a space, or the whole address of the redirect in place of the `auth_code`. When TikTok refuses the code, it says why, with the code of TikTok, and writes nothing.

## `down`

Stops the stack and removes the containers of the services of the profiles in `COMPOSE_PROFILES`, and those of services that the Compose files no longer define. A container of a service whose profile is off stays, such as the one that `demo-init` left after you set `COMPOSE_PROFILES=core`: a `down` with `COMPOSE_PROFILES=core,demo` in `.env` removes it. The exceptions are the proxy of server mode, the `backup` service and the container `ai`: `down` first stops and removes a `proxy` container that server mode left behind when `server` is out of `COMPOSE_PROFILES`, a `backup` container when `ops` is out, and an `ai` container when `ai` is out, and says so, because the old Caddy would go on serving Metabase on ports 80 and 443; the volume `caddy-data` and the backups stay. The data stays in the Docker volumes, and the next `up` starts with it. To delete the data as well, run `docker compose down --volumes`: this cannot be undone.

## `backup`

Takes a backup of the databases now, with the extensions folder and the registry of the content of the package in Metabase, into the backups folder ([Configuration](configuration.md#backups)): in the `backup` service when it runs, and in a container of its own otherwise, such as in local mode. A service that was made before you changed `AGORANOMOS_BACKUP_DIR`, `AGORANOMOS_UID` or `AGORANOMOS_GID` and did not run `up` since still has the old folder or user, so `backup` says so and takes the backup in a container of its own, with the current ones: it goes into the folder that `.env` names now. The databases must run. It prints the name of the backup, such as `20261011T030012Z`, and its size, and it removes the scheduled backups that the retention no longer keeps. The backup that it takes stays until you delete it: the retention removes scheduled backups only. While another backup runs, such as the scheduled one, it waits for it, up to 10 minutes. It makes the backups folder first, open to its owner only, as `init` does, and stops on `AGORANOMOS_UID=0`, because the backups would belong to root, and on Linux when the folder belongs to another user than `AGORANOMOS_UID`, because the container could not write into it. Take the backup before you update the checkout with `git pull`, such as before an upgrade: a backup in a container of its own records the images of the checkout as they are when it runs, and the manifest of a backup that follows the update would name the new versions for the data of the old ones. [`up`](#up) takes a backup the same way, in the service or in a container of its own, before `db-init` applies migrations of the core that wait; its manifest also has the field `note`, which says why `up` took it, and `migrations`, which names them.

## `restore`

`./agoranomos restore <backup>` puts the databases back as a backup has them; `<backup>` is the name of its folder, such as `20261011T030012Z`, and `latest` names the last good backup, which `./agoranomos status` shows. `--only metabase`, or a list such as `--only warehouse,airflow`, restores some of them: give `--only` once, and each database once.

Before it asks or changes anything, it runs the checks of `preflight`, without `--force`: on a machine where `up` needs `--force`, because Docker has less memory or disk than the minimum, `restore` stops too, and its own `--force` is about the images only. On Linux it also stops when the backups folder belongs to another user than `AGORANOMOS_UID`, as `backup` does, and on `AGORANOMOS_UID=0`. It then checks the backup, in the running `backup` service when the `ops` profile is on and the service runs, and in a container of its own otherwise, as `AGORANOMOS_UID` either way (a service that was made before you changed `AGORANOMOS_BACKUP_DIR` or `AGORANOMOS_UID` and did not run `up` since still has the old folder or user, so `restore` says so and checks in a container of its own, with the current ones): every file against its SHA-256, and each dump that it restores read to its end. While a backup runs, the check waits for it, up to 10 minutes; and while the check runs, it holds a shared lock on the backups folder, so that a scheduled backup that comes due then fails and is tried again an hour later. It compares the images that the backup records with those of the checkout, for the databases that it restores: the major version of PostgreSQL, such as 18, and the tags of Airflow and Metabase. It stops when they differ, unless `--force`. On a terminal it then asks you to type `yes`, on standard error, so that you see it when the output goes to a file; elsewhere it needs `--yes`.

Only after the answer does it change anything: it stops and removes a `proxy` or `backup` container that a mode left behind, as `up` does, stops the whole stack first if the network that exists is not the one that `AGORANOMOS_IPV6` asks for, as `up` does, stops every service but the databases, runs `db-init` with `DB_INIT_MIGRATIONS=skip`, which sets up the roles and schemas and leaves the migrations of the core alone, restores each database inside its container with `pg_restore --clean --if-exists --create --exit-on-error`, runs `ANALYZE`, puts back the registry of the content of the package with the database of Metabase, in a container of its own of `metabase-init`, or warns when the backup has none or the copy fails, and starts the stack, whose `db-init` applies the migrations that the restored warehouse lacks, or stops on a warehouse that a newer release migrated ([Configuration](configuration.md#the-migrations-of-the-core)). So a backup that `up` took before a migration restores with the checkout of the release before it. The site is down while it runs. A refused restore, whether the check, the images or your answer refuses it, changes nothing.

It exits as `up` does when the checks of `preflight` stop it (3), when the stack does not start after the restore (4), or when it starts without the demo (5) ([Exit codes](#exit-codes)).

It needs the `.env` of the deployment that took the backup, and free disk for Docker of the size of the biggest dump, which it copies into the container of its database for the time of the restore. A restore runs inside the memory limit of the database: before you restore a warehouse of several GB, raise `WAREHOUSE_DB_MEMORY` ([Configuration](configuration.md#memory-limits)). A scheduled backup near the end of its retention can be removed between the check and the copy, so restore such a backup away from `BACKUP_TIME`, or copy the backup out of the backups folder by hand first. Do not take a backup by hand while a restore runs: it could dump a database that is half restored.

When a restore fails, or you interrupt it with Ctrl-C, after it stopped the services, it says which databases it restored and which not, that the services are stopped, and what to do: when no database was restored, `./agoranomos up` starts the stack again as it was; when a database may be incomplete, restore again before `up`. It removes the copy of the dump that it left in the container. When `pg_restore` says that the database is being accessed by other users, that database was not changed: stop what is connected and run `restore` again. It does not unpack the archive of the extensions folder.

To go back from an upgrade of Metabase, restore `--only metabase` from the backup that you took before it ([Configuration](configuration.md#back-up-metabase-before-an-upgrade)). When the same update also changed the Airflow image, which migrates the database of Airflow one way too, restore `--only metabase,airflow`, and when it brought migrations of the core, which `git diff --name-only --diff-filter=A <the commit that you came from> HEAD -- postgres/migrations` lists, add `warehouse`, as the `db-init` of the release that you go back to stops on them ([Go back from an upgrade](../how-to/back-up-and-restore.md#go-back-from-an-upgrade)). See whether it did before you return the checkout, while it is still at the new release: the command prints the old and the new `FROM` line when Airflow changed, and nothing otherwise.

```bash
git diff <the commit that you came from> HEAD -- airflow/Dockerfile | grep '^[-+]FROM'
./agoranomos restore <backup> --only metabase,airflow
```

## `status`

Shows the state and health of every service, including the one-shot setup jobs. Under the table it shows the memory limit of `warehouse-db` and the `shared_buffers` that follow it, or that `.env` sets ([Configuration](configuration.md#the-settings-of-postgresql-of-the-warehouse)), and, while the service runs, warns when the server has another `shared_buffers` than `.env` gives now, which the next `./agoranomos up` applies. Below that it shows the migrations of the core ([Configuration](configuration.md#the-migrations-of-the-core)): while `warehouse-db` runs, how many the warehouse has applied, the last of them with the time in UTC, and those of the checkout that wait for the next `up`, as in `Migrations of the core: 1 applied, the last 0001_create_schema_migrations on 2026-11-03 10:15 UTC; none waiting (ADR-0044).`, and it warns about a migration that the warehouse has applied and the checkout lacks, on which `db-init` stops; while it does not run, or does not answer, how many the checkout has. While `warehouse-db` runs, it then says how old the last rate of each source of the rates in the core is, one line for each, from the view `ops.ops_rates`, as in `Rates: the last rate of bank_of_italy into USD is of 2026-11-09, 1 business day ago (ADR-0042).`, with the DAG to unpause while the first source of `AGORANOMOS_RATES_SOURCE` has no rate in the core yet, and warns when one is more than 3 business days, Monday to Friday, with the DAG of that source, or that the core holds no rate before the first run of the transform, and when days of the facts have no rate into the reporting currency, as after a change of it, until the next load of the rates takes their history again ([The data model](data-model.md#the-rates)). For a source that the core takes no rate of for the newest day, as the ECB while the Bank of Italy serves every currency, it says so instead of warning, as the watcher sends no alert of it. While `extensions/model/rates.toml` has an entry, it says the last day that the file covers, as in `Rates: extensions/model/rates.toml gives rates up to 2026-11-30, which go before the sources of the rates on the days of its entries (ADR-0042).`, from the same view, and warns about the days of the facts off the file, on which the core holds a rate that the file no longer gives, as after an entry is removed, until the next load of their source takes their history again ([Give your own rates](configuration.md#give-your-own-rates)); it does not read the file itself. It then says when the last good backup was, lists the backups by hand with their size and age, and with the migrations of the core before which `up` took one, as in `20261103T101500Z: 2312 KiB, 0 days old, taken by up before the migrations of the core 0002_add_the_facts`, and warns when the last run failed, when the `backup` service is unhealthy, which means that it has no good backup in the last 26 hours, or, with the `ops` profile, when the last good backup is older than that. Without the `ops` profile it says how old the last good backup is and does not warn, as backups by hand come when you take them. It also prints the free space of the disk of the backups folder, which by default is the disk that holds the data of Docker.

`--json` prints the services and every line below the table as a JSON document instead, with the services of the profiles of `COMPOSE_PROFILES` marked ([Output for agents](#output-for-agents)). `status` exits with 0 while it can ask Docker Compose, whatever the state of the services.

## `logs`

Shows the last 200 lines of the logs of every service. With options or service names, passes them to `docker compose logs`, for example `./agoranomos logs -f warehouse-db` to follow one service, or `./agoranomos logs db-init` for a setup job.

## `help`

Prints the banner and lists the commands. `./agoranomos` without a command does the same.

## Output for agents

`./agoranomos up --json`, `./agoranomos status --json` and `./agoranomos preflight --json` print one JSON document on standard output when the command ends, whatever ends it, also an error or an interrupt, and nothing else there ([ADR-0063](../adr/0063-give-the-script-a-json-output-and-exit-codes-for-agents.md)). Warnings and errors also go to standard error, as without `--json`, and so does the output of Docker, while the lines that the command says to a person, the banner and the table of `status` are not printed: the document holds those lines as its messages. `--json` is never on without the option, also when standard output is not a terminal. The document is one line; `python3 -m json.tool` shows it indented.

Every document has these fields:

| Field | Type | What it holds |
|---|---|---|
| `format_version` | integer | `1`, the version of the shape of the document |
| `command` | string | `up`, `status` or `preflight` |
| `exit_code` | integer | The exit code of the command ([Exit codes](#exit-codes)) |
| `ok` | boolean | Whether `exit_code` is 0 |
| `release` | string or null | The version in `version.txt` of the checkout, such as `0.7.0` |
| `mode` | string | `local`, or `server` when `COMPOSE_PROFILES` lists `server` |
| `messages` | array | Each line that the command says to a person, in order, as `{"level": ..., "text": ...}`: `info` for a line of the command or of a tool that it runs, `warning` and `error` for the lines that start with `warning:` and `error:` on standard error, without that prefix |

And for some commands:

| Field | Commands | What it holds |
|---|---|---|
| `preflight` | `up`, `preflight` | `{"problems": ..., "docker": {"engine": ..., "compose": ..., "architecture": ..., "cpus": ..., "memory_mb": ...}}`: the number of problems, and the versions of Docker Engine and Docker Compose, the CPU architecture, the CPUs and the memory in MB that Docker reported. It is null when Docker is missing or does not answer, or when `up` stopped before `preflight` |
| `services` | `up`, `status` | Each container of the stack, as `docker compose ps --all` lists it: `name`, `state` (such as `running` or `exited`), `health` (`healthy`, `unhealthy`, `starting`, or null without a health check), `exit_code`, `ready` and `active`. `ready` is true for a one-shot job that exited with 0, and for a service that runs and is healthy or has no health check: what `up` waits for. `active` is true when the profile of the service is in `COMPOSE_PROFILES`, and false for a container that another profile left behind; null when Docker Compose could not list the services. In `up`, the containers as the last look of its wait found them, and null when it stopped before the wait |
| `addresses` | `up` | `{"airflow": ..., "metabase": ...}`, the addresses that `up` prints, once the stack is up; null otherwise. In server mode, Airflow is on `127.0.0.1` of the server |

```json
{"format_version":1,"command":"up","exit_code":0,"ok":true,"release":"0.7.0","mode":"local",
 "preflight":{"problems":0,"docker":{"engine":"29.0.0","compose":"5.6.0","architecture":"aarch64","cpus":8,"memory_mb":7838}},
 "services":[{"name":"warehouse-db","state":"running","health":"healthy","exit_code":0,"ready":true,"active":true}],
 "addresses":{"airflow":"http://127.0.0.1:8080","metabase":"http://127.0.0.1:3000"},
 "messages":[{"level":"info","text":"The stack is up. ./agoranomos status shows every service."}]}
```

The example is shortened and wrapped: `services` lists every container, and `messages` every line.

`format_version` changes only when a field is removed or renamed, or its type or meaning changes. A new field, a new message, a new value of a text field such as `state`, or an exit code for a new case keeps it: a program that reads the document ignores the fields that it does not know, and treats an exit code that it does not know as a failure. The texts of the messages change from release to release; read them, but do not compare them.

## Exit codes

| Code | Meaning | Commands |
|---|---|---|
| 0 | The command is done | every command |
| 1 | The command failed for a cause that has no code of its own; its error says which | every command |
| 2 | The call is wrong: an unknown command, or an option that the command does not take | an unknown command, `up`, `status` and `preflight` |
| 3 | `preflight` stopped: Docker is missing or does not answer, or the machine or `.env` has a problem that its table names | `preflight`, `up`, `restore`, `update` |
| 4 | The stack did not start: `docker compose up` failed, a service failed, or the wait ran out | `up`, `restore`, `update` |
| 5 | The stack is up, but not complete: the demo is not ready, or the OAuth clients of Metabase are not deleted at the level `off` | `up`, `restore`, `update` |
| 10 | `init` changed `.env`, and `update` left the start of the new release to `up`, without `--yes` | `update` |

`restore` also exits with 130, 143 or 129 when Ctrl-C, a `kill` or a dropped SSH session ends it, as do `up`, `status` and `preflight` with `--json`. `update` passes on the code of the `up` of the new release once it runs it, and exits with 130, 143 or 129 too when an interrupt ends it after it stopped the services ([`update`](#update)). `metadata diff` and `ai diff` keep their own codes, in which 2 means that the check could not run ([`metadata`](#metadata)). The other commands exit with 0 or 1.

## The banner

`up` and `help` start with the mark of the project and its name, and `up --json` without it:

```text
  ██
██  ██  agoranomos
        marketing bi, out of the box.
```

The mark is three cells that together read as the letter A, and the name is in lowercase. The cells are the Unicode full block (U+2588) in the plain text too, so a terminal or a log that does not use UTF-8 shows them wrongly.

### Colors

The text reads on a dark and on a light terminal. On a terminal, the top cell of the mark is bright amber, the only bright color, and it is a graphic, not text: on a white background it is a pale block. The two bottom cells and the name use the own text color of the terminal (the name in bold), so they show on any background, and the tagline is gray.

`./agoranomos` colors a few messages too, and changes no word of them. Their colors are darker shades of the colors of the project, chosen so that each keeps a contrast of at least 4.5 to 1 against both a black and a white background (in 24-bit color, by the WCAG formula):

| Color | Where |
|---|---|
| Green | In `up`, `restore` and `preflight`: `Preflight passed:`. In `up` and `restore`: `All services are healthy.` (`All services but the backup are healthy.` when the `backup` service is unhealthy) and `The stack is up.` |
| Gray | In `up`, the names `Airflow:` and `Metabase:` before their addresses |
| Amber | In `up`, the addresses of Airflow and Metabase. On standard error, the prefix `warning:` |
| Red-orange | On standard error, the prefix `error:` |

The colors are 24-bit when `COLORTERM` is `truecolor` or `24bit`. When `tput colors` reports 256 or more, they are entries of the 256-color palette that keep at least 4.5 to 1 against both backgrounds, so their hues drift: `error:` is a muted brick red. No entry of the palette has the hue of amber and 4.5 to 1 on both, so amber is the entry that comes closest, with 4.46 to 1 against black. On a terminal with 8 colors, they are its basic green, yellow and red, and dim for gray, which its theme sets for its own background.

Each stream gets colors only when it is itself a terminal. With `./agoranomos up > up.log`, the file has none, while an `error:` on the terminal still has its color, and with `./agoranomos up 2> up.err`, the file has none and the rest of the output still does. Neither stream gets any escape codes when `NO_COLOR` is set to a value that is not empty ([no-color.org](https://no-color.org/)) or when `TERM` is `dumb` or not set.

The plain text, when there are no colors, is the same text without escape codes, with the same full blocks and no ASCII look-alike for them: the colored output with its escape codes removed is the plain output.
