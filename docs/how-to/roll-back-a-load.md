# Roll back a bad load

A load that the core accepted replaces the days of its window in the facts, whole, by account and day ([ADR-0038](../adr/0038-load-by-copy-and-write-the-core-by-whole-days.md)). When a platform gave wrong numbers for those days, as after an error on its side, the statistics of the campaigns, ad groups and ads of those days can be put back as they were before the load, from the journals of restatements ([ADR-0035](../adr/0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md), [ADR-0036](../adr/0036-model-the-core-as-narrow-facts-and-versioned-dimensions.md)). This guide finds the load, rolls it back in one transaction, and says what a rollback cannot undo.

## Load the days again first

When the platform gives the right numbers again, a new load is the better way back: it replaces the days of the bad load whole, every fact among them, and the journals keep what it replaced. The next daily load takes the days of the window of restatements of its platform again by itself, 90 days on Google Ads, 28 on Meta and TikTok and 14 on GA4 ([The data model](../reference/data-model.md#the-raw-layer)). For older days, trigger the daily DAG of the platform with the parameters `window_from`, `window_to` and `accounts`, as the guide of each platform says: [Connect Google Ads](connect-google-ads.md#when-the-history-arrives), [Connect Meta](connect-meta.md), [Connect TikTok](connect-tiktok.md) and [Connect GA4](connect-ga4.md).

Roll the load back when the platform still gives the wrong numbers, or no longer gives the days at all.

## What the journals keep

- **Which facts.** The three facts of statistics, `core.ad_stats_campaign_daily`, `core.ad_stats_ad_group_daily` and `core.ad_stats_ad_daily`, each with its journal, such as `core.ad_stats_campaign_daily_restatements` ([The data model](../reference/data-model.md#the-facts-and-the-journals-of-restatements)). The conversions by action, `core.ad_conversions_campaign_daily`, and the sessions of web analytics, `core.web_sessions_daily`, have no journal, and neither have the dimensions, the versions of the entities, the totals of the platforms and the rates.
- **Which rows.** Each row of a fact that a load changed or removed, with its old values, the load that had written it, `load_sk`, the load that replaced it, `new_load_sk`, when, and whether the row vanished. A row that the load brought back with the same values goes nowhere, and neither does a row that the load added to a day, or a partial row of a day still in progress, whose replacement is no restatement.
- **For how long.** 13 months: each journal is partitioned by the month in which a load replaced its rows, in UTC, and the daily maintenance drops a month once the whole of it is older than 13 months ([The daily maintenance](watch-the-pipeline.md#the-daily-maintenance)). A load whose rows went into a month that is gone can no longer be rolled back.

## Before you start

1. Take a backup with `./agoranomos backup` ([Back up and restore](back-up-and-restore.md#take-a-backup-now)). The rollback takes the rows of the load out of the journals as it puts the old rows back, and the backup keeps both.
1. In Airflow, pause the daily DAG of the platform, such as `agoranomos_google_ads_daily`, so that its next load does not take the days again while the platform still gives the wrong numbers, and its short cycle of the current day, such as `agoranomos_google_ads_intraday`. Pause `agoranomos_transform` too, and wait until no run of it is queued or running: a run that writes the same days at the same time waits for the locks of the rollback, a minute at most, and fails, and the next run writes its days again.

## Find the load

A load has an ID, `load_id`, and a row in `core.loads` for each account that it took, with its window and its surrogate `load_sk`. Open `psql` in the container of the warehouse as `transformer`, the role that writes the facts and their journals, which the container lets in without a password, with the source and the account in variables, in the checkout:

```bash
docker compose exec warehouse-db psql --username=transformer --dbname=warehouse \
  --set=source=google_ads --set=account_id=1234567890
```

The source is the platform as `core.loads` names it: `google_ads`, `meta_ads` or `tiktok_ads`, or a platform of the demo, such as `demo_search`. The account is its ID as the platform gives it, without dashes. The last whole loads of the account that the core accepted, the newest first, with the rows of campaigns that each changed or removed:

```sql
SELECT l.load_id, l.kind, l.window_from, l.window_to, l.accepted_at,
  (SELECT count(*) FROM core.ad_stats_campaign_daily_restatements AS j
   WHERE j.new_load_sk = l.load_sk) AS campaign_rows_replaced
FROM core.loads AS l
WHERE l.source = :'source' AND l.account_id = :'account_id'
  AND l.outcome = 'loaded' AND l.status = 'accepted' AND l.kind <> 'intraday'
ORDER BY l.load_id::numeric DESC
LIMIT 10;
```

The journal has no index, so the query reads the whole journal of the campaigns once for each load that it lists. Note the `load_id` of the bad load, and quit `psql` with `\q`.

## Roll it back

Open `psql` again, with the load and the account, or `all` for every account of the load:

```bash
docker compose exec warehouse-db psql --username=transformer --dbname=warehouse \
  --set=source=google_ads --set=load_id=1765432100.123456 --set=account_id=1234567890
```

Paste these statements. They open a transaction and leave it open, so that you can read what they did before anything is saved:

```sql title="rollback.sql"
BEGIN;
-- The freeze of the months before the window of restatements lifted for this transaction only.
SELECT set_config('agoranomos.thaw', pg_current_xact_id()::text, true) <> '' AS thawed;

-- The days to roll back: each day of the window of the load for each account that it names,
-- which no newer whole load of the account took.
CREATE TEMPORARY TABLE rollback_days ON COMMIT DROP AS
SELECT a.account_sk, l.load_sk, l.window_from + n AS report_date
FROM core.loads AS l
JOIN core.dim_account AS a ON a.platform = l.source AND a.account_id = l.account_id
CROSS JOIN LATERAL generate_series(0, l.window_to - l.window_from) AS n
WHERE l.source = :'source'
  AND l.load_id = :'load_id'
  AND (:'account_id' = 'all' OR l.account_id = :'account_id')
  AND l.outcome = 'loaded'
  AND l.status = 'accepted'
  AND l.kind <> 'intraday'
  AND NOT EXISTS (
    SELECT FROM core.loads AS newer
    WHERE newer.source = l.source
      AND newer.account_id = l.account_id
      AND newer.outcome = 'loaded'
      AND newer.kind <> 'intraday'
      AND newer.load_id::numeric > l.load_id::numeric
      AND l.window_from + n BETWEEN newer.window_from AND newer.window_to
  );
SELECT count(DISTINCT account_sk) AS accounts, count(*) AS days FROM rollback_days;

-- The campaigns: the rows of the load that the journal holds an old version of go, the old
-- versions come back with the load that had written them, and they leave the journal.
DELETE FROM core.ad_stats_campaign_daily AS f
USING rollback_days AS d, core.ad_stats_campaign_daily_restatements AS j
WHERE f.account_sk = d.account_sk AND f.report_date = d.report_date AND f.load_sk = d.load_sk
  AND j.new_load_sk = d.load_sk AND j.account_sk = f.account_sk
  AND j.report_date = f.report_date AND j.campaign_id = f.campaign_id;
INSERT INTO core.ad_stats_campaign_daily (
  account_sk, campaign_id, report_date, impressions, clicks, spend, conversions,
  all_conversions, conversion_value, all_conversion_value, currency, load_sk
)
SELECT j.account_sk, j.campaign_id, j.report_date, j.impressions, j.clicks, j.spend,
  j.conversions, j.all_conversions, j.conversion_value, j.all_conversion_value, j.currency,
  j.load_sk
FROM core.ad_stats_campaign_daily_restatements AS j
JOIN rollback_days AS d
  ON d.account_sk = j.account_sk AND d.report_date = j.report_date AND d.load_sk = j.new_load_sk;
DELETE FROM core.ad_stats_campaign_daily_restatements AS j
USING rollback_days AS d
WHERE d.account_sk = j.account_sk AND d.report_date = j.report_date
  AND d.load_sk = j.new_load_sk;

-- The ad groups, in the same way.
DELETE FROM core.ad_stats_ad_group_daily AS f
USING rollback_days AS d, core.ad_stats_ad_group_daily_restatements AS j
WHERE f.account_sk = d.account_sk AND f.report_date = d.report_date AND f.load_sk = d.load_sk
  AND j.new_load_sk = d.load_sk AND j.account_sk = f.account_sk
  AND j.report_date = f.report_date AND j.ad_group_id = f.ad_group_id;
INSERT INTO core.ad_stats_ad_group_daily (
  account_sk, campaign_id, ad_group_id, report_date, impressions, clicks, spend, conversions,
  all_conversions, conversion_value, all_conversion_value, currency, load_sk
)
SELECT j.account_sk, j.campaign_id, j.ad_group_id, j.report_date, j.impressions, j.clicks,
  j.spend, j.conversions, j.all_conversions, j.conversion_value, j.all_conversion_value,
  j.currency, j.load_sk
FROM core.ad_stats_ad_group_daily_restatements AS j
JOIN rollback_days AS d
  ON d.account_sk = j.account_sk AND d.report_date = j.report_date AND d.load_sk = j.new_load_sk;
DELETE FROM core.ad_stats_ad_group_daily_restatements AS j
USING rollback_days AS d
WHERE d.account_sk = j.account_sk AND d.report_date = j.report_date
  AND d.load_sk = j.new_load_sk;

-- The ads, in the same way: an ad is defined inside its ad group.
DELETE FROM core.ad_stats_ad_daily AS f
USING rollback_days AS d, core.ad_stats_ad_daily_restatements AS j
WHERE f.account_sk = d.account_sk AND f.report_date = d.report_date AND f.load_sk = d.load_sk
  AND j.new_load_sk = d.load_sk AND j.account_sk = f.account_sk
  AND j.report_date = f.report_date AND j.ad_group_id = f.ad_group_id AND j.ad_id = f.ad_id;
INSERT INTO core.ad_stats_ad_daily (
  account_sk, campaign_id, ad_group_id, ad_id, report_date, impressions, clicks, spend,
  conversions, all_conversions, conversion_value, all_conversion_value, currency, load_sk
)
SELECT j.account_sk, j.campaign_id, j.ad_group_id, j.ad_id, j.report_date, j.impressions,
  j.clicks, j.spend, j.conversions, j.all_conversions, j.conversion_value,
  j.all_conversion_value, j.currency, j.load_sk
FROM core.ad_stats_ad_daily_restatements AS j
JOIN rollback_days AS d
  ON d.account_sk = j.account_sk AND d.report_date = j.report_date AND d.load_sk = j.new_load_sk;
DELETE FROM core.ad_stats_ad_daily_restatements AS j
USING rollback_days AS d
WHERE d.account_sk = j.account_sk AND d.report_date = j.report_date
  AND d.load_sk = j.new_load_sk;
```

Read what `psql` printed: the accounts and the days that the rollback takes, and for each fact the rows of the load that went, `DELETE`, and the old rows that came back, `INSERT 0`, which also counts the rows that the load had removed. No day at all means a wrong source, load or account, a load that the core has not accepted, as one in quarantine, or a newer load that took every day of it. Then type `COMMIT;` to save the rollback, or `ROLLBACK;` to leave everything as it was. An error, such as a lock that a run of the transform holds, ends the transaction with nothing saved: `ROLLBACK;`, and paste the statements again.

The marts are views over the core, so Metabase and every AI client see the old numbers at once. The statements can run again: a second run finds no row of the load in the journals and changes nothing.

## After the rollback

Unpause `agoranomos_transform`. Leave the daily DAG of the platform paused while the platform still gives the wrong numbers for days of its window of restatements, as its next load would take them again; once the platform gives the right numbers, unpause it, or load the days again as [above](#load-the-days-again-first). A newer load of the days replaces the rolled-back rows as it replaces any day, and the journals keep them.

## Limits

- The rows that the bad load added to a day, of a campaign, an ad group or an ad that had no row there before, stay, as no journal holds them. Look for them by their load: `SELECT * FROM core.ad_stats_campaign_daily WHERE load_sk = <the load_sk of the load in core.loads>` lists the rows that still carry it.
- The rows that the bad load brought back with the same values keep it as their load, `load_sk`, as the journal never held the load before it.
- The rollback takes only the days of the load that no newer whole load of the account took, and does not change `core.loads`, whose row of the load stays accepted. A partial day that the load replaced does not come back, as the journal holds no partial row.
- The conversions by action, the sessions of web analytics, the dimensions and versions of the entities, the totals of the platforms and the rates do not roll back: a new load of the days, or a restore of a backup, puts them back ([Back up and restore](back-up-and-restore.md#restore)), and a restore loses what the stack saved after the backup.
- Days in a month that ended before the window of restatements are frozen ([The freeze](../reference/data-model.md#the-freeze)): the statements lift the freeze for their own transaction only, as the write of a load of history that comes again does, so they roll back a load of history too.
- The rows of the load leave the journals, so [How far back the platforms change a day](watch-the-pipeline.md#how-far-back-the-platforms-change-a-day) no longer counts what the load changed. The backup that you took first still holds them.
