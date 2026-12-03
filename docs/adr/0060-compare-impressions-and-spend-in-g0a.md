---
status: proposed
date: 2026-12-03
decision-makers: Andrei Gromov
---

# Compare the impressions and the spend in G0a, and give Google Ads a share of its own

## Context and Problem Statement

G0a of [ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md) checks each load of a platform that brings the totals of each account by day: the campaigns of an account, summed by day, against the totals that the platform gives for the account in the same load. Its row in the gates of ADR-0035 names "Cost, clicks and impressions by account and day", and an account whose sums differ by more than the share of its platform goes to quarantine with `totals_differ`. The shares are `platform_totals_tolerance` of `dbt/dbt_project.yml`: zero for Google Ads, whose two sides are whole counts and whole micros of cost, and 0.01 for Meta ([ADR-0050](0050-connect-meta-with-an-app-and-a-system-user-of-the-deployment.md), its bullet "G0a") and for TikTok ([ADR-0053](0053-connect-tiktok-with-an-app-of-the-deployment.md)). The records left the shares to the long-running stand of the project.

From 24 November to 3 December 2026 the stand loaded real accounts of Google Ads and of Meta, and its core held 23,451 account-days of Google Ads and 38,020 of Meta. Every case of `totals_differ` in that time:

* **Google Ads, twice, each on the last day of a window.** The connector reads the totals of an account and then its campaigns, in two requests one after the other, and the last day of a window still changed between them: once by one click of 16,561 (0.006%), with no difference of money, and once by 0.005437 USD of a spend of 476.015019 (0.0011%). Each passed with the next load. With a share of zero, each held the account, and its short cycle with it, for up to a day. In the core, Google Ads matched its totals exactly in impressions, clicks and spend.
* **Meta, once, in a portion of history.** On 6 and 7 September 2024, the link clicks of nine accounts and the sums of their campaigns differed by −12.5% to +4.5%, five of them by more than 1%: −17 of 1,397, −5 of 40, +5 of 111, +24 of 974 and −38 of 1,258. Their impressions and spend matched exactly. G0a held those five in quarantine, and with them all their loads after that portion, as the portion stays pinned and each run reads it again. A share does not hold this: 5 of 40 is a small day.
* Below the share of Meta, one load differed on one account-day by 0.01 USD of 2,175.05 and one impression, 5 in a million, and the next loads matched.

Of the seven cases of `totals_differ`, the clicks differed in six, the spend in one, by half a cent, and the impressions in none. Which measures does G0a compare, and with which share for each platform?

## Decision Drivers

* G0a exists to see a read of the API that lost part of an account, which no check inside the warehouse can see (ADR-0035).
* A healthy account is not held in quarantine: a hold stops its days in the core and, after a load of history, every later load of the account.
* A share stands for a measured difference, not for a guess.
* The check stays one statement over every platform with totals, with a share by platform (`quarantine_totals_findings` in `dbt/macros/quarantine.sql`).

## Considered Options

* The impressions and the spend, with a share of 0.0001 for Google Ads
* The clicks too, with a wider share
* The last day of a window of Google Ads left out of G0a
* A share for each measure

## Decision Outcome

Chosen option: "The impressions and the spend, with a share of 0.0001 for Google Ads", because a lost part of an account shows in its impressions and its spend, which matched on every healthy day, while the link clicks of Meta are two counts that differ on a healthy day, and because the last day of a window of Google Ads is checked, not skipped. The maintainer chose it on 3 December 2026.

In practice this means:

* **The measures.** G0a compares the impressions and the spend of the campaigns of each account and day with the totals of the account, and no clicks. The connectors keep loading the clicks of the totals, and `core.platform_totals_daily` keeps them.
* **The shares.** `platform_totals_tolerance` is 0.0001 for Google Ads, 0.01 for Meta and 0.01 for TikTok. 0.0001 is about nine times the larger difference of spend that the stand saw on Google Ads, and a lost campaign below it is immaterial. Meta keeps 0.01, against a largest difference of 5 in a million. TikTok keeps 0.01 as Meta, as no live advertiser has measured it.
* **The detail.** The detail of `totals_differ` names the impressions and the spend of both sides.

This record supersedes in part the row "G0a, against the platform" of the gates of [ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md), whose clicks G0a no longer compares, and the bullet "G0a" of [ADR-0050](0050-connect-meta-with-an-app-and-a-system-user-of-the-deployment.md), for the share of Google, which is no longer zero, and for the value that the stand was to set.

### Consequences

* Good, because the five accounts of Meta that G0a held for their link clicks come back with the next run, and with them the loads that waited behind the portion of September 2024.
* Good, because a day of Google Ads that changes between the two requests no longer holds an account and its short cycle.
* Good, because the check keeps its form: one share by platform, over two measures.
* Bad, because a loss that changes only the clicks of an account passes G0a. A lost campaign has impressions or spend, so such a loss is a campaign without either.
* Bad, because a loss of less than 0.01% of an account of Google Ads, or of 1% of one of Meta or TikTok, passes.
* Bad, because `ops.ops_core_totals`, the monthly comparison of the core with the totals of the platforms, still compares the clicks too, exactly, so it shows the days on which the link clicks of a Meta account differ. It is a report and holds nothing, and the guide [Watch the pipeline](../how-to/watch-the-pipeline.md) says what it compares.

### Confirmation

A unit test in `tests/unit/test_dbt_project.py` checks the shares in `dbt/dbt_project.yml` and that the macro of G0a compares the impressions and the spend and names no clicks. The stack tests of Meta and of TikTok hold an account whose totals are 10% above the spend of its campaigns, with `totals_differ`, and accept the healthy ones.

## Pros and Cons of the Options

### The impressions and the spend, with a share of 0.0001 for Google Ads

* Good, because the two measures matched on every healthy day of the stand, but for half a cent on Google Ads and a cent and one impression on Meta, each below the new shares.
* Good, because a lost campaign of an account changes its impressions or its spend.
* Bad, because the clicks of an account go unchecked.

### The clicks too, with a wider share

* Good, because every measure of the totals is checked.
* Bad, because no share holds the link clicks of Meta on a small day: 5 of 40 is 12.5%, and a share that wide would pass a large loss of impressions and spend too, as the share is one for the platform.

### The last day of a window of Google Ads left out of G0a

The check would skip the last day of each window of Google Ads, which the next daily load reads again.

* Good, because the share of Google stays zero.
* Bad, because the last day of a load of history, or of the last daily load before a connector stops, would never be checked.
* Bad, because it needs a rule by platform and by day in the check, beside the share.

### A share for each measure

`platform_totals_tolerance` would give a share for each platform and measure, such as a wide one for the clicks of Meta.

* Good, because the clicks stay checked where a share holds them.
* Bad, because no share holds the link clicks of Meta on a small day, so it would be wide enough to see nothing.
* Bad, because the setting and the check grow for a measure that finds no loss that the other two miss.

## More Information

* **Implementation status, as of December 2026:** proposed in the pull request that changes `dbt/macros/quarantine.sql`, `dbt/dbt_project.yml`, the descriptions, the tests and the guides.
* A case of G0a on a load of history held the later daily loads of its account as long as the portion stayed pinned, since the planner of the history counted its days as loaded. The stand saw it on Meta. This record removes that case, and [#489](https://github.com/agoranomos/agoranomos/pull/489) the cause: the planner of the history plans a held, pinned portion once more before the next quarter, and when that load is held too, leaves the account to a person, as the implementation status of [ADR-0038](0038-load-by-copy-and-write-the-core-by-whole-days.md#more-information) says.
* Related decisions: G0a and quarantine ([ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md)), the connector of Google Ads ([ADR-0032](0032-connect-google-ads-first-with-the-reference-rates-of-the-ecb.md)), of Meta ([ADR-0050](0050-connect-meta-with-an-app-and-a-system-user-of-the-deployment.md)) and of TikTok ([ADR-0053](0053-connect-tiktok-with-an-app-of-the-deployment.md)).
* Revisit this record when a live TikTok advertiser or a new platform shows its differences, or when a loss that only the clicks show reaches the core.
