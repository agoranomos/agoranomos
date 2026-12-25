# Changelog

## [0.8.0](https://github.com/agoranomos/agoranomos/compare/v0.7.0...v0.8.0) (2026-12-25)


### ⚠ BREAKING CHANGES

* a deployment on v0.6.0 or older can no longer upgrade to this release directly; it upgrades to v0.7.0 first.

### Features

* **ai:** add the skill of installation ([#599](https://github.com/agoranomos/agoranomos/issues/599)) ([242b076](https://github.com/agoranomos/agoranomos/commit/242b076ec7d21f4d089505893bc8191aca8f2f71)), closes [#232](https://github.com/agoranomos/agoranomos/issues/232)
* **ai:** add the tools list_metrics and stats_by ([#564](https://github.com/agoranomos/agoranomos/issues/564)) ([e813acb](https://github.com/agoranomos/agoranomos/commit/e813acb8d2f8ed4f70d61b454f9f4b0d2ca8ca88)), closes [#230](https://github.com/agoranomos/agoranomos/issues/230)
* **backup:** keep the Metabase registry and roll back loads ([#562](https://github.com/agoranomos/agoranomos/issues/562)) ([c374c58](https://github.com/agoranomos/agoranomos/commit/c374c58f12183368e3651bacf42b852b5baa45a4)), closes [#538](https://github.com/agoranomos/agoranomos/issues/538)
* **cli:** add --json output and exit codes ([#563](https://github.com/agoranomos/agoranomos/issues/563)) ([7002386](https://github.com/agoranomos/agoranomos/commit/70023869d91fa73790dbc37ddf6a1d4791d93f05))
* **cli:** add the command update ([#568](https://github.com/agoranomos/agoranomos/issues/568)) ([5fc1055](https://github.com/agoranomos/agoranomos/commit/5fc10551cb64748b36c4e31812a424296c93f274)), closes [#504](https://github.com/agoranomos/agoranomos/issues/504)
* **cli:** name the accounts in quarantine in status ([#597](https://github.com/agoranomos/agoranomos/issues/597)) ([d41a87d](https://github.com/agoranomos/agoranomos/commit/d41a87d296b59fc2ac3dab099c9da328282eee49)), closes [#591](https://github.com/agoranomos/agoranomos/issues/591)
* **cli:** write the keys of Google Ads and GA4 into .env ([#598](https://github.com/agoranomos/agoranomos/issues/598)) ([a77bb7d](https://github.com/agoranomos/agoranomos/commit/a77bb7d028fd6af31cd319bcccddc44c45040515)), closes [#536](https://github.com/agoranomos/agoranomos/issues/536)
* **marts:** add the view metric_definitions ([#552](https://github.com/agoranomos/agoranomos/issues/552)) ([5de7ce3](https://github.com/agoranomos/agoranomos/commit/5de7ce3b9002ae44174b2a60212eaac32fa5dd98)), closes [#229](https://github.com/agoranomos/agoranomos/issues/229)


### Bug Fixes

* **compose:** raise two memory limits by the formula ([#553](https://github.com/agoranomos/agoranomos/issues/553)) ([1c71d25](https://github.com/agoranomos/agoranomos/commit/1c71d2571250bc640946b65ed544aa83311d58c8))
* **metabase:** record declared types as set ([#567](https://github.com/agoranomos/agoranomos/issues/567)) ([4049ce6](https://github.com/agoranomos/agoranomos/commit/4049ce60285fcf5c05c1b76d30a24e2b1af66a6e))


### Documentation

* **adr:** bring the sums of ADR-0039 up to date ([#555](https://github.com/agoranomos/agoranomos/issues/555)) ([e985acd](https://github.com/agoranomos/agoranomos/commit/e985acde095ba46ae3c6dee577966b4f8ab8b0f8))
* **adr:** keep the container ai out of server mode ([#547](https://github.com/agoranomos/agoranomos/issues/547)) ([0ec5290](https://github.com/agoranomos/agoranomos/commit/0ec52901c51040d687ba4968d48bd2bb7883308e)), closes [#435](https://github.com/agoranomos/agoranomos/issues/435)
* **adr:** record that ADR-0056 is built ([#554](https://github.com/agoranomos/agoranomos/issues/554)) ([afd4b5a](https://github.com/agoranomos/agoranomos/commit/afd4b5abe8f8b50552f830715eb1135375509070))
* **adr:** record what the maintainer accepted ([#596](https://github.com/agoranomos/agoranomos/issues/596)) ([4cc3568](https://github.com/agoranomos/agoranomos/commit/4cc35682898f12b8624e059af71cd1741b26561a))
* check the Metabase facts at v0.64.11.2 ([#589](https://github.com/agoranomos/agoranomos/issues/589)) ([20e5431](https://github.com/agoranomos/agoranomos/commit/20e5431f90d1a0c13a3fa0bf7012a782def030e7))
* describe Cosmos 1.16.1, which the stack runs ([#612](https://github.com/agoranomos/agoranomos/issues/612)) ([3bae24a](https://github.com/agoranomos/agoranomos/commit/3bae24a4e0cfa93169762d972d173a2efe8e66ff))
* name Metabase 0.64.12 in the script ([#600](https://github.com/agoranomos/agoranomos/issues/600)) ([489d58b](https://github.com/agoranomos/agoranomos/commit/489d58b5aaf652f84fdc211955f38a94a4d04294))
* name Zensical 0.1.6 and Valkey 9.2.2 ([#546](https://github.com/agoranomos/agoranomos/issues/546)) ([3862517](https://github.com/agoranomos/agoranomos/commit/386251778f5276cf03c1fac79da3ac5e2c08530e))


### Code Refactoring

* drop the upgrades from v0.4 and v0.6 ([#551](https://github.com/agoranomos/agoranomos/issues/551)) ([d640efe](https://github.com/agoranomos/agoranomos/commit/d640efeed7e61bd16676f38d7a8e52bd25e23aec)), closes [#424](https://github.com/agoranomos/agoranomos/issues/424) [#503](https://github.com/agoranomos/agoranomos/issues/503)

## [0.7.0](https://github.com/agoranomos/agoranomos/compare/v0.6.0...v0.7.0) (2026-12-11)


### Features

* **airflow:** add short cycles of Meta and TikTok ([#446](https://github.com/agoranomos/agoranomos/issues/446)) ([7f54d74](https://github.com/agoranomos/agoranomos/commit/7f54d74f3c6fbb5c84c095c5c29806fd51b52572))
* **dbt:** take GA4 into the core and the marts ([#385](https://github.com/agoranomos/agoranomos/issues/385)) ([f8287cf](https://github.com/agoranomos/agoranomos/commit/f8287cff2132877ad73edcff4b3dc574241f9587))
* **dbt:** take TikTok into the core and the marts ([#381](https://github.com/agoranomos/agoranomos/issues/381)) ([befca99](https://github.com/agoranomos/agoranomos/commit/befca9953c70f4ef5d42f9a14018e485967eb07b))
* **ga4:** keep the flags of each answer in the journal of loads ([#386](https://github.com/agoranomos/agoranomos/issues/386)) ([d2ef499](https://github.com/agoranomos/agoranomos/commit/d2ef499fedeab942bec1dad936ac449f6ef51b4b))
* **ga4:** load the GA4 properties into the raw layer ([#378](https://github.com/agoranomos/agoranomos/issues/378)) ([58d5a40](https://github.com/agoranomos/agoranomos/commit/58d5a403db569253d4a374e59232e7e0c31140d9))
* **marts:** count Primary ROAS by the value of the primary actions ([#432](https://github.com/agoranomos/agoranomos/issues/432)) ([933ad93](https://github.com/agoranomos/agoranomos/commit/933ad93b5a84a9a8f1c58f8f8ba0c5441c7b1d86))
* **marts:** mark the days that no load changes any more ([#372](https://github.com/agoranomos/agoranomos/issues/372)) ([5823133](https://github.com/agoranomos/agoranomos/commit/5823133ec307d861ddad02ff13f576673f2bc49c))
* **metabase:** add the dashboard Web analytics ([32f58a6](https://github.com/agoranomos/agoranomos/commit/32f58a6b02e7c642646d2db6c10587040e4debf1))
* **metabase:** add the dashboard Web analytics to every deployment ([#387](https://github.com/agoranomos/agoranomos/issues/387)) ([32f58a6](https://github.com/agoranomos/agoranomos/commit/32f58a6b02e7c642646d2db6c10587040e4debf1))
* **rates:** take the rates of a deployment from a file ([#373](https://github.com/agoranomos/agoranomos/issues/373)) ([2f4334b](https://github.com/agoranomos/agoranomos/commit/2f4334bc6e28fe5f39c6be3d3d8121484a44a7ba))
* **tiktok:** load the history of TikTok by quarters in the background ([#380](https://github.com/agoranomos/agoranomos/issues/380)) ([3de23dd](https://github.com/agoranomos/agoranomos/commit/3de23dd80e140569abd4eb3cf6615fce81706eef))
* **tiktok:** load the TikTok advertisers into raw ([9d3010b](https://github.com/agoranomos/agoranomos/commit/9d3010bb524f799c0118516ca88c660665778440))
* **tiktok:** load the TikTok advertisers into the raw layer ([#379](https://github.com/agoranomos/agoranomos/issues/379)) ([9d3010b](https://github.com/agoranomos/agoranomos/commit/9d3010bb524f799c0118516ca88c660665778440))
* **watcher:** watch the age of the rates ([#494](https://github.com/agoranomos/agoranomos/issues/494)) ([40a5f48](https://github.com/agoranomos/agoranomos/commit/40a5f4887557795e94144545059968eb6d883289))
* **watcher:** watch the short cycles ([#495](https://github.com/agoranomos/agoranomos/issues/495)) ([b9a9d6a](https://github.com/agoranomos/agoranomos/commit/b9a9d6a323dbf2d6fcb31638453ccdddfd340b3d))


### Bug Fixes

* **ai:** move to Python 3.13.18 and drop pip from the image ([#485](https://github.com/agoranomos/agoranomos/issues/485)) ([92bbf77](https://github.com/agoranomos/agoranomos/commit/92bbf774aa4cbe8df5fcfdee427b01d610099ceb))
* **airflow:** keep the short cycle an hour off the backup ([#414](https://github.com/agoranomos/agoranomos/issues/414)) ([1066112](https://github.com/agoranomos/agoranomos/commit/1066112b4d00c0fee14e8ce33836163692a85c9b))
* **airflow:** limit the journal of the loads ([#445](https://github.com/agoranomos/agoranomos/issues/445)) ([2908532](https://github.com/agoranomos/agoranomos/commit/29085323a6947d93c8f347260a973240d838fec8))
* **airflow:** pin dnspython, soupsieve and pip for fixes ([#486](https://github.com/agoranomos/agoranomos/issues/486)) ([5cf99b7](https://github.com/agoranomos/agoranomos/commit/5cf99b7880747c297376d7edf810fc9f19e4c9d5))
* **airflow:** read each day at the end of its window ([#399](https://github.com/agoranomos/agoranomos/issues/399)) ([bfe2bc2](https://github.com/agoranomos/agoranomos/commit/bfe2bc2c65b967de9be8d786c77aed39ebc9b71a))
* **airflow:** rename the transform DAG ([#482](https://github.com/agoranomos/agoranomos/issues/482)) ([283c7b1](https://github.com/agoranomos/agoranomos/commit/283c7b14a7395303c08115235ff4240eb2ac9f01))
* **airflow:** ride out restarts of worker and API ([#525](https://github.com/agoranomos/agoranomos/issues/525)) ([7405f5d](https://github.com/agoranomos/agoranomos/commit/7405f5dc05d541aebb66c9e54c69f6c2aea36763))
* **backup:** retry a dump that a dbt run breaks ([#382](https://github.com/agoranomos/agoranomos/issues/382)) ([c860c53](https://github.com/agoranomos/agoranomos/commit/c860c53ff03870c6c84692fb49ab1b563ff47b0a))
* **backup:** retry a dump when a table is dropped ([#389](https://github.com/agoranomos/agoranomos/issues/389)) ([a2403a2](https://github.com/agoranomos/agoranomos/commit/a2403a2011d7902eabb51d6bc2a65a8768437f73))
* **compose:** raise three memory limits by the formula ([#497](https://github.com/agoranomos/agoranomos/issues/497)) ([a02f45d](https://github.com/agoranomos/agoranomos/commit/a02f45de56b4813f4092821e9c376997c0731cca))
* **core:** keep the channel group in the key of the sessions ([#429](https://github.com/agoranomos/agoranomos/issues/429)) ([17ed978](https://github.com/agoranomos/agoranomos/commit/17ed978aa0e73c2a6970878c309ceb623adace2c))
* **dbt:** compare only impressions and spend in G0a ([#488](https://github.com/agoranomos/agoranomos/issues/488)) ([6793fcf](https://github.com/agoranomos/agoranomos/commit/6793fcf8cbec832de11abac456f1930e89fc7294))
* **dbt:** count a rate of the file only on the days of its entries ([#420](https://github.com/agoranomos/agoranomos/issues/420)) ([9c04802](https://github.com/agoranomos/agoranomos/commit/9c04802a18f16da303602cc4e2aa1fda13afc96f))
* **dbt:** keep a campaign day that has only conversions ([#408](https://github.com/agoranomos/agoranomos/issues/408)) ([c4944f1](https://github.com/agoranomos/agoranomos/commit/c4944f128a8acad57c139de3f791986bf192375a))
* **dbt:** keep ops_rates through a run of the transform ([#453](https://github.com/agoranomos/agoranomos/issues/453)) ([7677427](https://github.com/agoranomos/agoranomos/commit/7677427f4cf41bc5337390b58608dffc073e2c32))
* **dbt:** leave primary conversions of partial days empty ([#394](https://github.com/agoranomos/agoranomos/issues/394)) ([9e176ec](https://github.com/agoranomos/agoranomos/commit/9e176ec3f0f91f5829645907f5a8f6bae3bbeee5))
* **dbt:** quarantine an account whose days lack a rate ([#452](https://github.com/agoranomos/agoranomos/issues/452)) ([2dbdf7b](https://github.com/agoranomos/agoranomos/commit/2dbdf7b985e966a6d55ca103c24c38625387e638))
* **dbt:** rate the partial day in a new currency ([#484](https://github.com/agoranomos/agoranomos/issues/484)) ([98cc9bd](https://github.com/agoranomos/agoranomos/commit/98cc9bd19666e65236c802698bc441ea5474ebeb))
* **dbt:** read a Meta row without impressions as zero ([#419](https://github.com/agoranomos/agoranomos/issues/419)) ([82a2061](https://github.com/agoranomos/agoranomos/commit/82a2061305c4501c2d2287b6d7a97b9e5df1a092))
* **dbt:** stop a source by the share of all its accounts ([#411](https://github.com/agoranomos/agoranomos/issues/411)) ([798687b](https://github.com/agoranomos/agoranomos/commit/798687b403dcb05d31ad856ee414b92b8cd74432))
* **dbt:** stop a source by the share of its accounts ([798687b](https://github.com/agoranomos/agoranomos/commit/798687b403dcb05d31ad856ee414b92b8cd74432))
* **deps:** update MCP Toolbox to 1.18.0 ([#483](https://github.com/agoranomos/agoranomos/issues/483)) ([fd65178](https://github.com/agoranomos/agoranomos/commit/fd651781804c892eef299ec088aeb63083509f77))
* **deps:** update MCP Toolbox to 1.19.0 ([#519](https://github.com/agoranomos/agoranomos/issues/519)) ([5eedf59](https://github.com/agoranomos/agoranomos/commit/5eedf59b783d0e4523308ef731b0ea30e01ce359))
* **docs:** end the navigation column at the footer ([#363](https://github.com/agoranomos/agoranomos/issues/363)) ([88491b4](https://github.com/agoranomos/agoranomos/commit/88491b4daade16b1c1b2f4062a8c5fe5c906efff))
* **history:** plan a held portion of the history again ([#489](https://github.com/agoranomos/agoranomos/issues/489)) ([32be91b](https://github.com/agoranomos/agoranomos/commit/32be91b92e4af51220a14f0ab33ad9ff3515ac46))
* **loads:** start the transform after a partial load ([#431](https://github.com/agoranomos/agoranomos/issues/431)) ([93f70b2](https://github.com/agoranomos/agoranomos/commit/93f70b2fc0a5fd4f40c58965bca2529d5534097c))
* **meta_ads:** harden the daily load, the preflight and the token of Meta ([#478](https://github.com/agoranomos/agoranomos/issues/478)) ([816fecc](https://github.com/agoranomos/agoranomos/commit/816fecc60c79166d1582e5f2f9c1edcf713ae75a))
* **metabase:** scan the field values after the last daily load ([#413](https://github.com/agoranomos/agoranomos/issues/413)) ([c911a34](https://github.com/agoranomos/agoranomos/commit/c911a34765b583c17ddea7264e0c1f188b76bf76))
* **meta:** fail errors that no retry helps at once ([#410](https://github.com/agoranomos/agoranomos/issues/410)) ([529c221](https://github.com/agoranomos/agoranomos/commit/529c2218dd97ca688cc474932a39f27fcb46c5e8))
* **meta:** leave the business out of the account ([85c2544](https://github.com/agoranomos/agoranomos/commit/85c2544e63c1b98dad800261c4ba14d3f2dc9436)), closes [#220](https://github.com/agoranomos/agoranomos/issues/220)
* **meta:** leave the business out of the request of an account ([#401](https://github.com/agoranomos/agoranomos/issues/401)) ([85c2544](https://github.com/agoranomos/agoranomos/commit/85c2544e63c1b98dad800261c4ba14d3f2dc9436))
* **meta:** list campaigns, ad sets and ads without DELETED ([#402](https://github.com/agoranomos/agoranomos/issues/402)) ([86fe1f2](https://github.com/agoranomos/agoranomos/commit/86fe1f2bb3bd14a82eb8c8bee7c0f18f75810fbf))
* **meta:** list objects without DELETED ([86fe1f2](https://github.com/agoranomos/agoranomos/commit/86fe1f2bb3bd14a82eb8c8bee7c0f18f75810fbf)), closes [#220](https://github.com/agoranomos/agoranomos/issues/220)
* **meta:** say why the load waits after an error ([#409](https://github.com/agoranomos/agoranomos/issues/409)) ([f9361a9](https://github.com/agoranomos/agoranomos/commit/f9361a9776c7501f7d2cc7497abe75c79045a629))
* **meta:** send the timeouts of synchronous insights to a report run ([#407](https://github.com/agoranomos/agoranomos/issues/407)) ([552779f](https://github.com/agoranomos/agoranomos/commit/552779ff7a3ddcd5c5ee533aea0f67633501f9bf))
* **meta:** send the token in the header Authorization ([#405](https://github.com/agoranomos/agoranomos/issues/405)) ([7a81e91](https://github.com/agoranomos/agoranomos/commit/7a81e91b0a257b69b07225c106856b2a192f9d44))
* **meta:** show the error that Meta writes for a person ([#406](https://github.com/agoranomos/agoranomos/issues/406)) ([9b9dca0](https://github.com/agoranomos/agoranomos/commit/9b9dca0f17e0c0de0f5663e0157c695a968b19a0))
* **ops:** count only the accounts of the settings as late ([#417](https://github.com/agoranomos/agoranomos/issues/417)) ([c9e82fb](https://github.com/agoranomos/agoranomos/commit/c9e82fbad695be291958c71b91d7b822f99d3d24))
* **postgres:** narrow ai_reader with two more limits ([#479](https://github.com/agoranomos/agoranomos/issues/479)) ([4ca55f4](https://github.com/agoranomos/agoranomos/commit/4ca55f4fb81d6bb7762f94019fc0261282862e7b))
* **rates:** warn in status only of a source in use ([#498](https://github.com/agoranomos/agoranomos/issues/498)) ([0cf04c4](https://github.com/agoranomos/agoranomos/commit/0cf04c43016748e7160c209aca9cb928dde03063))
* **restore:** say what to do when the stack stays down ([#481](https://github.com/agoranomos/agoranomos/issues/481)) ([16b44a4](https://github.com/agoranomos/agoranomos/commit/16b44a429d6345d4c46ca4a8989f6cee2519f17d))


### Performance Improvements

* **dbt:** bound the tests of the facts by the last day of the windows ([#447](https://github.com/agoranomos/agoranomos/issues/447)) ([7be1908](https://github.com/agoranomos/agoranomos/commit/7be19086144d230a6c2ff110e0c8889810b90e64))
* **dbt:** build the current entities as tables ([#449](https://github.com/agoranomos/agoranomos/issues/449)) ([abafba1](https://github.com/agoranomos/agoranomos/commit/abafba152667ffc7f7b3f7d6d7e3f352d32e873c))
* **marts:** group the card Ads by the IDs first ([#487](https://github.com/agoranomos/agoranomos/issues/487)) ([49333f6](https://github.com/agoranomos/agoranomos/commit/49333f63d3a1208a026cfdc7cd121833677f8f6b))


### Documentation

* **adr:** accept ADR-0041, one deployment for an agency ([#442](https://github.com/agoranomos/agoranomos/issues/442)) ([ae477d6](https://github.com/agoranomos/agoranomos/commit/ae477d6bcb30b0c7af8a3a701c8bf00ce7b7c708))
* **adr:** accept ADR-0059 ([#451](https://github.com/agoranomos/agoranomos/issues/451)) ([3ebca98](https://github.com/agoranomos/agoranomos/commit/3ebca985a5fa7c367b40c561cc5666c4d0d5cce8))
* **adr:** accept ADR-0060 ([#516](https://github.com/agoranomos/agoranomos/issues/516)) ([a674f63](https://github.com/agoranomos/agoranomos/commit/a674f63d7a616ca5075e5b21fbf7b46f85a16491))
* **adr:** accept ADR-0061 ([#542](https://github.com/agoranomos/agoranomos/issues/542)) ([f6a8e89](https://github.com/agoranomos/agoranomos/commit/f6a8e8996fda9677629898bd57c7e7082a8762d9))
* **adr:** connect GA4 with a service account of the deployment ([#370](https://github.com/agoranomos/agoranomos/issues/370)) ([3a66582](https://github.com/agoranomos/agoranomos/commit/3a665826b1f94855d8b1d422975c560d826830f7))
* **adr:** connect TikTok with an app of the deployment ([#371](https://github.com/agoranomos/agoranomos/issues/371)) ([f776590](https://github.com/agoranomos/agoranomos/commit/f776590cd27b5977103c92cceaed1cb0df681aa8))
* **adr:** correct the google-auth line of ADR-0032 ([#477](https://github.com/agoranomos/agoranomos/issues/477)) ([9508c5a](https://github.com/agoranomos/agoranomos/commit/9508c5ab757a0122129fd02cacb24ba22efd3dc0))
* **adr:** count ROAS by the value of the primary actions ([#416](https://github.com/agoranomos/agoranomos/issues/416)) ([fe546d2](https://github.com/agoranomos/agoranomos/commit/fe546d2648e9948bed809ce6a1897f30bb8ba857))
* **adr:** read each day at the end of its window ([#395](https://github.com/agoranomos/agoranomos/issues/395)) ([a0508c2](https://github.com/agoranomos/agoranomos/commit/a0508c2f48eb42eef22a1297deed388ad624c58f))
* **adr:** record the answers of the audit ([#437](https://github.com/agoranomos/agoranomos/issues/437)) ([fe52b86](https://github.com/agoranomos/agoranomos/commit/fe52b86918d1b9fa32296e71819dfe47e410af2c))
* **adr:** record the restarts of the CeleryExecutor ([#499](https://github.com/agoranomos/agoranomos/issues/499)) ([b6d2b4b](https://github.com/agoranomos/agoranomos/commit/b6d2b4b8bc0308860d499c77884e0fe81bd5215e))
* **adr:** supersede a part of a record ([#539](https://github.com/agoranomos/agoranomos/issues/539)) ([d8f0cc0](https://github.com/agoranomos/agoranomos/commit/d8f0cc00fa85f3275accbae701d1b8a4040b5cdf))
* **adr:** upgrade from the previous minor release only ([#423](https://github.com/agoranomos/agoranomos/issues/423)) ([05a40e7](https://github.com/agoranomos/agoranomos/commit/05a40e7915c178140b574f18314c02a7b0339fc4))
* bring the docs up to date with v0.6.0 ([#366](https://github.com/agoranomos/agoranomos/issues/366)) ([d8818f2](https://github.com/agoranomos/agoranomos/commit/d8818f2b281230c20988dd5a7ec68d2a40f68818))
* bring the documentation up to date for 0.7.0 ([#393](https://github.com/agoranomos/agoranomos/issues/393)) ([65c289d](https://github.com/agoranomos/agoranomos/commit/65c289dff57effb83d45d1acbbdaaf7bae4ffa1b))
* bring the upgrade pages up to 0.7.0 ([#493](https://github.com/agoranomos/agoranomos/issues/493)) ([aea8c4c](https://github.com/agoranomos/agoranomos/commit/aea8c4c52bff9a87a08c313d135a5245fbc88d77))
* check the documentation before each release ([#391](https://github.com/agoranomos/agoranomos/issues/391)) ([55c875d](https://github.com/agoranomos/agoranomos/commit/55c875d0002709775ab5522b436ee78232e65857))
* check the guides against 0.7.0 ([#541](https://github.com/agoranomos/agoranomos/issues/541)) ([3c571de](https://github.com/agoranomos/agoranomos/commit/3c571de3463a11cebe9df8837da991f2d19f81c6))
* **contributing:** say what CI sets before the stack tests ([#500](https://github.com/agoranomos/agoranomos/issues/500)) ([28ae8d9](https://github.com/agoranomos/agoranomos/commit/28ae8d993ec2748abf430323d1cbe3776a62bfa0))
* correct the deliveries of ADR-0017 ([#473](https://github.com/agoranomos/agoranomos/issues/473)) ([8cfd689](https://github.com/agoranomos/agoranomos/commit/8cfd6897ac871d4ae1ec02d0d65634ec36b1c875))
* correct what quarantine does to the marts ([#392](https://github.com/agoranomos/agoranomos/issues/392)) ([f7976c5](https://github.com/agoranomos/agoranomos/commit/f7976c5b7868784ae84d33f703fad82197690837))
* drop the planned refresh of Metabase ([#490](https://github.com/agoranomos/agoranomos/issues/490)) ([8591bce](https://github.com/agoranomos/agoranomos/commit/8591bce07823b181c2efa2f0d3b0bbeff7ec4e39))
* name no version in the security policy ([#390](https://github.com/agoranomos/agoranomos/issues/390)) ([bb291f9](https://github.com/agoranomos/agoranomos/commit/bb291f98b66b2084faaabfc1674a6bee89cbf166))
* record the security settings of GitHub ([#438](https://github.com/agoranomos/agoranomos/issues/438)) ([4f982d0](https://github.com/agoranomos/agoranomos/commit/4f982d0c3b879d9b2689d89434d69a9f4188fc8f))
* record the stand in the implementation status ([#471](https://github.com/agoranomos/agoranomos/issues/471)) ([8b5d54b](https://github.com/agoranomos/agoranomos/commit/8b5d54bbebd4f5e0c2ed33e16dd78493ee2d6f14))
* record what the stand showed of Meta ([#472](https://github.com/agoranomos/agoranomos/issues/472)) ([8c430af](https://github.com/agoranomos/agoranomos/commit/8c430af489f9891639c47f99d5dd6db01b89c325))
* retake the Overview tab with the card of today ([#367](https://github.com/agoranomos/agoranomos/issues/367)) ([38e6e13](https://github.com/agoranomos/agoranomos/commit/38e6e13db228fd5b1bf2793aacb54ab004798ac5)), closes [#358](https://github.com/agoranomos/agoranomos/issues/358)
* retake the screenshots before 0.7.0 ([#506](https://github.com/agoranomos/agoranomos/issues/506)) ([b477516](https://github.com/agoranomos/agoranomos/commit/b477516137ae1f539660a69628fdbd6639dc0fad))
* retake the screenshots for 0.7.0 ([#396](https://github.com/agoranomos/agoranomos/issues/396)) ([0c1158d](https://github.com/agoranomos/agoranomos/commit/0c1158d6059ea2400bdb22c8cf0ce1d5f7207267))
* run new sources on the stand before a release ([#400](https://github.com/agoranomos/agoranomos/issues/400)) ([cb9a74b](https://github.com/agoranomos/agoranomos/commit/cb9a74b1a96a8379e5f881eab3ae9ee1e2f5c6e1))
* say the stand runs the short cycle of Meta ([#528](https://github.com/agoranomos/agoranomos/issues/528)) ([cdb6a39](https://github.com/agoranomos/agoranomos/commit/cdb6a399395ba1bbd9da7c7387d3bd6904d85436))
* show the core and Meta in the pipeline picture ([#365](https://github.com/agoranomos/agoranomos/issues/365)) ([0ee4c16](https://github.com/agoranomos/agoranomos/commit/0ee4c16c6f5f5dd82d53355caae9d186f8e2ab97))
* update the AI guide from the client check ([#540](https://github.com/agoranomos/agoranomos/issues/540)) ([92b3024](https://github.com/agoranomos/agoranomos/commit/92b302419d7cba804bbfc571322254941a70b65b))
* update the versions before 0.7.0 ([#521](https://github.com/agoranomos/agoranomos/issues/521)) ([6d538f0](https://github.com/agoranomos/agoranomos/commit/6d538f04264b66ed14ce61fc93142a71bcb72ba7))

## [0.6.0](https://github.com/agoranomos/agoranomos/compare/v0.5.0...v0.6.0) (2026-11-20)


### Features

* **dbt:** take Meta into the core and the marts ([#337](https://github.com/agoranomos/agoranomos/issues/337)) ([4a0fb12](https://github.com/agoranomos/agoranomos/commit/4a0fb1227b8eaf23fa2e48e3e2d66b6b8d4acbf4))
* **demo:** load the current day of the demo ([#361](https://github.com/agoranomos/agoranomos/issues/361)) ([32611c6](https://github.com/agoranomos/agoranomos/commit/32611c6ff8f5910f8af653ea250e258c102b1f46))
* **google-ads:** load the current day every few hours ([#360](https://github.com/agoranomos/agoranomos/issues/360)) ([a08180d](https://github.com/agoranomos/agoranomos/commit/a08180dec6c210a30d10c77506b5dfcd755f6756))
* **metabase:** show today on the dashboard Advertising ([#359](https://github.com/agoranomos/agoranomos/issues/359)) ([c558e92](https://github.com/agoranomos/agoranomos/commit/c558e92768b05fa73f5e203b589d79a9aed742bf))
* **meta:** load the history of Meta by quarters in the background ([#336](https://github.com/agoranomos/agoranomos/issues/336)) ([09620f6](https://github.com/agoranomos/agoranomos/commit/09620f6449206a304f66a61fdfd6ce238e6feadd))
* **meta:** load the Meta ad accounts into raw ([5dcafc4](https://github.com/agoranomos/agoranomos/commit/5dcafc4a83a03023550fe4705550e344efcdc54b))
* **meta:** load the Meta ad accounts into the raw layer ([#334](https://github.com/agoranomos/agoranomos/issues/334)) ([5dcafc4](https://github.com/agoranomos/agoranomos/commit/5dcafc4a83a03023550fe4705550e344efcdc54b))
* **model:** write the partial day of the campaigns ([#346](https://github.com/agoranomos/agoranomos/issues/346)) ([560986a](https://github.com/agoranomos/agoranomos/commit/560986ab8c41fdddd6a7b1ed4e422e7c27c1a8a2))
* **ops:** show the restatements of the platforms in Ops ([#345](https://github.com/agoranomos/agoranomos/issues/345)) ([ad9d067](https://github.com/agoranomos/agoranomos/commit/ad9d067624528358a47caa4f7f55a5a60e5d1413))
* **rates:** load the official rates of the National Bank of Kazakhstan ([#339](https://github.com/agoranomos/agoranomos/issues/339)) ([3c4c07d](https://github.com/agoranomos/agoranomos/commit/3c4c07d3224e5cef377f8500b3b22bb7806b4815))
* **rates:** load the official rates of the NBK ([3c4c07d](https://github.com/agoranomos/agoranomos/commit/3c4c07d3224e5cef377f8500b3b22bb7806b4815))
* **rates:** load the rates of the Bank of Italy ([#340](https://github.com/agoranomos/agoranomos/issues/340)) ([2664e6a](https://github.com/agoranomos/agoranomos/commit/2664e6a941a34a34dd714fc177925077e61c6d4c))
* **rates:** take the rates from the source that the deployment sets ([#348](https://github.com/agoranomos/agoranomos/issues/348)) ([8385ffc](https://github.com/agoranomos/agoranomos/commit/8385ffca4ff78160e9f1c796d18f06c3c0506d20))


### Bug Fixes

* **db-init:** wait for the transform that writes ([#352](https://github.com/agoranomos/agoranomos/issues/352)) ([bedfebc](https://github.com/agoranomos/agoranomos/commit/bedfebc614883ac97d80e1962a8f338b7434bd87))
* **docs:** keep the footer above the navigation ([#331](https://github.com/agoranomos/agoranomos/issues/331)) ([5bc98f7](https://github.com/agoranomos/agoranomos/commit/5bc98f7f47c02a2fae548fdb1cc2e5bb1eb708a4))
* **history:** go on without an account whose history failed ([#338](https://github.com/agoranomos/agoranomos/issues/338)) ([ee1509f](https://github.com/agoranomos/agoranomos/commit/ee1509f569c2f64521b32f364bdb43041cc0934c))
* **marts:** load the seeds before building the views ([#347](https://github.com/agoranomos/agoranomos/issues/347)) ([3669f37](https://github.com/agoranomos/agoranomos/commit/3669f37590caffc76ed7cb4100867e1c3583d477))
* **stack:** build the views of ops at every start ([#362](https://github.com/agoranomos/agoranomos/issues/362)) ([10933be](https://github.com/agoranomos/agoranomos/commit/10933be343f2c61f8e564a19e7eae2a266f763ce))
* **stack:** change a row of no journal in the test of restatements ([#350](https://github.com/agoranomos/agoranomos/issues/350)) ([df70e06](https://github.com/agoranomos/agoranomos/commit/df70e069fce1bc3ef27dbd53adcceea4011f56ca))
* **stack:** change rows of no journal nearest the edges of the window ([#351](https://github.com/agoranomos/agoranomos/issues/351)) ([2bde240](https://github.com/agoranomos/agoranomos/commit/2bde2407dc94c46ef1fe24072a96fb623b934d46))


### Documentation

* **adr:** accept ADR-0052 ([#355](https://github.com/agoranomos/agoranomos/issues/355)) ([fda49db](https://github.com/agoranomos/agoranomos/commit/fda49db8c1938ce486a9dfb1b3d525eb442b9fd4))
* **adr:** note dbt Core 1.12.7 in ADR-0005 ([#354](https://github.com/agoranomos/agoranomos/issues/354)) ([9fa8ffc](https://github.com/agoranomos/agoranomos/commit/9fa8ffc3b498911e045a54c8c92436edf3e9fa77))
* run local mode on another machine ([#341](https://github.com/agoranomos/agoranomos/issues/341)) ([0b1e3b9](https://github.com/agoranomos/agoranomos/commit/0b1e3b9d02f7247b1bd024fedf87a015782653eb))

## [0.5.0](https://github.com/agoranomos/agoranomos/compare/v0.4.5...v0.5.0) (2026-11-15)


### Features

* **ai:** read the marts only ([#302](https://github.com/agoranomos/agoranomos/issues/302)) ([19f7662](https://github.com/agoranomos/agoranomos/commit/19f7662025c3392e4ba2d51ae91c24e0ea92911a))
* **airflow:** accept the loads and clean the raw layer ([#314](https://github.com/agoranomos/agoranomos/issues/314)) ([ea31b90](https://github.com/agoranomos/agoranomos/commit/ea31b907a9456157162be09d89a27372ab09c0de))
* **airflow:** maintain the core once a day ([#294](https://github.com/agoranomos/agoranomos/issues/294)) ([3a878cc](https://github.com/agoranomos/agoranomos/commit/3a878ccc0dc2c9946bbf08e01c095332a4bb01a9))
* **airflow:** send alerts through Apprise ([#284](https://github.com/agoranomos/agoranomos/issues/284)) ([a7430fc](https://github.com/agoranomos/agoranomos/commit/a7430fc96ecf1476de1c27d75ba032b2420c788e))
* **backup:** take a backup before a migration of the core ([#269](https://github.com/agoranomos/agoranomos/issues/269)) ([f89301e](https://github.com/agoranomos/agoranomos/commit/f89301e9289fc9c263c264448fcb5509e5610d5b))
* **dbt:** keep a rate for every day and currency ([#293](https://github.com/agoranomos/agoranomos/issues/293)) ([7ee85ad](https://github.com/agoranomos/agoranomos/commit/7ee85adb6ffce883273e63bdcd8ed4fbf95d71e0))
* **dbt:** keep the data of an account that leaves the settings ([#303](https://github.com/agoranomos/agoranomos/issues/303)) ([3953502](https://github.com/agoranomos/agoranomos/commit/3953502052535b53128414fa4ed18a890c8acbe3))
* **dbt:** keep the dimensions of the core with their versions ([#281](https://github.com/agoranomos/agoranomos/issues/281)) ([7872c99](https://github.com/agoranomos/agoranomos/commit/7872c999a74d8d02b9cfba0eb84bc609d0bbcce8))
* **dbt:** put an account that fails its checks in quarantine ([#283](https://github.com/agoranomos/agoranomos/issues/283)) ([2bee19f](https://github.com/agoranomos/agoranomos/commit/2bee19f025fee7ebb0c314e0d0651c238b1867bf))
* **dbt:** read only the loads that a run has pinned ([#279](https://github.com/agoranomos/agoranomos/issues/279)) ([7ce1403](https://github.com/agoranomos/agoranomos/commit/7ce14031019f4f0a487cdb031a15a2d6099c66fe))
* **dbt:** serve the marts as views over the core ([#298](https://github.com/agoranomos/agoranomos/issues/298)) ([8638a64](https://github.com/agoranomos/agoranomos/commit/8638a64a7d1df88f9abacbd5e49102942ee07603))
* **dbt:** write the facts of the core by whole days ([#285](https://github.com/agoranomos/agoranomos/issues/285)) ([a95c5e6](https://github.com/agoranomos/agoranomos/commit/a95c5e62c83d1ef43a5a6d23c9639dfbe003241f))
* **dlt:** append each load under its own id ([#273](https://github.com/agoranomos/agoranomos/issues/273)) ([ecae16c](https://github.com/agoranomos/agoranomos/commit/ecae16c5aac0d00b85ab8121330cf3b23ab1339e))
* **dlt:** append the lists of the entities of each load ([#304](https://github.com/agoranomos/agoranomos/issues/304)) ([af4de39](https://github.com/agoranomos/agoranomos/commit/af4de39b4bfe5183880ae23ce74c886e01bbae2e))
* **google-ads:** load into the new raw layer and check the totals of the account ([#295](https://github.com/agoranomos/agoranomos/issues/295)) ([94c9758](https://github.com/agoranomos/agoranomos/commit/94c9758e7f70b8d27a7c1dcf52a442664cef934f))
* **google-ads:** load the history by quarters in the background ([#299](https://github.com/agoranomos/agoranomos/issues/299)) ([894fa03](https://github.com/agoranomos/agoranomos/commit/894fa035cd531d00f112d9bf7ba986f6c887a2f4))
* **metabase:** draw the charts in the orange of the site ([#289](https://github.com/agoranomos/agoranomos/issues/289)) ([b9e1798](https://github.com/agoranomos/agoranomos/commit/b9e17987781e216d9a09b213a8d7d9c74678c717))
* **metabase:** point Metabase at the views and build them at up ([#307](https://github.com/agoranomos/agoranomos/issues/307)) ([6a0557b](https://github.com/agoranomos/agoranomos/commit/6a0557b2c53f083b3269f77afa3e6fc966a8f167))
* **stack:** add the profile of an agency with its measurement ([#313](https://github.com/agoranomos/agoranomos/issues/313)) ([0de5934](https://github.com/agoranomos/agoranomos/commit/0de5934ef2750400ae157db26f0677f0e37ce3ac))
* **stack:** clean the service databases by retention ([#271](https://github.com/agoranomos/agoranomos/issues/271)) ([a3b3be1](https://github.com/agoranomos/agoranomos/commit/a3b3be15909260d192e303c2a5d8d5e02654b754))
* **stack:** load the rates again for a new reporting currency ([#318](https://github.com/agoranomos/agoranomos/issues/318)) ([d212dfc](https://github.com/agoranomos/agoranomos/commit/d212dfcd4e80f825a5c59cb150caa4ac0e68a1e7))
* **warehouse:** apply the migrations of the core once ([#267](https://github.com/agoranomos/agoranomos/issues/267)) ([a83147d](https://github.com/agoranomos/agoranomos/commit/a83147d6fa9c98050a8e6951ebcfefceaacb8cd3))
* **warehouse:** create the tables of the core by migrations ([#268](https://github.com/agoranomos/agoranomos/issues/268)) ([2954b06](https://github.com/agoranomos/agoranomos/commit/2954b06415a1c9e94a1519fddf240b04a4e9cbb8))


### Bug Fixes

* **airflow:** give the DAG processor 640 MiB ([#274](https://github.com/agoranomos/agoranomos/issues/274)) ([2df1014](https://github.com/agoranomos/agoranomos/commit/2df101448f17830e55e99779277052f4a178ba1f))
* **dbt:** build the campaign statistics as a table ([#296](https://github.com/agoranomos/agoranomos/issues/296)) ([c6c9b3d](https://github.com/agoranomos/agoranomos/commit/c6c9b3d2dc8cd5bb17b72860ff78b4ef6ed88bed))
* **deps:** move dnspython and opentelemetry-api to the versions with the security fixes ([#326](https://github.com/agoranomos/agoranomos/issues/326)) ([c21086a](https://github.com/agoranomos/agoranomos/commit/c21086a8ac17ed95df95c5c3ceff6f5f591e8bf9))
* **stack:** drop the relations of v0.4 at the upgrade ([#317](https://github.com/agoranomos/agoranomos/issues/317)) ([b0578c4](https://github.com/agoranomos/agoranomos/commit/b0578c41bec61236641afb74b272602ffd1dcbbd))
* **stack:** give the Celery worker its own limit ([#329](https://github.com/agoranomos/agoranomos/issues/329)) ([b8d81ff](https://github.com/agoranomos/agoranomos/commit/b8d81ff3c124fdc05239812233ebbdfd96f56b74))
* **stack:** shrink the pools in the test of airflow-init ([#323](https://github.com/agoranomos/agoranomos/issues/323)) ([fa1e2b3](https://github.com/agoranomos/agoranomos/commit/fa1e2b3112f1fb0a50315e29461e0adaae5f7b35))


### Performance Improvements

* **dbt:** join the primary conversions in the marts ([#315](https://github.com/agoranomos/agoranomos/issues/315)) ([d7e432a](https://github.com/agoranomos/agoranomos/commit/d7e432a2c157c84d3fbbd85f9ea5d4a05644716e))


### Documentation

* **adr:** accept ADR-0050 and ADR-0051 ([#330](https://github.com/agoranomos/agoranomos/issues/330)) ([cd215f5](https://github.com/agoranomos/agoranomos/commit/cd215f5cf6a8748c48fb4522cdfe3cfd6e4c0141))
* **adr:** connect Meta with an app and a system user ([#328](https://github.com/agoranomos/agoranomos/issues/328)) ([d0d899c](https://github.com/agoranomos/agoranomos/commit/d0d899c023d046ca95117c472daafe7ce6e0b9da))
* **adr:** count the jobs that can run at once ([#308](https://github.com/agoranomos/agoranomos/issues/308)) ([64ecfbb](https://github.com/agoranomos/agoranomos/commit/64ecfbb8f2ab3de16d59c94d3a9d09d79f4517c2))
* **adr:** leave amcheck out of the maintenance ([#301](https://github.com/agoranomos/agoranomos/issues/301)) ([ad2dd16](https://github.com/agoranomos/agoranomos/commit/ad2dd162eee53c24164c772a0184e796b55dfb66))
* **adr:** mark ADR-0034 as superseded in part ([#300](https://github.com/agoranomos/agoranomos/issues/300)) ([4097859](https://github.com/agoranomos/agoranomos/commit/4097859d5acfc30388ed9017033d7fccc1a9c8d5))
* **adr:** take the current day as a load of the one transform ([#327](https://github.com/agoranomos/agoranomos/issues/327)) ([185ef6d](https://github.com/agoranomos/agoranomos/commit/185ef6d57ab94b4a1bd86569a6d84e0cab9bb3a7))
* **caddy:** describe Caddy 2.11.9 ([#309](https://github.com/agoranomos/agoranomos/issues/309)) ([290d492](https://github.com/agoranomos/agoranomos/commit/290d492255d7cb656f95463aa5b3c0385996eab3))
* describe Cosmos 1.16.0, which the stack runs ([#280](https://github.com/agoranomos/agoranomos/issues/280)) ([cb2b4d1](https://github.com/agoranomos/agoranomos/commit/cb2b4d1f3798a3278d8a7fd17469e09d8989a87b))
* describe the warehouse of v0.5 ([#321](https://github.com/agoranomos/agoranomos/issues/321)) ([bad7ad6](https://github.com/agoranomos/agoranomos/commit/bad7ad680de48ca569ae6b8379b1cb09585fd2ae)), closes [#210](https://github.com/agoranomos/agoranomos/issues/210)
* describe Zensical 0.1.0 ([#310](https://github.com/agoranomos/agoranomos/issues/310)) ([bc884c2](https://github.com/agoranomos/agoranomos/commit/bc884c2228e4bb12d3c6c5e19c6efb07217a30a8))
* give the light scheme one orange and a light home ([#286](https://github.com/agoranomos/agoranomos/issues/286)) ([6b774c0](https://github.com/agoranomos/agoranomos/commit/6b774c0550e71380d8c996a8326812e6d0677823))
* give the site the brand style and pictures ([#282](https://github.com/agoranomos/agoranomos/issues/282)) ([8760794](https://github.com/agoranomos/agoranomos/commit/876079401d5068e61efa2ba425a192a3694d6229))

## [0.4.5](https://github.com/agoranomos/agoranomos/compare/v0.4.4...v0.4.5) (2026-11-03)


### Bug Fixes

* **dbt:** name the sources that the marts hold ([#266](https://github.com/agoranomos/agoranomos/issues/266)) ([a01abfb](https://github.com/agoranomos/agoranomos/commit/a01abfb5ead84662075d91488ab07836a5bd0906))
* **google-ads:** read the answers of the API as a stream ([#263](https://github.com/agoranomos/agoranomos/issues/263)) ([05fb679](https://github.com/agoranomos/agoranomos/commit/05fb679d083ed6df04c916b0976bb0709c6cf9c6))
* **stack:** wait for the demo on a slow machine ([#262](https://github.com/agoranomos/agoranomos/issues/262)) ([207e4fd](https://github.com/agoranomos/agoranomos/commit/207e4fd6934e41818489672df3b462088363f4d0))


### Documentation

* **adr:** mark the v0.4.x part of ADR-0038 in place ([#265](https://github.com/agoranomos/agoranomos/issues/265)) ([32a9c78](https://github.com/agoranomos/agoranomos/commit/32a9c7845ce6a502c6bb5a55132666baaa8818c3))
* **adr:** record the check of a dbt build at the limit ([#261](https://github.com/agoranomos/agoranomos/issues/261)) ([72d7d42](https://github.com/agoranomos/agoranomos/commit/72d7d429cc73bb11f4bda11793bf63a0d216e997))

## [0.4.4](https://github.com/agoranomos/agoranomos/compare/v0.4.3...v0.4.4) (2026-11-03)


### Bug Fixes

* **google-ads:** take primary actions from Google ([11627a2](https://github.com/agoranomos/agoranomos/commit/11627a265fbce0c1904cb8f3c796d951d66b2ebb)), closes [#184](https://github.com/agoranomos/agoranomos/issues/184)
* **google-ads:** take the primary conversions from the account ([#260](https://github.com/agoranomos/agoranomos/issues/260)) ([11627a2](https://github.com/agoranomos/agoranomos/commit/11627a265fbce0c1904cb8f3c796d951d66b2ebb))
* **metabase:** set the values of fields, the scan and the cache from the code ([#245](https://github.com/agoranomos/agoranomos/issues/245)) ([da6211a](https://github.com/agoranomos/agoranomos/commit/da6211aafdd0dd3fa8e5794e725a8d478359adaa))


### Performance Improvements

* **dlt:** load the raw tables with COPY ([#247](https://github.com/agoranomos/agoranomos/issues/247)) ([b37eda4](https://github.com/agoranomos/agoranomos/commit/b37eda493b62e49c4b8b34214092230bd72e1fa4))


### Documentation

* **adr:** accept the pin before the transform ([#257](https://github.com/agoranomos/agoranomos/issues/257)) ([5df2468](https://github.com/agoranomos/agoranomos/commit/5df2468fe904eeb36cd8bf1d28e62a659524fb19))
* **adr:** propose to pin the loads before the transform ([#251](https://github.com/agoranomos/agoranomos/issues/251)) ([781695d](https://github.com/agoranomos/agoranomos/commit/781695d6322a1bd3160e7d1d0b45c9783a18ff30))
* **adr:** record the check of partitions ([9adad7f](https://github.com/agoranomos/agoranomos/commit/9adad7f50a51c16c721b3c56169045afbcc8e66c)), closes [#189](https://github.com/agoranomos/agoranomos/issues/189)
* **adr:** record the check of partitions under readers ([#252](https://github.com/agoranomos/agoranomos/issues/252)) ([9adad7f](https://github.com/agoranomos/agoranomos/commit/9adad7f50a51c16c721b3c56169045afbcc8e66c))
* **adr:** record the check of retention ([ae8b07a](https://github.com/agoranomos/agoranomos/commit/ae8b07a9aa6120a0d34212a3d716e3372c5971de))
* **adr:** record the check of the pinning of loads ([#250](https://github.com/agoranomos/agoranomos/issues/250)) ([4d42988](https://github.com/agoranomos/agoranomos/commit/4d429884b0e9233c27a634e52687947419dc0902))
* **adr:** record the check of the retention of service data ([#253](https://github.com/agoranomos/agoranomos/issues/253)) ([ae8b07a](https://github.com/agoranomos/agoranomos/commit/ae8b07a9aa6120a0d34212a3d716e3372c5971de))

## [0.4.3](https://github.com/agoranomos/agoranomos/compare/v0.4.2...v0.4.3) (2026-11-01)


### Bug Fixes

* **airflow:** start the transform on any loaded asset ([#242](https://github.com/agoranomos/agoranomos/issues/242)) ([08d9bf1](https://github.com/agoranomos/agoranomos/commit/08d9bf123af6a531f095208dcce3329da15c6e30))
* **backup:** keep twelve monthly backups by default ([#239](https://github.com/agoranomos/agoranomos/issues/239)) ([dcb66c9](https://github.com/agoranomos/agoranomos/commit/dcb66c9f7506b6b1c85b923096b7afa3564b4d0d))
* **google-ads:** load the other accounts when one fails ([#240](https://github.com/agoranomos/agoranomos/issues/240)) ([8a6aeb4](https://github.com/agoranomos/agoranomos/commit/8a6aeb4cce2df90a51e73f61bb52e8b7197e1e1e))
* **stack:** derive the settings of PostgreSQL from the memory limit ([#243](https://github.com/agoranomos/agoranomos/issues/243)) ([a5e37a7](https://github.com/agoranomos/agoranomos/commit/a5e37a7d323447381c73144cc653f1d54afee95a))


### Documentation

* **adr:** record the check of the watcher mode ([#246](https://github.com/agoranomos/agoranomos/issues/246)) ([5badf59](https://github.com/agoranomos/agoranomos/commit/5badf594bdb8f8b46e2c3c1b98fdea458c0758cb))

## [0.4.2](https://github.com/agoranomos/agoranomos/compare/v0.4.1...v0.4.2) (2026-10-31)


### Bug Fixes

* **metabase:** count Metabase's own type as a fill ([#172](https://github.com/agoranomos/agoranomos/issues/172)) ([ab9ddc2](https://github.com/agoranomos/agoranomos/commit/ab9ddc221d5f16682e42f4dfa0dde46314098ff4))


### Documentation

* **adr:** propose the data architecture of v0.5 ([#173](https://github.com/agoranomos/agoranomos/issues/173)) ([043a7a5](https://github.com/agoranomos/agoranomos/commit/043a7a51959f1cebf3e241f1601fe3ea079af4ee))
* say that a load replaces each table on its own ([#175](https://github.com/agoranomos/agoranomos/issues/175)) ([648159c](https://github.com/agoranomos/agoranomos/commit/648159ca61d7e7b8114624d11ec4b4d62bd4dd90))

## [0.4.1](https://github.com/agoranomos/agoranomos/compare/v0.4.0...v0.4.1) (2026-10-31)


### Bug Fixes

* **dbt:** build the model without the demo ([#156](https://github.com/agoranomos/agoranomos/issues/156)) ([5e4e79c](https://github.com/agoranomos/agoranomos/commit/5e4e79c42033992b2e70b884c3f2f39263167b57))
* **metabase:** name both axes of a chart ([#164](https://github.com/agoranomos/agoranomos/issues/164)) ([9601fa1](https://github.com/agoranomos/agoranomos/commit/9601fa110274fa6f62923237dedc1fb9e5e70fcb))
* write the name in lower case in the stack ([#163](https://github.com/agoranomos/agoranomos/issues/163)) ([10f663b](https://github.com/agoranomos/agoranomos/commit/10f663b1afb81daab38c996100f09f13a6bcce4b))


### Documentation

* bring the guides up to v0.4.0 ([#159](https://github.com/agoranomos/agoranomos/issues/159)) ([579a0da](https://github.com/agoranomos/agoranomos/commit/579a0da8386d43a734b30909c4fafa2d23491886))
* show Google Ads in the pipeline picture ([#161](https://github.com/agoranomos/agoranomos/issues/161)) ([236e884](https://github.com/agoranomos/agoranomos/commit/236e884f63f56d086ddd874a95b400d41774f486))
* show the dashboard Advertising in the README ([#165](https://github.com/agoranomos/agoranomos/issues/165)) ([3c1bd13](https://github.com/agoranomos/agoranomos/commit/3c1bd13b7b332e01ee0cf2a035baed49bc654a36))
* write the name in lower case ([#160](https://github.com/agoranomos/agoranomos/issues/160)) ([d0ab89e](https://github.com/agoranomos/agoranomos/commit/d0ab89ec0fd10f689c8abc4750e1a7053bc27332))

## [0.4.0](https://github.com/agoranomos/agoranomos/compare/v0.3.3...v0.4.0) (2026-10-30)


### Features

* load the Google Ads accounts of the deployment ([#143](https://github.com/agoranomos/agoranomos/issues/143)) ([f044c00](https://github.com/agoranomos/agoranomos/commit/f044c00d73bc1dc566e442be3e029129c25ad9a3))
* load the reference rates of the ECB ([#142](https://github.com/agoranomos/agoranomos/issues/142)) ([5e7e9cb](https://github.com/agoranomos/agoranomos/commit/5e7e9cbb173cd0052addd974c484928e903ba867))
* **metabase:** add the dashboard Advertising ([#151](https://github.com/agoranomos/agoranomos/issues/151)) ([02224e1](https://github.com/agoranomos/agoranomos/commit/02224e17853ed7665e7335a84ff51511eed7c766))
* **metabase:** give the marts their foreign keys ([#150](https://github.com/agoranomos/agoranomos/issues/150)) ([fcf06fa](https://github.com/agoranomos/agoranomos/commit/fcf06fa20862e478537d57fafe96f8d7497a1c03))
* **metabase:** keep the KPIs as metrics of Metabase ([#149](https://github.com/agoranomos/agoranomos/issues/149)) ([606e8c5](https://github.com/agoranomos/agoranomos/commit/606e8c5ccb82c25473e81bfcdd630ce55671b2d5))
* model the ad groups and the ads ([#148](https://github.com/agoranomos/agoranomos/issues/148)) ([671bfce](https://github.com/agoranomos/agoranomos/commit/671bfce6a369718cd7d6f62e7ecb80ba2067dac4))


### Bug Fixes

* **dbt:** reduce the campaign days before the join ([#153](https://github.com/agoranomos/agoranomos/issues/153)) ([43d9d72](https://github.com/agoranomos/agoranomos/commit/43d9d7222c0ebf26790f8be3dc61a629d40fc7ec))


### Documentation

* **adr:** accept ADR-0032, ADR-0033 and ADR-0034 ([#147](https://github.com/agoranomos/agoranomos/issues/147)) ([eeaf39b](https://github.com/agoranomos/agoranomos/commit/eeaf39b38deba5b6999806b1f2f9119ecf45ff1f))
* **adr:** propose ADR-0034, the data sets of the marts ([#145](https://github.com/agoranomos/agoranomos/issues/145)) ([12798f4](https://github.com/agoranomos/agoranomos/commit/12798f40af16bad695b90655ac795941eb64530a))

## [0.3.3](https://github.com/agoranomos/agoranomos/compare/v0.3.2...v0.3.3) (2026-10-29)


### Documentation

* support Claude, ChatGPT and Gemini first ([#140](https://github.com/agoranomos/agoranomos/issues/140)) ([b1e9077](https://github.com/agoranomos/agoranomos/commit/b1e9077a8ba4feaaa04bd270ef2e9a6d52ae0933))

## [0.3.2](https://github.com/agoranomos/agoranomos/compare/v0.3.1...v0.3.2) (2026-10-29)


### Documentation

* describe the AI access of v0.3.0 as built ([#136](https://github.com/agoranomos/agoranomos/issues/136)) ([0de66ba](https://github.com/agoranomos/agoranomos/commit/0de66ba7bd5f827207dbeb7ee7da378ceeb0972d))
* draw the MCP servers in the pipeline picture ([#138](https://github.com/agoranomos/agoranomos/issues/138)) ([cfad062](https://github.com/agoranomos/agoranomos/commit/cfad062ea225dffadcdeeafcf549cab669fb482a))

## [0.3.1](https://github.com/agoranomos/agoranomos/compare/v0.3.0...v0.3.1) (2026-10-28)


### Bug Fixes

* **airflow:** move certifi and opentelemetry-api to the versions with the security fixes ([#134](https://github.com/agoranomos/agoranomos/issues/134)) ([2112840](https://github.com/agoranomos/agoranomos/commit/2112840a96b6216d071c08416aff1018a677f9dc))


### Documentation

* say that ChatGPT is not checked yet, and that a docs commit makes a patch release ([#133](https://github.com/agoranomos/agoranomos/issues/133)) ([7ba175e](https://github.com/agoranomos/agoranomos/commit/7ba175eab4801017360ca852cb9a5a062cdfcd1f))
* say that Phase 3 is released as v0.3.0 ([#131](https://github.com/agoranomos/agoranomos/issues/131)) ([206e62e](https://github.com/agoranomos/agoranomos/commit/206e62e16bf4702cc81d559fde92747cd09cda13))

## [0.3.0](https://github.com/agoranomos/agoranomos/compare/v0.2.1...v0.3.0) (2026-10-28)


### Features

* **ai:** add the product skills for Claude Code and the guide Talk to your data ([#129](https://github.com/agoranomos/agoranomos/issues/129)) ([8a28dbd](https://github.com/agoranomos/agoranomos/commit/8a28dbd09094b19915c45ab22b880a5a411dccc8))
* **ai:** run the MCP servers of the warehouse and of Airflow in the container ai of local mode ([#128](https://github.com/agoranomos/agoranomos/issues/128)) ([46087ed](https://github.com/agoranomos/agoranomos/commit/46087edfa44d8c0ae759911186fa95e085b1d7b1))
* **caddy:** close the registration of OAuth clients and keep tokens to the MCP server of Metabase ([#111](https://github.com/agoranomos/agoranomos/issues/111)) ([a8ca1e0](https://github.com/agoranomos/agoranomos/commit/a8ca1e07e96754d7217a1a6db45987038f014651))
* **metabase:** add the settings of AI access in Metabase, with off as the only level ([#110](https://github.com/agoranomos/agoranomos/issues/110)) ([84f157a](https://github.com/agoranomos/agoranomos/commit/84f157a3893f8af355b54ab157826778612876f9))
* **metabase:** register, list and revoke the OAuth clients of its MCP server ([#116](https://github.com/agoranomos/agoranomos/issues/116)) ([04b1ada](https://github.com/agoranomos/agoranomos/commit/04b1adabdb1e820b6cb49725e2f578c60fe426a2))
* **metabase:** set the permissions of the levels of AI access, and offer answers, explore and build ([#112](https://github.com/agoranomos/agoranomos/issues/112)) ([04cce9a](https://github.com/agoranomos/agoranomos/commit/04cce9a4569fc6d23c36ed92ce4d844fbf2a0728))
* **metabase:** warn about AI access on up, and add ai diff and the groups of the setup ([#115](https://github.com/agoranomos/agoranomos/issues/115)) ([a7508d5](https://github.com/agoranomos/agoranomos/commit/a7508d5152666848a560b608663af6a5c3417c4b))


### Documentation

* **adr:** accept ADR-0031 ([#109](https://github.com/agoranomos/agoranomos/issues/109)) ([28095b0](https://github.com/agoranomos/agoranomos/commit/28095b0dcda342dc2a17ede8ac0b3f51620b736b))
* **adr:** propose ADR-0031, register and revoke the OAuth clients of Metabase with the script ([#107](https://github.com/agoranomos/agoranomos/issues/107)) ([3689245](https://github.com/agoranomos/agoranomos/commit/36892451fa6edf613052b3aa2a6a9ec49c318b42))
* publish the site on agoranomos.dev with each release, and prepare the public release ([#130](https://github.com/agoranomos/agoranomos/issues/130)) ([c941b35](https://github.com/agoranomos/agoranomos/commit/c941b35f59ef475f47a45ff444154f0900095c3a))

## [0.2.1](https://github.com/agoranomos/agoranomos/compare/v0.2.0...v0.2.1) (2026-10-21)


### Performance Improvements

* **airflow:** lower the memory limit of the DAG processor from 768 to 512 MiB ([#105](https://github.com/agoranomos/agoranomos/issues/105)) ([3c91f71](https://github.com/agoranomos/agoranomos/commit/3c91f714e61271a317c87624e490b516e2a42e2f))


### Documentation

* **adr:** accept ADR-0030 ([#106](https://github.com/agoranomos/agoranomos/issues/106)) ([771e2d1](https://github.com/agoranomos/agoranomos/commit/771e2d164ec1d0ddd5d3b90d3e2ad6b53fd16a76))
* **adr:** propose ADR-0030, three MCP servers in v0.3.0 with the stdio servers in local mode ([#104](https://github.com/agoranomos/agoranomos/issues/104)) ([e56a77e](https://github.com/agoranomos/agoranomos/commit/e56a77e1055ff7462aca60e59e27b9ac0bad41bf))
* say that Phase 2 is released as v0.2.0 ([#101](https://github.com/agoranomos/agoranomos/issues/101)) ([0fb0c48](https://github.com/agoranomos/agoranomos/commit/0fb0c48d12521634800a96faec04855de3503746))

## [0.2.0](https://github.com/agoranomos/agoranomos/compare/v0.1.5...v0.2.0) (2026-10-21)


### Features

* **airflow:** load the dbt project into Cosmos from a manifest, and run dbt tasks in a pool ([#79](https://github.com/agoranomos/agoranomos/issues/79)) ([595daf9](https://github.com/agoranomos/agoranomos/commit/595daf93624987bf049284c522b48cde99882be0))
* **dbt:** model advertising statistics once, at the grain of a campaign and a day, with a reporting currency ([#94](https://github.com/agoranomos/agoranomos/issues/94)) ([e8fcc17](https://github.com/agoranomos/agoranomos/commit/e8fcc17cc5e0356a13c2119998670fc24b5b2a09))
* **demo:** load the history of four fictional ad platforms and a source of rates ([#82](https://github.com/agoranomos/agoranomos/issues/82)) ([0064de6](https://github.com/agoranomos/agoranomos/commit/0064de604a3b352c418f7ee712d4dddb1f4276e3))
* **demo:** load the new days of the demo every day ([#97](https://github.com/agoranomos/agoranomos/issues/97)) ([4c3872d](https://github.com/agoranomos/agoranomos/commit/4c3872dccc3aeda94111122eaeb122a0b9cc861e))
* **metabase:** keep the content of the package in Metabase as code, view-only for everyone but admins ([#83](https://github.com/agoranomos/agoranomos/issues/83)) ([20f7877](https://github.com/agoranomos/agoranomos/commit/20f78779450782618061161c8ec4157780373f72))
* **metabase:** show the demo in two dashboards with filters ([#96](https://github.com/agoranomos/agoranomos/issues/96)) ([3ecd5c1](https://github.com/agoranomos/agoranomos/commit/3ecd5c13881513c77940d824ce5c41727e1ced17))
* **ops:** record the runs of dbt with elementary and show the pipeline in an Ops collection ([#98](https://github.com/agoranomos/agoranomos/issues/98)) ([15630be](https://github.com/agoranomos/agoranomos/commit/15630bebb9ccab6172510b06230e5cf8a724b0f2))


### Performance Improvements

* **airflow:** ping the Celery worker without starting Airflow ([#84](https://github.com/agoranomos/agoranomos/issues/84)) ([55c343e](https://github.com/agoranomos/agoranomos/commit/55c343e0f3305d226c61b2f7cf0efb4e78a20a6f))


### Documentation

* accept ADR-0027 ([#81](https://github.com/agoranomos/agoranomos/issues/81)) ([c6598b3](https://github.com/agoranomos/agoranomos/commit/c6598b39419eb7adb1db04286893e6b9d85cde8c))
* **adr:** accept ADR-0028 ([#95](https://github.com/agoranomos/agoranomos/issues/95)) ([24fd5d1](https://github.com/agoranomos/agoranomos/commit/24fd5d1660bda9a0ed36342b3fb35ceb09d7a144))
* **adr:** accept ADR-0029 ([#100](https://github.com/agoranomos/agoranomos/issues/100)) ([2140229](https://github.com/agoranomos/agoranomos/commit/2140229b97cf2f6967138df78975752386071a6c))
* **tutorials:** add the tutorial Run Agoranomos locally with demo data ([#99](https://github.com/agoranomos/agoranomos/issues/99)) ([e1f8ce8](https://github.com/agoranomos/agoranomos/commit/e1f8ce888d78d53c559d774ccd5769f8f1ba1e90))

## [0.1.5](https://github.com/agoranomos/agoranomos/compare/v0.1.4...v0.1.5) (2026-10-13)


### Bug Fixes

* **airflow:** keep the metadata database and the signing key away from the Celery worker, and give its results a database of their own ([#78](https://github.com/agoranomos/agoranomos/issues/78)) ([fb27018](https://github.com/agoranomos/agoranomos/commit/fb27018e5e22b1b777e52bb3295e77381b84babf))


### Documentation

* accept ADR-0024 and ADR-0025 ([#75](https://github.com/agoranomos/agoranomos/issues/75)) ([a4f4d2d](https://github.com/agoranomos/agoranomos/commit/a4f4d2d93a801ce343a72ce5f7c795729e28a911))
* decide that one deployment is one business, and model advertising statistics once ([#73](https://github.com/agoranomos/agoranomos/issues/73)) ([9c932bc](https://github.com/agoranomos/agoranomos/commit/9c932bcb1fb6da85f4664ea5991e8ca719c502b0))

## [0.1.4](https://github.com/agoranomos/agoranomos/compare/v0.1.3...v0.1.4) (2026-10-12)


### Performance Improvements

* **airflow:** check the DAG processor and the triggerer cheaply, and parse the DAG files every five minutes ([#68](https://github.com/agoranomos/agoranomos/issues/68)) ([3c66d2b](https://github.com/agoranomos/agoranomos/commit/3c66d2b896c71ad72b322853e9c38a83a5bc56f5))

## [0.1.3](https://github.com/agoranomos/agoranomos/compare/v0.1.2...v0.1.3) (2026-10-12)


### Documentation

* serve the site without third-party hosts ([#66](https://github.com/agoranomos/agoranomos/issues/66)) ([7577a81](https://github.com/agoranomos/agoranomos/commit/7577a819b701bab0c6039410c4f43841a306ac83))

## [0.1.2](https://github.com/agoranomos/agoranomos/compare/v0.1.1...v0.1.2) (2026-10-12)


### Bug Fixes

* **backups:** take a manual backup into the folder of .env after it changed ([#63](https://github.com/agoranomos/agoranomos/issues/63)) ([782c5d6](https://github.com/agoranomos/agoranomos/commit/782c5d6037a5823b32eded69a962185b5aab9d9e))

## [0.1.1](https://github.com/agoranomos/agoranomos/compare/v0.1.0...v0.1.1) (2026-10-12)


### Documentation

* say that Phase 1 is released as v0.1.0 ([#61](https://github.com/agoranomos/agoranomos/issues/61)) ([4bd84d9](https://github.com/agoranomos/agoranomos/commit/4bd84d9b9b59a68b2d337e5fc7f1e613cca72c7f))

## 0.1.0 (2026-10-11)


### Features

* add ./agoranomos with init and preflight ([#15](https://github.com/agoranomos/agoranomos/issues/15)) ([e058f3d](https://github.com/agoranomos/agoranomos/commit/e058f3dc6e16df8a29d722487ee9a74485a60093))
* add Airflow with LocalExecutor by default and a Celery overlay ([#18](https://github.com/agoranomos/agoranomos/issues/18)) ([d0980f8](https://github.com/agoranomos/agoranomos/commit/d0980f83f1f00e72fe00e95a0966ce6d00e9d1e2))
* add Metabase and its first-start setup ([#19](https://github.com/agoranomos/agoranomos/issues/19)) ([48094f7](https://github.com/agoranomos/agoranomos/commit/48094f7f376a4cfdb00940826bfcab26b297b727))
* add server mode, with Metabase behind Caddy on ports 80 and 443 only ([#51](https://github.com/agoranomos/agoranomos/issues/51)) ([58ca054](https://github.com/agoranomos/agoranomos/commit/58ca05416e9d051520c69f51819fd54563238634))
* add the loader and transformer roles of the warehouse ([#21](https://github.com/agoranomos/agoranomos/issues/21)) ([3fd72f7](https://github.com/agoranomos/agoranomos/commit/3fd72f76e6d41efe771749d76d172059811e9c77))
* add the PostgreSQL instances and the stack tests ([#17](https://github.com/agoranomos/agoranomos/issues/17)) ([f969e8a](https://github.com/agoranomos/agoranomos/commit/f969e8a2679c190b627402b02f18505025234ee0))
* apply the brand style to the command line, the demo, the docs site and the README ([#46](https://github.com/agoranomos/agoranomos/issues/46)) ([a630f69](https://github.com/agoranomos/agoranomos/commit/a630f6941dc844386139efa0e2d12fe4a92d3cea))
* back up the databases every day, and restore them with one command ([#55](https://github.com/agoranomos/agoranomos/issues/55)) ([4405b4b](https://github.com/agoranomos/agoranomos/commit/4405b4b64a69aba103e594c8196e1b964fd08643))
* build the Airflow image with dlt, Cosmos and dbt ([#20](https://github.com/agoranomos/agoranomos/issues/20)) ([ad85c7f](https://github.com/agoranomos/agoranomos/commit/ad85c7fd67c46f13d4ee8dd0b55c15e790ce39a5))
* build the marts with dbt through Cosmos ([#23](https://github.com/agoranomos/agoranomos/issues/23)) ([f623ea7](https://github.com/agoranomos/agoranomos/commit/f623ea73eec5cd3a4f0d02988325885ae301796a))
* describe every model and column in dbt ([#29](https://github.com/agoranomos/agoranomos/issues/29)) ([a63ab76](https://github.com/agoranomos/agoranomos/commit/a63ab76abe5ad68511e9e202254fb886e106b6c1))
* give every service a measured memory limit, and describe local mode as built ([#39](https://github.com/agoranomos/agoranomos/issues/39)) ([0744c29](https://github.com/agoranomos/agoranomos/commit/0744c29037be5badd938f61da6f6eb4a512c3c2b))
* give the network of the stack IPv6 in server mode, and keep the scheduler alive at the memory limit ([#58](https://github.com/agoranomos/agoranomos/issues/58)) ([e1cfb12](https://github.com/agoranomos/agoranomos/commit/e1cfb12ef796873259bc6e54eec70c1f0135ad61))
* load demo ad statistics with dlt ([#22](https://github.com/agoranomos/agoranomos/issues/22)) ([f4ecf5a](https://github.com/agoranomos/agoranomos/commit/f4ecf5af6f148ca02d4cee2a350b579ea82562aa))
* make the demo ready on the first start ([#24](https://github.com/agoranomos/agoranomos/issues/24)) ([9d453f5](https://github.com/agoranomos/agoranomos/commit/9d453f509f3e6d836691571618927f229863037b))
* make the kernel stop a task before the scheduler at the memory limit ([#40](https://github.com/agoranomos/agoranomos/issues/40)) ([c5078d0](https://github.com/agoranomos/agoranomos/commit/c5078d041648553917b19e36f1172a08134de286))
* print the Agoranomos banner in up and help ([#27](https://github.com/agoranomos/agoranomos/issues/27)) ([b559e79](https://github.com/agoranomos/agoranomos/commit/b559e79ff5c4447e63ac4e29a6823dc6e7642270))
* push the metadata of the marts to Metabase, with a deployment's overrides ([#30](https://github.com/agoranomos/agoranomos/issues/30)) ([8282e44](https://github.com/agoranomos/agoranomos/commit/8282e447fe3abef9adad1d2d9217dc4c648a87e7))
* read .env as Compose does, limit metabase_reader, and budget the memory by variant and mode ([#49](https://github.com/agoranomos/agoranomos/issues/49)) ([39fc772](https://github.com/agoranomos/agoranomos/commit/39fc7726059d9fc58c9c61a88fdc8103028b3d58))
* sign the sessions of Metabase, keep sign-in addresses at home, and add credentials ([#35](https://github.com/agoranomos/agoranomos/issues/35)) ([dbad25f](https://github.com/agoranomos/agoranomos/commit/dbad25f110367ac9dd3b67a1723f2ab63134fc0c))
* start no service as root, drop every capability, and close the platform databases ([#38](https://github.com/agoranomos/agoranomos/issues/38)) ([47e077c](https://github.com/agoranomos/agoranomos/commit/47e077c22bcf46b2ec1185fd542a0d4c9f5f044e))


### Bug Fixes

* **backups:** trap a hang-up in restore, give platform-db 512 MiB, and accept ADR-0020 ([#56](https://github.com/agoranomos/agoranomos/issues/56)) ([e6a1279](https://github.com/agoranomos/agoranomos/commit/e6a1279b7298d98070854e6fe9a412e03e18b6a0))
* close the findings of the final review of the mart metadata ([#31](https://github.com/agoranomos/agoranomos/issues/31)) ([73784a3](https://github.com/agoranomos/agoranomos/commit/73784a36b902cc8f6d665195da0d7c3afa1bdb3a))
* close the findings of the review of the demo path ([#28](https://github.com/agoranomos/agoranomos/issues/28)) ([9e4d616](https://github.com/agoranomos/agoranomos/commit/9e4d6169d1a4c3002aeea918b3152a8bd1505a2b))


### Documentation

* accept ADR-0013 and ADR-0014 ([#14](https://github.com/agoranomos/agoranomos/issues/14)) ([c0940bb](https://github.com/agoranomos/agoranomos/commit/c0940bbd82756f80ed4c45723728ee5fa438219d))
* accept ADR-0016 ([#32](https://github.com/agoranomos/agoranomos/issues/32)) ([6bb7c1e](https://github.com/agoranomos/agoranomos/commit/6bb7c1e67ed72258af092a21742c44b7d2158193))
* accept ADR-0017 and ADR-0018 ([#45](https://github.com/agoranomos/agoranomos/issues/45)) ([de56e52](https://github.com/agoranomos/agoranomos/commit/de56e522e99e1aa940e6d6d4160cb89b94bf860b))
* accept ADR-0019 and ADR-0021 ([#52](https://github.com/agoranomos/agoranomos/issues/52)) ([a032d5f](https://github.com/agoranomos/agoranomos/commit/a032d5f8c536baa9678ba6add7143276ecff2e27))
* accept ADR-0022 ([#50](https://github.com/agoranomos/agoranomos/issues/50)) ([ffd3454](https://github.com/agoranomos/agoranomos/commit/ffd3454944e8c393c98940cf18639631854fe487))
* add ADR-0013 on extensions and ADR-0014 on starting the stack ([#12](https://github.com/agoranomos/agoranomos/issues/12)) ([eb2ebcf](https://github.com/agoranomos/agoranomos/commit/eb2ebcfaf1e14fffe654a184e267b4a49179f64a))
* add ADRs 0002–0012 ([#3](https://github.com/agoranomos/agoranomos/issues/3)) ([4f1ed3a](https://github.com/agoranomos/agoranomos/commit/4f1ed3af15ef5049e05e1e8088fa0266c63c80ef))
* add community files, AGENTS.md and the full README ([#4](https://github.com/agoranomos/agoranomos/issues/4)) ([ac82d75](https://github.com/agoranomos/agoranomos/commit/ac82d7510c30beee344fd0097b387ef52d69f9f9))
* add documentation skeleton and ADR-0001 ([#2](https://github.com/agoranomos/agoranomos/issues/2)) ([0a5e391](https://github.com/agoranomos/agoranomos/commit/0a5e391dedede94c5890f39e47fd1d443d18bd47))
* close out Phase 0 after the final review ([#6](https://github.com/agoranomos/agoranomos/issues/6)) ([db8bf1f](https://github.com/agoranomos/agoranomos/commit/db8bf1f9156e74035283b2b69b455c9a8fcf063a))
* correct the statements on AI access, the Metabase setup and the audience ([#16](https://github.com/agoranomos/agoranomos/issues/16)) ([885dccc](https://github.com/agoranomos/agoranomos/commit/885dcccfb85238a22d0fd3c58e0386801736f61b))
* deploy on a server, and back up and restore ([#57](https://github.com/agoranomos/agoranomos/issues/57)) ([b91b602](https://github.com/agoranomos/agoranomos/commit/b91b602bccf8a65c7a1000d2cee19a21adf1a4ff))
* describe the end-to-end demo as built ([#25](https://github.com/agoranomos/agoranomos/issues/25)) ([f1a3b1f](https://github.com/agoranomos/agoranomos/commit/f1a3b1f12e49e5094e10c6ef35f1d2050b7107e8))
* indent nested lists by four spaces, and check it in a hook ([#43](https://github.com/agoranomos/agoranomos/issues/43)) ([e6122c7](https://github.com/agoranomos/agoranomos/commit/e6122c7b7ea3d4ca84943cfa9436ce4cedae80d5))
* propose ADR-0017 and ADR-0018, levels of AI access and the content of the package in Metabase ([#44](https://github.com/agoranomos/agoranomos/issues/44)) ([44d0aae](https://github.com/agoranomos/agoranomos/commit/44d0aaefef00c65e7c974415a5f801cfe801917b))
* show the demo dashboard in the colors of the project, in light and dark ([#47](https://github.com/agoranomos/agoranomos/issues/47)) ([e569cff](https://github.com/agoranomos/agoranomos/commit/e569cffebebd3126384eab4591d46aab20262588))
* start Phase 1 with the follow-ups of the Phase 0 review ([#10](https://github.com/agoranomos/agoranomos/issues/10)) ([8d6040f](https://github.com/agoranomos/agoranomos/commit/8d6040f701b6c99c4fcad9540b764ab206c1371f))
