---
status: proposed
date: 2026-12-13
decision-makers: Andrei Gromov
---

# Enforce the contracts of dbt on the marts alone, and test each fact for its partitions

## Context and Problem Statement

[ADR-0038](0038-load-by-copy-and-write-the-core-by-whole-days.md) makes two promises about tests. Its bullet "Tests" says "Contracts of dbt on the models of L1 and on the views", and its bullet "The tables of the core" says that "a singular test checks that each fact has `relkind = 'p'`". L1 is the schema `staging` of [ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md): a view of dbt for each raw table, with the types and names of the common vocabulary and the amounts as `numeric(18,6)`. The views are the marts, which [ADR-0037](0037-serve-the-marts-as-views-over-the-core.md) serves as views over the core. An audit of 24 November 2026 found that the repository keeps neither promise in full (finding F7, [#537](https://github.com/agoranomos/agoranomos/issues/537)). As of 13 December 2026, the fourteen marts have enforced contracts (`dbt/models/marts/_marts__models.yml`) and the 78 staging models have none. No test of dbt reads `relkind`: only the stack test `tests/stack/test_core_tables.py` checks it, on the stacks of CI and never on a deployment.

The Airflow image pins dbt-core 1.12.8 and dbt-postgres 1.11.0 (`airflow/dbt-requirements.txt`). The reference of `contract` in the dbt documentation (docs.getdbt.com, as of December 2026) and the macros of dbt-adapters on GitHub describe what an enforced contract does:

* It applies to models materialized as `table`, `view` or `incremental`. Ephemeral models, snapshots, seeds and sources take no contract.
* On a view it checks the names and the types of the columns, with no constraints. Before `create view`, dbt runs the SQL of the model and a query built from the YAML, each with no rows, and fails the build when the names, their number or their types differ (`assert_columns_equivalent`). Every column needs its `data_type` in the YAML.
* It compares types without their size, precision or scale: to a contract, `numeric(18,6)` and `numeric` are the same type.
* An incremental model takes a contract only with `on_schema_change` set to `append_new_columns` or `fail`.

The staging models hold 822 columns in 78 models: 76 views and the two tables of the newest loads. Their types come from the casts in their SQL, which for a source is the macro of the shape of its API (`dbt/macros/shapes/`). The raw tables beneath them have types that dlt freezes (`data_type: freeze`, G0 of ADR-0035), and `relation_or_empty` gives the same types before the first load. Above staging, the tables of the core have the types that their migrations fix, each model of a fact casts each column to the exact type of its table, and `on_schema_change: fail` stops a model of the core whose columns or types differ from its table. G1 checks, for each account, that its spend as raw gives it has at most six decimal places.

Which models carry an enforced contract, and how does the transform check that each fact is still partitioned?

## Decision Drivers

* A check earns its place by finding a mistake that no other check finds, before the mistake reaches the core or a reader.
* A new source should not bring a long list of types that must be kept in step with its shape macro, unless something real depends on that list.
* The check of the partitions runs on every deployment, in the run that writes the facts, and stops the acceptance when it fails.

## Considered Options

For the contracts:

* Contracts on the marts alone
* Contracts on every staging model, as ADR-0038 says
* Contracts on the staging models of the facts
* Contracts on the models of the core too

For the check of the partitions:

* A generic test on each fact
* One singular test over the five facts
* A singular test for each fact

## Decision Outcome

Chosen options: "Contracts on the marts alone" and "A generic test on each fact". A contract on staging would compare only what the casts of the shape macros and the tables of the core already fix, and G1 already checks, and it cannot see the precision of an amount, the one type that L1 exists to give. The marts are the interface for people and for AI clients, so their columns and types stay fixed. The generic test runs in the task of each fact, which a singular test over the five could not do.

In practice this means:

* **Contracts.** The fourteen marts keep their enforced contracts. A contract is checked when a view is built: by `marts-init` at each `./agoranomos up`, and by a run of the transform for a view that does not exist ([ADR-0039](0039-run-one-dbt-build-in-the-watcher-mode.md)). The staging, intermediate, core and `ops` models have no contract. A type in staging is fixed by the cast of its shape macro. A type in the core is fixed by its migration, and `on_schema_change: fail` holds each model of the core to it.
* **The test of the partitions.** `partitioned` (`dbt/tests/generic/partitioned.sql`) is a generic test of the project on each of the five facts. It is an error and carries the tag `critical`. It runs after the write, in the task of the fact, and looks up the table of the model in `pg_class`: it fails unless the `relkind` is `p`, or when the table is missing. A table that dbt made itself, as a full refresh would, has no partitions, so the test fails, the run goes red, and the run accepts no load ([ADR-0046](0046-pin-the-loads-before-the-transform-and-accept-them-before-the-cleanup.md)).

This record supersedes two parts of ADR-0038, and the rest of it stays accepted. In its bullet "Tests", the words "on the models of L1 and", since the contracts now stand on the views of the marts alone. In its bullet "The tables of the core", the words "a singular test", since the check is now a generic test on each fact.

### Consequences

* Good, because no list of 822 types has to be kept in step with the shape macros, and a new source adds none.
* Good, because each run checks the partitions on every deployment, with one query of the catalog for each fact.
* Bad, because a change of a shape macro that changes the type of a staging column is not stopped when the view is built. It is found where the column meets a cast of the core or a check of G1, or in the stack tests of CI. A column of the entities that only a snapshot of the versions reads keeps the type that staging gives it, as no contract can hold a snapshot.

### Confirmation

A unit test in `tests/unit/test_dbt_project.py` checks that the generic test reads `relkind` `p` for the schema and the name of its model, and that each of the five facts, and no other model, carries it with the tag `critical`. Another unit test already checks that each mart has an enforced contract. A stack test in `tests/stack/test_ops.py` checks that the last successful run of the transform recorded the test as passed on the five facts, with the severity `error`.

## Pros and Cons of the Options

### Contracts on the marts alone

* Good, because the columns that Metabase, the questions of people and AI clients read keep their names and types, and a change of a mart fails its build.
* Good, because no layer below the marts gets a third copy of its types.
* Bad, because a mistake of a type in staging is found later, as the consequences above say.

### Contracts on every staging model, as ADR-0038 says

* Good, because the name and type of each staging column would be written down and checked before its view is built.
* Bad, because it takes a `data_type` for each of the 822 columns of the 78 models, a third copy of each type beside its shape macro and its table in the core, and every new source adds its own.
* Bad, because the contract cannot see the type that L1 exists to give. It compares `numeric(18,6)` and `numeric(38,9)` as the same type, so it would not notice an amount that lost its cast to six places. G1 checks the decimal places of the spend of each account in raw instead.
* Bad, because it would find only a change in the code: the raw types are frozen, and the stack tests of CI run every change of the code before it merges.

### Contracts on the staging models of the facts

* Good, because the list would cover only the models whose rows reach the facts: the statistics, the conversions, the sessions and the totals, 549 columns in 41 models.
* Bad, because it is equally blind to precision. The models of the facts already cast each column to the exact type of their table, and G2 compares their sums with staging after each write.

### Contracts on the models of the core too

* Good, because dbt allows a contract on an incremental model with `on_schema_change: fail`, which the models of the core have.
* Bad, because the table already exists from its migration, and `on_schema_change: fail` already compares the columns and types of each model with it on each run. The versions of the entities are snapshots, which take no contract.

### A generic test on each fact

* Good, because one file of SQL checks every fact, and each fact runs it in its own task right after the write.
* Good, because a new fact needs one line in its YAML, which a unit test asks for.
* Bad, because it is not the singular test that ADR-0038 names.

### One singular test over the five facts

* Good, because it is what ADR-0038 says.
* Bad, because a test that reads several nodes runs only in the task of a node that depends on all of them (`TestIndirectSelection.BUILDABLE`, [ADR-0028](0028-build-each-node-of-dbt-with-its-tests-in-one-task.md)). No model depends on all five facts, so the test would run in no task unless one fact named the four others in a line `depends_on`, which would chain facts that do not depend on each other.

### A singular test for each fact

* Good, because each runs in the task of its fact, as the generic test does.
* Bad, because the five files would hold the same SQL with different names.

## More Information

* **Implementation status, as of December 2026:** proposed in the pull request that adds the test `partitioned` to the five facts, with its unit and stack tests, and changes the data model reference and `CONTRIBUTING.md`. The contracts of the marts have been in place since v0.2.0 ([ADR-0016](0016-keep-the-metadata-of-the-marts-as-code.md)), and they stayed when the marts became views over the core ([ADR-0037](0037-serve-the-marts-as-views-over-the-core.md)).
* Related decisions: the layers and the gates ([ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md)), the core ([ADR-0036](0036-model-the-core-as-narrow-facts-and-versioned-dimensions.md)), the marts as views ([ADR-0037](0037-serve-the-marts-as-views-over-the-core.md)) and the load and the write ([ADR-0038](0038-load-by-copy-and-write-the-core-by-whole-days.md)).
* Revisit this record if a contract of dbt starts to compare precision and scale, or if a source loads into raw without frozen types.
