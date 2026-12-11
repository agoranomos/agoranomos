---
status: accepted
date: 2026-12-11
decision-makers: Andrei Gromov
---

# Supersede a part of a record, and keep the rest of it accepted

## Context and Problem Statement

[ADR-0001](0001-record-architecture-decisions.md) defines one way to change a decision: a new record supersedes the old one, whose status becomes `superseded`. Most changes since have replaced a part of a decision and left the rest in force, and those records kept the status `accepted` with a line `Superseded in part by` under their title: on 11 December 2026, 32 such lines on 22 records. ADR-0001 does not define this form, and an audit of the project named the gap.

How does a new record replace a part of an accepted one, and what does the old record show?

## Decision Drivers

* A reader sees under the title of a record which parts of it no longer hold, and where the decision is now.
* An accepted record keeps its text, and its status says whether its decision is in force.

## Considered Options

* A form for a part of a record
* Supersede only whole records
* Edit the old decision in place
* Leave the practice undefined

## Decision Outcome

Chosen option: "A form for a part of a record", because it writes down what 22 records already do and keeps every record as it was accepted. The maintainer chose it on 11 December 2026.

* **The new record** may supersede a part of an accepted record: named sentences, bullets or sections of its decision, while the rest stays in force. Its decision names each part that it supersedes, and of which record.
* **The old record** keeps its text, its `date` and its status `accepted`. Under its title it gets one line for each record that supersedes a part of it, in the order of those records: `Superseded in part by [ADR-NNNN](NNNN-title.md): <the part>, as <why, in a few words>. The rest of this record stays accepted.` The part is quoted, or named by the section or bullet that holds it.
* **When nothing is left.** Once no part of the decision of a record is in force, its status becomes `superseded`, as ADR-0001 says, with a line `Superseded by` that names the record or records that replaced it.
* **The index** shows the status of the record, so a record superseded in part stays `accepted` there.

This record supersedes in part the sentence of "Lifecycle" in ADR-0001 on a changed decision, which now applies once nothing of the old decision is left in force.

### Consequences

* Good, because `accepted` keeps meaning that a decision is in force, in whole or in part, and the lines that exist need no change.
* Bad, because a reader has to follow the lines under a title to know which text of the record still holds, and the index does not show that a part changed.

## Pros and Cons of the Options

### Supersede only whole records

The new record would copy the parts that stay in force and supersede the old record whole.

* Good, because each subject has one record in force.
* Bad, because a change of one bullet copies the rest of a decision, and the copy can drift from it.

### Edit the old decision in place

* Good, because one record states the current decision.
* Bad, because ADR-0001 refuses it: an accepted record keeps its decision, so that its history stays readable.

### Leave the practice undefined

* Good, because it needs no record.
* Bad, because ADR-0001 then says that a changed decision makes its record `superseded`, which 22 records in force contradict.

## More Information

* **Implementation status, as of December 2026:** this record adds the line of ADR-0001 and a sentence on the form to the [index](index.md). A few earlier lines name several records, or no reason, and stay as they are. No record superseded in part has lost the whole of its decision.
* Revisit this record if the lines under the titles grow too long to read.
