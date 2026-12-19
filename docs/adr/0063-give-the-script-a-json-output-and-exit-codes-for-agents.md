---
status: accepted
date: 2026-12-13
decision-makers: Andrei Gromov
---

# Give the script a JSON output and exit codes for agents

## Context and Problem Statement

A coding agent, such as Claude Code, Codex or Antigravity ([ADR-0033](0033-support-claude-chatgpt-and-gemini-first.md)), installs agoranomos as a person does: it runs `./agoranomos up`, waits, and says what came of it. C12 of the roadmap ([#232](https://github.com/agoranomos/agoranomos/issues/232)) is to write a skill of installation for it and a stack test of the scenario. Today everything that `./agoranomos` prints is text for a person, and its words change with each release; every failure exits with 1, so an agent cannot tell a call that it got wrong from a machine with too little memory, a service that failed, or a stack that is up without its demo. `up`, `status` and `preflight` never ask a question, and the colors already follow whether each stream is a terminal ([ADR-0014](0014-start-the-stack-with-one-script.md)), so what is missing is an output that a program reads and codes that say what went wrong.

The script is POSIX sh and needs nothing but Docker and the standard tools of macOS, Linux and WSL2 (ADR-0014). Once agents and their tests parse the output, its shape is a contract that is hard to change.

How do `up`, `status` and `preflight` tell an agent what happened, and how does that output change across releases?

## Decision Drivers

* An agent reads the result of a command without parsing words that change, and a test asserts on it.
* The script stays POSIX sh with no new dependency: no `jq`, no Python on the host.
* A person who runs the commands sees the same text as before.
* The contract can grow without breaking a reader, and says when it breaks.
* The output is there whatever ends the command, also a failure deep in a function or an interrupt.

## Considered Options

* One JSON document at the end, written by the script, with the lines for a person as messages
* JSON Lines: one object for each line and each look at the services, while the command runs
* Exit codes only, with the text as it is
* `jq` on the host, or a job in a container that writes the JSON

## Decision Outcome

Chosen option: "One JSON document at the end, written by the script, with the lines for a person as messages", because an agent runs a command and reads its whole output at the end, and one document gives it the outcome, the facts and every line that the command would show a person, from the same run, with nothing but awk. The JSON Lines option is left out for now (see below).

* **`--json`.** `up`, `status` and `preflight` take `--json`. The command then prints one JSON document on its standard output when it ends, whatever ends it, and nothing else there; warnings and errors also go to the standard error, as without it, and so does the output of Docker. `--json` is asked for, never switched on because the output is not a terminal, so a person who pipes `status` keeps the text.
* **The document.** For every command: `format_version` (an integer, 1), `command`, `exit_code`, `ok` (whether the code is 0), `release` (the version of `version.txt`, or null), `mode` (`local` or `server`) and `messages`, each line that the command says to a person, in order, as `{"level": "info" | "warning" | "error", "text": ...}`. `up` and `preflight` add `preflight`: the number of problems and what Docker reported (`engine`, `compose`, `architecture`, `cpus`, `memory_mb`), or null when the checks did not run to their end. `up` and `status` add `services`: each container that `docker compose ps --all` lists, with `name`, `state`, `health`, `exit_code`, `ready` (a one-shot job that exited with 0, or a service that runs and is healthy or has no health check, as `up` waits for them) and `active` (its profile is in `COMPOSE_PROFILES`), or null when `up` stopped before its wait. `up` adds `addresses`: Airflow and Metabase once the stack is up, or null.
* **The version.** `format_version` changes only when a field is removed or renamed, or its type or meaning changes. A new field, a new message, a new value of a text field such as `state`, or an exit code for a new case keeps it. A reader ignores a field that it does not know, and treats an exit code that it does not know as a failure. The texts of the messages are for people and agents to read, and no contract: a test does not compare them.
* **The exit codes.** 0 when the command is done, and 1 when it failed for a cause that has no code of its own, as before. 2 for a call that the command does not take: an unknown command, or an option that `up`, `status` or `preflight` does not take. 3 when preflight stopped: Docker is missing or does not answer, or the machine or `.env` has a problem; `--force` turns the problems of memory, CPUs and disk into warnings, as before. 4 when the stack did not start: `docker compose up` failed, a service failed, or the wait ran out. 5 when the stack is up but not complete: the demo is not ready, or the OAuth clients of Metabase are not deleted at the level `off` ([ADR-0031](0031-register-and-revoke-the-oauth-clients-of-metabase-with-the-script.md)). `restore` runs the checks of preflight and starts the stack, so it exits with 3, 4 and 5 in the same cases. The other commands keep 0 and 1, and `metadata diff` and `ai diff` keep their own 0, 1 and 2. With `--json`, an interrupt ends a command with 130, 143 or 129, as it ends `restore`, and the document is still written.
* **No `doctor`.** The roadmap named a `doctor` command. `preflight` is the check of the machine and of `.env`, and `status` that of a running stack, so `preflight --json` is that check, and no command of a second name does the same.

The script writes the document itself. At the start, `--json` keeps the standard output aside and sends that of the shell into a temporary file, where each line that a function or a tool prints becomes an `info` message, and warnings and errors add theirs. A trap of `EXIT` writes the document with the exit code, so every way out of the script writes it. One awk function escapes the strings, in the C locale.

### Consequences

* Good, because an agent and a test read the outcome of `up` from fields and a code, and the lines for a person come with it, in their order.
* Good, because nothing is added to what the host needs, and the text without `--json` stays as it was.
* Good, because the version and its rule tell a reader what may change: fields may be added, and nothing that it reads goes away within a version.
* Bad, because a person who runs `up --json` sees nothing on the standard output until the end, which can be up to 40 minutes on a first start with the demo: only warnings, errors and the output of Docker show on the standard error meanwhile.
* Bad, because the lines about the migrations, the rates and the backups in `status` are messages, not fields; an agent reads their text until a field is added for them.
* Bad, because scripts that compared the exit code of these commands with 1 now get 2 to 5 for some failures; any code but 0 is still a failure.

## Pros and Cons of the Options

### JSON Lines while the command runs

* Good, because a reader sees each message and each look at the services as it comes, which helps with a wait of many minutes.
* Bad, because the reader has to put the stream together, and the outcome comes as the last line in any case; the tools of coding agents return the output of a command when it ends.
* Neutral, because it can be added later beside the document, as an option of its own.

### Exit codes only

* Good, because it is the smallest change.
* Bad, because an agent still parses the text for the services that failed, the addresses and the problems of preflight.

### `jq` on the host, or a job in a container

* Good, because a real JSON tool writes the output.
* Bad, because `jq` is not among the tools that ADR-0014 lets the script need, and a job in a container cannot run before Docker answers and the images exist, which is when preflight runs.

## More Information

* **Implementation status, as of December 2026:** in place: `--json` of `up`, `status` and `preflight`, and the exit codes. The skill of installation that reads them, `install-agoranomos` of `.claude/skills/`, is in place since December 2026, with a stack test that walks its steps on the stack of CI (C12, [#232](https://github.com/agoranomos/agoranomos/issues/232)).
* [Command line](../reference/command-line.md#output-for-agents) describes the document and the codes.
* `update`, which came on 14 December 2026, after this record was written ([#504](https://github.com/agoranomos/agoranomos/issues/504)), passes on the code of the `up` of the new release, and has a code of its own for a new case: 10, when the `init` of that release changed `.env` and `update` left the start to `up` ([Exit codes](../reference/command-line.md#exit-codes)).
* `status` names the accounts in quarantine since 18 December 2026, after this record was written ([#591](https://github.com/agoranomos/agoranomos/issues/591), [ADR-0035](0035-keep-four-layers-and-erase-the-raw-layer-after-acceptance.md)): its document has them in a new field, `quarantine`, which keeps `format_version` 1, as this record allows for a new field, and `status` exits with 0 while an account is in quarantine, as with any other warning ([Output for agents](../reference/command-line.md#output-for-agents)).
* Related decisions: [ADR-0014](0014-start-the-stack-with-one-script.md) (the script and its dependencies) and [ADR-0033](0033-support-claude-chatgpt-and-gemini-first.md) (the AI clients and their coding agents).
* Revisit this record when an agent needs a field for a line that is a message today, such as the age of the last backup, or a stream of events during the wait of `up`.
