"""The product skills of .claude/skills: each has the form that Claude Code reads, its links lead
to files and headings of the repository, and the guide and AGENTS.md name every skill. The skill of
installation names commands, options, fields of the JSON output, exit codes and MCP tools, each of
which the code has: the help of ./agoranomos, the reference of the command line, ai/tools.yaml and
.mcp.json. tests/stack/test_install_skill.py runs its steps on a stack."""

import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS = REPO_ROOT / ".claude" / "skills"
# Claude Code truncates the description and when_to_use of a skill together at 1,536 characters in
# the listing that it gives the model (code.claude.com/docs/en/skills, October 2026).
DESCRIPTION_LIMIT = 1536
LINK = re.compile(r"\]\(([^)\s]+)\)")
INSTALL = SKILLS / "install-agoranomos" / "SKILL.md"
REFERENCE = REPO_ROOT / "docs" / "reference" / "command-line.md"
CODE = re.compile(r"`([^`\n]+)`")
# A fenced block of a skill, which a list item may indent: its language and its text.
FENCE = re.compile(r"^( *)```(\w*)\n(.*?)^\1```$", re.MULTILINE | re.DOTALL)
# A placeholder of a skill, such as <service> or <today>, which the agent fills in.
PLACEHOLDER = re.compile(r"<[^<>]+>")
# A cell of a row of a table of Markdown: a pipe that a backslash escapes is part of a cell.
CELL = re.compile(r"(?<!\\)\|")


def skill_files() -> list[Path]:
    return sorted(SKILLS.glob("*/SKILL.md"))


def frontmatter(text: str) -> dict[str, str]:
    # Claude Code reads the frontmatter only when the opening --- is the first line of the file.
    assert text.startswith("---\n")
    block = text[4 : text.index("\n---\n", 4)]
    return dict(line.split(": ", 1) for line in block.splitlines())


def anchors(page: Path) -> set[str]:
    """The anchors of the headings of a page, as Zensical makes them from the text of a heading."""
    headings = re.findall(r"^#+ (.+)$", page.read_text(encoding="utf-8"), re.MULTILINE)
    slugs = (re.sub(r"[^\w\s-]", "", heading.lower()).strip() for heading in headings)
    return {re.sub(r"\s+", "-", slug) for slug in slugs}


def test_there_are_the_five_skills_of_the_architecture():
    assert [path.parent.name for path in skill_files()] == [
        "add-a-source",
        "build-a-dashboard",
        "diagnose-a-failed-pipeline",
        "explain-a-metric",
        "install-agoranomos",
    ]


@pytest.mark.parametrize("path", skill_files(), ids=lambda path: path.parent.name)
def test_a_skill_has_its_name_and_a_description_of_when_to_use_it(path):
    fields = frontmatter(path.read_text(encoding="utf-8"))
    assert set(fields) == {"name", "description"}
    assert fields["name"] == path.parent.name
    assert len(fields["description"]) <= DESCRIPTION_LIMIT
    assert " Use when " in fields["description"]


@pytest.mark.parametrize("path", skill_files(), ids=lambda path: path.parent.name)
def test_every_link_of_a_skill_leads_to_a_file_and_a_heading(path):
    links = LINK.findall(path.read_text(encoding="utf-8"))
    assert links
    for link in links:
        if link.startswith("http"):
            continue
        target, _, anchor = link.partition("#")
        page = (path.parent / target).resolve()
        assert page.is_file(), link
        assert page.is_relative_to(REPO_ROOT), link
        if anchor:
            assert anchor in anchors(page), link


def test_the_guide_and_agents_md_name_every_skill():
    guide = (REPO_ROOT / "docs/how-to/talk-to-your-data.md").read_text(encoding="utf-8")
    agents = (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")
    for path in skill_files():
        assert f"`/{path.parent.name}`" in guide, path.parent.name
        assert f"`{path.parent.name}`" in agents, path.parent.name


def section(text: str, heading: str) -> str:
    """The text under a heading of level two, up to the next heading of that level."""
    start = text.index(f"\n## {heading}\n")
    end = text.find("\n## ", start + 1)
    return text[start : end if end != -1 else len(text)]


def table(text: str) -> list[list[str]]:
    """The rows of the tables of a text, without their header and separator lines, as cells."""
    rows = [
        [cell.strip() for cell in CELL.split(line.strip())[1:-1]]
        for line in text.splitlines()
        if line.startswith("|")
    ]
    return [
        row for row in rows if not set(row[0]) <= {"-", ":"} and row[0] not in {"Code", "Field"}
    ]


def install_skill() -> str:
    return INSTALL.read_text(encoding="utf-8")


def commands_of_the_skill() -> list[list[str]]:
    """Each call of ./agoranomos that the skill of installation names, in code or in a block of
    shell, as its words."""
    text = install_skill()
    lines = CODE.findall(text) + [
        line.strip()
        for _, language, block in FENCE.findall(text)
        if language == "bash"
        for line in block.splitlines()
    ]
    # The name of the script alone, as in "the commands of `./agoranomos`", calls nothing.
    return [line.split() for line in lines if line.startswith("./agoranomos ")]


def help_of_the_script() -> dict[str, str]:
    """The text of each command in ./agoranomos help, with the lines that continue it."""
    result = subprocess.run(
        [str(REPO_ROOT / "agoranomos"), "help"],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, "NO_COLOR": "1", "TERM": "dumb"},
        stdin=subprocess.DEVNULL,
    )
    lines = result.stdout.split("Commands:\n", 1)[1].splitlines()
    commands: dict[str, str] = {}
    command = ""
    for line in lines:
        found = re.match(r"^  ([a-z][a-z0-9-]*)  +(.*)$", line)
        if found:
            command = found[1]
            commands[command] = found[2]
        elif line.startswith("   ") and command:
            commands[command] += " " + line.strip()
        elif not line.strip():
            command = ""
    return commands


def services_of_the_stack() -> set[str]:
    """The services of compose.yaml, which every variant runs."""
    return set(yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))["services"])


def test_the_skill_of_installation_names_commands_and_options_of_the_script():
    commands = help_of_the_script()
    services = services_of_the_stack()
    calls = commands_of_the_skill()
    assert {call[1] for call in calls} >= {"preflight", "up", "status", "credentials"}
    for call in calls:
        command, words = call[1], call[2:]
        assert command in commands, f"{' '.join(call)}: ./agoranomos help has no {command}"
        for word in words:
            if PLACEHOLDER.fullmatch(word):
                continue
            if command == "logs":
                # logs passes its words to docker compose logs: the names of services.
                assert word in services, f"{' '.join(call)}: no service {word}"
                continue
            assert re.search(rf"(?<![\w-]){re.escape(word)}(?![\w-])", commands[command]), (
                f"{' '.join(call)}: the help of {command} does not name {word}"
            )


def fields_of_the_reference() -> dict[str, set[str]]:
    """The fields of the document of --json in the reference of the command line, each with the
    names that its row holds in code: the fields and keys inside it."""
    fields: dict[str, set[str]] = {}
    for row in table(section(REFERENCE.read_text(encoding="utf-8"), "Output for agents")):
        [field] = CODE.findall(row[0])
        names: set[str] = set()
        for code in CODE.findall(row[-1]):
            names.add(code)
            names |= set(re.findall(r'"(\w+)"', code))
        fields[field] = names
    return fields


def test_the_fields_that_the_skill_of_installation_reads_are_in_the_reference():
    fields = fields_of_the_reference()
    assert {"format_version", "ok", "exit_code", "services", "addresses", "quarantine"} <= set(
        fields
    )
    rows = table(section(install_skill(), "The fields that you read"))
    assert rows
    for row in rows:
        [path] = CODE.findall(row[0])
        top, *inside = path.replace("[]", "").split(".")
        assert top in fields, f"{path}: the reference has no field {top}"
        for name in inside:
            assert name in fields[top], f"{path}: the reference does not name {name} in {top}"


def test_the_exit_codes_of_the_skill_of_installation_are_in_the_reference():
    reference = REFERENCE.read_text(encoding="utf-8")
    codes = {int(row[0]) for row in table(section(reference, "Exit codes"))}
    skill = install_skill()
    named = {int(row[0]) for row in table(section(skill, "The exit codes"))}
    assert named == {0, 1, 2, 3, 4, 5}
    assert named <= codes
    assert "130, 143 or 129" in skill
    assert "130, 143 or 129" in section(reference, "Exit codes")


def tool_calls() -> list[dict[str, Any]]:
    """The calls of MCP tools of the skill of installation: its blocks of JSON."""
    return [
        json.loads(block)
        for _, language, block in FENCE.findall(install_skill())
        if language == "json"
    ]


def tools_of_the_warehouse() -> dict[str, dict[str, Any]]:
    documents = yaml.safe_load_all((REPO_ROOT / "ai" / "tools.yaml").read_text(encoding="utf-8"))
    return {d["name"]: d for d in documents if d.get("kind") == "tool"}


def test_each_tool_call_of_the_skill_of_installation_is_one_that_the_server_takes():
    tools = tools_of_the_warehouse()
    calls = tool_calls()
    assert {call["tool"] for call in calls} == {"list_metrics", "stats_by"}
    for call in calls:
        assert set(call) == {"tool", "arguments"}, call
        tool = tools[call["tool"]]
        parameters = {
            p["name"]: p for p in tool.get("parameters", []) + tool.get("templateParameters", [])
        }
        arguments = call["arguments"]
        assert set(arguments) <= set(parameters), call
        needed = {
            name for name, p in parameters.items() if p.get("required", True) and "default" not in p
        }
        assert needed <= set(arguments), call
        for name, value in arguments.items():
            parameter = parameters[name]
            if parameter["type"] == "integer":
                assert isinstance(value, int), (call, name)
                assert parameter.get("minValue", value) <= value <= parameter.get("maxValue", value)
                continue
            assert isinstance(value, str), (call, name)
            if "allowedValues" in parameter:
                assert value in parameter["allowedValues"], (call, name)
            elif name.startswith("date_"):
                assert PLACEHOLDER.fullmatch(value) or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value)


def test_the_mcp_servers_that_the_skill_of_installation_names_are_those_of_the_project():
    servers = json.loads((REPO_ROOT / ".mcp.json").read_text(encoding="utf-8"))["mcpServers"]
    named = set(re.findall(r"`(agoranomos-[a-z]+)`", install_skill()))
    assert named == set(servers)
