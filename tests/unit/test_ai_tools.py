"""Static checks of the tools of MCP Toolbox in ai/tools.yaml (ADR-0007, ADR-0030, ADR-0043): what
they may read, how a call reaches their SQL, and that stats_by computes each metric by the formula
of marts.metric_definitions, which dbt makes from the same YAML. The stack tests run the tools
(tests/stack/test_ai_servers.py); these read the files, without Docker.

Toolbox 1.19.0 resolves the template parameters of a postgres-sql tool with Go's text/template
before it prepares the statement, after it checked each value against allowedValues, an entry of
which is a regular expression that has to match the whole value. render() below evaluates the one
subset of that template language that ai/tools.yaml may use, comparisons of a parameter with a
word, so that each combination can be checked here as Toolbox builds it."""

import itertools
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
TOOLS = {d["name"]: d for d in yaml.safe_load_all((ROOT / "ai" / "tools.yaml").read_text("utf-8"))}
MARTS = yaml.safe_load(
    (ROOT / "dbt" / "models" / "marts" / "_marts__models.yml").read_text("utf-8")
)

# An action of a template: {{ ... }}, with the dashes that trim the white space around it.
ACTION = re.compile(r"\{\{(- )?(.*?)( -)?\}\}", re.S)
# The only actions that a statement may hold: none prints a value.
CHOICE = re.compile(r'(?:if|else if) eq \.(\w+) "([a-z_]+)"')
WORD = re.compile(r"[a-z_]+")
PARTIAL_DAY = "is_partial_day"


def slug(text: str) -> str:
    """The name of a metric or a level in SQL, as metric_definitions() and metrics.py make it."""
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def declared() -> dict[str, dict]:
    """The marts that declare metrics, by the word of their level (campaigns, ad_groups, ads): the
    name of the mart, its columns, and the name and the formula of each of its metrics, by the
    rules of dbt/macros/metric_definitions.sql."""
    found = {}
    for model in MARTS["models"]:
        metabase = (model.get("config", {}).get("meta") or {}).get("metabase") or {}
        if not metabase.get("metrics"):
            continue
        columns = [c["name"] for c in model["columns"]]
        only = f" filter (where not {PARTIAL_DAY})" if PARTIAL_DAY in columns else ""
        metrics = {}
        for metric in metabase["metrics"]:
            scale = int(metric.get("scale", 1))
            metrics[slug(metric["name"])] = (
                f"cast(sum({metric['numerator']}){only} as numeric)"
                f" / nullif(sum({metric['denominator']}){only}, 0)"
                + ("" if scale == 1 else f" * {scale}")
            )
        sums = []
        for metric in metabase["metrics"]:
            for column in (metric["numerator"], metric["denominator"]):
                if column not in sums:
                    sums.append(column)
        found[slug(metabase["metric_level"])] = {
            "mart": model["name"],
            "columns": columns,
            "metrics": metrics,
            "sums": sums,
        }
    return found


DECLARED = declared()


def render(statement: str, values: dict[str, str]) -> str:
    """The statement that Toolbox prepares for these values of the template parameters: the subset
    of text/template that ai/tools.yaml uses, if, else if and else on eq of a parameter and a word,
    with the trimming of {{- and -}}."""
    pieces: list[tuple[str, str]] = []
    position = 0
    trim_next = False
    for match in ACTION.finditer(statement):
        text = statement[position : match.start()]
        if trim_next:
            text = text.lstrip()
        if match.group(1):
            text = text.rstrip()
        pieces += [("text", text), ("action", match.group(2).strip())]
        trim_next = bool(match.group(3))
        position = match.end()
    tail = statement[position:]
    pieces.append(("text", tail.lstrip() if trim_next else tail))
    # Each open if: whether the branch that runs is the current one, and whether one has run.
    frames: list[list[bool]] = []
    out = []
    for kind, piece in pieces:
        active = all(frame[0] for frame in frames)
        if kind == "text":
            if active:
                out.append(piece)
            continue
        if piece == "end":
            frames.pop()
            continue
        if piece == "else":
            frames[-1] = [not frames[-1][1], True]
            continue
        choice = CHOICE.fullmatch(piece)
        assert choice, piece
        name, word = choice.groups()
        hit = values[name] == word
        if piece.startswith("if "):
            frames.append([hit, hit])
        else:
            frames[-1] = [hit and not frames[-1][1], frames[-1][1] or hit]
    assert not frames, "an if without its end"
    return "".join(out)


def combinations(tool: dict):
    """Each combination of the values of the template parameters of a tool."""
    names = [p["name"] for p in tool.get("templateParameters", [])]
    lists = [p["allowedValues"] for p in tool.get("templateParameters", [])]
    for values in itertools.product(*lists):
        yield dict(zip(names, values, strict=True))


def items(text: str) -> list[str]:
    """The items of a list of SQL, split at the commas outside parentheses."""
    found, depth, current = [], 0, ""
    for char in text:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            found.append(current.strip())
            current = ""
        else:
            current += char
    if current.strip():
        found.append(current.strip())
    return found


def name_of(item: str) -> str:
    """The name of an item of a select list: its alias, or the column itself."""
    named = re.search(r"(\w+)$", item)
    assert named, item
    return named.group(1)


def dimension_of(sql: str) -> tuple[list[str], list[str]]:
    """The items of the dimension in the select list of a statement of stats_by, and those of its
    GROUP BY."""
    chosen = sql.split("SELECT", 1)[1].split("string_agg(", 1)[0]
    grouped = sql.split("GROUP BY", 1)[1].split("ORDER BY", 1)[0]
    return items(chosen), items(grouped)


def test_the_tools_of_the_warehouse_read_through_its_one_source():
    assert list(TOOLS) == [
        "warehouse",
        "list_tables",
        "describe_table",
        "list_metrics",
        "stats_by",
        "execute_sql",
    ]
    assert TOOLS["warehouse"]["user"] == "ai_reader"
    for name, tool in TOOLS.items():
        if name == "warehouse":
            continue
        assert tool["kind"] == "tool", name
        assert tool["source"] == "warehouse", name
        expected = "postgres-execute-sql" if name == "execute_sql" else "postgres-sql"
        assert tool["type"] == expected, name


def test_every_tool_of_a_fixed_statement_says_that_it_only_reads():
    # ADR-0043: readOnlyHint. Toolbox 1.19.0 gives a postgres-sql tool without annotations
    # readOnlyHint false and destructiveHint true. execute_sql keeps that default: it runs any
    # statement, and only the role of the source keeps it from writing.
    for name, tool in TOOLS.items():
        if tool.get("type") == "postgres-sql":
            assert tool["annotations"] == {"readOnlyHint": True, "openWorldHint": False}, name
    assert "annotations" not in TOOLS["execute_sql"]


def test_a_template_parameter_takes_only_words_of_its_list_and_is_never_printed():
    # ADR-0043: the grain and the dimension go in as template parameters, so allowedValues is
    # required. A word of lowercase letters and underscores, as a regular expression that Toolbox
    # anchors, matches itself alone. Beyond the list, no action of a statement prints anything:
    # each compares a template parameter with a word of its list, or closes the comparison.
    for name, tool in TOOLS.items():
        templates = {p["name"]: p for p in tool.get("templateParameters", [])}
        for parameter in templates.values():
            assert parameter["type"] == "string", (name, parameter["name"])
            allowed = parameter["allowedValues"]
            assert allowed, (name, parameter["name"])
            assert all(WORD.fullmatch(word) for word in allowed), (name, allowed)
            assert len(set(allowed)) == len(allowed), (name, allowed)
            assert parameter.get("required", True) or "default" in parameter
            if "default" in parameter:
                assert parameter["default"] in allowed, (name, parameter["name"])
        for match in ACTION.finditer(tool.get("statement", "")):
            action = match.group(2).strip()
            if action in ("else", "end"):
                continue
            choice = CHOICE.fullmatch(action)
            assert choice, f"{name}: {{{{{action}}}}} is not a comparison with a word"
            parameter, word = choice.groups()
            assert parameter in templates, (name, parameter)
            assert word in templates[parameter]["allowedValues"], (name, parameter, word)
        for values in combinations(tool) if "statement" in tool else ():
            assert "{{" not in render(tool["statement"], values), (name, values)


def test_every_other_value_of_a_call_is_a_bound_parameter():
    for name, tool in TOOLS.items():
        if tool.get("type") != "postgres-sql":
            continue
        bound = tool.get("parameters", [])
        placeholders = {int(n) for n in re.findall(r"\$(\d+)", tool["statement"])}
        assert placeholders == set(range(1, len(bound) + 1)), name
    # The grain of list_metrics is bound: the statement maps it to a mart, and its list keeps the
    # words of stats_by.
    [grain] = TOOLS["list_metrics"]["parameters"]
    assert grain["name"] == "grain"
    assert grain["required"] is False
    assert grain["allowedValues"] == list(DECLARED)


def test_stats_by_returns_a_limited_number_of_rows():
    # ADR-0043: a default limit of rows. Toolbox returns every row of a statement, so the limit
    # is its last bound parameter, with a default and a maximum.
    tool = TOOLS["stats_by"]
    limit = tool["parameters"][-1]
    assert limit["name"] == "limit"
    assert limit["type"] == "integer"
    assert (limit["default"], limit["minValue"], limit["maxValue"]) == (50, 1, 500)
    assert tool["statement"].rstrip().endswith(f"LIMIT ${len(tool['parameters'])}")
    assert "count(*) OVER () AS total_groups" in tool["statement"]


def test_the_grains_are_the_marts_that_declare_metrics():
    # The words of the levels of the marts, metric_level, which the metrics of Metabase name.
    assert list(DECLARED) == ["campaigns", "ad_groups", "ads"]
    [grain] = [p for p in TOOLS["stats_by"]["templateParameters"] if p["name"] == "grain"]
    assert grain["allowedValues"] == list(DECLARED)
    mapped = re.findall(r"WHEN '(\w+)' THEN '(\w+)'", TOOLS["list_metrics"]["statement"])
    assert mapped == [(word, d["mart"]) for word, d in DECLARED.items()]


@pytest.mark.parametrize("grain", list(DECLARED))
def test_stats_by_computes_each_metric_of_its_mart_by_its_formula(grain):
    # One number for one question (ADR-0043): each metric of the mart of the grain, under its
    # name, by the very text of its sql_formula in marts.metric_definitions, which a new metric in
    # dbt changes, and the sums of the columns that the metrics read.
    mart = DECLARED[grain]
    tool = TOOLS["stats_by"]
    for values in combinations(tool):
        if values["grain"] != grain:
            continue
        sql = render(tool["statement"], values)
        assert f"FROM marts.{mart['mart']}\n" in sql
        lines = [line.strip().removesuffix(",") for line in sql.splitlines()]
        formulas = {
            line.rsplit(" AS ", 1)[1]: line.rsplit(" AS ", 1)[0]
            for line in lines
            if line.startswith("cast(sum(")
        }
        assert formulas == mart["metrics"]
        sums = [line for line in lines if re.fullmatch(r"sum\((\w+)\) AS \1", line)]
        assert sorted(sums) == sorted(f"sum({column}) AS {column}" for column in mart["sums"])
        assert (f"AND NOT {PARTIAL_DAY}" in sql) == (PARTIAL_DAY in mart["columns"])


def test_each_dimension_groups_by_columns_of_its_mart_and_the_long_format_shows_them():
    tool = TOOLS["stats_by"]
    [dimension] = [p for p in tool["templateParameters"] if p["name"] == "dimension"]
    # The dimensions that the levels below the campaigns add, as the description says.
    below = {"ad_group": {"ad_groups", "ads"}, "ad": {"ads"}}
    for values in combinations(tool):
        sql = render(tool["statement"], values)
        columns = DECLARED[values["grain"]]["columns"]
        chosen, grouped = dimension_of(sql)
        names = [name_of(item) for item in chosen]
        bare = [item for item in grouped + chosen if re.fullmatch(r"\w+", item)]
        valid = values["grain"] in below.get(values["dimension"], DECLARED)
        if not valid:
            # PostgreSQL refuses it: a column of the dimension is not a column of the mart.
            assert set(bare) - set(columns), values
            continue
        assert set(bare) - {"week_start", "month_start"} <= set(columns), values
        if values["format"] == "long":
            assert names == grouped, values
        else:
            long = render(tool["statement"], {**values, "format": "long"})
            assert set(names) <= {name_of(item) for item in dimension_of(long)[0]}, values
        if values["dimension"] in ("day", "week", "month"):
            assert sql.rstrip().split("ORDER BY", 1)[1].split()[0] == names[0], values
        else:
            assert "ORDER BY spend_reporting DESC NULLS LAST, 1\n" in sql, values
    assert dimension["allowedValues"] == [
        "day",
        "week",
        "month",
        "platform",
        "client",
        "account",
        "campaign",
        "ad_group",
        "ad",
    ]
    for grain in DECLARED:
        short = {"grain": grain, "dimension": "day", "format": "short"}
        assert "AS days," not in render(tool["statement"], short)
        assert "AS days," in render(tool["statement"], {**short, "format": "long"})
