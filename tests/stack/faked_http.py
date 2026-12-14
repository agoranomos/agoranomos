"""A load of a real source through the real dlt in the container of the tasks, with the network
faked below the HTTP client of dlt, and a check of the columns that dlt writes against those that
the staging models of the source read.

TRANSPORT is the start of a Python script that run_in_tasks runs (raw_loads.py): it replaces the
send of the transport adapter of requests, requests.adapters.HTTPAdapter.send, the one place where
a request of requests leaves the process, with fake(), which answers each request from a handler
of the script. Everything above it stays real: the Client of dlt (dlt.sources.helpers.requests)
with the retries, the timeout and the raising of an error status that each source sets in its
CLIENT, the Session of requests that it makes, the reading of an answer as a stream, and, for
Google, the exchange of the key of a service account for an access token by google-auth, which
goes through requests too. The tests of Meta, TikTok and GA4 replace the Client of dlt itself; a
handler here sees the requests as they would leave the process, and no request does.

A handler takes the PreparedRequest of requests and returns the status, the body as bytes and the
headers of the answer; asked lists the method and the URL of each request, also of one that dlt
asks again."""

import re
from pathlib import Path

from stack_helpers import REPO_ROOT, warehouse_output

TRANSPORT = """
import io
import json

from requests.adapters import HTTPAdapter
from requests.models import Response
from requests.structures import CaseInsensitiveDict

REASONS = {200: "OK", 400: "Bad Request", 403: "Forbidden", 503: "Service Unavailable"}
asked = []


def fake(handle):
    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        asked.append((request.method, request.url))
        status, body, headers = handle(request)
        response = Response()
        response.status_code, response.reason = status, REASONS[status]
        response.headers = CaseInsensitiveDict(headers)
        response.raw = io.BytesIO(body)
        response.url, response.request = request.url, request
        if not stream:
            response.content
        return response

    HTTPAdapter.send = send
"""

# The types of PostgreSQL, as information_schema names them, of the types that the staging models
# declare for a raw table that does not exist (relation_or_empty): dlt writes text as varchar.
TYPES = {"character varying": "text"}
# The call of relation_or_empty in a staging model: the schema and the table of its source, and the
# columns that it declares, each with its type.
DECLARED = re.compile(r"relation_or_empty\(source\('(\w+)', '(\w+)'\), \{(.*?)\}\)", re.DOTALL)
COLUMN = re.compile(r"'(\w+)': '([^']+)'")


def declared_columns(folder: str) -> dict[tuple[str, str], dict[str, str]]:
    """The columns, with their types, that the staging models of dbt/models/staging/<folder> read
    of each raw table, as they declare them for relation_or_empty."""
    found: dict[tuple[str, str], dict[str, str]] = {}
    for path in sorted(Path(REPO_ROOT, "dbt", "models", "staging", folder).glob("*.sql")):
        for schema, table, columns in DECLARED.findall(path.read_text(encoding="utf-8")):
            found.setdefault((schema, table), {}).update(COLUMN.findall(columns))
    return found


def written_columns(env: dict[str, str], schema: str) -> dict[str, dict[str, str]]:
    """The columns of each table of a schema of raw, with their types, as dlt made them."""
    rows = warehouse_output(
        env,
        "SELECT table_name || '|' || column_name || '|' || data_type "  # noqa: S608 (a schema of the base package)
        f"FROM information_schema.columns WHERE table_schema = '{schema}' ORDER BY 1",
    ).splitlines()
    found: dict[str, dict[str, str]] = {}
    for row in rows:
        table, column, data_type = row.split("|")
        found.setdefault(table, {})[column] = TYPES.get(data_type, data_type)
    return found


def unmatched(env: dict[str, str], folder: str) -> list[str]:
    """Each column that a staging model of the folder reads and that dlt did not write with the
    type that the model declares: none when the raw tables meet the models."""
    problems = []
    declared = declared_columns(folder)
    assert declared, f"no staging model of {folder} reads a raw table through relation_or_empty"
    schemas = {schema: written_columns(env, schema) for schema, _ in declared}
    for (schema, table), columns in sorted(declared.items()):
        written = schemas[schema].get(table)
        if written is None:
            problems.append(f"{schema}.{table}: no such table")
            continue
        for column, data_type in sorted(columns.items()):
            if written.get(column) != data_type:
                problems.append(
                    f"{schema}.{table}.{column}: {written.get(column, 'missing')}, not {data_type}"
                )
    return problems
