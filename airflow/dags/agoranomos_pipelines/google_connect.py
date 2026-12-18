"""google_connect: what ./agoranomos google-ads connect and ./agoranomos ga4 connect run (ADR-0032,
ADR-0054): the check of the key file of a service account, its form in .env, and one sign-in that
proves what the key reaches, with google-auth, which the Airflow image holds, and the standard
library, so that the check imports no dlt.

It runs in the container of the Airflow scheduler, which reaches the internet, as

    python -m agoranomos_pipelines.google_connect google-ads [<manager account>]
    python -m agoranomos_pipelines.google_connect ga4

from the folder of the DAGs. It reads the key file, the JSON that Google Cloud makes, from its
standard input, never from its arguments, which other users of a host can read; checks that it is
the key of a service account; gets an access token for it, with the scope of the source; and asks
Google one question that the key can answer only with access: for Google Ads, the accounts that
the service account is a user of (customers:listAccessibleCustomers), or, with the ten digits of a
manager account, the accounts below that manager (customer_client); for GA4, the properties that it
reaches (accountSummaries.list of the Admin API, which the load uses too). It prints the key as
base64 of the file on the first line of its standard output, which the script writes into .env, and
then the IDs that the key reaches against those that extensions/model/clients.toml names. No line
shows any part of the key, and none shows a name or a message of Google: what Google answers is
data, so only IDs, counts, HTTP codes and the names of error codes, checked against their form,
come out."""

from __future__ import annotations

import base64
import json
import re
import sys
from collections.abc import Callable, Iterable
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

# The versions and the scopes of the loads, google_ads.py and ga4.py, which import dlt; a unit
# test checks that they are the same.
ADS_VERSION = "v26"
ADS_SCOPE = "https://www.googleapis.com/auth/adwords"
GA4_VERSION = "v1beta"
GA4_SCOPE = "https://www.googleapis.com/auth/analytics.readonly"
# customers:listAccessibleCustomers takes no customer ID and ignores login-customer-id; it gives
# the accounts that the service account is a user of, not those below a manager account. Those
# come from customer_client of the manager, which holds "All direct and indirect client customers
# ... as well as the manager itself" (Listing accessible accounts, and the fields of
# customer_client of v26, read on 18 December 2026). Each request is one operation of the quota.
ADS_ACCESSIBLE = f"https://googleads.googleapis.com/{ADS_VERSION}/customers:listAccessibleCustomers"
ADS_SEARCH = (
    f"https://googleads.googleapis.com/{ADS_VERSION}/customers/{{manager}}/googleAds:searchStream"
)
ADS_CLIENTS = "SELECT customer_client.id, customer_client.manager FROM customer_client"
# accountSummaries.list of the Admin API: pages of at most 200 summaries, each with the
# properties of an account as properties/<id> (its reference, read on 18 December 2026).
GA4_SUMMARIES = f"https://analyticsadmin.googleapis.com/{GA4_VERSION}/accountSummaries"
GA4_PAGE_SIZE = 200
GA4_PAGES = 100
TIMEOUT = 60
# The largest key file and the largest answer that the check reads. A key file of Google Cloud
# is about 2.4 KB.
KEY_LIMIT = 64 * 1024
ANSWER_LIMIT = 32 * 1024 * 1024
# The folder of the settings of the deployment, which compose.yaml mounts read-only.
EXTENSIONS = Path("/opt/agoranomos/extensions/model")
# The ID of a Google Ads account, ten digits, and of a GA4 property, digits.
ACCOUNT_ID = re.compile(r"\d{10}")
PROPERTY_ID = re.compile(r"[0-9]{1,20}")
# The name of an error code of Google, such as PERMISSION_DENIED or invalid_grant: the one text of
# an answer that a line shows, once it has this form.
CODE_NAME = re.compile(r"[A-Za-z_]{1,64}")


class ConnectError(RuntimeError):
    """A step of the check that failed, in one line with no part of the key."""


class Source:
    """What differs between the two commands: the platform of clients.toml, the scope, the
    setting of .env and the words of the lines."""

    def __init__(self, platform: str, scope: str, setting: str, form: re.Pattern, noun: str):
        self.platform, self.scope, self.setting = platform, scope, setting
        self.form, self.noun = form, noun


ADS = Source("google_ads", ADS_SCOPE, "GOOGLE_ADS_SERVICE_ACCOUNT_KEY", ACCOUNT_ID, "accounts")
GA4 = Source("ga4", GA4_SCOPE, "GA4_SERVICE_ACCOUNT_KEY", PROPERTY_ID, "properties")
SOURCES = {"google-ads": ADS, "ga4": GA4}


def key_info(raw: bytes) -> tuple[dict, str]:
    """The key of a service account from the bytes of its file, and its value for .env, base64 of
    the JSON as the file has it, without a byte-order mark or blanks around it, which
    google_ads.service_account_info reads back. No message shows any part of the file."""
    if len(raw) > KEY_LIMIT:
        raise ConnectError("the file is larger than a key file of Google Cloud, 64 KiB at most")
    try:
        text = raw.decode("utf-8-sig").strip()
    except UnicodeDecodeError:
        raise ConnectError("the file is not text: give the JSON key file of Google Cloud") from None
    try:
        info = json.loads(text)
    except ValueError:
        raise ConnectError("the file is not JSON: give the JSON key file of Google Cloud") from None
    if not isinstance(info, dict) or info.get("type") != "service_account":
        raise ConnectError(
            "the file is not the key of a service account: give the JSON key file that Google "
            "Cloud makes for a service account"
        )
    for name in ("client_email", "private_key", "token_uri"):
        if not isinstance(info.get(name), str) or not info[name]:
            raise ConnectError(f"the key file has no {name}, which a sign-in needs")
    return info, base64.b64encode(text.encode("utf-8")).decode("ascii")


def access_token(info: dict, scope: str) -> str:
    """An access token of the service account for scope, from google-auth, which asks the token_uri
    of the key. The error of a refused sign-in shows the code of OAuth alone, such as
    invalid_grant, and never its description."""
    # Imported here, so that the unit tests of the rest need no google-auth.
    from google.auth.exceptions import GoogleAuthError, RefreshError, TransportError
    from google.auth.transport.requests import Request as AuthRequest
    from google.oauth2 import service_account

    try:
        signed = service_account.Credentials.from_service_account_info(info, scopes=[scope])
    except (ValueError, KeyError):
        raise ConnectError(
            "google-auth cannot read the key: its private key is not that of a key file of "
            "Google Cloud"
        ) from None
    try:
        signed.refresh(AuthRequest())
    except RefreshError as error:
        data = error.args[1] if len(error.args) > 1 else None
        code = data.get("error") if isinstance(data, dict) else None
        named = f" ({code})" if isinstance(code, str) and CODE_NAME.fullmatch(code) else ""
        raise ConnectError(
            f"Google refused the sign-in with the key{named}: the key may be deleted or disabled, "
            "or its service account deleted"
        ) from None
    except TransportError:
        raise ConnectError("could not reach Google to sign in") from None
    except GoogleAuthError:
        raise ConnectError("google-auth could not sign in with the key") from None
    if not isinstance(signed.token, str) or not signed.token:
        raise ConnectError("Google gave no access token for the key")
    return signed.token


def error_codes(body: bytes) -> list[str]:
    """The names of the codes of an error answer of Google, such as PERMISSION_DENIED and
    USER_PERMISSION_DENIED, each once, of the form of CODE_NAME: error.status, the reason of an
    ErrorInfo in its details, such as SERVICE_DISABLED, and the values of errorCode in its details,
    which Google Ads gives, as for an answer of searchStream, whose error may come in an array."""
    try:
        answer = json.loads(body)
    except ValueError:
        return []
    if isinstance(answer, list) and answer:
        answer = answer[0]
    error = answer.get("error") if isinstance(answer, dict) else None
    if not isinstance(error, dict):
        return []
    found = [error.get("status")]
    for detail in error.get("details") or []:
        if isinstance(detail, dict):
            found.append(detail.get("reason"))
        for item in (detail.get("errors") or []) if isinstance(detail, dict) else []:
            code = item.get("errorCode") if isinstance(item, dict) else None
            if isinstance(code, dict):
                found.extend(code.values())
    named = [code for code in found if isinstance(code, str) and CODE_NAME.fullmatch(code)]
    return list(dict.fromkeys(named))[:4]


def asked(
    request: Request, what: str, opener: Callable | None = None, host: str = "Google"
) -> object:
    """The JSON of the answer of Google to request, or ConnectError with its HTTP code and the
    names of its error codes."""
    try:
        with (opener or urlopen)(request, timeout=TIMEOUT) as response:
            raw = response.read(ANSWER_LIMIT + 1)
    except HTTPError as error:
        codes = error_codes(error.read(ANSWER_LIMIT) if error.fp else b"")
        named = f" {', '.join(codes)}" if codes else ""
        raise ConnectError(f"{host} answered {error.code}{named} to {what}") from None
    except (URLError, OSError):
        raise ConnectError(f"could not reach {host} for {what}") from None
    if len(raw) > ANSWER_LIMIT:
        raise ConnectError(f"{host} answered {what} with more than 32 MiB")
    try:
        return json.loads(raw)
    except ValueError:
        raise ConnectError(f"{host} answered {what} with something that is not JSON") from None


def ads_reached(token: str, manager: str | None, opener: Callable | None = None) -> list[str]:
    """The IDs of the Google Ads accounts that the token reaches: those that the service account is
    a user of, or, with a manager account, those below it that are no manager themselves."""
    headers = {"Authorization": f"Bearer {token}"}
    if not manager:
        answer = asked(
            Request(ADS_ACCESSIBLE, headers=headers),
            "the list of the accounts that the service account is a user of",
            opener,
            "Google Ads",
        )
        names = answer.get("resourceNames") if isinstance(answer, dict) else None
        found = [name.removeprefix("customers/") for name in names or [] if isinstance(name, str)]
        return sorted({item for item in found if ACCOUNT_ID.fullmatch(item)})
    if not ACCOUNT_ID.fullmatch(manager):
        raise ConnectError("the manager account is ten digits without hyphens")
    headers |= {"login-customer-id": manager, "Content-Type": "application/json"}
    answer = asked(
        Request(  # noqa: S310 (a constant https address and checked digits)
            ADS_SEARCH.format(manager=manager),
            data=json.dumps({"query": ADS_CLIENTS}).encode(),
            headers=headers,
            method="POST",
        ),
        f"the list of the accounts below the manager account {manager}",
        opener,
        "Google Ads",
    )
    clients: set[str] = set()
    for batch in answer if isinstance(answer, list) else []:
        for row in (batch.get("results") or []) if isinstance(batch, dict) else []:
            client = row.get("customerClient") if isinstance(row, dict) else None
            if not isinstance(client, dict) or client.get("manager") is True:
                continue
            item = str(client.get("id", ""))
            if ACCOUNT_ID.fullmatch(item):
                clients.add(item)
    return sorted(clients)


def ga4_reached(token: str, opener: Callable | None = None) -> list[str]:
    """The IDs of the GA4 properties that the token reaches, from every page of the summaries."""
    headers = {"Authorization": f"Bearer {token}"}
    found: set[str] = set()
    page = ""
    for _ in range(GA4_PAGES):
        query = {"pageSize": GA4_PAGE_SIZE, **({"pageToken": page} if page else {})}
        answer = asked(
            Request(f"{GA4_SUMMARIES}?{urlencode(query)}", headers=headers),  # noqa: S310
            "the list of the properties that the service account reaches",
            opener,
            "the Google Analytics Admin API",
        )
        if not isinstance(answer, dict):
            break
        for summary in answer.get("accountSummaries") or []:
            properties = summary.get("propertySummaries") if isinstance(summary, dict) else None
            for item in properties or []:
                name = item.get("property") if isinstance(item, dict) else None
                if isinstance(name, str) and name.startswith("properties/"):
                    found.add(name.removeprefix("properties/"))
        page = answer.get("nextPageToken") or ""
        if not isinstance(page, str) or not page:
            break
    return sorted(item for item in found if PROPERTY_ID.fullmatch(item))


def named(platform: str, extensions: Path | None = None) -> list[str]:
    """The accounts of platform that clients.toml names."""
    # Imported here, so that a mistake in the module of the settings cannot stop the check.
    from agoranomos_pipelines.settings.files import load_settings

    return sorted(
        entry["account_id"]
        for entry in load_settings(extensions or EXTENSIONS, None).account_clients
        if entry["platform"] == platform
    )


def compared(
    source: Source, reached: Iterable[str], manager: str | None, extensions: Path | None = None
) -> list[str]:
    """The lines that compare what the key reaches with what clients.toml names for the platform,
    which the load takes: the IDs of those that both name and of those that the key does not reach,
    and the count of the others, which the load leaves out (ADR-0024)."""
    reached = sorted(set(reached))
    if source is ADS:
        where = f"below the manager account {manager}" if manager else "as their user"
        lines = [f"The key signs in, and reaches {len(reached)} accounts of Google Ads {where}."]
        fix = (
            "Add the service account as a user of each in Google Ads, or of their manager account "
            "and put its ten digits into GOOGLE_ADS_LOGIN_CUSTOMER_ID"
        )
    else:
        lines = [f"The key signs in, and reaches {len(reached)} properties of GA4."]
        fix = "Add the service account as a user of each in GA4, with the role Viewer"
    try:
        wanted = named(source.platform, extensions)
    except Exception as error:  # any mistake of the file is one line here
        return [
            *lines,
            f"clients.toml could not be read, so they are not compared with it: {error}",
        ]
    both = [item for item in wanted if item in reached]
    missing = [item for item in wanted if item not in reached]
    others = len(set(reached) - set(wanted))
    if not wanted:
        lines.append(
            f"extensions/model/clients.toml names no {source.noun} of {source.platform} yet: "
            "name those to load there"
        )
    if both:
        lines.append("Named in clients.toml and reached, so loaded: " + ", ".join(both))
    if missing:
        lines.append(
            "Named in clients.toml and not reached by this key, so their loads fail: "
            + ", ".join(missing)
            + f". {fix}"
        )
    if others:
        lines.append(f"{others} more that clients.toml does not name, which the load leaves out")
    return lines


def connect(
    command: str,
    raw: bytes,
    manager: str | None = None,
    signer: Callable[[dict, str], str] | None = None,
    opener: Callable | None = None,
    extensions: Path | None = None,
) -> list[str]:
    """The lines to print: the value of the key for .env first, then the comparison."""
    source = SOURCES[command]
    info, value = key_info(raw)
    token = (signer or access_token)(info, source.scope)
    reached = ads_reached(token, manager, opener) if source is ADS else ga4_reached(token, opener)
    return [value, *compared(source, reached, manager, extensions)]


def main(argv: list[str]) -> int:
    usage = "usage: python -m agoranomos_pipelines.google_connect google-ads [<manager>] | ga4"
    if not argv or argv[0] not in SOURCES or len(argv) > (2 if argv[0] == "google-ads" else 1):
        print(usage, file=sys.stderr)
        return 2
    command, manager = argv[0], (argv[1] if len(argv) > 1 else None)
    try:
        output = connect(command, sys.stdin.buffer.read(KEY_LIMIT + 1), manager or None)
    except ConnectError as error:
        print(f"{command} connect: {error}", file=sys.stderr)
        return 1
    print("\n".join(output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
