"""Tests of the check of the key of a service account of Google that ./agoranomos google-ads connect
and ./agoranomos ga4 connect run (airflow/dags/agoranomos_pipelines/google_connect.py).

google-auth is in the Airflow image and not in the development environment, so the sign-in is a
stand-in, or google-auth is one, and no test asks Google anything. The answers of Google are faked
by hand from the references read on 18 December 2026: customers:listAccessibleCustomers of the
Google Ads API v26, {"resourceNames": ["customers/<id>", ...]}; searchStream, an array of batches
{"results": [{"customerClient": {"resourceName": ..., "id": ..., "manager": ...}}]}; and
accountSummaries.list of the Admin API v1beta, {"accountSummaries": [{"propertySummaries":
[{"property": "properties/<id>"}]}], "nextPageToken": ...}. The stand-in key has low entropy and
no private key, as the secret scan of CI reads every branch."""

import base64
import io
import json
import re
import sys
import types
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pytest

from agoranomos_pipelines import google_connect

PIPELINES = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "agoranomos_pipelines"
# A stand-in of the key file of a service account, made up here: a real one would be a secret.
PRIVATE = "stand-in private key of the service account"
KEY = {
    "type": "service_account",
    "project_id": "stand-in-project",
    "private_key": PRIVATE,
    "client_email": "stand-in@stand-in-project.iam.gserviceaccount.com",
    "token_uri": "https://oauth2.googleapis.com/token",
}
KEY_FILE = (json.dumps(KEY, indent=2) + "\n").encode()
TOKEN = "stand-in-access-token"
ONE, TWO, THREE = "1234567890", "2345678901", "3456789012"
MANAGER = "9876543210"
PROPERTY, OTHER_PROPERTY = "123456789", "987654321"
CLIENTS = f"""[clients.acme]
name = "Acme Outdoor"

[[accounts]]
platform = "google_ads"
account_id = "{ONE}"
client = "acme"

[[accounts]]
platform = "google_ads"
account_id = "{TWO}"
client = "acme"

[[accounts]]
platform = "ga4"
account_id = "{PROPERTY}"
client = "acme"
"""


class Opened:
    def __init__(self, body: bytes):
        self.body = body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self, limit=-1):
        return self.body


def opener_of(answers, sent):
    """An opener of urllib that records each request and gives the next answer: an object as
    JSON, bytes as they are, or an exception, raised."""
    queue = list(answers)

    def opener(request, timeout):
        sent.append(request)
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return Opened(answer if isinstance(answer, bytes) else json.dumps(answer).encode())

    return opener


def signer(info, scope):
    assert info == KEY
    signer.scopes.append(scope)
    return TOKEN


signer.scopes = []  # type: ignore[attr-defined]


def refused(code, body):
    """An HTTPError of urllib with the body of an error of Google."""
    return HTTPError("u", code, "x", None, io.BytesIO(json.dumps(body).encode()))


def test_the_versions_and_scopes_are_those_of_the_loads():
    # The check imports no dlt, so it holds its own copies of what the loads ask with.
    ads = (PIPELINES / "google_ads.py").read_text(encoding="utf-8")
    ga4 = (PIPELINES / "ga4.py").read_text(encoding="utf-8")
    assert f'API_VERSION = "{google_connect.ADS_VERSION}"' in ads
    assert f'SCOPE = "{google_connect.ADS_SCOPE}"' in ads
    assert f'API_VERSION = "{google_connect.GA4_VERSION}"' in ga4
    assert f'SCOPE = "{google_connect.GA4_SCOPE}"' in ga4
    assert f'KEY = "{google_connect.ADS.setting}"' in ads
    assert f'KEY = "{google_connect.GA4.setting}"' in ga4
    source = (PIPELINES / "google_connect.py").read_text(encoding="utf-8")
    assert not re.findall(r"^\s*(?:import|from) dlt", source, re.MULTILINE)


def test_the_key_goes_into_env_as_base64_of_the_file_that_the_loads_read_back():
    info, value = google_connect.key_info(b"\xef\xbb\xbf" + KEY_FILE)
    assert info == KEY
    assert re.fullmatch(r"[A-Za-z0-9+/]+={0,2}", value)
    # As google_ads.service_account_info reads it: base64 with validate, then JSON.
    decoded = base64.b64decode(value, validate=True).decode("utf-8")
    assert decoded == KEY_FILE.decode().strip()
    assert json.loads(decoded) == KEY
    loads = (PIPELINES / "google_ads.py").read_text(encoding="utf-8")
    assert 'base64.b64decode(value, validate=True).decode("utf-8")' in loads


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        (b" " * (64 * 1024 + 1), "larger than a key file"),
        (b"\xff" + PRIVATE.encode(), "not text"),
        (PRIVATE.encode(), "not JSON"),
        (json.dumps({**KEY, "type": "authorized_user"}).encode(), "not the key of a service"),
        (json.dumps([KEY]).encode(), "not the key of a service"),
        (json.dumps({**KEY, "private_key": ""}).encode(), "has no private_key"),
        (json.dumps({k: v for k, v in KEY.items() if k != "token_uri"}).encode(), "no token_uri"),
    ],
)
def test_a_file_that_is_no_key_is_refused_without_showing_it(raw, message):
    with pytest.raises(google_connect.ConnectError, match=message) as raised:
        google_connect.key_info(raw)
    assert "stand-in" not in str(raised.value)


def test_google_ads_without_a_manager_lists_the_accounts_of_the_service_account():
    sent = []
    answer = {"resourceNames": [f"customers/{TWO}", f"customers/{ONE}", "customers/12", 7]}
    found = google_connect.ads_reached(TOKEN, None, opener_of([answer], sent))
    assert found == [ONE, TWO]
    [request] = sent
    assert (
        request.full_url == "https://googleads.googleapis.com/v26/customers:listAccessibleCustomers"
    )
    assert request.get_method() == "GET"
    assert request.headers == {"Authorization": f"Bearer {TOKEN}"}


def test_google_ads_with_a_manager_lists_the_accounts_below_it_that_are_no_manager():
    sent = []
    answer = [
        {
            "results": [
                {"customerClient": {"id": MANAGER, "manager": True}},
                {"customerClient": {"id": ONE, "manager": False}},
                {"customerClient": {"id": "12", "manager": False}},
                "not a row",
            ]
        },
        {"results": [{"customerClient": {"id": THREE, "manager": False}}]},
    ]
    found = google_connect.ads_reached(TOKEN, MANAGER, opener_of([answer], sent))
    assert found == [ONE, THREE]
    [request] = sent
    assert request.full_url == (
        f"https://googleads.googleapis.com/v26/customers/{MANAGER}/googleAds:searchStream"
    )
    assert request.get_method() == "POST"
    assert request.headers == {
        "Authorization": f"Bearer {TOKEN}",
        "Login-customer-id": MANAGER,
        "Content-type": "application/json",
    }
    assert json.loads(request.data) == {
        "query": "SELECT customer_client.id, customer_client.manager FROM customer_client"
    }
    with pytest.raises(google_connect.ConnectError, match="ten digits"):
        google_connect.ads_reached(TOKEN, "123-456", opener_of([], []))


def test_ga4_lists_the_properties_of_every_page():
    sent = []
    pages = [
        {
            "accountSummaries": [
                {"propertySummaries": [{"property": f"properties/{OTHER_PROPERTY}"}]},
                {"propertySummaries": [{"property": "accounts/1"}, "x"]},
            ],
            "nextPageToken": "page-2",
        },
        {"accountSummaries": [{"propertySummaries": [{"property": f"properties/{PROPERTY}"}]}]},
    ]
    found = google_connect.ga4_reached(TOKEN, opener_of(pages, sent))
    assert found == [PROPERTY, OTHER_PROPERTY]
    first, second = (urlsplit(request.full_url) for request in sent)
    assert first._replace(query="").geturl() == (
        "https://analyticsadmin.googleapis.com/v1beta/accountSummaries"
    )
    assert parse_qs(first.query) == {"pageSize": ["200"]}
    assert parse_qs(second.query) == {"pageSize": ["200"], "pageToken": ["page-2"]}
    assert sent[0].headers == {"Authorization": f"Bearer {TOKEN}"}


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (
            refused(
                403,
                [
                    {
                        "error": {
                            "code": 403,
                            "message": f"stand-in text of Google {PRIVATE}",
                            "status": "PERMISSION_DENIED",
                            "details": [
                                {"errors": [{"errorCode": {"authorizationError": "USER_DENIED"}}]}
                            ],
                        }
                    }
                ],
            ),
            "Google Ads answered 403 PERMISSION_DENIED, USER_DENIED to the list",
        ),
        (
            refused(
                403,
                {
                    "error": {
                        "status": "PERMISSION_DENIED",
                        "details": [{"reason": "SERVICE_DISABLED", "metadata": {"x": "stand-in"}}],
                    }
                },
            ),
            "answered 403 PERMISSION_DENIED, SERVICE_DISABLED to the list",
        ),
        (refused(500, {"error": {"status": "a status with spaces"}}), "answered 500 to the list"),
        (HTTPError("u", 502, "x", None, None), "answered 502 to the list"),  # type: ignore[arg-type]
        (URLError("stand-in reason"), "could not reach Google Ads for the list"),
        (b"stand-in text that is no JSON", "with something that is not JSON"),
    ],
)
def test_a_refused_question_says_its_code_and_no_text_of_google(answer, message):
    with pytest.raises(google_connect.ConnectError, match=message) as raised:
        google_connect.ads_reached(TOKEN, None, opener_of([answer], []))
    assert "stand-in" not in str(raised.value)
    assert TOKEN not in str(raised.value)


def test_the_comparison_names_the_accounts_of_clients_toml_that_the_key_reaches(tmp_path):
    (tmp_path / "clients.toml").write_text(CLIENTS, encoding="utf-8")
    lines = google_connect.compared(google_connect.ADS, [ONE, THREE, "4567890123"], None, tmp_path)
    assert lines == [
        "The key signs in, and reaches 3 accounts of Google Ads as their user.",
        f"Named in clients.toml and reached, so loaded: {ONE}",
        f"Named in clients.toml and not reached by this key, so their loads fail: {TWO}. Add the "
        "service account as a user of each in Google Ads, or of their manager account and put "
        "its ten digits into GOOGLE_ADS_LOGIN_CUSTOMER_ID",
        "2 more that clients.toml does not name, which the load leaves out",
    ]
    lines = google_connect.compared(google_connect.ADS, [ONE, TWO], MANAGER, tmp_path)
    assert lines == [
        f"The key signs in, and reaches 2 accounts of Google Ads below the manager account "
        f"{MANAGER}.",
        f"Named in clients.toml and reached, so loaded: {ONE}, {TWO}",
    ]
    lines = google_connect.compared(google_connect.GA4, [OTHER_PROPERTY], None, tmp_path)
    assert lines == [
        "The key signs in, and reaches 1 properties of GA4.",
        f"Named in clients.toml and not reached by this key, so their loads fail: {PROPERTY}. "
        "Add the service account as a user of each in GA4, with the role Viewer",
        "1 more that clients.toml does not name, which the load leaves out",
    ]
    (tmp_path / "clients.toml").write_text('[clients.acme]\nname = "Acme"\n', encoding="utf-8")
    assert google_connect.compared(google_connect.GA4, [], None, tmp_path) == [
        "The key signs in, and reaches 0 properties of GA4.",
        "extensions/model/clients.toml names no properties of ga4 yet: name those to load there",
    ]
    (tmp_path / "clients.toml").write_text("[clients\n", encoding="utf-8")
    first, second = google_connect.compared(google_connect.ADS, [ONE], None, tmp_path)
    assert first == "The key signs in, and reaches 1 accounts of Google Ads as their user."
    assert second.startswith("clients.toml could not be read, so they are not compared with it")


@pytest.mark.parametrize(
    ("argv", "answer", "scope", "url"),
    [
        (
            ["google-ads"],
            {"resourceNames": [f"customers/{ONE}"]},
            "https://www.googleapis.com/auth/adwords",
            "customers:listAccessibleCustomers",
        ),
        (
            ["google-ads", MANAGER],
            [{"results": [{"customerClient": {"id": ONE}}]}],
            "https://www.googleapis.com/auth/adwords",
            f"customers/{MANAGER}/googleAds:searchStream",
        ),
        (
            ["ga4"],
            {"accountSummaries": [{"propertySummaries": [{"property": f"properties/{ONE}"}]}]},
            "https://www.googleapis.com/auth/analytics.readonly",
            "accountSummaries?pageSize=200",
        ),
    ],
)
def test_the_command_reads_the_file_and_prints_the_key_first(
    monkeypatch, capsys, tmp_path, argv, answer, scope, url
):
    sent = []
    signer.scopes.clear()
    (tmp_path / "clients.toml").write_text(CLIENTS, encoding="utf-8")
    monkeypatch.setattr(google_connect, "access_token", signer)
    monkeypatch.setattr(google_connect, "urlopen", opener_of([answer], sent))
    monkeypatch.setattr(google_connect, "EXTENSIONS", tmp_path)
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(buffer=io.BytesIO(KEY_FILE)))
    assert google_connect.main(argv) == 0
    out = capsys.readouterr().out.splitlines()
    assert json.loads(base64.b64decode(out[0], validate=True)) == KEY
    assert out[1].startswith("The key signs in, and reaches 1 ")
    assert PRIVATE not in "\n".join(out)
    assert signer.scopes == [scope]
    [request] = sent
    assert request.full_url.endswith(url)


def test_the_command_takes_one_source_and_fails_with_one_line(monkeypatch, capsys):
    for argv in ([], ["meta"], ["ga4", MANAGER], ["google-ads", MANAGER, "x"]):
        assert google_connect.main(argv) == 2
    assert "usage: python -m agoranomos_pipelines.google_connect" in capsys.readouterr().err
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(buffer=io.BytesIO(PRIVATE.encode())))
    assert google_connect.main(["ga4"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert (
        captured.err
        == "ga4 connect: the file is not JSON: give the JSON key file of Google Cloud\n"
    )


@pytest.fixture
def google_auth(monkeypatch):
    """A stand-in of google-auth whose refresh does what the test sets in made["refresh"]: give a
    token, or raise."""
    made: dict = {}

    class GoogleAuthError(Exception):
        pass

    class RefreshError(GoogleAuthError):
        pass

    class TransportError(GoogleAuthError):
        pass

    class Credentials:
        @classmethod
        def from_service_account_info(cls, info, scopes):
            if made.get("unreadable"):
                raise ValueError(f"No key could be detected in {info['private_key']}")
            made["scopes"] = scopes
            return cls()

        token = None

        def refresh(self, request):
            outcome = made["refresh"]
            if isinstance(outcome, Exception):
                raise outcome
            self.token = outcome

    modules = {
        "google": types.ModuleType("google"),
        "google.auth": types.ModuleType("google.auth"),
        "google.auth.exceptions": types.ModuleType("google.auth.exceptions"),
        "google.auth.transport": types.ModuleType("google.auth.transport"),
        "google.auth.transport.requests": types.ModuleType("google.auth.transport.requests"),
        "google.oauth2": types.ModuleType("google.oauth2"),
        "google.oauth2.service_account": types.ModuleType("google.oauth2.service_account"),
    }
    exceptions = modules["google.auth.exceptions"]
    exceptions.GoogleAuthError = GoogleAuthError
    exceptions.RefreshError = RefreshError
    exceptions.TransportError = TransportError
    modules["google.auth.transport.requests"].Request = lambda: "request"
    modules["google.oauth2.service_account"].Credentials = Credentials
    modules["google.oauth2"].service_account = modules["google.oauth2.service_account"]
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    made["errors"] = types.SimpleNamespace(
        GoogleAuthError=GoogleAuthError, RefreshError=RefreshError, TransportError=TransportError
    )
    return made


def test_the_sign_in_gets_a_token_for_the_scope(google_auth):
    google_auth["refresh"] = TOKEN
    assert google_connect.access_token(KEY, google_connect.GA4_SCOPE) == TOKEN
    assert google_auth["scopes"] == [google_connect.GA4_SCOPE]


@pytest.mark.parametrize(
    ("outcome", "message"),
    [
        (
            ("RefreshError", f"invalid_grant: stand-in {PRIVATE}", {"error": "invalid_grant"}),
            r"Google refused the sign-in with the key \(invalid_grant\): the key may be deleted",
        ),
        (
            ("RefreshError", "stand-in text", {"error": "stand-in text"}),
            "Google refused the sign-in with the key: the key may be deleted",
        ),
        (("RefreshError", "stand-in text"), "Google refused the sign-in with the key: the key"),
        (("TransportError", "stand-in text"), "could not reach Google to sign in"),
        (("GoogleAuthError", "stand-in text"), "google-auth could not sign in with the key"),
        ("", "Google gave no access token"),
        ("unreadable", "google-auth cannot read the key"),
    ],
)
def test_a_refused_sign_in_says_why_and_shows_no_text_of_google(google_auth, outcome, message):
    if outcome == "unreadable":
        google_auth["unreadable"] = True
    elif isinstance(outcome, tuple):
        kind, *args = outcome
        google_auth["refresh"] = getattr(google_auth["errors"], kind)(*args)
    else:
        google_auth["refresh"] = outcome
    with pytest.raises(google_connect.ConnectError, match=message) as raised:
        google_connect.access_token(KEY, google_connect.ADS_SCOPE)
    assert "stand-in" not in str(raised.value)
