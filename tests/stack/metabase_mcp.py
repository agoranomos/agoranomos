"""A client of the MCP server of Metabase for the stack tests (ADR-0017, ADR-0031): the token of an
account by the flow of OAuth of a public client with PKCE, the status of an initialize, and a call
of a tool in a session of MCP. The tokens and the sessions are Secret values, which no message of a
failed test prints."""

import base64
import hashlib
import html
import json
import re
import secrets
import urllib.error
import urllib.parse
import urllib.request

from stack_helpers import Secret, SecretHeaders


class KeepRedirects(urllib.request.HTTPRedirectHandler):
    """Hands a redirect back as the answer: the code of OAuth comes in the address of one."""

    def redirect_request(self, *args, **kwargs):
        return None


OAUTH = urllib.request.build_opener(urllib.request.ProxyHandler({}), KeepRedirects())


def oauth_send(method, url, form=None, headers=None, body=None):
    """One request of the flow of OAuth, with a form or a JSON body: the status, the headers and
    the text of the answer."""
    request = urllib.request.Request(url, headers=dict(headers or {}), method=method)
    if form is not None:
        request.add_header("Content-Type", "application/x-www-form-urlencoded")
        request.data = urllib.parse.urlencode(form, doseq=True).encode()
    elif body is not None:
        request.add_header("Content-Type", "application/json")
        request.data = json.dumps(body).encode()
    try:
        with OAUTH.open(request, timeout=30) as response:
            return response.status, response.headers, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.headers, error.read().decode()


def oauth_token(metabase_url, person, client_id, redirect, scopes=()):
    """The access token of the account that person signs in, for the client, by the flow of a
    public client with PKCE: the request to authorize, the approval on the consent page, which
    Metabase guards with a cookie, and the exchange of the code. The approval leaves ticked the
    scopes, which the consent page shows as checkboxes named granted_scope; Metabase always grants
    agent:content:read and agent:query:run besides."""
    _, _, text = oauth_send("GET", f"{metabase_url}/.well-known/oauth-protected-resource/api/mcp")
    resource = json.loads(text)
    verifier = Secret(secrets.token_urlsafe(48))
    digest = hashlib.sha256(verifier.encode()).digest()
    query = urllib.parse.urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect,
            "code_challenge": base64.urlsafe_b64encode(digest).rstrip(b"=").decode(),
            "code_challenge_method": "S256",
            "state": "stack-test",
            "scope": " ".join(resource["scopes_supported"]),
            "resource": resource["resource"],
        }
    )
    status, headers, page = oauth_send(
        "GET", f"{metabase_url}/oauth/authorize?{query}", None, person
    )
    assert status == 200, f"the request to authorize got HTTP {status}"
    form = {
        name: html.unescape(value)
        for name, value in re.findall(
            r'<input name="([a-z_]+)" type="hidden" value="([^"]*)"', page
        )
    }
    cookies = "; ".join(c.split(";", 1)[0] for c in headers.get_all("Set-Cookie") or [])
    status, headers, _ = oauth_send(
        "POST",
        f"{metabase_url}/oauth/authorize/decision",
        {**form, "granted_scope": list(scopes), "approved": "true"},
        SecretHeaders({**person, "Cookie": Secret(cookies)}),
    )
    location = urllib.parse.urlparse(headers.get("Location") or "")
    assert status == 302, f"the approval got HTTP {status}"
    assert f"{location.scheme}://{location.netloc}{location.path}" == redirect
    code = Secret(urllib.parse.parse_qs(location.query)["code"][0])
    status, _, text = oauth_send(
        "POST",
        f"{metabase_url}/oauth/token",
        {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect,
            "client_id": client_id,
            "code_verifier": verifier,
            "resource": resource["resource"],
        },
    )
    assert status == 200, f"the exchange of the code got HTTP {status}"
    return Secret(json.loads(text)["access_token"])


# The first call of a session of MCP.
INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "agoranomos-stack-test", "version": "1"},
    },
}


def mcp_status(metabase_url, token):
    """The status that the MCP server of Metabase answers to an initialize with the token."""
    headers = SecretHeaders(
        {
            "Accept": "application/json, text/event-stream",
            "Authorization": Secret("Bearer " + token),
        }
    )
    status, _, _ = oauth_send("POST", f"{metabase_url}/api/mcp", headers=headers, body=INITIALIZE)
    return status


def client_id_of(result):
    """The client ID that ./agoranomos ai connect printed."""
    found = re.search(r"Its client ID: (\S+)", result.stdout)
    assert found, result.stdout
    return found[1]


def bearer(token, session_id=None):
    """The headers of a request of MCP with the token, and the session that an initialize gave."""
    headers = {"Accept": "application/json", "Authorization": Secret("Bearer " + token)}
    if session_id is not None:
        headers["Mcp-Session-Id"] = Secret(session_id)
    return SecretHeaders(headers)


def mcp_tool(metabase_url, token, name, arguments):
    """Call the tool name of the MCP server of Metabase with the token, in a session of its own,
    as a client does: the status of the call, whether the result is an error, and its text. The
    MCP server answers a tool that the token lacks the scope of with 403, and a call that Metabase
    refuses, such as one beyond the permissions of the account or a setting that is off, with a
    result that is an error."""
    url = f"{metabase_url}/api/mcp"
    status, headers, _ = oauth_send("POST", url, headers=bearer(token), body=INITIALIZE)
    assert status == 200, f"the initialize got HTTP {status}"
    session_id = headers.get("Mcp-Session-Id")
    assert session_id, "the MCP server gave no session"
    call = {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }
    status, _, text = oauth_send("POST", url, headers=bearer(token, session_id), body=call)
    if status != 200:
        return status, True, text
    answer = json.loads(text)
    if "error" in answer:
        return status, True, str(answer["error"].get("message", ""))
    result = answer.get("result") or {}
    content = result.get("content") or [{}]
    return status, bool(result.get("isError")), content[0].get("text", "")
