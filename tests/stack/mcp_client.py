"""An MCP client over stdio for the stack tests, which starts a server of the container ai as an AI
client does, with ./agoranomos mcp <server> (ADR-0030): test_ai_servers.py and
test_install_skill.py speak MCP to it."""

import json
import subprocess
from typing import Any

import pytest
from stack_helpers import REPO_ROOT


class Session:
    """One session of an MCP client with a server of the container ai, over stdio: newline-delimited
    JSON-RPC, as the stdio transport of MCP sends it."""

    def __init__(self, server: str) -> None:
        self.process = subprocess.Popen(
            [str(REPO_ROOT / "agoranomos"), "mcp", server],
            cwd=REPO_ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.next_id = 0
        self.request(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "agoranomos-stack-tests", "version": "0"},
            },
        )
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def send(self, message: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        """Send a request and return the result of its answer; the notifications and the requests
        of the server that come before it are skipped."""
        self.next_id += 1
        self.send({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params})
        assert self.process.stdout is not None
        for line in self.process.stdout:
            message = json.loads(line)
            if message.get("id") == self.next_id and "method" not in message:
                assert "error" not in message, f"{method}: {message['error']}"
                return message["result"]
        self.process.wait(timeout=30)
        assert self.process.stderr is not None
        pytest.fail(f"the server ended before it answered {method}: {self.process.stderr.read()}")

    def tools(self) -> set[str]:
        return set(self.listed())

    def listed(self) -> dict[str, dict[str, Any]]:
        """The tools that the server lists, by name."""
        return {tool["name"]: tool for tool in self.request("tools/list", {})["tools"]}

    def call(self, tool: str, arguments: dict[str, Any]) -> tuple[bool, str]:
        """Call a tool: whether the server reports an error, and the text of its answer, one line
        for each item of its content."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        text = "\n".join(c.get("text", "") for c in result.get("content", []))
        return bool(result.get("isError")), text

    def rows(self, tool: str, arguments: dict[str, Any]) -> list[dict[str, Any]]:
        """The rows that a tool of Toolbox returns: Toolbox 1.20.0 sends each row as an item of
        the content of its answer, a JSON object."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        texts = [c.get("text", "") for c in result.get("content", [])]
        assert not result.get("isError"), "\n".join(texts)
        return [json.loads(text) for text in texts]

    def close(self) -> None:
        assert self.process.stdin is not None
        self.process.stdin.close()
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
