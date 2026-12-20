#!/usr/bin/env python3
"""
Graft MCP Server (Zero-Dependency Stdio JSON-RPC 2.0)

Exposes Graft's zero-copy database branching engine as Model Context Protocol (MCP)
tools so AI Coding / Data Agents can safely fork any live upstream database, run
arbitrary INSERT/UPDATE/DELETE/ALTER experiments in isolation, inspect DIFFs, and
export OCC-guarded SQL patches without ever touching production.

Usage:
  python tools/graft/mcp_server.py \
      --graft ./build/reldebug/graft \
      --mount "postgres://readonly:pass@127.0.0.1:5432/demo" \
      --store ./agent_sandbox.graft
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
from typing import Any, Dict, List, Optional


def default_graft_bin() -> str:
    env_bin = os.environ.get("GRAFT_BIN")
    if env_bin:
        return env_bin
    exe_name = "graft.exe" if os.name == "nt" else "graft"
    local_candidates = [
        os.path.join(".", "build", "reldebug", exe_name),
        os.path.join(".", "build", "debug", exe_name),
    ]
    for candidate in local_candidates:
        if os.path.exists(candidate):
            return candidate
    found = shutil.which("graft")
    if found:
        return found
    return local_candidates[0]


class GraftRunner:
    def __init__(self, graft_bin: str, mount_uri: str, store_path: str, sandbox: bool = True) -> None:
        self.graft_bin = graft_bin
        self.mount_uri = mount_uri
        self.store_path = store_path
        self.sandbox = sandbox

    def run_sql(self, sql: str) -> Dict[str, Any]:
        cmd = [self.graft_bin, "--store", self.store_path, "--json"]
        if self.sandbox:
            cmd.append("--sandbox")
        cmd.extend(["-c", sql])

        env = os.environ.copy()
        if self.mount_uri:
            env["GRAFT_MOUNT_URI"] = self.mount_uri

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=env,
                check=False,
            )
        except OSError as exc:
            return {"ok": False, "error": f"Failed to execute graft binary '{self.graft_bin}': {exc}"}

        stdout = proc.stdout.strip()
        stderr = proc.stderr.strip()
        if stdout:
            try:
                parsed = json.loads(stdout)
                if isinstance(parsed, dict):
                    if proc.returncode != 0 and parsed.get("ok", True):
                        parsed["ok"] = False
                        parsed.setdefault("error", stderr or f"graft exited with code {proc.returncode}")
                    return parsed
            except json.JSONDecodeError:
                pass

        if proc.returncode == 0:
            return {"ok": True, "stdout": stdout}
        return {"ok": False, "error": stderr or stdout or f"graft exited with code {proc.returncode}"}


TOOLS: List[Dict[str, Any]] = [
    {
        "name": "graft_list_branches",
        "description": "List all Copy-on-Write branches and their HEAD commits in the Graft store.",
        "inputSchema": {"type": "object", "properties": {}, "required": []},
    },
    {
        "name": "graft_create_branch",
        "description": "Create an instant O(1) zero-copy branch from main or an existing branch.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "branch_name": {"type": "string", "description": "Name of the new branch"},
                "from_branch": {
                    "type": "string",
                    "description": "Optional parent branch name (defaults to current branch)",
                },
            },
            "required": ["branch_name"],
        },
    },
    {
        "name": "graft_query",
        "description": (
            "Execute arbitrary SQL (SELECT, INSERT, UPDATE, DELETE, ALTER TABLE) inside an "
            "isolated Graft branch. Upstream production database receives ZERO writes."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "branch": {"type": "string", "description": "Target branch to execute against"},
                "sql": {"type": "string", "description": "SQL statement(s) to execute"},
                "commit_message": {
                    "type": "string",
                    "description": "Optional commit message to seal changes into an immutable CoW commit",
                },
            },
            "required": ["branch", "sql"],
        },
    },
    {
        "name": "graft_diff",
        "description": "Compute fast delta-only DIFF between two branches (0 queries to upstream DB).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_branch": {"type": "string", "default": "main"},
                "to_branch": {"type": "string"},
                "table_name": {"type": "string", "description": "Optional table filter"},
            },
            "required": ["from_branch", "to_branch"],
        },
    },
    {
        "name": "graft_export_patch",
        "description": "Export an auditable, OCC-guarded SQL patch between two branches.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_branch": {"type": "string", "default": "main"},
                "to_branch": {"type": "string"},
                "table_name": {"type": "string", "description": "Optional table filter"},
            },
            "required": ["from_branch", "to_branch"],
        },
    },
    {
        "name": "graft_merge",
        "description": "Run an LCA-based 3-way PK merge of source_branch into target_branch.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_branch": {"type": "string"},
                "source_branch": {"type": "string"},
                "strategy": {
                    "type": "string",
                    "enum": ["abort", "ours", "theirs"],
                    "default": "abort",
                },
            },
            "required": ["target_branch", "source_branch"],
        },
    },
]


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


class InvalidParamsError(Exception):
    pass


def require_str(args: Dict[str, Any], key: str) -> str:
    val = args.get(key)
    if not isinstance(val, str) or not val:
        raise InvalidParamsError(f"Missing or invalid string parameter: '{key}'")
    return val


def optional_str(args: Dict[str, Any], key: str) -> Optional[str]:
    val = args.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise InvalidParamsError(f"Invalid string parameter: '{key}'")
    return val


def dispatch_tool(runner: GraftRunner, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(args, dict):
        raise InvalidParamsError("Tool 'arguments' must be an object")

    if name == "graft_list_branches":
        res = runner.run_sql("SHOW BRANCHES;")
    elif name == "graft_create_branch":
        bname = quote_ident(require_str(args, "branch_name"))
        from_b = optional_str(args, "from_branch")
        sql = f"CREATE BRANCH {bname}" + (f" FROM {quote_ident(from_b)}" if from_b else "") + ";"
        res = runner.run_sql(sql)
    elif name == "graft_query":
        branch = quote_ident(require_str(args, "branch"))
        body = require_str(args, "sql").strip()
        if not body.endswith(";"):
            body += ";"
        parts = [f"USE BRANCH {branch};", body]
        commit_msg = optional_str(args, "commit_message")
        if commit_msg:
            parts.append(f"COMMIT BRANCH {quote_str(commit_msg)};")
        res = runner.run_sql(" ".join(parts))
    elif name == "graft_diff":
        fb = quote_str(require_str(args, "from_branch"))
        tb = quote_str(require_str(args, "to_branch"))
        tbl = optional_str(args, "table_name")
        call = f"DIFF({fb}, {tb}, {quote_str(tbl)})" if tbl else f"DIFF({fb}, {tb})"
        res = runner.run_sql(f"SELECT * FROM {call} ORDER BY table_name, pk_key;")
    elif name == "graft_export_patch":
        fb = quote_ident(require_str(args, "from_branch"))
        tb = quote_ident(require_str(args, "to_branch"))
        tbl = optional_str(args, "table_name")
        sql = f"EXPORT PATCH FROM {fb} TO {tb}" + (f" TABLE {quote_ident(tbl)}" if tbl else "") + ";"
        res = runner.run_sql(sql)
    elif name == "graft_merge":
        tb = quote_ident(require_str(args, "target_branch"))
        sb = quote_ident(require_str(args, "source_branch"))
        strat_raw = optional_str(args, "strategy") or "abort"
        if strat_raw not in ("abort", "ours", "theirs"):
            raise InvalidParamsError(f"Invalid merge strategy: '{strat_raw}'")
        res = runner.run_sql(f"USE BRANCH {tb}; MERGE BRANCH {sb} WITH STRATEGY {quote_str(strat_raw)};")
    else:
        return {"isError": True, "content": [{"type": "text", "text": f"Unknown tool: {name}"}]}

    ok = bool(res.get("ok"))
    if ok:
        text = json.dumps(res)
    else:
        text = str(res.get("error") or "Graft command failed")
    return {"isError": not ok, "content": [{"type": "text", "text": text}]}


def write_jsonrpc(obj: Dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def write_jsonrpc_error(req_id: Any, code: int, message: str) -> None:
    write_jsonrpc({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})


def serve_stdio(runner: GraftRunner) -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError as exc:
            write_jsonrpc_error(None, -32700, f"Parse error: {exc}")
            continue

        if not isinstance(req, dict):
            write_jsonrpc_error(None, -32600, "Invalid Request: expected JSON object")
            continue

        req_id = req.get("id")
        if "jsonrpc" in req and req.get("jsonrpc") != "2.0":
            write_jsonrpc_error(req_id, -32600, "Invalid Request: unsupported jsonrpc version")
            continue

        method = req.get("method")
        if not isinstance(method, str) or not method:
            write_jsonrpc_error(req_id, -32600, "Invalid Request: missing method")
            continue

        params = req.get("params")
        if params is None:
            params = {}
        elif not isinstance(params, dict):
            if req_id is not None:
                write_jsonrpc_error(req_id, -32602, "Invalid params: expected object")
            continue

        if method == "initialize":
            result: Any = {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "graft-mcp", "version": "0.1.0"},
            }
        elif method == "notifications/initialized":
            continue
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            tool_name = params.get("name")
            if not isinstance(tool_name, str) or not tool_name:
                if req_id is not None:
                    write_jsonrpc_error(req_id, -32602, "Invalid params: missing tool 'name'")
                continue
            tool_args = params.get("arguments")
            if tool_args is None:
                tool_args = {}
            try:
                result = dispatch_tool(runner, tool_name, tool_args)
            except InvalidParamsError as exc:
                if req_id is not None:
                    write_jsonrpc_error(req_id, -32602, f"Invalid params: {exc}")
                continue
        else:
            if req_id is None:
                continue
            write_jsonrpc_error(req_id, -32601, f"Unknown method: {method}")
            continue

        if req_id is not None:
            write_jsonrpc({"jsonrpc": "2.0", "id": req_id, "result": result})


def main() -> int:
    parser = argparse.ArgumentParser(description="Graft MCP Server for AI Agent Database Branching Sandboxes")
    parser.add_argument("--graft", default=default_graft_bin())
    parser.add_argument("--mount", default=os.environ.get("GRAFT_MOUNT_URI", ""))
    parser.add_argument("--store", default=os.environ.get("GRAFT_STORE", "./agent_sandbox.graft"))
    parser.add_argument("--no-sandbox", action="store_true", help="Disable --sandbox mode on invoked graft CLI")
    args = parser.parse_args()
    runner = GraftRunner(args.graft, args.mount, args.store, sandbox=not args.no_sandbox)
    serve_stdio(runner)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
