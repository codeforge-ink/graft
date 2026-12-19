#!/usr/bin/env python3
"""
Graft MCP Server (Zero-Dependency Stdio JSON-RPC 2.0)

Exposes Graft's zero-copy database branching engine as Model Context Protocol (MCP)
tools so AI Coding / Data Agents can safely fork any live upstream database, run
arbitrary INSERT/UPDATE/DELETE/ALTER experiments in isolation, inspect DIFFs, and
export OCC-guarded SQL patches without ever touching production.

Usage:
  python tools/graft/mcp_server.py \
      --graft ./build/reldebug/graft.exe \
      --mount "postgres://readonly:pass@127.0.0.1:5432/demo" \
      --store ./agent_sandbox.graft
"""

import argparse
import json
import os
import subprocess
import sys
from typing import Any, Dict, List


class GraftRunner:
    def __init__(self, graft_bin: str, mount_uri: str, store_path: str) -> None:
        self.graft_bin = graft_bin
        self.mount_uri = mount_uri
        self.store_path = store_path

    def run_sql(self, sql: str) -> Dict[str, Any]:
        cmd = [self.graft_bin, "--store", self.store_path]
        if self.mount_uri:
            cmd.extend(["--mount", self.mount_uri])
        cmd.extend(["-c", sql])
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        return {
            "ok": proc.returncode == 0,
            "stdout": proc.stdout.strip(),
            "stderr": proc.stderr.strip(),
        }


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


def dispatch_tool(runner: GraftRunner, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
    if name == "graft_list_branches":
        res = runner.run_sql("SHOW BRANCHES;")
    elif name == "graft_create_branch":
        bname = quote_ident(args["branch_name"])
        from_b = args.get("from_branch")
        sql = f"CREATE BRANCH {bname}" + (f" FROM {quote_ident(from_b)}" if from_b else "") + ";"
        res = runner.run_sql(sql)
    elif name == "graft_query":
        branch = quote_ident(args["branch"])
        body = args["sql"].strip()
        if not body.endswith(";"):
            body += ";"
        parts = [f"USE BRANCH {branch};", body]
        if args.get("commit_message"):
            parts.append(f"COMMIT BRANCH {quote_str(args['commit_message'])};")
        res = runner.run_sql(" ".join(parts))
    elif name == "graft_diff":
        fb = quote_str(args["from_branch"])
        tb = quote_str(args["to_branch"])
        tbl = args.get("table_name")
        call = f"DIFF({fb}, {tb}, {quote_str(tbl)})" if tbl else f"DIFF({fb}, {tb})"
        res = runner.run_sql(f"SELECT * FROM {call} ORDER BY table_name, pk_key;")
    elif name == "graft_export_patch":
        fb = quote_ident(args["from_branch"])
        tb = quote_ident(args["to_branch"])
        tbl = args.get("table_name")
        sql = f"EXPORT PATCH FROM {fb} TO {tb}" + (f" TABLE {quote_ident(tbl)}" if tbl else "") + ";"
        res = runner.run_sql(sql)
    elif name == "graft_merge":
        tb = quote_ident(args["target_branch"])
        sb = quote_ident(args["source_branch"])
        strat = quote_str(args.get("strategy", "abort"))
        res = runner.run_sql(f"USE BRANCH {tb}; MERGE BRANCH {sb} WITH STRATEGY {strat};")
    else:
        return {"isError": True, "content": [{"type": "text", "text": f"Unknown tool: {name}"}]}

    text = res["stdout"] if res["ok"] else (res["stderr"] or res["stdout"] or "Graft command failed")
    return {"isError": not res["ok"], "content": [{"type": "text", "text": text}]}


def serve_stdio(runner: GraftRunner) -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue
        req_id = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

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
            result = dispatch_tool(runner, params.get("name", ""), params.get("arguments") or {})
        else:
            if req_id is None:
                continue
            resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown method: {method}"}}
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
            continue

        if req_id is not None:
            resp = {"jsonrpc": "2.0", "id": req_id, "result": result}
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description="Graft MCP Server for AI Agent Database Branching Sandboxes")
    parser.add_argument("--graft", default=os.environ.get("GRAFT_BIN", "./build/reldebug/graft.exe"))
    parser.add_argument("--mount", default=os.environ.get("GRAFT_MOUNT_URI", ""))
    parser.add_argument("--store", default=os.environ.get("GRAFT_STORE", "./agent_sandbox.graft"))
    args = parser.parse_args()
    runner = GraftRunner(args.graft, args.mount, args.store)
    serve_stdio(runner)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
