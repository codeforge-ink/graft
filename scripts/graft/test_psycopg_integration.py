#!/usr/bin/env python3
"""
M4 Integration Test: Real Python psycopg (v3) + psql + Graft MCP Server against
live `graft serve` proxying a live PostgreSQL 17.5 instance.
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import psycopg


def find_graft_bin() -> str:
    env_bin = os.environ.get("GRAFT_BIN", "")
    if env_bin and os.path.exists(env_bin):
        return os.path.abspath(env_bin)
    exe = "graft.exe" if os.name == "nt" else "graft"
    for rel in (
        os.path.join("build", "reldebug", exe),
        os.path.join("build", "debug", exe),
        os.path.join("build", "release", exe),
    ):
        if os.path.exists(rel):
            return os.path.abspath(rel)
    found = shutil.which(exe) or shutil.which("graft")
    if found:
        return found
    raise FileNotFoundError("graft binary not found; build target 'graft' first")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def with_schema(uri: str, schema: str) -> str:
    sep = "&" if "?" in uri else "?"
    return f"{uri}{sep}schema={schema}"


LIVE_PG_URI = os.environ.get("GRAFT_PG_URI", "postgres://postgres:graft@127.0.0.1:5432/demo")
TEST_PG_URI = with_schema(LIVE_PG_URI, "m4_it")


def setup_isolated_schema() -> None:
    with psycopg.connect(LIVE_PG_URI, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS m4_it CASCADE")
        conn.execute("CREATE SCHEMA m4_it")
        conn.execute(
            "CREATE TABLE m4_it.products ("
            "id INTEGER PRIMARY KEY, name VARCHAR(120), category VARCHAR(60), "
            "price DOUBLE PRECISION, stock INTEGER)"
        )
        conn.execute(
            "INSERT INTO m4_it.products VALUES "
            "(1, 'Mechanical Keyboard', 'hardware', 129.0, 45), "
            "(2, 'Headphones', 'audio', 249.0, 20), "
            "(3, 'USB-C Dock', 'hardware', 89.0, 60)"
        )


def teardown_isolated_schema() -> None:
    with psycopg.connect(LIVE_PG_URI, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS m4_it CASCADE")


def main() -> int:
    graft_bin = find_graft_bin()
    psql_bin = shutil.which("psql")
    proxy_port = free_port()
    setup_isolated_schema()
    with tempfile.TemporaryDirectory(prefix="graft_pg_it_") as tmp_dir:
        store_path = os.path.join(tmp_dir, "m4_integration_test.graft")
        server = subprocess.Popen(
            [
                graft_bin,
                "serve",
                "--mount",
                TEST_PG_URI,
                "--store",
                store_path,
                "--listen",
                f"127.0.0.1:{proxy_port}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            # Wait for graft serve to bind
            deadline = time.time() + 15.0
            while time.time() < deadline:
                if server.poll() is not None:
                    raise RuntimeError(f"graft serve exited early: {server.stderr.read()}")
                try:
                    with socket.create_connection(("127.0.0.1", proxy_port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.1)

            # 1. Verify real psycopg v3 connection (Simple + Parameterized Extended Query!)
            with psycopg.connect(f"postgres://postgres@127.0.0.1:{proxy_port}/demo", autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT version()")
                    ver = cur.fetchone()[0]
                    assert "Graft 0.1" in ver, f"Unexpected version: {ver}"

                    # Parameterized Extended Query ($1)
                    cur.execute("SELECT name, price FROM products WHERE id = %s", (1,))
                    name, price = cur.fetchone()
                    assert name == "Mechanical Keyboard" and float(price) == 129.0

                    # Create isolated branch & mutate via psycopg!
                    cur.execute("CREATE BRANCH py_agent")
                    cur.execute("USE BRANCH py_agent")
                    cur.execute("UPDATE products SET price = %s WHERE id = %s", (77.5, 1))
                    cur.execute("INSERT INTO products VALUES (99, 'MCP Test Item', 'ai', 12.5, 5)")
                    cur.execute("COMMIT BRANCH 'psycopg agent experiment'")

                    cur.execute("SELECT price FROM products WHERE id = %s", (1,))
                    assert float(cur.fetchone()[0]) == 77.5

                    # Fast DIFF via psycopg
                    cur.execute("SELECT diff_type, pk_key FROM DIFF('main', 'py_agent', 'products') ORDER BY pk_key")
                    diffs = cur.fetchall()
                    assert diffs == [("MODIFIED", '["1"]'), ("ADDED", '["99"]')], f"Unexpected diffs: {diffs}"

            # 2. Verify two concurrent psycopg connections pinned to DIFFERENT branches via startup options!
            with psycopg.connect(
                f"postgres://postgres@127.0.0.1:{proxy_port}/demo", options="-c branch=main", autocommit=True
            ) as c_main, psycopg.connect(
                f"postgres://postgres@127.0.0.1:{proxy_port}/demo", options="-c branch=py_agent", autocommit=True
            ) as c_exp:
                p_main = c_main.execute("SELECT price FROM products WHERE id = 1").fetchone()[0]
                p_exp = c_exp.execute("SELECT price FROM products WHERE id = 1").fetchone()[0]
                p_main_2 = c_main.execute("SELECT price FROM products WHERE id = 1").fetchone()[0]
                assert float(p_main) == 129.0, f"Expected main=129.0, got {p_main}"
                assert float(p_exp) == 77.5, f"Expected py_agent=77.5, got {p_exp}"
                assert float(p_main_2) == 129.0, f"Expected main still 129.0, got {p_main_2}"

            # 3. Verify psql '\dt' and branch query option against graft serve
            if psql_bin:
                p = subprocess.run(
                    [
                        psql_bin,
                        f"postgres://postgres@127.0.0.1:{proxy_port}/demo?options=-c%20branch%3Dpy_agent",
                        "-c",
                        r"\dt",
                        "-c",
                        "SELECT id, price FROM products WHERE id = 1;",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                assert "products" in p.stdout and "77.5" in p.stdout, p.stdout

            # 4. Verify live upstream PostgreSQL received ZERO writes!
            with psycopg.connect(LIVE_PG_URI, autocommit=True) as pg_conn:
                live_price = pg_conn.execute("SELECT price FROM m4_it.products WHERE id = 1").fetchone()[0]
                live_cnt = pg_conn.execute("SELECT count(*) FROM m4_it.products").fetchone()[0]
                assert float(live_price) == 129.0, f"Upstream PG was modified! price={live_price}"
                assert live_cnt == 3, f"Upstream PG row count changed! count={live_cnt}"

            print("[PASS] psycopg v3 (Simple + Extended Query + multi-branch isolation) + psql \\dt + 0 PG writes!")
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()

        # 5. Smoke-test the Graft MCP stdio server (initialize -> tools/list -> tools/call)
        mcp_store = os.path.join(tmp_dir, "m4_mcp_test.graft")
        try:
            mcp_reqs = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "graft_create_branch", "arguments": {"branch_name": "mcp_exp"}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "mcp_exp",
                            "sql": "UPDATE products SET price = 55.0 WHERE id = 1;",
                            "commit_message": "mcp update",
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_diff",
                        "arguments": {"from_branch": "main", "to_branch": "mcp_exp", "table_name": "products"},
                    },
                },
            ]
            mcp_proc = subprocess.run(
                [
                    sys.executable,
                    "tools/graft/mcp_server.py",
                    "--graft",
                    graft_bin,
                    "--mount",
                    TEST_PG_URI,
                    "--store",
                    mcp_store,
                ],
                input="\n".join(json.dumps(r) for r in mcp_reqs) + "\n",
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=True,
            )
            resps = [json.loads(line) for line in mcp_proc.stdout.strip().splitlines() if line.strip()]
            assert len(resps) == 5, f"Expected 5 MCP responses, got {len(resps)}"
            assert resps[0]["result"]["serverInfo"]["name"] == "graft-mcp"
            assert len(resps[1]["result"]["tools"]) == 6
            assert not resps[2]["result"]["isError"]
            assert not resps[3]["result"]["isError"]
            assert "MODIFIED" in resps[4]["result"]["content"][0]["text"]
            print("[PASS] Graft MCP Server (initialize, tools/list, create_branch, isolated query, fast DIFF)!")
        finally:
            teardown_isolated_schema()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
