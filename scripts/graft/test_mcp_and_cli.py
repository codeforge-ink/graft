#!/usr/bin/env python3
"""
Acceptance & regression tests for Graft CLI flags (--version, --json, --protocol,
non-loopback bind guard, --allow-unauthenticated, --auth-token, --sandbox),
.graft_creds credential redaction & multi-process persistence, and native `graft mcp`
(Stdio & Streamable HTTP) JSON-RPC 2.0 protocol + error codes (-32700, -32600, -32602).
Zero third-party Python dependencies.
"""

import http.client
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid


def find_graft_bin():
    env_bin = os.environ.get("GRAFT_BIN")
    if env_bin:
        if os.path.exists(env_bin):
            return os.path.abspath(env_bin)
        found_env = shutil.which(env_bin)
        if found_env:
            return found_env
    exe = "graft.exe" if os.name == "nt" else "graft"
    candidates = [
        os.path.join("build", "reldebug", exe),
        os.path.join("build", "debug", exe),
    ]
    for p in candidates:
        if os.path.exists(p):
            return os.path.abspath(p)
    found = shutil.which(exe)
    if found:
        return found
    raise FileNotFoundError("graft binary not found; build target 'graft' first")


def path_to_file_uri(p):
    p = os.path.abspath(p).replace("\\", "/")
    if len(p) >= 2 and p[1] == ":":
        return "file:///" + p
    return "file://" + p


def init_empty_iceberg_v2_table(table_dir):
    meta_dir = os.path.join(table_dir, "metadata")
    data_dir = os.path.join(table_dir, "data")
    os.makedirs(meta_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)
    meta = {
        "format-version": 2,
        "table-uuid": str(uuid.uuid4()),
        "location": path_to_file_uri(table_dir),
        "last-sequence-number": 0,
        "last-updated-ms": int(time.time() * 1000),
        "last-column-id": 3,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [1],
                "fields": [
                    {"id": 1, "name": "id", "required": True, "type": "int"},
                    {"id": 2, "name": "name", "required": False, "type": "string"},
                    {"id": 3, "name": "price", "required": False, "type": "double"},
                ],
            }
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    with open(os.path.join(meta_dir, "v1.metadata.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    with open(os.path.join(meta_dir, "version-hint.text"), "w", encoding="utf-8") as f:
        f.write("1")


class MiniRestCatalog:
    def __init__(self, table_dir, expected_token):
        self.table_dir = table_dir
        self.expected_token = expected_token
        self.lock = threading.Lock()
        self.httpd = None
        self.thread = None

    def _load(self):
        meta_dir = os.path.join(self.table_dir, "metadata")
        with open(os.path.join(meta_dir, "version-hint.text"), "r", encoding="utf-8") as f:
            ver = int(f.read().strip())
        mfile = os.path.join(meta_dir, f"v{ver}.metadata.json")
        with open(mfile, "r", encoding="utf-8") as f:
            meta = json.load(f)
        return ver, mfile, meta

    def start(self):
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def _send(self, code, obj):
                data = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _auth(self):
                if self.headers.get("Authorization") != f"Bearer {parent.expected_token}":
                    self._send(401, {"error": {"message": "Unauthorized", "code": 401}})
                    return False
                return True

            def do_GET(self):
                if not self._auth():
                    return
                p = urllib.parse.urlparse(self.path).path
                if p == "/v1/config":
                    self._send(200, {"defaults": {}, "overrides": {"prefix": "lake"}})
                elif p == "/v1/lake/namespaces":
                    self._send(200, {"namespaces": [["retail"]]})
                elif p == "/v1/lake/namespaces/retail/tables":
                    self._send(200, {"identifiers": [{"namespace": ["retail"], "name": "products"}]})
                elif p == "/v1/lake/namespaces/retail/tables/products":
                    with parent.lock:
                        _, mfile, meta = parent._load()
                    self._send(200, {"metadata-location": mfile.replace("\\", "/"), "metadata": meta})
                else:
                    self._send(404, {"error": {"message": "Not found", "code": 404}})

            def do_POST(self):
                if not self._auth():
                    return
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                with parent.lock:
                    ver, _, meta = parent._load()
                    for upd in body.get("updates", []):
                        act = upd.get("action")
                        if act == "add-snapshot":
                            snap = upd["snapshot"]
                            meta["snapshots"].append(snap)
                            meta["last-sequence-number"] = max(
                                meta.get("last-sequence-number", 0), snap.get("sequence-number", 0)
                            )
                        elif act == "set-snapshot-ref":
                            rname = upd["ref-name"]
                            sid = upd["snapshot-id"]
                            meta.setdefault("refs", {})[rname] = {"snapshot-id": sid, "type": upd.get("type", "branch")}
                            if rname == "main":
                                meta["current-snapshot-id"] = sid
                    new_ver = ver + 1
                    meta_dir = os.path.join(parent.table_dir, "metadata")
                    new_mfile = os.path.join(meta_dir, f"v{new_ver}.metadata.json")
                    with open(new_mfile, "w", encoding="utf-8") as f:
                        json.dump(meta, f, indent=2)
                    with open(os.path.join(meta_dir, "version-hint.text"), "w", encoding="utf-8") as f:
                        f.write(str(new_ver))
                self._send(200, {"metadata-location": new_mfile.replace("\\", "/"), "metadata": meta})

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        return port

    def stop(self):
        if self.httpd:
            self.httpd.shutdown()
            self.httpd.server_close()


def run_cli(graft_bin, args, env=None, timeout=25):
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(
        [graft_bin] + args,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=merged_env,
        timeout=timeout,
    )


def assert_serve_starts_and_terminates(graft_bin, args):
    proc = subprocess.Popen(
        [graft_bin] + args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        deadline = time.time() + 10
        seen = []
        started = False
        while time.time() < deadline:
            if proc.poll() is not None:
                rem_out, rem_err = proc.communicate(timeout=2)
                raise AssertionError(
                    f"graft serve exited prematurely (rc={proc.returncode}): {''.join(seen)}{rem_out}\nERR:{rem_err}"
                )
            line = proc.stdout.readline()
            if line:
                seen.append(line)
                if "listening on" in line:
                    started = True
                    break
            else:
                time.sleep(0.05)
        assert started, f"Did not see 'listening on' from graft serve: {''.join(seen)}"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def main():
    graft_bin = find_graft_bin()
    tmp = tempfile.mkdtemp(prefix="graft_mcp_cli_test_")
    rest_srv = None
    mcp_proc = None
    try:
        # 1. --version & --json clean output
        ver_res = run_cli(graft_bin, ["--version"])
        assert ver_res.returncode == 0, ver_res.stderr
        assert "Graft" in ver_res.stdout, ver_res.stdout

        json_store = os.path.join(tmp, "json_test.graft")
        jres = run_cli(graft_bin, ["--store", json_store, "--json", "-c", "SELECT 42 AS answer, 'ok' AS status;"])
        assert jres.returncode == 0, jres.stderr
        parsed = json.loads(jres.stdout.strip())
        assert parsed["ok"] is True
        assert parsed["columns"] == ["answer", "status"]
        assert parsed["rows"] == [[42, "ok"]]
        print("[PASS] 1. --version and --json structured output verified")

        # 2. Invalid --protocol fails BEFORE creating .graft store
        no_store_proto = os.path.join(tmp, "should_not_exist_proto.graft")
        bad_proto = run_cli(graft_bin, ["serve", "--store", no_store_proto, "--protocol", "bogus"])
        assert bad_proto.returncode != 0
        assert not os.path.exists(no_store_proto), "Invalid --protocol created store prematurely!"

        # 3. Non-loopback --listen 0.0.0.0:0 refused without auth, accepted with --allow-unauthenticated / --auth-token
        no_store_bind = os.path.join(tmp, "should_not_exist_bind.graft")
        refused = run_cli(graft_bin, ["serve", "--store", no_store_bind, "--listen", "0.0.0.0:0"])
        assert refused.returncode != 0
        assert "non-loopback" in refused.stderr.lower() or "refusing" in refused.stderr.lower(), refused.stderr
        assert not os.path.exists(no_store_bind), "Unauthenticated non-loopback check created store prematurely!"

        serve_store = os.path.join(tmp, "serve_ok.graft")
        assert_serve_starts_and_terminates(
            graft_bin, ["serve", "--store", serve_store, "--listen", "0.0.0.0:0", "--allow-unauthenticated"]
        )
        assert_serve_starts_and_terminates(
            graft_bin, ["serve", "--store", serve_store, "--listen", "0.0.0.0:0", "--auth-token", "tok-123"]
        )
        print("[PASS] 2. Pre-store --protocol validation and non-loopback auth policy verified")

        # 4. Seed local Iceberg v2 table & test --sandbox
        table_dir = os.path.join(tmp, "products")
        init_empty_iceberg_v2_table(table_dir)
        local_uri = "iceberg://" + table_dir.replace("\\", "/")

        seed_store = os.path.join(tmp, "seed.graft")
        seed_res = run_cli(
            graft_bin,
            [
                "--store",
                seed_store,
                "--mount",
                local_uri,
                "-c",
                "CREATE BRANCH seed; USE BRANCH seed; "
                "INSERT INTO products VALUES (1, 'Widget', 25.0), (2, 'Cable', 10.0); "
                "COMMIT BRANCH 'seed'; PUSH BRANCH seed;",
            ],
        )
        assert seed_res.returncode == 0, seed_res.stderr

        sandbox_store = os.path.join(tmp, "sandbox.graft")
        sb_ok = run_cli(
            graft_bin,
            [
                "--store",
                sandbox_store,
                "--mount",
                local_uri,
                "--sandbox",
                "--json",
                "-c",
                "SELECT id, name, price FROM products ORDER BY id;",
            ],
        )
        assert sb_ok.returncode == 0, sb_ok.stdout + sb_ok.stderr
        sb_json = json.loads(sb_ok.stdout.strip())
        assert sb_json["ok"] is True and sb_json["rows"] == [[1, "Widget", 25.0], [2, "Cable", 10.0]], sb_json

        exfil_path = os.path.join(tmp, "exfil.csv").replace("\\", "/")
        export_dir = os.path.join(tmp, "export_dir").replace("\\", "/")
        for blocked_sql in [
            f"COPY products TO '{exfil_path}';",
            f"EXPORT DATABASE '{export_dir}';",
            f"MOUNT '{local_uri}';",
            "PUSH BRANCH main;",
        ]:
            blk = run_cli(
                graft_bin,
                ["--store", sandbox_store, "--sandbox", "--json", "-c", blocked_sql],
            )
            assert blk.returncode != 0, f"Expected sandbox to block: {blocked_sql}"
            blk_json = json.loads(blk.stdout.strip())
            assert blk_json["ok"] is False
            assert "sandbox" in blk_json["error"].lower() or "external" in blk_json["error"].lower(), blk_json
        assert not os.path.exists(exfil_path)
        print(
            "[PASS] 3. --sandbox blocks COPY TO / EXPORT DATABASE / MOUNT / PUSH BRANCH"
            " while allowing mounted SELECT"
        )

        # 5. GRAFT_MOUNT_URI + .graft_creds multi-process redaction
        rest_srv = MiniRestCatalog(table_dir, expected_token="secret-cli-token")
        rest_port = rest_srv.start()
        rest_uri = f"iceberg+rest://127.0.0.1:{rest_port}?warehouse=demo&token=secret-cli-token"
        cred_store = os.path.join(tmp, "cred_redaction.graft")

        p1 = run_cli(
            graft_bin,
            [
                "--store",
                cred_store,
                "--schema",
                "retail",
                "--json",
                "-c",
                "CREATE BRANCH p1; USE BRANCH p1; UPDATE products SET price = 55.0 WHERE id = 1; COMMIT BRANCH 'p1';",
            ],
            env={"GRAFT_MOUNT_URI": rest_uri},
        )
        assert p1.returncode == 0, p1.stdout + p1.stderr
        assert os.path.exists(cred_store + ".graft_creds"), "Expected .graft_creds sidecar to be created"

        # Verify zero plaintext secrets in SHOW MOUNTED TABLES and duckdb_tables()
        redact_chk = run_cli(
            graft_bin,
            [
                "--store",
                cred_store,
                "--json",
                "-c",
                "SHOW MOUNTED TABLES; "
                "SELECT table_name, tags::VARCHAR FROM duckdb_tables() WHERE table_name = 'products';",
            ],
        )
        assert redact_chk.returncode == 0, redact_chk.stdout + redact_chk.stderr
        assert "secret-cli-token" not in redact_chk.stdout, f"Secret leaked in catalog output: {redact_chk.stdout}"

        # Process 2 pushes without --mount or GRAFT_MOUNT_URI by resolving credentials from .graft_creds!
        clean_env = os.environ.copy()
        clean_env.pop("GRAFT_MOUNT_URI", None)
        p2 = subprocess.run(
            [graft_bin, "--store", cred_store, "--json", "-c", "PUSH BRANCH p1;"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=clean_env,
            timeout=25,
        )
        assert p2.returncode == 0, p2.stdout + p2.stderr
        p2_json = json.loads(p2.stdout.strip())
        assert p2_json["ok"] is True and p2_json["rows"][0][5] == "PUSHED", p2_json
        print("[PASS] 4. GRAFT_MOUNT_URI + .graft_creds multi-process PUSH BRANCH and catalog redaction verified")

        # 6. Native `graft mcp` JSON-RPC 2.0 tests (-32700, -32600, -32602, tools/list, graft_query, sandbox)
        mcp_store = os.path.join(tmp, "mcp.graft")
        mcp_proc = subprocess.Popen(
            [graft_bin, "mcp", "--mount", local_uri, "--store", mcp_store],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )

        def rpc(line_str):
            mcp_proc.stdin.write(line_str + "\n")
            mcp_proc.stdin.flush()
            resp_line = mcp_proc.stdout.readline()
            assert resp_line, "EOF from graft mcp"
            return json.loads(resp_line)

        # -32700 Parse error
        e1 = rpc("{bad json")
        assert e1["error"]["code"] == -32700, e1

        # -32600 Invalid Request (non-object & bad jsonrpc version)
        e2 = rpc("123")
        assert e2["error"]["code"] == -32600, e2
        e3 = rpc(json.dumps({"jsonrpc": "1.0", "id": 10, "method": "tools/list"}))
        assert e3["error"]["code"] == -32600 and e3["id"] == 10, e3

        # -32602 Invalid params (missing required 'sql')
        e4 = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {"name": "graft_query", "arguments": {"branch": "main"}},
                }
            )
        )
        assert e4["error"]["code"] == -32602 and e4["id"] == 11, e4

        # initialize + tools/list
        init_r = rpc(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}))
        assert init_r["result"]["serverInfo"]["name"] == "graft-mcp", init_r
        list_r = rpc(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
        tool_names = {t["name"] for t in list_r["result"]["tools"]}
        expected_tools = {
            "graft_list_branches",
            "graft_create_branch",
            "graft_query",
            "graft_diff",
            "graft_export_patch",
            "graft_merge",
        }
        assert expected_tools <= tool_names

        # graft_create_branch + graft_query + sandbox enforcement
        cr_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "graft_create_branch", "arguments": {"branch_name": "agent_b"}},
                }
            )
        )
        assert not cr_r["result"]["isError"], cr_r

        q_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "agent_b",
                            "sql": "UPDATE products SET price = 88.0 WHERE id = 2;",
                            "commit_message": "agent update",
                        },
                    },
                }
            )
        )
        assert not q_r["result"]["isError"], q_r
        commit_payload = json.loads(q_r["result"]["content"][0]["text"])
        assert commit_payload["ok"] is True and commit_payload["rows"][0][2] == "agent update", commit_payload

        sel_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 40,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "agent_b",
                            "sql": "SELECT id, price FROM products WHERE id = 2;",
                        },
                    },
                }
            )
        )
        assert not sel_r["result"]["isError"], sel_r
        payload = json.loads(sel_r["result"]["content"][0]["text"])
        assert payload["ok"] is True and payload["rows"] == [[2, 88.0]], payload

        diff_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 41,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_diff",
                        "arguments": {"from_branch": "main", "to_branch": "agent_b"},
                    },
                }
            )
        )
        assert not diff_r["result"]["isError"], diff_r
        diff_payload = json.loads(diff_r["result"]["content"][0]["text"])
        assert diff_payload["ok"] is True and len(diff_payload["rows"]) == 1, diff_payload

        patch_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 42,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_export_patch",
                        "arguments": {"from_branch": "main", "to_branch": "agent_b"},
                    },
                }
            )
        )
        assert not patch_r["result"]["isError"], patch_r
        patch_payload = json.loads(patch_r["result"]["content"][0]["text"])
        assert patch_payload["ok"] is True and len(patch_payload["rows"]) >= 1, patch_payload

        list_r2 = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 43,
                    "method": "tools/call",
                    "params": {"name": "graft_list_branches", "arguments": {}},
                }
            )
        )
        assert not list_r2["result"]["isError"], list_r2

        sb_mcp_r = rpc(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {"branch": "agent_b", "sql": f"COPY products TO '{exfil_path}';"},
                    },
                }
            )
        )
        assert sb_mcp_r["result"]["isError"] is True, sb_mcp_r
        print(
            "[PASS] 5. Native `graft mcp` JSON-RPC errors (-32700/-32600/-32602),"
            " tools/list, graft_query, and sandbox verified"
        )

        # Close first MCP process before opening additional native MCP servers.
        mcp_proc.stdin.close()
        mcp_proc.wait(timeout=5)
        mcp_proc = None

        # 7. Pre-store validation for `graft mcp` (--transport & non-loopback HTTP bind guard).
        no_store_tr = os.path.join(tmp, "should_not_exist_mcp_tr.graft")
        bad_tr = run_cli(graft_bin, ["mcp", "--store", no_store_tr, "--transport", "bogus"])
        assert bad_tr.returncode != 0
        assert not os.path.exists(no_store_tr), "Invalid --transport created store prematurely!"

        no_store_http = os.path.join(tmp, "should_not_exist_mcp_http.graft")
        refused_http = run_cli(
            graft_bin, ["mcp", "--store", no_store_http, "--transport", "http", "--listen", "0.0.0.0:0"]
        )
        assert refused_http.returncode != 0
        assert "non-loopback" in refused_http.stderr.lower() or "refusing" in refused_http.stderr.lower()
        assert not os.path.exists(no_store_http), "Unauthenticated non-loopback MCP HTTP created store prematurely!"
        print("[PASS] 6. Pre-store `graft mcp` --transport and non-loopback HTTP auth guard verified")

        # 8. Native `graft mcp --transport stdio` (all 11 tools, persistent session, dry-run push).
        native_mcp_store = os.path.join(tmp, "native_mcp.graft")
        native_proc = subprocess.Popen(
            [graft_bin, "mcp", "--store", native_mcp_store, "--mount", local_uri],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:

            def native_rpc(obj):
                native_proc.stdin.write(json.dumps(obj) + "\n")
                native_proc.stdin.flush()
                line = native_proc.stdout.readline()
                assert line, "EOF from native graft mcp"
                return json.loads(line)

            init_n = native_rpc(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}}
            )
            assert init_n["result"]["protocolVersion"] == "2025-03-26", init_n
            assert init_n["result"]["serverInfo"]["name"] == "graft-mcp", init_n

            tools_n = native_rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
            all_names = {t["name"] for t in tools_n["result"]["tools"]}
            assert {
                "graft_list_branches",
                "graft_create_branch",
                "graft_query",
                "graft_schema",
                "graft_branch_log",
                "graft_reset_branch",
                "graft_diff",
                "graft_export_patch",
                "graft_merge",
                "graft_merge_conflicts",
                "graft_dry_run_push",
            } <= all_names, all_names

            # Create two conflicting branches, inspect schema, log, reset, merge conflicts, dry-run push.
            for bname in ("b_one", "b_two"):
                r = native_rpc(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "graft_create_branch",
                            "arguments": {"branch_name": bname, "from_branch": "main"},
                        },
                    }
                )
                assert not r["result"]["isError"], r

            q1 = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "b_one",
                            "sql": "UPDATE products SET price = 66.0 WHERE id = 2; ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'v1';",
                            "commit_message": "b1 v1",
                        },
                    },
                }
            )
            assert not q1["result"]["isError"], q1
            c1_id = json.loads(q1["result"]["content"][0]["text"])["rows"][0][0]

            # graft_schema shows 4 columns on b_one and 3 columns on main.
            sch_b1 = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "graft_schema", "arguments": {"branch": "b_one", "table_name": "products"}},
                }
            )
            sch_b1_p = json.loads(sch_b1["result"]["content"][0]["text"])
            assert sch_b1_p["ok"] is True and len(sch_b1_p["tables"][0]["columns"]) == 4, sch_b1_p

            sch_m = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {"name": "graft_schema", "arguments": {"branch": "main", "table_name": "products"}},
                }
            )
            sch_m_p = json.loads(sch_m["result"]["content"][0]["text"])
            assert sch_m_p["ok"] is True and len(sch_m_p["tables"][0]["columns"]) == 3, sch_m_p

            # Extra commit -> graft_branch_log -> graft_reset_branch back to c1_id.
            q1b = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "b_one",
                            "sql": "UPDATE products SET price = 777.0 WHERE id = 1;",
                            "commit_message": "b1 revert me",
                        },
                    },
                }
            )
            assert not q1b["result"]["isError"], q1b

            log_r = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "graft_branch_log", "arguments": {"branch": "b_one", "limit": 2}},
                }
            )
            log_p = json.loads(log_r["result"]["content"][0]["text"])
            assert log_p["ok"] is True and log_p["row_count"] == 2, log_p

            rst_r = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_reset_branch",
                        "arguments": {"branch_name": "b_one", "commit_id": c1_id},
                    },
                }
            )
            assert not rst_r["result"]["isError"], rst_r

            # graft_dry_run_push (READY, 0 upstream writes).
            dr_r = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "graft_dry_run_push", "arguments": {"branch": "b_one"}},
                }
            )
            dr_p = json.loads(dr_r["result"]["content"][0]["text"])
            assert dr_p["ok"] is True and dr_p["dry_run"] is True and dr_p["upstream_writes"] == 0, dr_p
            assert dr_p["can_push"] is True and dr_p["tables"][0]["status"] == "READY", dr_p

            # Conflicting merge + stateful graft_merge_conflicts in same process.
            q2 = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "b_two",
                            "sql": "UPDATE products SET price = 77.0 WHERE id = 2;",
                            "commit_message": "b2 conflict",
                        },
                    },
                }
            )
            assert not q2["result"]["isError"], q2

            m_r = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 12,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_merge",
                        "arguments": {"target_branch": "b_one", "source_branch": "b_two", "strategy": "abort"},
                    },
                }
            )
            m_p = json.loads(m_r["result"]["content"][0]["text"])
            assert m_p["ok"] is True and m_p["rows"][0][6] == "CONFLICT", m_p

            mc_r = native_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": 13,
                    "method": "tools/call",
                    "params": {"name": "graft_merge_conflicts", "arguments": {}},
                }
            )
            mc_p = json.loads(mc_r["result"]["content"][0]["text"])
            assert mc_p["ok"] is True and mc_p["row_count"] == 1 and mc_p["rows"][0][1] == '["2"]', mc_p
        finally:
            try:
                native_proc.stdin.close()
            except Exception:
                pass
            native_proc.terminate()
            try:
                native_proc.wait(timeout=5)
            except Exception:
                native_proc.kill()
        print("[PASS] 7. Native `graft mcp` Stdio (all 11 tools, stateful conflicts, dry-run push) verified")

        # 9. Native `graft mcp --transport http` Streamable HTTP E2E (Bearer auth, Mcp-Session-Id, DELETE).
        http_proc = subprocess.Popen(
            [
                graft_bin,
                "mcp",
                "--transport",
                "http",
                "--listen",
                "127.0.0.1:0",
                "--store",
                native_mcp_store,
                "--auth-token",
                "http-secret-tok",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            http_port = None
            deadline = time.time() + 10
            seen_lines = []
            while time.time() < deadline:
                if http_proc.poll() is not None:
                    rem_out, rem_err = http_proc.communicate(timeout=2)
                    raise AssertionError(
                        f"graft mcp --transport http exited early: {''.join(seen_lines)}{rem_out}\nERR:{rem_err}"
                    )
                line = http_proc.stdout.readline()
                if line:
                    seen_lines.append(line)
                    m = re.search(r"http://127\.0\.0\.1:(\d+)/mcp", line)
                    if m:
                        http_port = int(m.group(1))
                        break
                else:
                    time.sleep(0.05)
            assert http_port is not None, f"Failed to detect MCP HTTP port: {''.join(seen_lines)}"

            conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=10)
            conn.request("GET", "/health")
            hresp = conn.getresponse()
            hbody = json.loads(hresp.read().decode("utf-8"))
            assert hresp.status == 200 and hbody["status"] == "ok", (hresp.status, hbody)

            # Unauthenticated POST -> 401
            conn.request(
                "POST",
                "/mcp",
                body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
                headers={"Content-Type": "application/json"},
            )
            r401 = conn.getresponse()
            r401.read()
            assert r401.status == 401, r401.status
            conn.close()

            conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=10)
            auth_headers = {
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
                "Authorization": "Bearer http-secret-tok",
            }
            conn.request(
                "POST",
                "/mcp",
                body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
                headers=auth_headers,
            )
            rinit = conn.getresponse()
            init_body = json.loads(rinit.read().decode("utf-8"))
            sid = rinit.getheader("Mcp-Session-Id")
            assert rinit.status == 200 and sid and init_body["result"]["serverInfo"]["name"] == "graft-mcp"

            sid_headers = dict(auth_headers)
            sid_headers["Mcp-Session-Id"] = sid
            conn.request(
                "POST",
                "/mcp",
                body=json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                headers=sid_headers,
            )
            rnotif = conn.getresponse()
            rnotif.read()
            assert rnotif.status == 202, rnotif.status

            conn.request(
                "POST",
                "/mcp",
                body=json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {"name": "graft_schema", "arguments": {"branch": "b_one"}},
                    }
                ),
                headers=sid_headers,
            )
            rsch = conn.getresponse()
            sch_rpc = json.loads(rsch.read().decode("utf-8"))
            sch_data = json.loads(sch_rpc["result"]["content"][0]["text"])
            assert rsch.status == 200 and sch_data["ok"] is True and sch_data["table_count"] == 1

            conn.request("DELETE", "/mcp", headers=sid_headers)
            rdel = conn.getresponse()
            rdel.read()
            assert rdel.status == 200, rdel.status

            conn.request(
                "POST",
                "/mcp",
                body=json.dumps({"jsonrpc": "2.0", "id": 3, "method": "ping"}),
                headers=sid_headers,
            )
            rgone = conn.getresponse()
            rgone.read()
            assert rgone.status == 404, rgone.status
            conn.close()
        finally:
            http_proc.terminate()
            try:
                http_proc.wait(timeout=5)
            except Exception:
                http_proc.kill()
        print("[PASS] 8. Native `graft mcp --transport http` Streamable HTTP (auth, sessions, DELETE) verified")

        print("\nALL GRAFT MCP AND CLI ACCEPTANCE TESTS PASSED!")
    finally:
        if mcp_proc:
            try:
                mcp_proc.stdin.close()
            except Exception:
                pass
            mcp_proc.terminate()
            try:
                mcp_proc.wait(timeout=5)
            except Exception:
                mcp_proc.kill()
        if rest_srv:
            rest_srv.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
