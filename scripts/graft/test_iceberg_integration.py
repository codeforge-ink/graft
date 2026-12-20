#!/usr/bin/env python3
"""
End-to-end integration test for Graft's native Apache Iceberg support:
  1. Empty Iceberg v2 table bootstrap -> MOUNT -> INSERT -> PUSH BRANCH (creates Parquet + Avro manifests)
  2. Live Python HTTP Iceberg REST Catalog (/v1/config, /v1/namespaces, /tables, OCC POST commit)
  3. graft CLI --mount iceberg+rest://... -> branches, DML, DDL, DIFF, EXPORT PATCH, PUSH BRANCH, 409 OCC
  4. graft serve --mount iceberg://... (PostgreSQL Wire v3 proxy over Iceberg table)
Zero third-party Python dependencies (pure stdlib).
"""

import http.server
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid


def find_graft_bin():
    env_bin = os.environ.get("GRAFT_BIN", "")
    if env_bin and os.path.exists(env_bin):
        return os.path.abspath(env_bin)
    exe = "graft.exe" if os.name == "nt" else "graft"
    candidates = [
        os.path.join("build", "reldebug", exe),
        os.path.join("build", "debug", exe),
        os.path.join("build", "release", exe),
    ]
    for p in candidates:
        if os.path.exists(p):
            return os.path.abspath(p)
    found = shutil.which(exe) or shutil.which("graft")
    if found:
        return found
    raise FileNotFoundError("graft binary not found; build target 'graft' first")


def run_graft(graft_bin, store_path, sql, mount_uri=None, schema=None, expect_fail=False):
    cmd = [graft_bin, "--store", store_path]
    if mount_uri:
        cmd += ["--mount", mount_uri]
    if schema:
        cmd += ["--schema", schema]
    cmd += ["-c", sql]
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)
    if expect_fail:
        if proc.returncode == 0:
            raise AssertionError(f"Expected graft failure for SQL:\n{sql}\nSTDOUT:\n{proc.stdout}")
        return proc.stdout + "\n" + proc.stderr
    if proc.returncode != 0:
        raise AssertionError(
            f"graft failed (rc={proc.returncode}) for SQL:\n{sql}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc.stdout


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
        "properties": {"created-by": "graft-python-integration-test"},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    meta_file = os.path.join(meta_dir, "v1.metadata.json")
    with open(meta_file, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    with open(os.path.join(meta_dir, "version-hint.text"), "w", encoding="utf-8") as f:
        f.write("1")
    return meta_file


class MiniIcebergRestServer:
    def __init__(self, tables_map, expected_token="secret-token"):
        self.tables = tables_map  # (ns, tbl) -> table_dir
        self.expected_token = expected_token
        self.lock = threading.Lock()
        self.httpd = None
        self.thread = None

    def _load_latest(self, table_dir):
        meta_dir = os.path.join(table_dir, "metadata")
        with open(os.path.join(meta_dir, "version-hint.text"), "r", encoding="utf-8") as f:
            ver = int(f.read().strip())
        meta_file = os.path.join(meta_dir, f"v{ver}.metadata.json")
        with open(meta_file, "r", encoding="utf-8") as f:
            meta = json.load(f)
        return ver, meta_file, meta

    def start(self):
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def _send_json(self, status, obj):
                data = json.dumps(obj).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _check_auth(self):
                if self.headers.get("Authorization") != f"Bearer {parent.expected_token}":
                    self._send_json(401, {"error": {"message": "Unauthorized", "code": 401}})
                    return False
                return True

            def do_GET(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                p = parsed.path
                if p == "/v1/config":
                    self._send_json(200, {"defaults": {}, "overrides": {"prefix": "lake"}})
                    return
                if p == "/v1/lake/namespaces":
                    nss = sorted({ns for ns, _ in parent.tables.keys()})
                    self._send_json(200, {"namespaces": [[ns] for ns in nss]})
                    return
                parts = [x for x in p.split("/") if x]
                # /v1/lake/namespaces/<ns>/tables
                if len(parts) == 5 and parts[:3] == ["v1", "lake", "namespaces"] and parts[4] == "tables":
                    ns = urllib.parse.unquote(parts[3])
                    idents = [{"namespace": [ns], "name": tbl} for n, tbl in parent.tables.keys() if n == ns]
                    self._send_json(200, {"identifiers": idents})
                    return
                # /v1/lake/namespaces/<ns>/tables/<tbl>
                if len(parts) == 6 and parts[:3] == ["v1", "lake", "namespaces"] and parts[4] == "tables":
                    ns = urllib.parse.unquote(parts[3])
                    tbl = urllib.parse.unquote(parts[5])
                    with parent.lock:
                        tdir = parent.tables.get((ns, tbl))
                        if not tdir:
                            self._send_json(404, {"error": {"message": "Not found", "code": 404}})
                            return
                        _, mfile, meta = parent._load_latest(tdir)
                    self._send_json(200, {"metadata-location": mfile.replace("\\", "/"), "metadata": meta})
                    return
                self._send_json(404, {"error": {"message": f"Unknown path {p}", "code": 404}})

            def do_POST(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                parts = [x for x in parsed.path.split("/") if x]
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if len(parts) == 6 and parts[:3] == ["v1", "lake", "namespaces"] and parts[4] == "tables":
                    ns = urllib.parse.unquote(parts[3])
                    tbl = urllib.parse.unquote(parts[5])
                    with parent.lock:
                        tdir = parent.tables.get((ns, tbl))
                        if not tdir:
                            self._send_json(404, {"error": {"message": "Not found", "code": 404}})
                            return
                        ver, _, meta = parent._load_latest(tdir)
                        for req in body.get("requirements", []):
                            rtype = req.get("type")
                            if rtype == "assert-table-uuid" and req.get("uuid") != meta["table-uuid"]:
                                self._send_json(409, {"error": {"message": "UUID mismatch", "code": 409}})
                                return
                            if rtype == "assert-ref-snapshot-id":
                                ref_name = req["ref"]
                                exp_sid = req.get("snapshot-id")
                                actual_sid = (
                                    meta.get("current-snapshot-id", -1)
                                    if ref_name == "main"
                                    else meta.get("refs", {}).get(ref_name, {}).get("snapshot-id", -1)
                                )
                                if (exp_sid is None and actual_sid >= 0) or (
                                    exp_sid is not None and exp_sid != actual_sid
                                ):
                                    self._send_json(
                                        409,
                                        {
                                            "error": {
                                                "message": (
                                                    f"Ref {ref_name} snapshot mismatch ({exp_sid} != {actual_sid})"
                                                ),
                                                "code": 409,
                                            }
                                        },
                                    )
                                    return
                            if rtype == "assert-current-schema-id":
                                if req.get("current-schema-id") != meta.get("current-schema-id"):
                                    self._send_json(409, {"error": {"message": "Schema ID mismatch", "code": 409}})
                                    return

                        for upd in body.get("updates", []):
                            act = upd.get("action")
                            if act == "add-schema":
                                meta["schemas"].append(upd["schema"])
                                if "last-column-id" in upd:
                                    meta["last-column-id"] = upd["last-column-id"]
                            elif act == "set-current-schema":
                                meta["current-schema-id"] = upd["schema-id"]
                            elif act == "add-snapshot":
                                snap = upd["snapshot"]
                                meta["snapshots"].append(snap)
                                meta["last-sequence-number"] = max(
                                    meta.get("last-sequence-number", 0), snap.get("sequence-number", 0)
                                )
                            elif act == "set-snapshot-ref":
                                rname = upd["ref-name"]
                                sid = upd["snapshot-id"]
                                meta.setdefault("refs", {})[rname] = {
                                    "snapshot-id": sid,
                                    "type": upd.get("type", "branch"),
                                }
                                if rname == "main":
                                    meta["current-snapshot-id"] = sid

                        new_ver = ver + 1
                        meta_dir = os.path.join(tdir, "metadata")
                        new_mfile = os.path.join(meta_dir, f"v{new_ver}.metadata.json")
                        with open(new_mfile, "w", encoding="utf-8") as f:
                            json.dump(meta, f, indent=2)
                        with open(os.path.join(meta_dir, "version-hint.text"), "w", encoding="utf-8") as f:
                            f.write(str(new_ver))
                    self._send_json(200, {"metadata-location": new_mfile.replace("\\", "/"), "metadata": meta})
                    return
                self._send_json(404, {"error": {"message": "Not found", "code": 404}})

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        return port

    def stop(self):
        if self.httpd:
            self.httpd.shutdown()
            self.httpd.server_close()


def pg_wire_simple_query(host, port, sql):
    """Minimal PostgreSQL Wire v3 client (Startup + Simple Query) to verify graft serve over Iceberg."""
    sock = socket.create_connection((host, port), timeout=10)
    try:
        # Startup message (protocol 3.0)
        params = b"user\x00postgres\x00database\x00iceberg\x00\x00"
        body = struct.pack("!I", 196608) + params
        sock.sendall(struct.pack("!I", len(body) + 4) + body)

        def recv_exact(n):
            buf = b""
            while len(buf) < n:
                chunk = sock.recv(n - len(buf))
                if not chunk:
                    raise RuntimeError("EOF from PG wire server")
                buf += chunk
            return buf

        def recv_msg():
            mtype = recv_exact(1)
            mlen = struct.unpack("!I", recv_exact(4))[0]
            payload = recv_exact(mlen - 4)
            return mtype, payload

        while True:
            t, _ = recv_msg()
            if t == b"Z":
                break

        # Simple Query ('Q')
        qbytes = sql.encode("utf-8") + b"\x00"
        sock.sendall(b"Q" + struct.pack("!I", len(qbytes) + 4) + qbytes)

        rows = []
        while True:
            t, payload = recv_msg()
            if t == b"D":
                ncols = struct.unpack("!H", payload[:2])[0]
                off = 2
                row = []
                for _ in range(ncols):
                    clen = struct.unpack("!i", payload[off : off + 4])[0]
                    off += 4
                    if clen == -1:
                        row.append(None)
                    else:
                        row.append(payload[off : off + clen].decode("utf-8"))
                        off += clen
                rows.append(row)
            elif t == b"E":
                raise RuntimeError(f"PG Wire Error: {payload}")
            elif t == b"Z":
                break
        return rows
    finally:
        sock.close()


def main():
    graft_bin = find_graft_bin()
    tmp = tempfile.mkdtemp(prefix="graft_iceberg_e2e_")
    rest_srv = None
    serve_proc = None
    try:
        table_dir = os.path.join(tmp, "products")
        init_empty_iceberg_v2_table(table_dir)
        local_uri = "iceberg://" + table_dir.replace("\\", "/")

        # 1. Seed empty local Iceberg v2 table using Graft INSERT + PUSH BRANCH!
        seed_store = os.path.join(tmp, "seed.graft")
        run_graft(
            graft_bin,
            seed_store,
            """
            CREATE BRANCH seed;
            USE BRANCH seed;
            INSERT INTO products VALUES (1, 'Keyboard', 99.0), (2, 'Mouse', 49.0), (3, 'Monitor', 399.0);
            COMMIT BRANCH 'seed initial rows';
            PUSH BRANCH seed;
            """,
            mount_uri=local_uri,
        )
        print("[PASS] 1. Seeded Iceberg v2 table via Graft PUSH BRANCH (Parquet + Avro Manifest + Metadata v2)")

        # 2. Spin up live Python HTTP Iceberg REST Catalog serving the table
        rest_srv = MiniIcebergRestServer({("retail", "products"): table_dir}, expected_token="secret-token")
        rest_port = rest_srv.start()
        rest_uri = f"iceberg+rest://127.0.0.1:{rest_port}?warehouse=demo&token=secret-token"

        store_a = os.path.join(tmp, "client_a.graft")
        store_b = os.path.join(tmp, "client_b.graft")

        out_a = run_graft(
            graft_bin,
            store_a,
            """
            CREATE BRANCH promo;
            USE BRANCH promo;
            UPDATE products SET price = 79.0 WHERE id = 1;
            DELETE FROM products WHERE id = 2;
            INSERT INTO products VALUES (4, 'Dock', 129.0);
            ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'hot';
            COMMIT BRANCH 'promo edits';
            SELECT id, name, price, tag FROM products ORDER BY id;
            """,
            mount_uri=rest_uri,
            schema="retail",
        )
        assert "79" in out_a and "Dock" in out_a and "hot" in out_a and "Mouse" not in out_a, out_a
        print("[PASS] 2. REST Catalog MOUNT + isolated CoW branch DML/DDL succeeded")

        # Client B mounts same snapshot BEFORE Client A pushes
        run_graft(
            graft_bin,
            store_b,
            """
            CREATE BRANCH stale;
            USE BRANCH stale;
            UPDATE products SET price = 1.0 WHERE id = 1;
            COMMIT BRANCH 'stale';
            """,
            mount_uri=rest_uri,
            schema="retail",
        )

        # Client A exports patch & pushes atomically to REST Catalog
        patch_out = run_graft(graft_bin, store_a, "EXPORT PATCH FROM main TO promo TABLE products;")
        assert "ALTER TABLE" in patch_out and "UPDATE" in patch_out and "DELETE" in patch_out, patch_out

        push_out = run_graft(graft_bin, store_a, "PUSH BRANCH promo;")
        assert "PUSHED" in push_out, push_out
        print("[PASS] 3. EXPORT PATCH and atomic REST Catalog PUSH BRANCH succeeded")

        # Client B stale push must fail with 409 OCC conflict
        err_b = run_graft(graft_bin, store_b, "PUSH BRANCH stale;", expect_fail=True)
        assert "OCC conflict" in err_b, err_b
        print("[PASS] 4. Stale concurrent REST Catalog push rejected with 409 OCC conflict")

        # 3. Verify fresh client reading pushed table via graft serve (PG Wire v3 proxy over Iceberg!)
        serve_store = os.path.join(tmp, "serve.graft")
        # Pick free port
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            wire_port = s.getsockname()[1]

        serve_proc = subprocess.Popen(
            [
                graft_bin,
                "serve",
                "--mount",
                rest_uri,
                "--schema",
                "retail",
                "--store",
                serve_store,
                "--listen",
                f"127.0.0.1:{wire_port}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        # Wait for PG Wire server to accept connections
        deadline = time.time() + 15
        rows = None
        while time.time() < deadline:
            try:
                rows = pg_wire_simple_query(
                    "127.0.0.1", wire_port, "SELECT id, name, price, tag FROM products ORDER BY id;"
                )
                break
            except Exception:
                time.sleep(0.15)
        assert rows is not None, "Failed to query graft serve PG Wire proxy over Iceberg"
        assert len(rows) == 3, f"Expected 3 rows after push, got {rows}"
        assert rows[0] == ["1", "Keyboard", "79.0", "hot"], rows
        assert rows[1] == ["3", "Monitor", "399.0", None], rows
        assert rows[2] == ["4", "Dock", "129.0", "hot"], rows
        print("[PASS] 5. graft serve PG Wire v3 proxy queried pushed Iceberg REST table accurately!")

        print("\nALL GRAFT ICEBERG END-TO-END INTEGRATION TESTS PASSED!")
    finally:
        if serve_proc:
            serve_proc.terminate()
            try:
                serve_proc.wait(timeout=5)
            except Exception:
                serve_proc.kill()
        if rest_srv:
            rest_srv.stop()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
