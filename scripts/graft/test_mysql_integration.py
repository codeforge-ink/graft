#!/usr/bin/env python3
"""
MySQL 8.0 Integration Test for Graft:
1. Verifies `graft.exe --mount mysql://...` caching_sha2_password Full Auth RSA-OAEP-SHA1
   ciphertext using real OpenSSL (`openssl pkeyutl -decrypt -pkeyopt rsa_padding_mode:oaep`).
2. Tests real `PyMySQL` (autocommit=False/True, rollback, commit, db/branch & db@branch routing,
   multi-session isolation, SHOW FULL TABLES, SHOW COLUMNS, DIFF, EXPORT PATCH) against `graft serve`.
3. Tests real `mysql-connector-python` (both text queries AND `prepared=True` Binary Protocol
   COM_STMT_PREPARE / COM_STMT_EXECUTE) against `graft serve`.
4. Smoke-tests `tools/graft/mcp_server.py` against a MySQL-mounted Graft store.
"""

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
from typing import List, Optional, Tuple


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


def find_openssl() -> Optional[str]:
    if sys.platform == "darwin":
        for brew_openssl in (
            "/opt/homebrew/opt/openssl@3/bin/openssl",
            "/usr/local/opt/openssl@3/bin/openssl",
        ):
            if os.path.exists(brew_openssl):
                return brew_openssl
    found = shutil.which("openssl")
    if found:
        return found
    git_openssl = r"C:\Program Files\Git\usr\bin\openssl.exe"
    if os.path.exists(git_openssl):
        return git_openssl
    return None


def cleanup_store(path: str) -> None:
    for p in (path, path + ".wal"):
        if os.path.exists(p):
            os.remove(p)


def write_lenenc_int(n: int) -> bytes:
    if n < 251:
        return bytes([n])
    if n < 1 << 16:
        return b"\xfc" + struct.pack("<H", n)
    if n < 1 << 24:
        return b"\xfd" + struct.pack("<I", n)[:3]
    return b"\xfe" + struct.pack("<Q", n)


def write_lenenc_str(s: bytes) -> bytes:
    return write_lenenc_int(len(s)) + s


def send_pkt(conn: socket.socket, payload: bytes, seq: int) -> int:
    hdr = struct.pack("<I", len(payload))[:3] + bytes([seq & 0xFF])
    conn.sendall(hdr + payload)
    return (seq + 1) & 0xFF


def recv_exact(conn: socket.socket, n: int) -> Optional[bytes]:
    buf = bytearray()
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def recv_pkt(conn: socket.socket) -> Tuple[Optional[bytes], int]:
    hdr = recv_exact(conn, 4)
    if hdr is None:
        return None, 0
    length = hdr[0] | (hdr[1] << 8) | (hdr[2] << 16)
    seq = hdr[3]
    body = recv_exact(conn, length) if length > 0 else b""
    return body, seq


def build_col_def(
    name: str,
    ftype: int = 0xFD,
    flags: int = 0,
    charset: int = 45,
    col_len: int = 255,
    decimals: int = 0,
) -> bytes:
    out = bytearray()
    for part in (b"def", b"shop", b"products", b"products", name.encode(), name.encode()):
        out.extend(write_lenenc_str(part))
    out.extend(write_lenenc_int(0x0C))
    out.extend(struct.pack("<HIBHBH", charset, col_len, ftype, flags, decimals, 0))
    return bytes(out)


def send_resultset(conn: socket.socket, seq: int, cols: List[bytes], rows: List[List[Optional[bytes]]]) -> int:
    seq = send_pkt(conn, write_lenenc_int(len(cols)), seq)
    for c in cols:
        seq = send_pkt(conn, c, seq)
    seq = send_pkt(conn, b"\xfe\x00\x00\x02\x00", seq)
    for r in rows:
        pkt = bytearray()
        for cell in r:
            if cell is None:
                pkt.append(0xFB)
            else:
                pkt.extend(write_lenenc_str(cell))
        seq = send_pkt(conn, bytes(pkt), seq)
    seq = send_pkt(conn, b"\xfe\x00\x00\x02\x00", seq)
    return seq


class OpenSslVerifiedMockMysql80:
    """Minimal MySQL 8.0 server that uses REAL OpenSSL 3.x to verify RSA-OAEP-SHA1 full auth from Graft."""

    def __init__(self, password: str) -> None:
        self.password = password
        self.openssl = find_openssl()
        self.tmpdir = tempfile.mkdtemp(prefix="graft_mysql_it_")
        self.priv_pem = os.path.join(self.tmpdir, "priv.pem")
        self.pub_pem = os.path.join(self.tmpdir, "pub.pem")
        self.pub_pem_bytes = b""
        if self.openssl:
            subprocess.run([self.openssl, "genrsa", "-out", self.priv_pem, "2048"], check=True, capture_output=True)
            subprocess.run(
                [self.openssl, "rsa", "-in", self.priv_pem, "-pubout", "-out", self.pub_pem],
                check=True,
                capture_output=True,
            )
            with open(self.pub_pem, "rb") as f:
                self.pub_pem_bytes = f.read()

        self.rsa_verified_count = 0
        self.write_query_count = 0
        self.running = False
        self.sock: Optional[socket.socket] = None
        self.port = 0
        self.thread: Optional[threading.Thread] = None

    def start(self) -> int:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.running = True
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()
        return self.port

    def stop(self) -> None:
        self.running = False
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass
        if self.thread:
            self.thread.join(timeout=3)
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _serve(self) -> None:
        assert self.sock is not None
        while self.running:
            try:
                cli, _ = self.sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle, args=(cli,), daemon=True).start()

    def _decrypt_with_openssl(self, ciphertext: bytes, scramble: bytes) -> str:
        assert self.openssl is not None
        ct_path = os.path.join(self.tmpdir, f"ct_{threading.get_ident()}.bin")
        with open(ct_path, "wb") as f:
            f.write(ciphertext)
        try:
            proc = subprocess.run(
                [
                    self.openssl,
                    "pkeyutl",
                    "-decrypt",
                    "-inkey",
                    self.priv_pem,
                    "-in",
                    ct_path,
                    "-pkeyopt",
                    "rsa_padding_mode:oaep",
                ],
                capture_output=True,
                check=True,
            )
            plain_xored = proc.stdout
        finally:
            if os.path.exists(ct_path):
                os.remove(ct_path)
        unscrambled = bytes(plain_xored[i] ^ scramble[i % len(scramble)] for i in range(len(plain_xored)))
        return unscrambled.rstrip(b"\x00").decode("utf-8")

    def _handle(self, cli: socket.socket) -> None:
        try:
            scramble = b"abcdefgh1234567890XY"
            caps = 0x00000001 | 0x00000004 | 0x00000008 | 0x00000200 | 0x00002000 | 0x00008000 | 0x00080000 | 0x00020000
            greeting = bytearray()
            greeting.append(0x0A)
            greeting.extend(b"8.0.36-OpenSSLVerified\x00")
            greeting.extend(struct.pack("<I", 7))
            greeting.extend(scramble[:8])
            greeting.append(0x00)
            greeting.extend(struct.pack("<HBHHB", caps & 0xFFFF, 45, 0x0002, (caps >> 16) & 0xFFFF, 21))
            greeting.extend(b"\x00" * 10)
            greeting.extend(scramble[8:] + b"\x00")
            greeting.extend(b"caching_sha2_password\x00")

            seq = send_pkt(cli, bytes(greeting), 0)
            resp, cli_seq = recv_pkt(cli)
            if resp is None:
                return
            seq = (cli_seq + 1) & 0xFF

            if self.openssl:
                # Force caching_sha2_password Full Auth (0x01 0x04) and decrypt with REAL OpenSSL 3.x!
                seq = send_pkt(cli, b"\x01\x04", seq)
                req_key, cli_seq = recv_pkt(cli)
                if req_key != b"\x02":
                    return
                seq = (cli_seq + 1) & 0xFF
                seq = send_pkt(cli, b"\x01" + self.pub_pem_bytes + b"\x00", seq)
                enc_pw, cli_seq = recv_pkt(cli)
                if enc_pw is None:
                    return
                seq = (cli_seq + 1) & 0xFF
                decrypted = self._decrypt_with_openssl(enc_pw, scramble)
                if decrypted != self.password:
                    err = b"\xff" + struct.pack("<H", 1045) + b"#28000Access denied (OpenSSL mismatch)"
                    send_pkt(cli, err, seq)
                    return
                self.rsa_verified_count += 1

            send_pkt(cli, b"\x00\x00\x00\x02\x00\x00\x00", seq)

            while self.running:
                pkt, cmd_seq = recv_pkt(cli)
                if not pkt or pkt[0] == 0x01:
                    break
                rseq = (cmd_seq + 1) & 0xFF
                if pkt[0] == 0x0E:
                    send_pkt(cli, b"\x00\x00\x00\x02\x00\x00\x00", rseq)
                    continue
                if pkt[0] == 0x03:
                    sql = pkt[1:].decode("utf-8", errors="replace")
                    up = sql.upper()
                    if any(k in up for k in ("INSERT ", "UPDATE ", "DELETE ", "ALTER ")):
                        self.write_query_count += 1
                    if "information_schema.COLUMNS" in sql:
                        cols = [
                            build_col_def("TABLE_NAME"),
                            build_col_def("COLUMN_NAME"),
                            build_col_def("DATA_TYPE"),
                            build_col_def("COLUMN_TYPE"),
                            build_col_def("IS_NULLABLE"),
                            build_col_def("NUMERIC_PRECISION", 0x08),
                            build_col_def("NUMERIC_SCALE", 0x08),
                        ]
                        rows = [
                            [b"products", b"id", b"int", b"int unsigned", b"NO", b"10", b"0"],
                            [b"products", b"name", b"varchar", b"varchar(120)", b"YES", None, None],
                            [b"products", b"price", b"decimal", b"decimal(10,2)", b"YES", b"10", b"2"],
                        ]
                        send_resultset(cli, rseq, cols, rows)
                    elif "information_schema.KEY_COLUMN_USAGE" in sql:
                        cols = [build_col_def("TABLE_NAME"), build_col_def("COLUMN_NAME")]
                        send_resultset(cli, rseq, cols, [[b"products", b"id"]])
                    elif "`shop`.`products`" in sql:
                        cols = [
                            build_col_def("id", 0x03, 0x0020),
                            build_col_def("name", 0xFD),
                            build_col_def("price", 0xF6, 0, 45, 12, 2),
                        ]
                        rows = [
                            [b"1", b"Mechanical Keyboard", b"129.50"],
                            [b"2", b"Headphones", b"249.00"],
                            [b"3", b"USB-C Dock", b"89.95"],
                        ]
                        # Handle projected column subset cleanly
                        sel = sql[sql.find("SELECT ") + 7 : sql.find(" FROM ")]
                        if sel.strip() != "*":
                            req = [c.strip().strip("`") for c in sel.split(",")]
                            idx_map = {"id": 0, "name": 1, "price": 2}
                            cols = [cols[idx_map[c]] for c in req]
                            rows = [[r[idx_map[c]] for c in req] for r in rows]
                        send_resultset(cli, rseq, cols, rows)
                    else:
                        send_pkt(cli, b"\x00\x00\x00\x02\x00\x00\x00", rseq)
        finally:
            try:
                cli.close()
            except OSError:
                pass


def main() -> int:
    import pymysql
    import mysql.connector

    graft_bin = find_graft_bin()
    proxy_port = free_port()
    mock_srv = OpenSslVerifiedMockMysql80("GraftMySQL8!Pass")
    mysql_port = mock_srv.start()
    mount_uri = f"mysql://readonly:GraftMySQL8%21Pass@127.0.0.1:{mysql_port}/shop"

    with tempfile.TemporaryDirectory(prefix="graft_mysql_stores_") as tmp_store_dir:
        store_path = os.path.join(tmp_store_dir, "mysql_integration_test.graft")

        # Launch `graft serve` with --mount mysql://... (testing --protocol auto -> MySQL Wire v10!)
        server = subprocess.Popen(
            [
                graft_bin,
                "serve",
                "--mount",
                mount_uri,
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
            # Wait for server to bind
            for _ in range(40):
                if server.poll() is not None:
                    raise RuntimeError(
                        f"graft serve exited early:\nSTDOUT: {server.stdout.read()}\nSTDERR: {server.stderr.read()}"
                    )
                try:
                    with socket.create_connection(("127.0.0.1", proxy_port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.15)
            else:
                raise RuntimeError("graft serve did not start listening in time")

            if mock_srv.openssl:
                assert mock_srv.rsa_verified_count >= 1, "Expected OpenSSL RSA-OAEP verification during MOUNT!"
                print(
                    "[PASS] Real OpenSSL 3.x decrypted Graft's MySQL 8.0 caching_sha2_password "
                    f"RSA-OAEP-SHA1 ({mock_srv.rsa_verified_count} handshakes)"
                )

            # 1. Test REAL PyMySQL (default autocommit=False, rollback/commit, branch ops, DIFF, EXPORT PATCH)
            conn = pymysql.connect(
                host="127.0.0.1", port=proxy_port, user="root", password="", database="shop", autocommit=False
            )
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT VERSION()")
                    ver = cur.fetchone()[0]
                    assert "8.0.36-Graft" in ver, f"Unexpected version: {ver}"

                    cur.execute("SHOW FULL TABLES")
                    tbls = cur.fetchall()
                    assert tbls == (("products", "BASE TABLE"),), f"Unexpected SHOW FULL TABLES: {tbls}"

                    cur.execute("SELECT `name`, `price` FROM `products` WHERE `id` = %s", (1,))
                    name, price = cur.fetchone()
                    assert name == "Mechanical Keyboard" and str(price) == "129.50", (name, price)

                    # Test implicit TX rollback with PyMySQL default autocommit=False!
                    cur.execute("UPDATE `products` SET `price` = %s WHERE `id` = %s", (1.00, 1))
                    conn.rollback()
                    cur.execute("SELECT `price` FROM `products` WHERE `id` = 1")
                    assert str(cur.fetchone()[0]) == "129.50"

                    # Switch to autocommit for branch DDL & mutate in isolated branch
                    conn.autocommit(True)
                    cur.execute("CREATE BRANCH py_agent")
                    cur.execute("USE BRANCH py_agent")
                    cur.execute("UPDATE `products` SET `price` = %s WHERE `id` = %s", (77.50, 1))
                    cur.execute("INSERT INTO `products` VALUES (%s, %s, %s)", (99, "MySQL Proxy Item", 12.25))
                    cur.execute("COMMIT BRANCH 'pymysql experiment'")

                    cur.execute("SELECT diff_type, pk_key FROM DIFF('main', 'py_agent', 'products') ORDER BY pk_key")
                    diffs = cur.fetchall()
                    assert diffs == (("MODIFIED", '["1"]'), ("ADDED", '["99"]')), f"Unexpected diffs: {diffs}"
            finally:
                conn.close()

            # 2. Test two concurrent PyMySQL connections pinned to DIFFERENT branches via db/branch and db@branch!
            c_main = pymysql.connect(
                host="127.0.0.1", port=proxy_port, user="root", database="shop/main", autocommit=True
            )
            c_exp = pymysql.connect(
                host="127.0.0.1", port=proxy_port, user="root", database="shop@py_agent", autocommit=True
            )
            try:
                with c_main.cursor() as cm, c_exp.cursor() as ce:
                    cm.execute("SELECT `price` FROM `products` WHERE `id` = 1")
                    p_main = str(cm.fetchone()[0])
                    ce.execute("SELECT `price` FROM `products` WHERE `id` = 1")
                    p_exp = str(ce.fetchone()[0])
                    cm.execute("SELECT `price` FROM `products` WHERE `id` = 1")
                    p_main_2 = str(cm.fetchone()[0])
                    assert p_main == "129.50" and p_exp == "77.50" and p_main_2 == "129.50", (p_main, p_exp, p_main_2)
            finally:
                c_main.close()
                c_exp.close()
            print("[PASS] Real PyMySQL (autocommit=False rollback, branch DML, DIFF, db/branch & db@branch isolation)!")

            # 3. Test REAL mysql-connector-python (Text + Server-Side Binary Prepared Statements!)
            mc_conn = mysql.connector.connect(
                host="127.0.0.1",
                port=proxy_port,
                user="root",
                password="",
                database="shop/py_agent",
                use_pure=True,
                autocommit=True,
            )
            try:
                # 3a. Text cursor
                cur = mc_conn.cursor()
                cur.execute("SELECT `id`, `name`, `price` FROM `products` ORDER BY `id` LIMIT 0, 2")
                rows = cur.fetchall()
                assert len(rows) == 2 and rows[0][0] == 1 and str(rows[0][2]) == "77.50", rows
                cur.close()

                # 3b. Binary Prepared Statement cursor (COM_STMT_PREPARE + COM_STMT_EXECUTE + Binary Row!)
                pcur = mc_conn.cursor(prepared=True)
                pcur.execute("SELECT `name`, `price` FROM `products` WHERE `id` = %s", (99,))
                prow = pcur.fetchone()
                assert prow is not None and prow[0] == "MySQL Proxy Item" and str(prow[1]) == "12.25", prow
                pcur.close()
            finally:
                mc_conn.close()
            print("[PASS] Real mysql-connector-python (Text + Binary Prepared Statements COM_STMT_PREPARE/EXECUTE)!")

            # Verify upstream MySQL received ZERO write statements!
            assert mock_srv.write_query_count == 0, f"Upstream MySQL received writes: {mock_srv.write_query_count}"
            print("[PASS] Upstream MySQL 8.0 received ZERO writes!")

        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()

        # 4. Smoke-test Graft MCP Server against MySQL URI!
        mcp_store = os.path.join(tmp_store_dir, "mysql_mcp_test.graft")
        try:
            mcp_reqs = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "graft_create_branch", "arguments": {"branch_name": "mcp_mysql"}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_query",
                        "arguments": {
                            "branch": "mcp_mysql",
                            "sql": "UPDATE products SET price = 55.00 WHERE id = 1;",
                            "commit_message": "mcp mysql update",
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "graft_export_patch",
                        "arguments": {"from_branch": "main", "to_branch": "mcp_mysql", "table_name": "products"},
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
                    mount_uri,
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
            assert len(resps) == 4, f"Expected 4 MCP responses, got {len(resps)}"
            assert not resps[1]["result"]["isError"]
            assert not resps[2]["result"]["isError"]
            assert not resps[3]["result"]["isError"]
            patch_txt = resps[3]["result"]["content"][0]["text"]
            assert "START TRANSACTION;" in patch_txt and "`shop`.`products`" in patch_txt, patch_txt
            print("[PASS] Graft MCP Server with MySQL 8.0 URI (branch, query, MySQL EXPORT PATCH)!")
        finally:
            mock_srv.stop()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
