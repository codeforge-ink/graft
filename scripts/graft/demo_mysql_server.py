#!/usr/bin/env python3
"""
Lightweight, zero-dependency, SQLite-backed MySQL 8.0 Wire Protocol demo server for Graft.

Persists data in a local SQLite database (default: demo_mysql/inventory.sqlite) and speaks
MySQL Protocol 4.1 / 8.0 (mysql_native_password auth, COM_QUERY, information_schema metadata,
transactions, SELECT ... FOR UPDATE, DML, and ALTER TABLE ADD COLUMN) so Graft can MOUNT,
JOIN, branch, DIFF, EXPORT PATCH, and PUSH BRANCH against a live mysql:// endpoint on Windows
without needing a full mysqld installation.
"""

import argparse
import hashlib
import os
import re
import signal
import socket
import sqlite3
import struct
import sys
import threading
from typing import Dict, List, Optional, Tuple


DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 3307
DEFAULT_USER = "root"
DEFAULT_PASSWORD = "graft"
DEFAULT_SCHEMA = "inventory"
DEFAULT_DB_PATH = os.path.abspath(os.path.join("demo_mysql", "inventory.sqlite"))

MYSQL_FIELD_LONG = 0x03
MYSQL_FIELD_DOUBLE = 0x05
MYSQL_FIELD_LONGLONG = 0x08
MYSQL_FIELD_VAR_STRING = 0xFD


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
        try:
            chunk = conn.recv(n - len(buf))
        except OSError:
            return None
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


def build_ok_pkt(affected_rows: int = 0, last_insert_id: int = 0, status_flags: int = 0x0002) -> bytes:
    out = bytearray([0x00])
    out.extend(write_lenenc_int(affected_rows))
    out.extend(write_lenenc_int(last_insert_id))
    out.extend(struct.pack("<HH", status_flags, 0))
    return bytes(out)


def build_err_pkt(code: int, sqlstate: str, message: str) -> bytes:
    state = (sqlstate[:5]).ljust(5, "0").encode("ascii", errors="replace")
    return b"\xff" + struct.pack("<H", code) + b"#" + state + message.encode("utf-8", errors="replace")


def build_col_def(
    schema: str,
    table: str,
    name: str,
    ftype: int = MYSQL_FIELD_VAR_STRING,
    flags: int = 0,
    col_len: int = 255,
    decimals: int = 0,
) -> bytes:
    out = bytearray()
    for part in (b"def", schema.encode(), table.encode(), table.encode(), name.encode(), name.encode()):
        out.extend(write_lenenc_str(part))
    out.extend(write_lenenc_int(0x0C))
    out.extend(struct.pack("<HIBHBH", 45, col_len, ftype, flags, decimals, 0))
    return bytes(out)


def send_resultset(
    conn: socket.socket, seq: int, cols: List[bytes], rows: List[List[Optional[bytes]]]
) -> int:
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


def sqlite_type_to_mysql(decl_type: str) -> Tuple[str, str, int, Optional[int], Optional[int]]:
    t = (decl_type or "VARCHAR(255)").strip().lower()
    if "bigint" in t:
        return "bigint", "bigint", MYSQL_FIELD_LONGLONG, 19, 0
    if "int" in t:
        return "int", "int", MYSQL_FIELD_LONG, 10, 0
    if "double" in t or "real" in t or "float" in t:
        return "double", "double", MYSQL_FIELD_DOUBLE, 22, None
    if "bool" in t:
        return "tinyint", "tinyint(1)", MYSQL_FIELD_LONG, 3, 0
    return "varchar", "varchar(255)", MYSQL_FIELD_VAR_STRING, None, None


def compute_native_auth(password: str, scramble: bytes) -> bytes:
    if not password:
        return b""
    s1 = hashlib.sha1(password.encode("utf-8")).digest()
    s2 = hashlib.sha1(s1).digest()
    s3 = hashlib.sha1(scramble + s2).digest()
    return bytes(a ^ b for a, b in zip(s1, s3))


def translate_mysql_to_sqlite(sql: str, schema: str) -> str:
    # Strip trailing semicolon and FOR UPDATE lock clause.
    s = sql.strip()
    if s.endswith(";"):
        s = s[:-1].strip()
    s = re.sub(r"\s+FOR\s+UPDATE\s*$", "", s, flags=re.IGNORECASE)
    # Strip `schema`. or schema. qualifier before table identifiers.
    esc = re.escape(schema)
    s = re.sub(rf"`{esc}`\s*\.", "", s, flags=re.IGNORECASE)
    s = re.sub(rf"\b{esc}\s*\.", "", s, flags=re.IGNORECASE)
    # Translate START TRANSACTION -> BEGIN IMMEDIATE.
    if re.match(r"^START\s+TRANSACTION\b", s, flags=re.IGNORECASE):
        return "BEGIN IMMEDIATE"
    # Unescape MySQL backslash-escaped single quotes (\') to SQLite ('') inside SQL literals.
    out = []
    in_sq = False
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        if ch == "'" and not in_sq:
            in_sq = True
            out.append(ch)
            i += 1
        elif in_sq:
            if ch == "\\" and i + 1 < n:
                nxt = s[i + 1]
                if nxt == "'":
                    out.append("''")
                elif nxt == "\\":
                    out.append("\\")
                elif nxt == "n":
                    out.append("\n")
                elif nxt == "r":
                    out.append("\r")
                elif nxt == "t":
                    out.append("\t")
                else:
                    out.append(nxt)
                i += 2
            elif ch == "'":
                if i + 1 < n and s[i + 1] == "'":
                    out.append("''")
                    i += 2
                else:
                    in_sq = False
                    out.append("'")
                    i += 1
            else:
                out.append(ch)
                i += 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def seed_sqlite_db(db_path: str, reset: bool = False) -> None:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    if reset and os.path.exists(db_path):
        os.remove(db_path)
    need_seed = not os.path.exists(db_path)
    conn = sqlite3.connect(db_path)
    try:
        if need_seed:
            conn.executescript(
                """
                CREATE TABLE warehouses (
                    product_id INTEGER PRIMARY KEY,
                    warehouse_code VARCHAR(32) NOT NULL,
                    stock_qty INTEGER NOT NULL,
                    reorder_level INTEGER NOT NULL,
                    supplier VARCHAR(64) NOT NULL
                );

                INSERT INTO warehouses VALUES
                    (1, 'WH-EAST',  40, 10, 'KeyTech Co'),
                    (2, 'WH-WEST',  25,  8, 'AudioLab Inc'),
                    (3, 'WH-EAST',  60, 15, 'DockWorks'),
                    (4, 'WH-SOUTH', 80, 20, 'ErgoGear'),
                    (5, 'WH-WEST',  18,  5, 'PixelDisplay'),
                    (6, 'WH-NORTH', 12,  4, 'ErgoDesk Ltd'),
                    (7, 'WH-EAST',  35, 10, 'OptiCam'),
                    (8, 'WH-SOUTH', 50, 12, 'LuminaCo');

                CREATE TABLE shipments (
                    shipment_id INTEGER PRIMARY KEY,
                    order_id INTEGER NOT NULL,
                    carrier VARCHAR(32) NOT NULL,
                    tracking_status VARCHAR(32) NOT NULL,
                    ship_cost DOUBLE NOT NULL
                );

                INSERT INTO shipments VALUES
                    (5001, 101, 'SF-Express', 'delivered',  12.5),
                    (5002, 102, 'DHL',        'in_transit', 28.0),
                    (5003, 103, 'FedEx',      'delivered',  18.0),
                    (5004, 104, 'SF-Express', 'processing',  9.5),
                    (5005, 105, 'DHL',        'shipped',    35.0),
                    (5006, 106, 'UPS',        'in_transit', 42.0);
                """
            )
            conn.commit()
    finally:
        conn.close()


class DemoMysqlServer:
    def __init__(self, host: str, port: int, db_path: str, schema: str, password: str) -> None:
        self.host = host
        self.port = port
        self.db_path = db_path
        self.schema = schema
        self.password = password
        self.db_lock = threading.Lock()
        self.running = False
        self.sock: Optional[socket.socket] = None
        self.conn_id = 0

    def _list_tables_and_columns(
        self, db: sqlite3.Connection
    ) -> Tuple[List[List[Optional[bytes]]], List[List[Optional[bytes]]], Dict[str, Dict[str, int]]]:
        cur = db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        tables = [r[0] for r in cur.fetchall()]
        col_rows: List[List[Optional[bytes]]] = []
        pk_rows: List[List[Optional[bytes]]] = []
        type_map: Dict[str, Dict[str, int]] = {}
        for tname in tables:
            type_map[tname.lower()] = {}
            info = db.execute(f'PRAGMA table_info("{tname}")').fetchall()
            pk_cols: List[Tuple[int, str]] = []
            for _cid, cname, ctype, notnull, _dflt, pk in info:
                data_type, col_type, ftype, prec, scale = sqlite_type_to_mysql(ctype)
                type_map[tname.lower()][cname.lower()] = ftype
                col_rows.append(
                    [
                        tname.encode("utf-8"),
                        cname.encode("utf-8"),
                        data_type.encode("utf-8"),
                        col_type.encode("utf-8"),
                        b"NO" if (notnull or pk) else b"YES",
                        str(prec).encode("utf-8") if prec is not None else None,
                        str(scale).encode("utf-8") if scale is not None else None,
                    ]
                )
                if pk:
                    pk_cols.append((pk, cname))
            pk_cols.sort()
            for _, cname in pk_cols:
                pk_rows.append([tname.encode("utf-8"), cname.encode("utf-8")])
        return col_rows, pk_rows, type_map

    def _parse_client_auth(self, pkt: bytes) -> Tuple[str, bytes]:
        if len(pkt) < 32:
            return "", b""
        caps = struct.unpack_from("<I", pkt, 0)[0]
        pos = 32
        nul = pkt.find(b"\x00", pos)
        if nul < 0:
            return "", b""
        user = pkt[pos:nul].decode("utf-8", errors="replace")
        pos = nul + 1
        auth_resp = b""
        if caps & 0x00200000:  # PLUGIN_AUTH_LENENC_CLIENT_DATA
            if pos < len(pkt):
                alen = pkt[pos]
                pos += 1
                auth_resp = pkt[pos : pos + alen]
        elif caps & 0x00008000:  # SECURE_CONNECTION
            if pos < len(pkt):
                alen = pkt[pos]
                pos += 1
                auth_resp = pkt[pos : pos + alen]
        return user, auth_resp

    def _handle_client(self, cli: socket.socket) -> None:
        db = sqlite3.connect(self.db_path, isolation_level=None)
        try:
            self.conn_id += 1
            scramble = b"graftmysql80demo1234"
            caps = (
                0x00000001  # LONG_PASSWORD
                | 0x00000004  # LONG_FLAG
                | 0x00000008  # CONNECT_WITH_DB
                | 0x00000200  # PROTOCOL_41
                | 0x00002000  # TRANSACTIONS
                | 0x00008000  # SECURE_CONNECTION
                | 0x00080000  # PLUGIN_AUTH
            )
            greeting = bytearray([0x0A])
            greeting.extend(b"8.0.36-GraftDemoMySQL\x00")
            greeting.extend(struct.pack("<I", self.conn_id))
            greeting.extend(scramble[:8])
            greeting.append(0x00)
            greeting.extend(struct.pack("<HBHHB", caps & 0xFFFF, 45, 0x0002, (caps >> 16) & 0xFFFF, 21))
            greeting.extend(b"\x00" * 10)
            greeting.extend(scramble[8:] + b"\x00")
            greeting.extend(b"mysql_native_password\x00")

            seq = send_pkt(cli, bytes(greeting), 0)
            resp, cli_seq = recv_pkt(cli)
            if resp is None:
                return
            seq = (cli_seq + 1) & 0xFF
            _user, auth_resp = self._parse_client_auth(resp)
            expected = compute_native_auth(self.password, scramble)
            if self.password and auth_resp != expected:
                send_pkt(cli, build_err_pkt(1045, "28000", "Access denied for user"), seq)
                return
            send_pkt(cli, build_ok_pkt(), seq)

            while self.running:
                pkt, cmd_seq = recv_pkt(cli)
                if not pkt or pkt[0] == 0x01:  # COM_QUIT
                    break
                rseq = (cmd_seq + 1) & 0xFF
                if pkt[0] == 0x0E:  # COM_PING
                    send_pkt(cli, build_ok_pkt(), rseq)
                    continue
                if pkt[0] == 0x02:  # COM_INIT_DB
                    send_pkt(cli, build_ok_pkt(), rseq)
                    continue
                if pkt[0] != 0x03:  # COM_QUERY
                    send_pkt(cli, build_ok_pkt(), rseq)
                    continue

                raw_sql = pkt[1:].decode("utf-8", errors="replace").strip()
                up = raw_sql.upper()

                if up.startswith("SET ") or up.startswith("USE "):
                    send_pkt(cli, build_ok_pkt(), rseq)
                    continue

                with self.db_lock:
                    if "INFORMATION_SCHEMA.COLUMNS" in up:
                        col_rows, _, _ = self._list_tables_and_columns(db)
                        if up.startswith("SELECT 1 "):
                            # ColumnExists check: filter by TABLE_NAME and COLUMN_NAME.
                            mt = re.search(r"TABLE_NAME\s*=\s*'([^']+)'", raw_sql, re.IGNORECASE)
                            mc = re.search(r"COLUMN_NAME\s*=\s*'([^']+)'", raw_sql, re.IGNORECASE)
                            t_want = mt.group(1).lower() if mt else ""
                            c_want = mc.group(1).lower() if mc else ""
                            found = any(
                                r[0].decode().lower() == t_want and r[1].decode().lower() == c_want
                                for r in col_rows
                            )
                            cols = [build_col_def(self.schema, "", "1", MYSQL_FIELD_LONG)]
                            send_resultset(cli, rseq, cols, [[b"1"]] if found else [])
                            continue

                        ms = re.search(r"TABLE_SCHEMA\s*=\s*'([^']+)'", raw_sql, re.IGNORECASE)
                        if ms and ms.group(1).lower() != self.schema.lower():
                            col_rows = []
                        cols = [
                            build_col_def("information_schema", "COLUMNS", "TABLE_NAME"),
                            build_col_def("information_schema", "COLUMNS", "COLUMN_NAME"),
                            build_col_def("information_schema", "COLUMNS", "DATA_TYPE"),
                            build_col_def("information_schema", "COLUMNS", "COLUMN_TYPE"),
                            build_col_def("information_schema", "COLUMNS", "IS_NULLABLE"),
                            build_col_def("information_schema", "COLUMNS", "NUMERIC_PRECISION", MYSQL_FIELD_LONGLONG),
                            build_col_def("information_schema", "COLUMNS", "NUMERIC_SCALE", MYSQL_FIELD_LONGLONG),
                        ]
                        send_resultset(cli, rseq, cols, col_rows)
                        continue

                    if "INFORMATION_SCHEMA.KEY_COLUMN_USAGE" in up:
                        _, pk_rows, _ = self._list_tables_and_columns(db)
                        ms = re.search(r"TABLE_SCHEMA\s*=\s*'([^']+)'", raw_sql, re.IGNORECASE)
                        if ms and ms.group(1).lower() != self.schema.lower():
                            pk_rows = []
                        cols = [
                            build_col_def("information_schema", "KEY_COLUMN_USAGE", "TABLE_NAME"),
                            build_col_def("information_schema", "KEY_COLUMN_USAGE", "COLUMN_NAME"),
                        ]
                        send_resultset(cli, rseq, cols, pk_rows)
                        continue

                    try:
                        sqlite_sql = translate_mysql_to_sqlite(raw_sql, self.schema)
                        cur = db.execute(sqlite_sql)
                        if cur.description is not None:
                            _, _, type_map = self._list_tables_and_columns(db)
                            m_tbl = re.search(r"\bFROM\s+`?([A-Za-z0-9_]+)`?", sqlite_sql, re.IGNORECASE)
                            tname = m_tbl.group(1).lower() if m_tbl else ""
                            col_types = type_map.get(tname, {})
                            cols = []
                            for desc in cur.description:
                                cname = desc[0]
                                ftype = col_types.get(cname.lower(), MYSQL_FIELD_VAR_STRING)
                                cols.append(build_col_def(self.schema, tname, cname, ftype))
                            out_rows: List[List[Optional[bytes]]] = []
                            for row in cur.fetchall():
                                out_rows.append(
                                    [None if v is None else str(v).encode("utf-8") for v in row]
                                )
                            send_resultset(cli, rseq, cols, out_rows)
                        else:
                            affected = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
                            send_pkt(cli, build_ok_pkt(affected_rows=affected), rseq)
                    except sqlite3.Error as exc:
                        send_pkt(cli, build_err_pkt(1064, "42000", f"MySQL demo error: {exc}"), rseq)
        finally:
            try:
                if db.in_transaction:
                    db.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            db.close()
            try:
                cli.close()
            except OSError:
                pass

    def serve_forever(self) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(32)
        self.running = True
        print(
            f"Demo MySQL 8.0 server listening on "
            f"mysql://{DEFAULT_USER}:{self.password}@{self.host}:{self.port}/{self.schema} "
            f"(backed by {self.db_path})",
            flush=True,
        )
        while self.running:
            try:
                cli, _ = self.sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(cli,), daemon=True).start()

    def stop(self) -> None:
        self.running = False
        if self.sock:
            try:
                self.sock.close()
            except OSError:
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Persistent SQLite-backed MySQL 8.0 demo server for Graft")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--schema", default=DEFAULT_SCHEMA)
    parser.add_argument("--password", default=DEFAULT_PASSWORD)
    parser.add_argument("--db", default=DEFAULT_DB_PATH)
    parser.add_argument("--reset", action="store_true", help="Reset SQLite database to initial seed data")
    args = parser.parse_args()

    seed_sqlite_db(args.db, reset=args.reset)
    srv = DemoMysqlServer(args.host, args.port, args.db, args.schema, args.password)

    def _sig_handler(_signum, _frame):
        srv.stop()

    signal.signal(signal.SIGINT, _sig_handler)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _sig_handler)

    try:
        srv.serve_forever()
    finally:
        srv.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
