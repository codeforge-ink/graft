#!/usr/bin/env python3
"""
Cross-platform demo dataset seeder for Graft.

Modes:
  1. --iceberg-only (zero external DB / zero third-party Python deps):
     Seeds local Apache Iceberg v2 tables (retail/products, retail/orders) using
     the compiled `graft` binary.
  2. Default (Federated 3-Engine Demo):
     Seeds Apache Iceberg (retail.products, retail.orders), PostgreSQL (crm.customers),
     and MySQL 8.0 (inventory.warehouses, inventory.shipments) — e.g. started via
     `docker compose up -d`.
"""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
import uuid


def find_graft_bin(explicit: str = "") -> str:
    if explicit:
        if os.path.exists(explicit):
            return os.path.abspath(explicit)
        raise FileNotFoundError(f"Graft binary not found at: {explicit}")
    env_bin = os.environ.get("GRAFT_BIN", "")
    if env_bin and os.path.exists(env_bin):
        return os.path.abspath(env_bin)
    exe = "graft.exe" if os.name == "nt" else "graft"
    candidates = [
        os.path.join("build", "reldebug", exe),
        os.path.join("build", "debug", exe),
        os.path.join("build", "release", exe),
    ]
    for cand in candidates:
        if os.path.exists(cand):
            return os.path.abspath(cand)
    found = shutil.which(exe) or shutil.which("graft")
    if found:
        return found
    raise FileNotFoundError("graft binary not found; build target 'graft' first or pass --graft-bin")


def path_to_file_uri(path: str) -> str:
    norm = os.path.abspath(path).replace("\\", "/")
    if len(norm) >= 2 and norm[1] == ":":
        return "file:///" + norm
    return "file://" + norm


def write_empty_iceberg_v2_table(table_dir: str, fields, pk_field_ids) -> None:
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
        "last-column-id": max(f["id"] for f in fields),
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": pk_field_ids,
                "fields": fields,
            }
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"created-by": "graft-seed-demo"},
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


def seed_iceberg_warehouse(graft_bin: str, iceberg_dir: str, reset: bool = False) -> str:
    warehouse_abs = os.path.abspath(iceberg_dir)
    retail_dir = os.path.join(warehouse_abs, "retail")
    products_dir = os.path.join(retail_dir, "products")
    orders_dir = os.path.join(retail_dir, "orders")

    if reset and os.path.exists(retail_dir):
        shutil.rmtree(retail_dir)

    need_products = reset or not os.path.exists(os.path.join(products_dir, "metadata", "version-hint.text"))
    need_orders = reset or not os.path.exists(os.path.join(orders_dir, "metadata", "version-hint.text"))

    if need_products:
        write_empty_iceberg_v2_table(
            products_dir,
            fields=[
                {"id": 1, "name": "id", "required": True, "type": "int"},
                {"id": 2, "name": "name", "required": False, "type": "string"},
                {"id": 3, "name": "category", "required": False, "type": "string"},
                {"id": 4, "name": "price", "required": False, "type": "double"},
                {"id": 5, "name": "stock", "required": False, "type": "int"},
            ],
            pk_field_ids=[1],
        )

    if need_orders:
        write_empty_iceberg_v2_table(
            orders_dir,
            fields=[
                {"id": 1, "name": "order_id", "required": True, "type": "int"},
                {"id": 2, "name": "product_id", "required": False, "type": "int"},
                {"id": 3, "name": "customer", "required": False, "type": "string"},
                {"id": 4, "name": "qty", "required": False, "type": "int"},
                {"id": 5, "name": "total", "required": False, "type": "double"},
                {"id": 6, "name": "order_date", "required": False, "type": "date"},
                {"id": 7, "name": "region", "required": False, "type": "string"},
            ],
            pk_field_ids=[1],
        )

    if need_products or need_orders:
        iceberg_uri = "iceberg://" + warehouse_abs.replace("\\", "/")
        tmp_dir = tempfile.mkdtemp(prefix="graft_seed_ice_")
        seed_store = os.path.join(tmp_dir, "seed.graft")
        try:
            stmts = ["CREATE BRANCH seed;", "USE BRANCH seed;"]
            if need_products:
                stmts.append(
                    """
                    INSERT INTO products VALUES
                        (1, 'Mechanical Keyboard',        'peripheral', 149.0, 40),
                        (2, 'Noise-Canceling Headphones', 'audio',      249.0, 25),
                        (3, 'USB-C Dock',                 'accessory',   89.0, 60),
                        (4, 'Ergonomic Mouse',            'peripheral',  69.0, 80),
                        (5, '4K Monitor',                 'display',    399.0, 18),
                        (6, 'Standing Desk',              'office',     499.0, 12),
                        (7, 'Webcam 4K',                  'peripheral', 129.0, 35),
                        (8, 'Desk Lamp',                  'office',      59.0, 50);
                    """
                )
            if need_orders:
                stmts.append(
                    """
                    INSERT INTO orders VALUES
                        (101, 1, 'Alice', 2, 298.0, DATE '2026-12-01', 'US'),
                        (102, 2, 'Bob',   1, 249.0, DATE '2026-12-02', 'EU'),
                        (103, 3, 'Carol', 3, 267.0, DATE '2026-12-05', 'AP'),
                        (104, 1, 'Dave',  1, 149.0, DATE '2026-12-10', 'US'),
                        (105, 5, 'Eve',   1, 399.0, DATE '2026-12-12', 'EU'),
                        (106, 6, 'Frank', 2, 998.0, DATE '2026-12-15', 'AP');
                    """
                )
            stmts.append("COMMIT BRANCH 'seed demo warehouse';")
            stmts.append("PUSH BRANCH seed;")

            proc = subprocess.run(
                [
                    graft_bin,
                    "--mount",
                    iceberg_uri,
                    "--schema",
                    "retail",
                    "--store",
                    seed_store,
                    "-c",
                    "\n".join(stmts),
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=60,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"Failed seeding Iceberg warehouse via graft:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
                )
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    return warehouse_abs


def seed_postgres(pg_uri: str, reset: bool = False) -> None:
    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError("Missing 'psycopg'. Install via: pip install -r scripts/graft/requirements.txt") from exc

    with psycopg.connect(pg_uri, autocommit=True) as conn:
        if reset:
            conn.execute("DROP SCHEMA IF EXISTS crm CASCADE")
        conn.execute("CREATE SCHEMA IF NOT EXISTS crm")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS crm.customers (
                customer_id INTEGER PRIMARY KEY,
                customer_name VARCHAR(64) NOT NULL,
                tier VARCHAR(32) NOT NULL,
                city VARCHAR(64) NOT NULL,
                credit_limit DOUBLE PRECISION NOT NULL
            )
            """
        )
        cnt = conn.execute("SELECT count(*) FROM crm.customers").fetchone()[0]
        if reset or cnt == 0:
            conn.execute("TRUNCATE TABLE crm.customers")
            conn.execute(
                """
                INSERT INTO crm.customers (customer_id, customer_name, tier, city, credit_limit) VALUES
                    (1, 'Alice', 'vip',        'Shanghai',  50000.0),
                    (2, 'Bob',   'enterprise', 'Beijing',  120000.0),
                    (3, 'Carol', 'starter',    'Shenzhen',  10000.0),
                    (4, 'Dave',  'pro',        'Hangzhou',  35000.0),
                    (5, 'Eve',   'enterprise', 'Singapore', 95000.0),
                    (6, 'Frank', 'vip',        'Tokyo',     80000.0)
                """
            )


def seed_mysql(host: str, port: int, user: str, password: str, database: str, reset: bool = False) -> None:
    try:
        import pymysql
    except ImportError as exc:
        raise RuntimeError("Missing 'pymysql'. Install via: pip install -r scripts/graft/requirements.txt") from exc

    conn = pymysql.connect(host=host, port=port, user=user, password=password, autocommit=True)
    try:
        with conn.cursor() as cur:
            if reset:
                cur.execute(f"DROP DATABASE IF EXISTS `{database}`")
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{database}`")
            cur.execute(f"USE `{database}`")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS warehouses (
                    product_id INTEGER PRIMARY KEY,
                    warehouse_code VARCHAR(32) NOT NULL,
                    stock_qty INTEGER NOT NULL,
                    reorder_level INTEGER NOT NULL,
                    supplier VARCHAR(64) NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS shipments (
                    shipment_id INTEGER PRIMARY KEY,
                    order_id INTEGER NOT NULL,
                    carrier VARCHAR(32) NOT NULL,
                    tracking_status VARCHAR(32) NOT NULL,
                    ship_cost DOUBLE NOT NULL
                )
                """
            )
            cur.execute("SELECT count(*) FROM warehouses")
            if reset or cur.fetchone()[0] == 0:
                cur.execute("TRUNCATE TABLE warehouses")
                cur.execute(
                    """
                    INSERT INTO warehouses VALUES
                        (1, 'WH-EAST',  40, 10, 'KeyTech Co'),
                        (2, 'WH-WEST',  25,  8, 'AudioLab Inc'),
                        (3, 'WH-EAST',  60, 15, 'DockWorks'),
                        (4, 'WH-SOUTH', 80, 20, 'ErgoGear'),
                        (5, 'WH-WEST',  18,  5, 'PixelDisplay'),
                        (6, 'WH-NORTH', 12,  4, 'ErgoDesk Ltd'),
                        (7, 'WH-EAST',  35, 10, 'OptiCam'),
                        (8, 'WH-SOUTH', 50, 12, 'LuminaCo')
                    """
                )
            cur.execute("SELECT count(*) FROM shipments")
            if reset or cur.fetchone()[0] == 0:
                cur.execute("TRUNCATE TABLE shipments")
                cur.execute(
                    """
                    INSERT INTO shipments VALUES
                        (5001, 101, 'SF-Express', 'delivered',  12.5),
                        (5002, 102, 'DHL',        'in_transit', 28.0),
                        (5003, 103, 'FedEx',      'delivered',  18.0),
                        (5004, 104, 'SF-Express', 'processing',  9.5),
                        (5005, 105, 'DHL',        'shipped',    35.0),
                        (5006, 106, 'UPS',        'in_transit', 42.0)
                    """
                )
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed Graft Iceberg and Federated PG+MySQL+Iceberg demos")
    parser.add_argument(
        "--iceberg-only",
        action="store_true",
        help="Seed only local Apache Iceberg v2 tables (zero external DBs)",
    )
    parser.add_argument("--iceberg-dir", default="demo_iceberg", help="Target directory for local Iceberg warehouse")
    parser.add_argument("--graft-bin", default="", help="Path to graft CLI binary")
    parser.add_argument(
        "--pg-uri",
        default=os.environ.get("GRAFT_PG_URI", "postgres://postgres:graft@127.0.0.1:5432/demo"),
    )
    parser.add_argument("--mysql-host", default=os.environ.get("GRAFT_MYSQL_HOST", "127.0.0.1"))
    parser.add_argument("--mysql-port", type=int, default=int(os.environ.get("GRAFT_MYSQL_PORT", "3307")))
    parser.add_argument("--mysql-user", default=os.environ.get("GRAFT_MYSQL_USER", "root"))
    parser.add_argument("--mysql-password", default=os.environ.get("GRAFT_MYSQL_PASSWORD", "graft"))
    parser.add_argument("--mysql-db", default=os.environ.get("GRAFT_MYSQL_DB", "inventory"))
    parser.add_argument("--reset", action="store_true", help="Drop and re-seed demo tables")
    args = parser.parse_args()

    graft_bin = find_graft_bin(args.graft_bin)
    warehouse_abs = seed_iceberg_warehouse(graft_bin, args.iceberg_dir, reset=args.reset)
    iceberg_uri = f"iceberg://{warehouse_abs.replace(chr(92), '/')}?schema=retail"
    print(f"[OK] Seeded Apache Iceberg v2 warehouse: {iceberg_uri} (tables: products, orders)")

    if not args.iceberg_only:
        seed_postgres(args.pg_uri, reset=args.reset)
        print(f"[OK] Seeded PostgreSQL: {args.pg_uri}?schema=crm (table: customers)")
        seed_mysql(
            args.mysql_host,
            args.mysql_port,
            args.mysql_user,
            args.mysql_password,
            args.mysql_db,
            reset=args.reset,
        )
        print(
            f"[OK] Seeded MySQL 8.0: "
            f"mysql://{args.mysql_user}:****@{args.mysql_host}:{args.mysql_port}/{args.mysql_db} "
            "(tables: warehouses, shipments)"
        )

    print("\nTry Graft:")
    print(f'  {graft_bin} --mount "{iceberg_uri}" --store demo.graft')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
