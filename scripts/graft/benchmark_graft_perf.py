#!/usr/bin/env python3
"""
Reproducible P0 + P1 Benchmark Suite for Graft.

Uses ONLY temporary .graft stores and temporary Iceberg data in a temp directory.
Never touches demo_federated.graft or mutates demo PostgreSQL / MySQL / Iceberg tables.

Measures and compares against the pre-optimization M0 baseline:
  1. 8-table cross-branch 3-engine JOIN (PG + MySQL + Iceberg, main vs exp)
  2. Single-table cross-branch comparison (main vs exp)
  3. PG & MySQL warm repeated scan latency (connection pooling + columnar decoder)
  4. 1M-row Iceberg v2 MoR benchmark (empty delta + 1000U/500D/500I non-empty delta + cross-branch JOIN)
"""

import argparse
import json
import math
import os
import shutil
import socket
import statistics
import subprocess
import tempfile
import time
import uuid

import psycopg

DEFAULT_PG_URI = os.environ.get("GRAFT_PG_URI", "postgres://postgres:graft@127.0.0.1:5432/demo?schema=crm")
DEFAULT_MYSQL_URI = os.environ.get("GRAFT_MYSQL_URI", "mysql://root:graft@127.0.0.1:3307/inventory")
DEFAULT_ICEBERG_URI = os.environ.get("GRAFT_ICEBERG_URI", "")

# Recorded M0 pre-optimization median latencies (ms) for speedup comparison.
M0_BASELINE_MS = {
    "8table_3engine_join": 42.10,
    "single_table_customers_pg": 33.03,
    "single_table_orders_iceberg": 6.00,
    "single_table_products_iceberg": 10.22,
    "single_table_warehouses_mysql": 3.41,
    "empty_delta_count_star": 8788.84,
    "empty_delta_full_agg": 3446.11,
    "empty_delta_point_lookup": 5270.48,
    "empty_delta_range_1k": 9206.17,
    "dml_update_1000": 10526.10,
    "dml_delete_500": 10417.96,
    "dml_insert_500": 14.86,
    "dml_commit": 11.08,
    "dml_total": 20970.11,
    "mor_delta_count_star": 8220.91,
    "mor_delta_full_agg": 2209.19,
    "mor_delta_point_updated": 3917.19,
    "mor_delta_point_base": 3991.85,
    "mor_delta_range_1k": 7680.03,
    "mor_delta_diff_2000": 5.53,
    "mor_cross_branch_1m_join": 10441.44,
}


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


def remove_store(path: str) -> None:
    for p in (path, path + ".wal"):
        if os.path.exists(p):
            os.remove(p)


def run_cli(graft_bin: str, store_path: str, sql: str, mount_uri: str = None, timeout: int = 180) -> str:
    cmd = [graft_bin, "--store", store_path]
    if mount_uri:
        cmd += ["--mount", mount_uri]
    cmd += ["-c", sql]
    res = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(
            f"CLI failed (rc={res.returncode}):\nSQL: {sql}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res.stdout


def start_serve(graft_bin: str, store_path: str, port: int) -> subprocess.Popen:
    proc = subprocess.Popen(
        [graft_bin, "serve", "--protocol", "pg", "--store", store_path, "--listen", f"127.0.0.1:{port}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.time() + 20.0
    while time.time() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"graft serve exited early ({proc.returncode}):\n{out}\n{err}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                pass
            with psycopg.connect(
                f"postgres://postgres@127.0.0.1:{port}/demo", connect_timeout=2, autocommit=True
            ) as conn:
                conn.execute("SELECT 1").fetchall()
                return proc
        except Exception:
            time.sleep(0.1)
    proc.kill()
    raise RuntimeError("Timed out waiting for graft serve")


def stop_serve(proc: subprocess.Popen) -> None:
    if proc is None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


def percentile(sorted_vals, p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = (len(sorted_vals) - 1) * p
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return sorted_vals[lo]
    return sorted_vals[lo] * (hi - idx) + sorted_vals[hi] * (idx - lo)


def _assert(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def bench_query(conn, sql: str, warmup: int = 3, runs: int = 20, check_fn=None, record_cold: bool = False):
    cold_ms = None
    for w in range(warmup):
        t0 = time.perf_counter()
        rows = conn.execute(sql).fetchall()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if w == 0 and record_cold:
            cold_ms = dt_ms
        if check_fn:
            check_fn(rows)
    times_ms = []
    last_rows = None
    for _ in range(runs):
        t0 = time.perf_counter()
        last_rows = conn.execute(sql).fetchall()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        times_ms.append(dt_ms)
        if check_fn:
            check_fn(last_rows)
    s = sorted(times_ms)
    out = {
        "runs": runs,
        "warmup": warmup,
        "row_count": len(last_rows) if last_rows is not None else 0,
        "min_ms": round(s[0], 3),
        "median_ms": round(statistics.median(s), 3),
        "mean_ms": round(statistics.mean(s), 3),
        "p95_ms": round(percentile(s, 0.95), 3),
        "max_ms": round(s[-1], 3),
    }
    if cold_ms is not None:
        out["cold_ms"] = round(cold_ms, 3)
    return out


def create_1m_iceberg_table(graft_bin: str, tmp_dir: str, table_dir: str) -> None:
    os.makedirs(os.path.join(table_dir, "metadata"), exist_ok=True)
    os.makedirs(os.path.join(table_dir, "data"), exist_ok=True)
    uri_loc = "file:///" + os.path.abspath(table_dir).replace("\\", "/")
    meta = {
        "format-version": 2,
        "table-uuid": str(uuid.uuid4()),
        "location": uri_loc,
        "last-sequence-number": 0,
        "last-updated-ms": int(time.time() * 1000),
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": [1],
                "fields": [
                    {"id": 1, "name": "id", "required": True, "type": "int"},
                    {"id": 2, "name": "category", "required": False, "type": "string"},
                    {"id": 3, "name": "amount", "required": False, "type": "double"},
                    {"id": 4, "name": "region", "required": False, "type": "string"},
                ],
            }
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"created-by": "graft-perf-benchmark"},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    with open(os.path.join(table_dir, "metadata", "v1.metadata.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    with open(os.path.join(table_dir, "metadata", "version-hint.text"), "w", encoding="utf-8") as f:
        f.write("1")

    seed_store = os.path.join(tmp_dir, "seed_1m.graft")
    remove_store(seed_store)
    try:
        run_cli(
            graft_bin,
            seed_store,
            """
            CREATE BRANCH seed;
            USE BRANCH seed;
            INSERT INTO iceberg_1m
            SELECT i::INTEGER,
                   CASE (i % 5)
                       WHEN 0 THEN 'hardware'
                       WHEN 1 THEN 'audio'
                       WHEN 2 THEN 'display'
                       WHEN 3 THEN 'office'
                       ELSE 'accessories'
                   END,
                   ((i % 500) + 10.5)::DOUBLE,
                   CASE (i % 4) WHEN 0 THEN 'us-east' WHEN 1 THEN 'eu-west' WHEN 2 THEN 'ap-east' ELSE 'us-west' END
            FROM range(1, 1000001) t(i);
            COMMIT BRANCH 'seed 1M';
            PUSH BRANCH seed;
            """,
            mount_uri="iceberg://" + os.path.abspath(table_dir).replace("\\", "/"),
            timeout=180,
        )
    finally:
        remove_store(seed_store)


def prepare_temp_federated_iceberg(graft_bin: str, tmp_dir: str) -> str:
    seed_script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "seed_demo.py")
    warehouse_dir = os.path.join(tmp_dir, "demo_iceberg")
    subprocess.run(
        [
            "python",
            seed_script,
            "--iceberg-only",
            "--iceberg-dir",
            warehouse_dir,
            "--graft-bin",
            graft_bin,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return "iceberg://" + os.path.abspath(warehouse_dir).replace("\\", "/")


def run_federated_benchmarks(graft_bin: str, tmp_dir: str, pg_uri: str, mysql_uri: str, iceberg_uri: str):
    if not iceberg_uri:
        iceberg_uri = prepare_temp_federated_iceberg(graft_bin, tmp_dir)
    store = os.path.join(tmp_dir, "bench_federated.graft")
    remove_store(store)
    try:
        run_cli(
            graft_bin,
            store,
            f"""
            MOUNT '{pg_uri}';
            MOUNT '{mysql_uri}';
            MOUNT '{iceberg_uri}' SCHEMA 'retail';
            CREATE BRANCH exp;
            USE BRANCH exp;
            UPDATE customers SET credit_limit = credit_limit * 1.2 WHERE customer_id <= 3;
            UPDATE products SET price = price * 0.85 WHERE id IN (1, 2);
            UPDATE warehouses SET stock_qty = stock_qty + 50 WHERE product_id <= 3;
            UPDATE shipments SET ship_cost = ship_cost + 5.0 WHERE shipment_id IN (5001, 5002);
            UPDATE orders SET total = total * 0.85 WHERE order_id IN (101, 102);
            COMMIT BRANCH 'exp edits';
            USE BRANCH main;
            """,
        )

        port = free_port()
        srv = start_serve(graft_bin, store, port)
        try:
            with psycopg.connect(f"postgres://postgres@127.0.0.1:{port}/demo", autocommit=True) as conn:
                q8 = """
                SELECT o_m.order_id, c_m.customer_name,
                       c_m.credit_limit AS main_credit, c_e.credit_limit AS exp_credit,
                       p_m.price AS main_price, p_e.price AS exp_price,
                       w_m.stock_qty AS main_stock, w_e.stock_qty AS exp_stock,
                       s_e.ship_cost AS exp_ship_cost
                FROM orders o_m AT (BRANCH => 'main')
                JOIN customers c_m AT (BRANCH => 'main') ON o_m.customer = c_m.customer_name
                JOIN customers c_e AT (BRANCH => 'exp') ON c_m.customer_id = c_e.customer_id
                JOIN products p_m AT (BRANCH => 'main') ON o_m.product_id = p_m.id
                JOIN products p_e AT (BRANCH => 'exp') ON p_m.id = p_e.id
                JOIN warehouses w_m AT (BRANCH => 'main') ON p_m.id = w_m.product_id
                JOIN warehouses w_e AT (BRANCH => 'exp') ON w_m.product_id = w_e.product_id
                JOIN shipments s_e AT (BRANCH => 'exp') ON o_m.order_id = s_e.order_id
                ORDER BY o_m.order_id
                """
                res_8table = bench_query(
                    conn,
                    q8,
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 6, f"Expected 6 rows, got {len(r)}"),
                )

                res_cust = bench_query(
                    conn,
                    """
                    SELECT a.customer_id, a.customer_name, a.credit_limit AS main_credit, b.credit_limit AS exp_credit
                    FROM customers a AT (BRANCH => 'main')
                    JOIN customers b AT (BRANCH => 'exp') ON a.customer_id = b.customer_id
                    WHERE a.credit_limit <> b.credit_limit
                    ORDER BY a.customer_id
                    """,
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 3, f"Expected 3 rows, got {len(r)}"),
                )

                res_orders = bench_query(
                    conn,
                    """
                    SELECT a.order_id, a.total AS main_total, b.total AS exp_total
                    FROM orders a AT (BRANCH => 'main')
                    JOIN orders b AT (BRANCH => 'exp') ON a.order_id = b.order_id
                    WHERE a.total <> b.total
                    ORDER BY a.order_id
                    """,
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 2, f"Expected 2 rows, got {len(r)}"),
                )

                res_products = bench_query(
                    conn,
                    """
                    SELECT a.id, a.name, a.price AS main_price, b.price AS exp_price
                    FROM products a AT (BRANCH => 'main')
                    JOIN products b AT (BRANCH => 'exp') ON a.id = b.id
                    WHERE a.price <> b.price
                    ORDER BY a.id
                    """,
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 2, f"Expected 2 rows, got {len(r)}"),
                )

                res_warehouses = bench_query(
                    conn,
                    """
                    SELECT a.product_id, a.stock_qty AS main_stock, b.stock_qty AS exp_stock
                    FROM warehouses a AT (BRANCH => 'main')
                    JOIN warehouses b AT (BRANCH => 'exp') ON a.product_id = b.product_id
                    WHERE a.stock_qty <> b.stock_qty
                    ORDER BY a.product_id
                    """,
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 3, f"Expected 3 rows, got {len(r)}"),
                )

                res_pg_warm = bench_query(
                    conn,
                    "SELECT customer_id, credit_limit FROM customers ORDER BY customer_id",
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 6, f"Expected 6 rows, got {len(r)}"),
                )

                res_mysql_warm = bench_query(
                    conn,
                    "SELECT product_id, stock_qty FROM warehouses ORDER BY product_id",
                    warmup=3,
                    runs=20,
                    check_fn=lambda r: _assert(len(r) == 8, f"Expected 8 rows, got {len(r)}"),
                )

                return {
                    "8table_3engine_join": res_8table,
                    "single_table_customers_pg": res_cust,
                    "single_table_orders_iceberg": res_orders,
                    "single_table_products_iceberg": res_products,
                    "single_table_warehouses_mysql": res_warehouses,
                    "warm_scan_pg_customers": res_pg_warm,
                    "warm_scan_mysql_warehouses": res_mysql_warm,
                }
        finally:
            stop_serve(srv)
    finally:
        remove_store(store)


def run_1m_mor_benchmarks(graft_bin: str, tmp_dir: str):
    tdir = os.path.join(tmp_dir, "iceberg_1m")
    create_1m_iceberg_table(graft_bin, tmp_dir, tdir)
    store = os.path.join(tmp_dir, "bench_1m.graft")
    remove_store(store)
    try:
        run_cli(
            graft_bin,
            store,
            f"""
            MOUNT 'iceberg://{tdir.replace(chr(92), "/")}';
            CREATE BRANCH exp_delta;
            """,
        )

        # Phase 1: Empty delta on main (first query records cold snapshot load too)
        port1 = free_port()
        srv1 = start_serve(graft_bin, store, port1)
        try:
            with psycopg.connect(f"postgres://postgres@127.0.0.1:{port1}/demo", autocommit=True) as conn:
                res_empty_count = bench_query(
                    conn,
                    "SELECT count(*) FROM iceberg_1m",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(int(r[0][0]) == 1000000, f"Expected 1000000, got {r}"),
                    record_cold=True,
                )
                res_empty_agg = bench_query(
                    conn,
                    "SELECT category, region, count(*), sum(amount) FROM iceberg_1m GROUP BY 1, 2 ORDER BY 1, 2",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(len(r) == 20, f"Expected 20 groups, got {len(r)}"),
                )
                res_empty_point = bench_query(
                    conn,
                    "SELECT id, category, amount, region FROM iceberg_1m WHERE id = 500000",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(len(r) == 1 and int(r[0][0]) == 500000, f"Unexpected point lookup: {r}"),
                )
                res_empty_range = bench_query(
                    conn,
                    "SELECT count(*), sum(amount) FROM iceberg_1m WHERE id BETWEEN 100000 AND 101000",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(int(r[0][0]) == 1001, f"Expected 1001, got {r}"),
                )
        finally:
            stop_serve(srv1)

        # Phase 2: Non-empty delta (1000U + 500D + 500I) + MoR queries + 1M cross-branch JOIN
        port2 = free_port()
        srv2 = start_serve(graft_bin, store, port2)
        try:
            with psycopg.connect(f"postgres://postgres@127.0.0.1:{port2}/demo", autocommit=True) as conn:
                conn.execute("USE BRANCH exp_delta")
                t_dml = time.perf_counter()
                t_u = time.perf_counter()
                conn.execute("UPDATE iceberg_1m SET amount = amount + 10.0 WHERE id BETWEEN 1 AND 1000")
                upd_ms = round((time.perf_counter() - t_u) * 1000.0, 2)

                t_d = time.perf_counter()
                conn.execute("DELETE FROM iceberg_1m WHERE id BETWEEN 1001 AND 1500")
                del_ms = round((time.perf_counter() - t_d) * 1000.0, 2)

                t_i = time.perf_counter()
                conn.execute(
                    """
                    INSERT INTO iceberg_1m
                    SELECT 1000000 + i, 'new_cat', 99.5, 'us-east'
                    FROM range(1, 501) t(i)
                    """
                )
                ins_ms = round((time.perf_counter() - t_i) * 1000.0, 2)

                t_c = time.perf_counter()
                conn.execute("COMMIT BRANCH '1000U 500D 500I'")
                commit_ms = round((time.perf_counter() - t_c) * 1000.0, 2)
                dml_total_ms = round((time.perf_counter() - t_dml) * 1000.0, 2)

                res_mor_count = bench_query(
                    conn,
                    "SELECT count(*) FROM iceberg_1m",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(int(r[0][0]) == 1000000, f"Expected 1000000, got {r}"),
                )
                res_mor_agg = bench_query(
                    conn,
                    "SELECT category, region, count(*), sum(amount) FROM iceberg_1m GROUP BY 1, 2 ORDER BY 1, 2",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(len(r) == 21, f"Expected 21 groups, got {len(r)}"),
                )
                res_mor_point_upd = bench_query(
                    conn,
                    "SELECT id, category, amount, region FROM iceberg_1m WHERE id = 500",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(len(r) == 1 and int(r[0][0]) == 500, f"Unexpected point lookup: {r}"),
                )
                res_mor_point_base = bench_query(
                    conn,
                    "SELECT id, category, amount, region FROM iceberg_1m WHERE id = 500000",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(len(r) == 1 and int(r[0][0]) == 500000, f"Unexpected point lookup: {r}"),
                )
                res_mor_range = bench_query(
                    conn,
                    "SELECT count(*), sum(amount) FROM iceberg_1m WHERE id BETWEEN 100000 AND 101000",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(int(r[0][0]) == 1001, f"Expected 1001, got {r}"),
                )
                res_diff = bench_query(
                    conn,
                    "SELECT count(*) FROM DIFF('main', 'exp_delta', 'iceberg_1m')",
                    warmup=1,
                    runs=10,
                    check_fn=lambda r: _assert(int(r[0][0]) == 2000, f"Expected 2000 diffs, got {r}"),
                )
                res_cross_1m = bench_query(
                    conn,
                    """
                    SELECT count(*)
                    FROM iceberg_1m a AT (BRANCH => 'main')
                    JOIN iceberg_1m b AT (BRANCH => 'exp_delta') ON a.id = b.id
                    WHERE a.amount <> b.amount
                    """,
                    warmup=1,
                    runs=5,
                    check_fn=lambda r: _assert(int(r[0][0]) == 1000, f"Expected 1000 changed rows, got {r}"),
                )

                return {
                    "dml_update_1000_ms": upd_ms,
                    "dml_delete_500_ms": del_ms,
                    "dml_insert_500_ms": ins_ms,
                    "dml_commit_ms": commit_ms,
                    "dml_total_ms": dml_total_ms,
                    "empty_delta_count_star": res_empty_count,
                    "empty_delta_full_agg": res_empty_agg,
                    "empty_delta_point_lookup": res_empty_point,
                    "empty_delta_range_1k": res_empty_range,
                    "mor_delta_count_star": res_mor_count,
                    "mor_delta_full_agg": res_mor_agg,
                    "mor_delta_point_updated": res_mor_point_upd,
                    "mor_delta_point_base": res_mor_point_base,
                    "mor_delta_range_1k": res_mor_range,
                    "mor_delta_diff_2000": res_diff,
                    "mor_cross_branch_1m_join": res_cross_1m,
                }
        finally:
            stop_serve(srv2)
    finally:
        remove_store(store)


def print_table(title: str, rows):
    print(f"\n=== {title} ===")
    print(
        f"{'Benchmark':44s} | {'M0 Base':>9s} | {'Min':>8s} | {'Median':>8s} | "
        f"{'Mean':>8s} | {'P95':>8s} | {'Speedup':>8s}"
    )
    print("-" * 107)
    for label, key, stats in rows:
        base = M0_BASELINE_MS.get(key)
        med = stats["median_ms"]
        base_str = f"{base:7.2f}ms" if base is not None else "    n/a  "
        spd_str = f"{(base / med):6.1f}x" if (base is not None and med > 0) else "    n/a "
        print(
            f"{label:44s} | {base_str:>9s} | {stats['min_ms']:6.2f}ms | {med:6.2f}ms | "
            f"{stats['mean_ms']:6.2f}ms | {stats['p95_ms']:6.2f}ms | {spd_str:>8s}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Graft P0+P1 reproducible benchmark suite")
    parser.add_argument("--json-out", help="Optional path to write raw JSON benchmark results")
    parser.add_argument("--pg-uri", default=DEFAULT_PG_URI, help="PostgreSQL URI (default: GRAFT_PG_URI or local demo)")
    parser.add_argument(
        "--mysql-uri",
        default=DEFAULT_MYSQL_URI,
        help="MySQL URI (default: GRAFT_MYSQL_URI or local demo)",
    )
    parser.add_argument(
        "--iceberg-uri",
        default=DEFAULT_ICEBERG_URI,
        help="Optional Iceberg warehouse URI; if omitted, an isolated temp Iceberg warehouse is seeded automatically",
    )
    args = parser.parse_args()

    graft_bin = find_graft_bin()
    tmp_dir = tempfile.mkdtemp(prefix="graft_perf_bench_")
    try:
        fed = run_federated_benchmarks(graft_bin, tmp_dir, args.pg_uri, args.mysql_uri, args.iceberg_uri)
        mor = run_1m_mor_benchmarks(graft_bin, tmp_dir)

        print_table(
            "Federated 3-Engine Cross-Branch Benchmarks (main vs exp)",
            [
                ("8-table cross-branch 3-engine JOIN", "8table_3engine_join", fed["8table_3engine_join"]),
                (
                    "Single-table cross-branch: customers (PG)",
                    "single_table_customers_pg",
                    fed["single_table_customers_pg"],
                ),
                (
                    "Single-table cross-branch: orders (Iceberg)",
                    "single_table_orders_iceberg",
                    fed["single_table_orders_iceberg"],
                ),
                (
                    "Single-table cross-branch: products (Iceberg)",
                    "single_table_products_iceberg",
                    fed["single_table_products_iceberg"],
                ),
                (
                    "Single-table cross-branch: warehouses (MySQL)",
                    "single_table_warehouses_mysql",
                    fed["single_table_warehouses_mysql"],
                ),
                ("Warm pooled scan: PG customers", None, fed["warm_scan_pg_customers"]),
                ("Warm pooled scan: MySQL warehouses", None, fed["warm_scan_mysql_warehouses"]),
            ],
        )

        print_table(
            "1M-Row Iceberg v2 Large-Table MoR Benchmarks",
            [
                ("1M Empty-delta COUNT(*) [warm]", "empty_delta_count_star", mor["empty_delta_count_star"]),
                ("1M Empty-delta GROUP BY agg", "empty_delta_full_agg", mor["empty_delta_full_agg"]),
                (
                    "1M Empty-delta point lookup (id=500000)",
                    "empty_delta_point_lookup",
                    mor["empty_delta_point_lookup"],
                ),
                ("1M Empty-delta range filter (1k rows)", "empty_delta_range_1k", mor["empty_delta_range_1k"]),
                ("1M Non-empty MoR COUNT(*)", "mor_delta_count_star", mor["mor_delta_count_star"]),
                ("1M Non-empty MoR GROUP BY agg", "mor_delta_full_agg", mor["mor_delta_full_agg"]),
                ("1M Non-empty MoR point lookup (updated)", "mor_delta_point_updated", mor["mor_delta_point_updated"]),
                ("1M Non-empty MoR point lookup (base)", "mor_delta_point_base", mor["mor_delta_point_base"]),
                ("1M Non-empty MoR range filter (1k rows)", "mor_delta_range_1k", mor["mor_delta_range_1k"]),
                ("1M DIFF('main','exp_delta') (2000 rows)", "mor_delta_diff_2000", mor["mor_delta_diff_2000"]),
                (
                    "1M Cross-branch JOIN (main vs exp_delta)",
                    "mor_cross_branch_1m_join",
                    mor["mor_cross_branch_1m_join"],
                ),
            ],
        )
        print(f"\n1M Empty-delta COUNT(*) cold run: {mor['empty_delta_count_star'].get('cold_ms', 0):.2f}ms")
        upd_spd = M0_BASELINE_MS["dml_update_1000"] / mor["dml_update_1000_ms"]
        del_spd = M0_BASELINE_MS["dml_delete_500"] / mor["dml_delete_500_ms"]
        tot_spd = M0_BASELINE_MS["dml_total"] / mor["dml_total_ms"]
        print(
            "1M DML+Commit breakdown (ms): "
            f"UPDATE(1k)={mor['dml_update_1000_ms']:.2f} ({upd_spd:.1f}x) | "
            f"DELETE(500)={mor['dml_delete_500_ms']:.2f} ({del_spd:.1f}x) | "
            f"INSERT(500)={mor['dml_insert_500_ms']:.2f} | "
            f"COMMIT={mor['dml_commit_ms']:.2f} | "
            f"TOTAL={mor['dml_total_ms']:.2f} ({tot_spd:.1f}x)"
        )

        if args.json_out:
            with open(args.json_out, "w", encoding="utf-8") as f:
                json.dump({"federated": fed, "mor_1m": mor}, f, indent=2)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
