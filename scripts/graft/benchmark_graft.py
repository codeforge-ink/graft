#!/usr/bin/env python3
"""
Graft v0.1 Benchmark Suite against live PostgreSQL 17.5.
Seeds a 50,000-row table in a temporary schema `bench` on PostgreSQL, then measures:
  1. MOUNT (zero-copy metadata mount)
  2. CREATE BRANCH O(1) CoW latency (avg / p95 over 20 branches)
  3. USE BRANCH switch latency
  4. Fast Delta DIFF() vs live PG full scan (0 PG queries)
  5. CoW storage footprint across 20 branches
  6. FREEZE TABLE + local DuckDB vectorized aggregation vs live PG overlay scan
"""

import argparse
import os
import shutil
import socket
import statistics
import subprocess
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


NUM_ROWS = 50_000
WARMUP_RUNS = 2
TIMED_RUNS = 5


def setup_pg_bench_table(pg_uri: str) -> None:
    with psycopg.connect(pg_uri, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS bench CASCADE")
        conn.execute("CREATE SCHEMA bench")
        conn.execute(
            """
            CREATE TABLE bench.events (
                id INTEGER PRIMARY KEY,
                category VARCHAR(32) NOT NULL,
                amount DOUBLE PRECISION NOT NULL,
                region VARCHAR(16) NOT NULL
            )
            """
        )
        conn.execute(
            f"""
            INSERT INTO bench.events (id, category, amount, region)
            SELECT
                g,
                CASE (g % 5)
                    WHEN 0 THEN 'hardware'
                    WHEN 1 THEN 'audio'
                    WHEN 2 THEN 'display'
                    WHEN 3 THEN 'office'
                    ELSE 'accessories'
                END,
                (g % 500) + 10.5,
                CASE (g % 4)
                    WHEN 0 THEN 'us-east'
                    WHEN 1 THEN 'eu-west'
                    WHEN 2 THEN 'ap-east'
                    ELSE 'us-west'
                END
            FROM generate_series(1, {NUM_ROWS}) AS g
            """
        )


def teardown_pg_bench_table(pg_uri: str) -> None:
    with psycopg.connect(pg_uri, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS bench CASCADE")


def bench_agg(conn, sql: str, warmup: int, runs: int) -> list:
    for _ in range(warmup):
        conn.execute(sql).fetchall()
    times_ms = []
    for _ in range(runs):
        ts = time.perf_counter()
        conn.execute(sql).fetchall()
        times_ms.append((time.perf_counter() - ts) * 1000.0)
    return times_ms


def main() -> int:
    parser = argparse.ArgumentParser(description="Graft PostgreSQL 50K-row benchmark suite")
    parser.add_argument(
        "--pg-uri",
        default=os.environ.get("GRAFT_PG_URI", "postgres://postgres:graft@127.0.0.1:5432/demo"),
        help="PostgreSQL connection URI (without schema parameter)",
    )
    args = parser.parse_args()

    graft_bin = find_graft_bin()
    live_pg_uri = args.pg_uri
    bench_pg_uri = with_schema(live_pg_uri, "bench")
    proxy_port = free_port()
    tmp_dir = tempfile.mkdtemp(prefix="graft_bench_")
    store_path = os.path.join(tmp_dir, "graft_bench.graft")

    print(f"Seeding {NUM_ROWS:,} rows into PostgreSQL (schema=bench)...")
    setup_pg_bench_table(live_pg_uri)

    try:
        # 1. Measure MOUNT cold startup (0 rows copied!)
        t0 = time.perf_counter()
        subprocess.run(
            [graft_bin, "--mount", bench_pg_uri, "--store", store_path, "-c", "SHOW MOUNTED TABLES;"],
            capture_output=True,
            text=True,
            check=True,
        )
        mount_ms = (time.perf_counter() - t0) * 1000.0
        size_after_mount = os.path.getsize(store_path)

        # Start graft serve for warm in-process protocol timing
        server = subprocess.Popen(
            [graft_bin, "serve", "--store", store_path, "--listen", f"127.0.0.1:{proxy_port}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.time() + 15.0
            ready = False
            while time.time() < deadline:
                if server.poll() is not None:
                    raise RuntimeError(f"graft serve exited early:\n{server.stderr.read()}")
                try:
                    with socket.create_connection(("127.0.0.1", proxy_port), timeout=0.2):
                        pass
                    with psycopg.connect(
                        f"postgres://postgres@127.0.0.1:{proxy_port}/demo", connect_timeout=2, autocommit=True
                    ) as conn:
                        conn.execute("SELECT 1").fetchall()
                        ready = True
                        break
                except Exception:
                    time.sleep(0.1)
            if not ready:
                raise RuntimeError("Timed out waiting for graft serve")

            with psycopg.connect(f"postgres://postgres@127.0.0.1:{proxy_port}/demo", autocommit=True) as conn:
                # 2. Measure 20x CREATE BRANCH latency
                branch_times_ms = []
                for i in range(1, 21):
                    ts = time.perf_counter()
                    conn.execute(f"CREATE BRANCH exp_{i}")
                    branch_times_ms.append((time.perf_counter() - ts) * 1000.0)

                size_after_20_branches = os.path.getsize(store_path)

                # 3. Measure USE BRANCH switch latency (10 switches)
                switch_times_ms = []
                for i in range(1, 11):
                    ts = time.perf_counter()
                    conn.execute(f"USE BRANCH exp_{i}")
                    switch_times_ms.append((time.perf_counter() - ts) * 1000.0)

                # 4. Mutate 100 rows on exp_10 and measure fast Delta DIFF() latency
                conn.execute("UPDATE events SET amount = amount * 1.1 WHERE id <= 100")
                conn.execute("COMMIT BRANCH '100-row pricing tweak'")

                diff_times_ms = []
                for _ in range(10):
                    ts = time.perf_counter()
                    rows = conn.execute("SELECT * FROM DIFF('main', 'exp_10', 'events')").fetchall()
                    diff_times_ms.append((time.perf_counter() - ts) * 1000.0)
                    assert len(rows) == 100

                # 5. Compare live PG Overlay scan aggregation vs FREEZE TABLE local vectorized DuckDB scan
                #    using equal warmup + timed runs for both paths.
                agg_sql = "SELECT category, region, count(*), sum(amount) FROM events GROUP BY 1, 2"
                live_agg_times_ms = bench_agg(conn, agg_sql, warmup=WARMUP_RUNS, runs=TIMED_RUNS)

                ts = time.perf_counter()
                conn.execute("FREEZE TABLE events")
                freeze_ms = (time.perf_counter() - ts) * 1000.0

                frozen_agg_times_ms = bench_agg(conn, agg_sql, warmup=WARMUP_RUNS, runs=TIMED_RUNS)

            live_mean = statistics.mean(live_agg_times_ms)
            frozen_mean = statistics.mean(frozen_agg_times_ms)
            print("\n=== Graft v0.1 Benchmark Results (50,000-row PostgreSQL table) ===")
            print(f"1. MOUNT (0 rows copied)            : {mount_ms:7.2f} ms (store={size_after_mount / 1024:.1f} KB)")
            print(
                f"2. CREATE BRANCH (20 branches)      : avg {statistics.mean(branch_times_ms):5.2f} ms | "
                f"median {statistics.median(branch_times_ms):5.2f} ms"
            )
            print(f"3. Store size after 20 CoW branches : {size_after_20_branches / 1024:.1f} KB")
            print(f"4. USE BRANCH switch (avg of 10)    : {statistics.mean(switch_times_ms):7.2f} ms")
            print(f"5. DIFF('main','exp_10') (100 rows) : {statistics.mean(diff_times_ms):7.2f} ms (0 PG queries)")
            print(
                f"6. Live PG Overlay GROUP BY (50K)   : avg {live_mean:7.2f} ms | "
                f"median {statistics.median(live_agg_times_ms):7.2f} ms ({WARMUP_RUNS} warmup + {TIMED_RUNS} runs)"
            )
            print(f"7. FREEZE TABLE (50K rows)          : {freeze_ms:7.2f} ms")
            print(
                f"8. Frozen DuckDB GROUP BY (50K)     : avg {frozen_mean:7.2f} ms | "
                f"median {statistics.median(frozen_agg_times_ms):7.2f} ms "
                f"({WARMUP_RUNS} warmup + {TIMED_RUNS} runs, {live_mean / frozen_mean:.1f}x faster)"
            )
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
    finally:
        teardown_pg_bench_table(live_pg_uri)
        shutil.rmtree(tmp_dir, ignore_errors=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
