# Graft — Git-Style Branches Grafted Onto Any Running Database

> **Zero migration. Zero database plugins. Zero writes to production.**  
> Point Graft at any live database or lakehouse (**PostgreSQL**, **MySQL 8.0**, and **Apache Iceberg v1/v2 Local & REST Catalog** today; **SQLite & Parquet** on the roadmap) and get **millisecond Copy-on-Write branches, isolated DML & schema evolution, fast delta `DIFF`, LCA 3-way `MERGE`, OCC-guarded `EXPORT PATCH` / `PUSH BRANCH`, and a drop-in wire proxy** for `psql`, `mysql`, `psycopg`, DBeaver, and AI Agents.

Built in C++ on top of **DuckDB 2.0 LTS (`v2.0-cyanoptera`)**.

---

## Why Graft?

| Problem | Traditional Approach | With **Graft** |
| :--- | :--- | :--- |
| **AI Coding / Data Agent sandbox** | Give agent a read-only replica (can't test writes) or a slow dump clone | Give agent a live CoW branch in **~5 ms**; agent runs full `INSERT`/`UPDATE`/`DELETE`/`ALTER` with **0 writes to production** |
| **Schema & data migration dry-runs** | Clone tens of GBs to staging before testing | `MOUNT` copies **0 rows**; test DDL + DML on a branch, inspect `DIFF`, then `EXPORT PATCH` |
| **Data PR workflow** | Ad-hoc SQL scripts run directly on production | `CREATE BRANCH` → `DIFF` → `MERGE BRANCH` (3-way LCA) → OCC-checked `PUSH BRANCH` |
| **Offline / high-speed analytics** | Hammer production DB with repeated `GROUP BY` scans | `FREEZE TABLE` snapshots hot tables locally into DuckDB columnar CoW storage (**~40x faster**) |

---

## Architecture

```mermaid
flowchart TD
    subgraph Frontends["Drop-in Frontends"]
        CLI["graft CLI (ClickHouse-style PrettyCompact REPL)"]
        Wire["graft serve (Wire Proxy: psql / psycopg / DBeaver)"]
        MCP["tools/graft/mcp_server.py (AI Agent MCP Sandbox)"]
    end

    subgraph SQL["First-Class Branch SQL (DuckDB 2.0 PEG Parser)"]
        PEG["MOUNT / SHOW MOUNTED TABLES / CREATE|USE|DROP|COMMIT|MERGE|PUSH BRANCH / DIFF / EXPORT PATCH / FREEZE TABLE / AT (BRANCH => ...)"]
    end

    subgraph Overlay["Upstream Overlay Engine (src/branch/pg_overlay/)"]
        Scan["Merge-on-Read Scan (WHERE & Projection Pushdown)"]
        DML["DML Interceptor (Zero upstream writes -> local CoW delta)"]
        DiffMerge["Fast O(|Delta|) DIFF, LCA 3-Way MERGE, OCC PATCH & Atomic PUSH"]
    end

    subgraph Kernel["Single-File CoW Branching Kernel (src/branch/ + Storage)"]
        DAG["BranchSuperblock + Commit DAG (2-parent merges) + Snapshot Catalogs"]
        Blocks["Immutable Sealed MetadataBlocks + Mark-and-Sweep GC (VACUUM BRANCHES)"]
    end

    Upstream[("Any Running Database / Lakehouse (PostgreSQL · MySQL 8.0 · Apache Iceberg v1/v2)")]

    CLI --> PEG
    Wire --> PEG
    MCP --> CLI
    PEG --> Scan & DML & DiffMerge
    Scan -->|"Read-only SELECT (pushdown)"| Upstream
    DiffMerge -.->|"Explicit PUSH (single TX + SHA-256 OCC)"| Upstream
    DML & DiffMerge --> DAG --> Blocks
```

---

## 30-Second Quickstart

### 1. Interactive CLI

```bash
graft --mount "postgres://readonly:pass@127.0.0.1:5432/demo" --store demo.graft
```

```sql
Graft v0.1 — Mounted postgres://readonly@127.0.0.1:5432/demo?schema=public (3 tables, 0 rows copied)

graft [main]> CREATE BRANCH exp_pricing;
graft [main]> USE BRANCH exp_pricing;

-- Arbitrary DML & DDL: isolated in local CoW delta, ZERO writes to upstream!
graft [exp_pricing]> UPDATE products SET price = 99.0 WHERE id = 1;
graft [exp_pricing]> DELETE FROM products WHERE id = 6;
graft [exp_pricing]> INSERT INTO products VALUES (7, 'Standing Desk', 'office', 499.0, 15);
graft [exp_pricing]> ALTER TABLE products ADD COLUMN discount DOUBLE DEFAULT 0.1;
graft [exp_pricing]> COMMIT BRANCH 'pricing experiment';

graft [exp_pricing]> SELECT id, name, price, discount FROM products ORDER BY id;
    ┌─id─┬─name───────────────────────┬─price─┬─discount─┐
 1. │  1 │ Mechanical Keyboard        │  99.0 │      0.1 │
 2. │  2 │ Noise-Canceling Headphones │ 249.0 │      0.1 │
 3. │  3 │ USB-C Dock                 │  89.0 │      0.1 │
 4. │  4 │ Ergonomic Mouse            │  69.0 │      0.1 │
 5. │  5 │ 4K Monitor                 │ 399.0 │      0.1 │
 6. │  7 │ Standing Desk              │ 499.0 │      0.1 │
    └────┴────────────────────────────┴───────┴──────────┘
6 rows in set. Elapsed: 0.014 sec.

-- Instant delta-only DIFF (0 queries to upstream)
graft [exp_pricing]> SELECT table_name, diff_type, pk_key, from_row, to_row
                     FROM DIFF('main', 'exp_pricing', 'products') ORDER BY pk_key;

-- Cross-branch time-travel JOIN
graft [exp_pricing]> SELECT e.id, m.price AS old_price, e.price AS new_price
                     FROM products e
                     JOIN products m AT (BRANCH => 'main') ON e.id = m.id
                     WHERE e.price <> m.price;

-- Export auditable, OCC-guarded SQL patch
graft [exp_pricing]> EXPORT PATCH FROM main TO exp_pricing TABLE products;

-- Or atomically push to upstream with SHA-256 optimistic concurrency control
graft [exp_pricing]> PUSH BRANCH exp_pricing TO 'postgres://writer:pass@127.0.0.1:5432/demo';
```

### 2. Drop-In Wire Proxy (`graft serve`)

Connect **`psql`**, **Python `psycopg`**, **DBeaver**, or **DataGrip** simply by changing the port to `5433`:

```bash
graft serve --mount "postgres://readonly:pass@127.0.0.1:5432/demo" \
            --store demo.graft \
            --listen 127.0.0.1:5433
```

**With `psql` (pin each session to its own branch via startup options):**
```bash
psql "postgres://postgres@127.0.0.1:5433/demo?options=-c%20branch%3Dmain"
psql "postgres://postgres@127.0.0.1:5433/demo?options=-c%20branch%3Dexp_pricing"
```

**With Python `psycopg` v3 (supports Simple + Binary Parameterized Extended Queries):**
```python
import psycopg

with psycopg.connect(
    "postgres://postgres@127.0.0.1:5433/demo",
    options="-c branch=exp_pricing",
    autocommit=True,
) as conn:
    conn.execute("UPDATE products SET price = %s WHERE id = %s", (79.0, 1))
    diffs = conn.execute("SELECT diff_type, pk_key FROM DIFF('main', 'exp_pricing', 'products')").fetchall()
    print(diffs)
```

### 3. AI Agent MCP Sandbox (`tools/graft/mcp_server.py`)

Zero-dependency stdio MCP server exposing `graft_list_branches`, `graft_create_branch`, `graft_query`, `graft_diff`, `graft_export_patch`, and `graft_merge`:

```json
{
  "mcpServers": {
    "graft": {
      "command": "python",
      "args": [
        "tools/graft/mcp_server.py",
        "--graft", "./build/reldebug/graft",
        "--mount", "postgres://readonly:pass@127.0.0.1:5432/demo",
        "--store", "./agent_sandbox.graft"
      ]
    }
  }
}
```

---

## SQL Reference

| Category | Syntax | Description |
| :--- | :--- | :--- |
| **Mount & Freeze** | `MOUNT '<uri>' [SCHEMA '<name>']` | Mount upstream schema & primary keys (`postgres://`, `mysql://`, `iceberg://`, `iceberg+rest://`; 0 rows copied) |
| | `SELECT * FROM set_table_key('<tbl>', '<cols>')` | Declare logical primary key columns for keyless tables (e.g. Iceberg tables without `identifier-field-ids`) |
| | `SHOW MOUNTED TABLES` | List mounted overlay tables, PKs, and freeze status |
| | `FREEZE TABLE <tbl>` | Materialize upstream table + branch delta into local CoW columnar storage |
| **Branching (CoW)** | `CREATE BRANCH <name> [FROM <ref>]` | Create O(1) zero-copy branch |
| | `USE BRANCH <name>` | Switch active branch |
| | `SHOW BRANCHES` / `SHOW BRANCH LOG [<ref>]` | Inspect branches and Commit DAG history |
| | `COMMIT BRANCH ['<message>']` | Seal an immutable CoW commit |
| | `RESET BRANCH <name> TO COMMIT <id>` | Rewind branch pointer to an earlier commit |
| | `DROP BRANCH <name>` / `VACUUM BRANCHES` | Delete branch and reclaim orphan blocks via Mark-and-Sweep GC |
| **Time Travel** | `SELECT ... FROM <tbl> [alias] AT (BRANCH => '<ref>')` | Query any branch or commit (`AT (COMMIT => <id>)`) in the same SQL |
| **Diff & 3-Way Merge** | `SELECT * FROM DIFF('<from>', '<to>' [, '<tbl>'])` | Fast delta-only row diff (`ADDED` / `MODIFIED` / `DELETED`) |
| | `MERGE BRANCH <src> [WITH STRATEGY '<abort\|ours\|theirs>']` | LCA-based PK 3-way merge with 2-parent merge commit |
| | `SELECT * FROM merge_conflicts()` | Inspect unresolved conflicts from the last `MERGE BRANCH` |
| **Safe Write-Back** | `EXPORT PATCH FROM <base> TO <target> [TABLE '<tbl>']` | Generate idempotent, OCC-guarded SQL patch |
| | `PUSH BRANCH <ref> [TO '<uri>'] [TABLE '<tbl>']` | Single-TX atomic push with live SHA-256 OCC hash check & auto-rollback |

---

## Benchmarks

Measured locally on Windows 11 (MSVC 19.44 `reldebug`) against a live **PostgreSQL 17.5** instance with a **50,000-row** table (`scripts/graft/benchmark_graft.py`):

| Operation | Result | Notes |
| :--- | ---: | :--- |
| `MOUNT` (50,000-row upstream table) | **205.8 ms** | **0 rows copied** (`780 KB` store file) |
| `CREATE BRANCH` (avg / median of 20) | **5.66 ms / 5.37 ms** | Includes durable CoW superblock checkpoint |
| `USE BRANCH` switch (avg of 10) | **5.22 ms** | Instant catalog & metadata pointer reload |
| `DIFF('main', 'exp_10')` (100 changed rows / 50K) | **6.12 ms** | **0 queries sent to upstream** |
| Live Overlay `GROUP BY` (50K rows) | **220.7 ms** | Streamed via wire overlay + local delta merge |
| `FREEZE TABLE` (50K rows) | **207.5 ms** | One-time snapshot to DuckDB columnar CoW |
| Frozen DuckDB `GROUP BY` (50K rows) | **5.57 ms** | **39.7x faster** & works 100% offline |

---

## Building & Testing

```bash
# Configure & build graft CLI + unittest (Ninja + CMake presets)
cmake --preset reldebug
cmake --build build/reldebug --target graft unittest

# Run all Graft C++ test suites (M1 CoW kernel, PG, MySQL, Native Iceberg, Wire Servers)
./build/reldebug/test/unittest "test/sql/branch/*"
./build/reldebug/test/unittest "[pg_overlay]"
./build/reldebug/test/unittest "[pg_diff_merge_push]"
./build/reldebug/test/unittest "[graft_pg_server]"
./build/reldebug/test/unittest "[mysql_overlay]"
./build/reldebug/test/unittest "[mysql_diff_merge_push]"
./build/reldebug/test/unittest "[graft_mysql_server]"
./build/reldebug/test/unittest "[iceberg_overlay]"
./build/reldebug/test/unittest "[iceberg_diff_merge_push]"

# Run live integration tests (PostgreSQL, MySQL, Iceberg REST Catalog + PG Wire Proxy)
python scripts/graft/test_psycopg_integration.py
python scripts/graft/test_mysql_integration.py
python scripts/graft/test_iceberg_integration.py

# Run 50K-row benchmark suite
python scripts/graft/benchmark_graft.py
```

---

## Roadmap

- **v0.1 (Current)**: Single-file CoW branching kernel, PostgreSQL, MySQL 8.0, and zero-dependency **Apache Iceberg v1/v2 (Local & REST Catalog)** engine adapters, PG Wire v3 & MySQL Wire v10 proxies, database-agnostic `MOUNT` / `set_table_key` / `SHOW MOUNTED TABLES` / `PUSH BRANCH` SQL, `DIFF`, LCA 3-way `MERGE`, OCC `EXPORT PATCH`, `FREEZE TABLE`, ClickHouse-style CLI, and AI Agent MCP server.
- **v0.2**: Logical replication CDC for live-frozen synchronization, first-class `SET KEY` DDL syntax, extended catalog reflection for GUI clients (DBeaver/DataGrip/pgAdmin).
- **v0.3**: Remote branch push/pull over S3/object storage & additional adapters (**SQLite, Parquet, Delta Lake**).

---

## License & Attribution

Graft is built on top of [DuckDB 2.0 LTS (`v2.0-cyanoptera`)](https://github.com/duckdb/duckdb) and is released under the [MIT License](LICENSE).
