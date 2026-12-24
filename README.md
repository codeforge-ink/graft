# Graft — Git-Style Branches Grafted Onto Any Running Database

[![Graft CI](https://github.com/codeforge-ink/graft/actions/workflows/graft-ci.yml/badge.svg)](https://github.com/codeforge-ink/graft/actions/workflows/graft-ci.yml)
[![Releases](https://img.shields.io/github/v/release/codeforge-ink/graft?include_prereleases&label=release)](https://github.com/codeforge-ink/graft/releases)
[![Website](https://img.shields.io/badge/website-graft--db.web.app-111111)](https://graft-db.web.app)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **Zero migration. Zero database plugins. Zero writes to production.**  
> Point Graft at any live database or lakehouse (**Apache Iceberg v1/v2 Local & REST Catalog**, **PostgreSQL**, and **MySQL 8.0** in v0.1) and get **millisecond Copy-on-Write branches, isolated DML & schema evolution, instant `DIFF`, 3-way `MERGE`, conflict-checked `EXPORT PATCH` / `PUSH BRANCH`, and drop-in wire proxies** for `psql`, `mysql` CLI, `psycopg`, `pymysql`, `mysql-connector-python`, and AI Agents.

**[Website & Interactive Demo](https://graft-db.web.app)** · **[Prebuilt Releases](https://github.com/codeforge-ink/graft/releases)** · **[Architecture Docs](docs/architecture.md)** · **[Discussions](https://github.com/codeforge-ink/graft/discussions)**

---

## Install (v0.1 Alpha Preview)

**macOS (Apple Silicon `arm64`) & Linux (`x86_64`):**
```bash
curl -fsSL https://graft-db.web.app/install.sh | sh
```

**Windows (`x86_64` PowerShell):**
```powershell
irm https://graft-db.web.app/install.ps1 | iex
```

Verify installation:
```bash
graft --version
```

Prebuilt archives and `SHA256SUMS.txt` are also available on [GitHub Releases](https://github.com/codeforge-ink/graft/releases). For other architectures (e.g., Linux `arm64` or macOS `x86_64`), see [Quick Build](#quick-build).

---

## Why Graft?

| Problem | Traditional Approach | With **Graft** |
| :--- | :--- | :--- |
| **AI Coding / Data Agent sandbox** | Give agent a read-only replica (can't test writes) or a slow dump clone | Give agent a live branch in **~5 ms**; run full `INSERT`/`UPDATE`/`DELETE`/`ALTER` with **0 writes to production** and `--sandbox` guardrails |
| **Schema & data migration dry-runs** | Clone tens of GBs to staging before testing | `MOUNT` copies **0 rows**; test DDL + DML on a branch, inspect `DIFF`, then `EXPORT PATCH` |
| **Data PR workflow** | Ad-hoc SQL scripts run directly on production | `CREATE BRANCH` → `DIFF` → `MERGE BRANCH` (3-way) → conflict-checked `PUSH BRANCH` |
| **Offline / high-speed analytics** | Hammer production DB with repeated `GROUP BY` scans | `FREEZE TABLE` snapshots hot tables locally into columnar storage for fast offline analytics |

---

## Features & Capabilities

### Zero-Copy Branching & Time Travel
- **Instant O(1) branches**: Create, switch, commit, rewind (`RESET BRANCH`), and drop branches in milliseconds without duplicating table data.
- **Full commit history**: Track linear commits and 2-parent merges with `SHOW BRANCHES` and `SHOW BRANCH LOG`, and reclaim unused branch storage with `VACUUM BRANCHES`.
- **Cross-branch time-travel SQL**: Query and join any branch or historical commit inside a single SQL statement using `AT (BRANCH => '<ref>')` and `AT (COMMIT => <id>)`.

### Live Multi-Engine Mounting & Federated SQL
- **Zero-copy mounting**: Mount live **Apache Iceberg v1/v2** (local filesystem, REST Catalog, HTTPS/OAuth2), **PostgreSQL**, and **MySQL 8.0** schemas without installing upstream plugins or copying rows.
- **Isolated DML & schema evolution**: Run `INSERT`, `UPDATE`, `DELETE`, and `ALTER TABLE` on any branch with **zero writes** to the upstream database or warehouse.
- **Cross-engine federated queries**: Mount PostgreSQL, MySQL, and Iceberg into the same Graft store and join across engines and branches in one query.
- **On-demand local materialization**: Run `FREEZE TABLE` to materialize hot tables into local columnar storage for high-speed offline analytics while keeping other branches live.
- **Full Apache Iceberg v1/v2 support**: Handles schema evolution, manifest pruning, partitioned tables, v2 Position & Equality deletes, and user-declared logical keys via `set_table_key()`.

### Data PR Workflow (`DIFF`, 3-Way `MERGE`, Safe Write-Back)
- **Fast delta-only `DIFF`**: Compare any two branches or commits (`ADDED` / `MODIFIED` / `DELETED`) without scanning untouched upstream rows.
- **3-way `MERGE` with conflict resolution**: Merge branches cleanly using common-ancestor 3-way reconciliation with `abort`, `ours`, or `theirs` strategies and inspectable `merge_conflicts()`.
- **Auditable patches & atomic write-back**: Generate reviewable, conflict-guarded SQL scripts with `EXPORT PATCH`, or atomically write verified branch changes back to PostgreSQL, MySQL, or Apache Iceberg with `PUSH BRANCH` (automatic rollback if upstream data drifted).

### Drop-In Clients, Wire Proxies & AI Agent Sandbox
- **Interactive CLI**: Pretty-formatted SQL shell (`graft`), structured `--json` mode for scripting, and one-shot `-c` execution.
- **PostgreSQL & MySQL wire proxies**: Connect existing tools and drivers (`psql`, `psycopg`, `mysql` CLI, `pymysql`, `mysql-connector-python`) directly to Graft via `graft serve`, with per-session branch pinning (`-c branch=<name>` for PG, `db/branch` or `db@branch` for MySQL).
- **Security & sandboxing**: Built-in `--sandbox` mode (blocks external access, `MOUNT`, `PUSH BRANCH`, and file export), wire authentication tokens (required for non-loopback binds), TLS support, and automatic credential redaction.
- **Native AI Agent MCP server (`graft mcp`)**: Built-in in-process Model Context Protocol server supporting **Stdio** and **Streamable HTTP** (`--transport stdio|http`) in `--sandbox` mode by default, exposing 11 tools (`graft_schema`, `graft_branch_log`, `graft_reset_branch`, `graft_merge_conflicts`, `graft_dry_run_push`, and more) with warm connection/cache reuse.

---

## Quickstart 1: Zero-Dependency 30-Second Apache Iceberg Demo

No external PostgreSQL or MySQL server required—only the `graft` binary and Python 3 (with `scripts/graft/seed_demo.py` from this repo):

```bash
# 1. Seed local Apache Iceberg v2 tables (./demo_iceberg/retail/{products,orders})
python scripts/graft/seed_demo.py --iceberg-only

# 2. Mount the Iceberg warehouse in Graft (0 rows copied!)
graft --mount "iceberg://./demo_iceberg?schema=retail" --store demo.graft
```

```sql
Graft v0.1 — Mounted iceberg://./demo_iceberg?schema=retail (2 tables, 0 rows copied)

graft [main]> CREATE BRANCH exp_pricing;
graft [main]> USE BRANCH exp_pricing;

-- Arbitrary DML & DDL: isolated to this branch, ZERO writes to demo_iceberg!
graft [exp_pricing]> UPDATE products SET price = 99.0 WHERE id = 1;
graft [exp_pricing]> DELETE FROM products WHERE id = 6;
graft [exp_pricing]> INSERT INTO products VALUES (9, 'Standing Desk Pro', 'office', 549.0, 10);
graft [exp_pricing]> ALTER TABLE products ADD COLUMN discount DOUBLE DEFAULT 0.1;
graft [exp_pricing]> COMMIT BRANCH 'pricing experiment';

-- Instant delta-only DIFF
graft [exp_pricing]> SELECT table_name, diff_type, pk_key, from_row, to_row
                     FROM DIFF('main', 'exp_pricing', 'products') ORDER BY pk_key;

-- Cross-branch time-travel JOIN
graft [exp_pricing]> SELECT e.id, m.price AS old_price, e.price AS new_price
                     FROM products e
                     JOIN products m AT (BRANCH => 'main') ON e.id = m.id
                     WHERE e.price <> m.price;

-- Export auditable, conflict-guarded SQL patch (or PUSH BRANCH back as an Iceberg snapshot)
graft [exp_pricing]> EXPORT PATCH FROM main TO exp_pricing TABLE products;
```

---

## Quickstart 2: Federated Databases, Wire Proxies & AI Agents

### 1. Federated PostgreSQL + MySQL 8.0 + Iceberg

```bash
docker compose up -d
python -m pip install -r scripts/graft/requirements.txt
python scripts/graft/seed_demo.py
```

Mount all three engines in one Graft store and run cross-engine, cross-branch SQL:

```bash
graft --store federated.graft -c "
  MOUNT 'postgres://postgres:graft@127.0.0.1:5432/demo?schema=crm';
  MOUNT 'mysql://root:graft@127.0.0.1:3307/inventory';
  MOUNT 'iceberg://./demo_iceberg?schema=retail';
  COMMIT BRANCH 'mount 3 engines';
  CREATE BRANCH q4_sim;
  USE BRANCH q4_sim;
  UPDATE customers SET credit_limit = credit_limit * 1.2 WHERE customer_id <= 3;
  UPDATE warehouses SET stock_qty = stock_qty + 50 WHERE product_id <= 3;
  UPDATE products SET price = price * 0.85 WHERE id IN (1, 2);
  COMMIT BRANCH 'q4 promotion';
  SELECT o.order_id, c.customer_name, c.credit_limit, p.price, w.stock_qty
  FROM orders o
  JOIN customers c ON o.customer = c.customer_name
  JOIN products p ON o.product_id = p.id
  JOIN warehouses w ON p.id = w.product_id
  ORDER BY o.order_id;
"
```

### 2. Drop-In Wire Proxies (`graft serve`)

**PostgreSQL Wire v3 (`psql` & `psycopg`):**
```bash
graft serve \
  --protocol pg \
  --mount "postgres://postgres:graft@127.0.0.1:5432/demo?schema=crm" \
  --store demo_pg.graft \
  --listen 127.0.0.1:5433
```

```bash
# Pin each psql session to its own branch
psql "postgres://postgres@127.0.0.1:5433/demo?options=-c%20branch%3Dmain"
psql "postgres://postgres@127.0.0.1:5433/demo?options=-c%20branch%3Dq4_sim"
```

```python
import psycopg

with psycopg.connect(
    "postgres://postgres@127.0.0.1:5433/demo",
    options="-c branch=q4_sim",
    autocommit=True,
) as conn:
    conn.execute("UPDATE customers SET credit_limit = %s WHERE customer_id = %s", (75000.0, 1))
    print(conn.execute("SELECT diff_type, pk_key FROM DIFF('main', 'q4_sim', 'customers')").fetchall())
```

**MySQL Wire v10 (`mysql` CLI, `pymysql`, & `mysql-connector-python`):**
```bash
graft serve \
  --protocol mysql \
  --mount "mysql://root:graft@127.0.0.1:3307/inventory" \
  --store demo_mysql.graft \
  --listen 127.0.0.1:3308
```

```bash
# Pin branch directly in the MySQL database name (db/branch or db@branch)
mysql -h 127.0.0.1 -P 3308 -u root "inventory/main"
mysql -h 127.0.0.1 -P 3308 -u root "inventory/q4_sim"
```

```python
import pymysql

conn = pymysql.connect(host="127.0.0.1", port=3308, user="root", database="inventory/q4_sim", autocommit=True)
with conn.cursor() as cur:
    cur.execute("UPDATE warehouses SET stock_qty = %s WHERE product_id = %s", (99, 1))
    cur.execute("SELECT diff_type, pk_key FROM DIFF('main', 'q4_sim', 'warehouses')")
    print(cur.fetchall())
conn.close()
```

### 3. Native AI Agent MCP Server (`graft mcp`)

Graft ships a **built-in in-process MCP server** directly inside the single `graft` binary — zero Python dependencies, zero cold-start subprocess overhead, and persistent reuse of `UpstreamConnectionPool` and Iceberg `ObjectCache`. It runs in `--sandbox` mode by default, supports both **Stdio** (`--transport stdio`) and **Streamable HTTP** (`--transport http`), and exposes 11 tools: `graft_list_branches`, `graft_create_branch`, `graft_query`, `graft_schema`, `graft_branch_log`, `graft_reset_branch`, `graft_diff`, `graft_export_patch`, `graft_merge`, `graft_merge_conflicts`, and `graft_dry_run_push`.

**Stdio transport (Claude Desktop / Cursor / Claude Code):**
```json
{
  "mcpServers": {
    "graft": {
      "command": "graft",
      "args": [
        "mcp",
        "--store", "./agent_sandbox.graft"
      ],
      "env": {
        "GRAFT_MOUNT_URI": "iceberg://./demo_iceberg?schema=retail"
      }
    }
  }
}
```

**Streamable HTTP transport (remote or multi-agent MCP clients):**
```bash
graft mcp \
  --transport http \
  --listen 127.0.0.1:8080 \
  --auth-token "$GRAFT_AUTH_TOKEN" \
  --store ./agent_sandbox.graft
```

---

## SQL Capabilities Overview

| Category | Syntax | Capability |
| :--- | :--- | :--- |
| **Mount & Freeze** | `MOUNT '<uri>' [SCHEMA '<name>']` | Mount upstream schema & keys (`postgres://`, `mysql://`, `iceberg://`, `iceberg+rest://`, `iceberg+https://`; 0 rows copied) |
| | `SELECT * FROM set_table_key('<tbl>', '<cols>')` | Declare logical primary key columns for keyless tables |
| | `SHOW MOUNTED TABLES` | List mounted tables, keys, freeze status, and redacted source URIs |
| | `FREEZE TABLE <tbl>` | Snapshot upstream table + branch changes into local columnar storage |
| **Branching** | `CREATE BRANCH <name> [FROM <ref>]` | Create an instant zero-copy branch |
| | `USE BRANCH <name>` | Switch the active branch |
| | `SHOW BRANCHES` / `SHOW BRANCH LOG [<ref>]` | Inspect branches and commit history |
| | `COMMIT BRANCH ['<message>']` | Seal an immutable branch commit |
| | `RESET BRANCH <name> TO COMMIT <id>` | Rewind a branch to an earlier commit |
| | `DROP BRANCH <name>` / `VACUUM BRANCHES` | Delete branches and reclaim unused storage |
| **Time Travel** | `SELECT ... FROM <tbl> [alias] AT (BRANCH => '<ref>')` | Query any branch or commit (`AT (COMMIT => <id>)`) in the same SQL |
| **Diff & Merge** | `SELECT * FROM DIFF('<from>', '<to>' [, '<tbl>'])` | Fast delta-only row diff (`ADDED` / `MODIFIED` / `DELETED`) |
| | `MERGE BRANCH <src> [WITH STRATEGY '<abort\|ours\|theirs>']` | 3-way branch merge with configurable conflict strategy |
| | `SELECT * FROM merge_conflicts()` | Inspect unresolved conflicts from the last `MERGE BRANCH` |
| **Safe Write-Back** | `EXPORT PATCH FROM <base> TO <target> [TABLE '<tbl>']` | Generate idempotent, conflict-guarded SQL patch |
| | `PUSH BRANCH <ref> [TO '<uri>'] [TABLE '<tbl>']` | Atomic conflict-checked write-back with automatic rollback on drift |

---

## Current Status & Limitations (v0.1-alpha)

Graft is currently in **Alpha preview** — ready for local development, migration dry-runs, AI agent sandboxes, and early community feedback, and not yet recommended for unsupervised production write-back:

- **Prebuilt binaries**: Currently published for **Linux `x86_64`**, **macOS `arm64`**, and **Windows `x86_64`**. Other targets (such as Linux `arm64` and macOS `x86_64`) can be built from source below.
- **GUI catalog reflection**: Wire proxies target CLI and driver clients (`psql`, `psycopg`, `mysql`, `pymysql`, `mysql-connector-python`); full metadata reflection for GUI tools (DBeaver, DataGrip, pgAdmin) and logical replication CDC sync are planned for `v0.2`.
- **Feedback welcome**: Please report issues or share use cases in [GitHub Issues](https://github.com/codeforge-ink/graft/issues) and [Discussions](https://github.com/codeforge-ink/graft/discussions).

---

## Quick Build

```bash
# Linux & macOS
cmake --preset reldebug
cmake --build build/reldebug --target graft unittest

# Windows (inside MSVC x64 Native Tools prompt)
cmake --preset windows-reldebug
cmake --build build/reldebug --target graft unittest

# Verify the CLI binary
./build/reldebug/graft --version
```

For full prerequisites, test suites, and reproducible benchmarks, see **[Building, Testing, and Benchmarks](docs/wire-proxies-and-security.md#building-testing-and-benchmarks)** and **[CONTRIBUTING.md](CONTRIBUTING.md)**.

---

## License & Attribution

Graft is built on top of [DuckDB 2.0 LTS (`v2.0-cyanoptera`)](https://github.com/duckdb/duckdb) and is released under the [MIT License](LICENSE).
