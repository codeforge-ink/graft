# Graft — Git-Style Branches Grafted Onto Any Running Database

[![Graft CI](https://github.com/codeforge-ink/graft/actions/workflows/graft-ci.yml/badge.svg)](https://github.com/codeforge-ink/graft/actions/workflows/graft-ci.yml)
[![Releases](https://img.shields.io/github/v/release/codeforge-ink/graft?include_prereleases&label=release)](https://github.com/codeforge-ink/graft/releases)
[![Website](https://img.shields.io/badge/website-graft--db.web.app-111111)](https://graft-db.web.app)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **Zero migration. Zero database plugins. Zero writes to production.**  
> Point Graft at any live **Apache Iceberg v1/v2**, **PostgreSQL**, or **MySQL 8.0** source and get millisecond Copy-on-Write branches, isolated DML & schema evolution, delta-only `DIFF`, 3-way `MERGE`, OCC-guarded `EXPORT PATCH` / `PUSH BRANCH`, drop-in PG/MySQL wire proxies, and a zero-copy Python + Arrow SDK.

**[Website & Demo](https://graft-db.web.app)** · **[Releases](https://github.com/codeforge-ink/graft/releases)** · **[Python SDK](docs/python-sdk.md)** · **[Architecture](docs/architecture.md)** · **[Discussions](https://github.com/codeforge-ink/graft/discussions)**

---

## Install (v0.1 Alpha)

```bash
# macOS (Apple Silicon arm64) & Linux (x86_64)
curl -fsSL https://graft-db.web.app/install.sh | sh

# Windows (x86_64 PowerShell)
irm https://graft-db.web.app/install.ps1 | iex

graft --version
```

Prebuilt archives and `SHA256SUMS.txt` are on [GitHub Releases](https://github.com/codeforge-ink/graft/releases); other targets can be [built from source](#quick-build--documentation).

---

## Why Graft?

| Problem | Traditional Approach | With **Graft** |
| :--- | :--- | :--- |
| **AI Agent / quant sandbox** | Read-only replica (no writes) or slow dump clone | Live branch in **~5 ms**; full DML/DDL with **0 upstream writes** and `--sandbox` guardrails |
| **Migration dry-runs** | Clone tens of GBs to staging | `MOUNT` copies **0 rows**; test DDL + DML on a branch, inspect `DIFF`, `EXPORT PATCH` |
| **Data PR workflow** | Ad-hoc SQL directly on production | `CREATE BRANCH` → `DIFF` → 3-way `MERGE` → conflict-checked `PUSH BRANCH` |
| **High-speed analytics** | Hammer production DB with `GROUP BY` | `FREEZE TABLE` snapshots hot tables into local columnar storage |

- **Zero-copy CoW branching & time travel**: O(1) branches, commit DAG, `RESET BRANCH`, `VACUUM BRANCHES`, and cross-branch SQL via `AT (BRANCH => ...)` / `AT (COMMIT => ...)`.
- **Multi-engine federation**: Mount **Apache Iceberg v1/v2** (local, REST, HTTPS/OAuth2), **PostgreSQL**, and **MySQL 8.0** in one `.graft` file and join across engines and branches.
- **Safe Data PRs**: O(|Delta|) `DIFF`, LCA 3-way `MERGE` (`abort`/`ours`/`theirs`), OCC `EXPORT PATCH`, and atomic `PUSH BRANCH`.
- **Drop-in interfaces**: Interactive CLI (`graft`), in-process Python/Arrow SDK (`graftdb`), PG/MySQL wire proxies (`graft serve`), and built-in native MCP server (`graft mcp`).

---

## 30-Second Quickstart (Local Apache Iceberg)

No external database server required—only `graft` and Python 3:

```bash
python scripts/graft/seed_demo.py --iceberg-only
graft --mount "iceberg://./demo_iceberg?schema=retail" --store demo.graft
```

```sql
graft [main]> CREATE BRANCH exp_pricing;
graft [main]> USE BRANCH exp_pricing;

-- Isolated DML & DDL: zero writes to demo_iceberg
graft [exp_pricing]> UPDATE products SET price = 99.0 WHERE id = 1;
graft [exp_pricing]> DELETE FROM products WHERE id = 6;
graft [exp_pricing]> INSERT INTO products VALUES (9, 'Standing Desk Pro', 'office', 549.0, 10);
graft [exp_pricing]> ALTER TABLE products ADD COLUMN discount DOUBLE DEFAULT 0.1;
graft [exp_pricing]> COMMIT BRANCH 'pricing experiment';

-- Delta-only DIFF & cross-branch time-travel JOIN
graft [exp_pricing]> SELECT diff_type, pk_key, to_row FROM DIFF('main', 'exp_pricing', 'products');
graft [exp_pricing]> SELECT e.id, m.price AS old_price, e.price AS new_price
                     FROM products e JOIN products m AT (BRANCH => 'main') ON e.id = m.id
                     WHERE e.price <> m.price;

-- Auditable SQL patch (or PUSH BRANCH back as a new Iceberg snapshot)
graft [exp_pricing]> EXPORT PATCH FROM main TO exp_pricing TABLE products;
```

---

## Using Graft

### In-Process Python + Arrow SDK (`graftdb`)

Zero-copy Arrow PyCapsule reads & write-back for **Polars** (no PyArrow required), **PyArrow**, and **Pandas**:

```python
import graftdb

with graftdb.connect("./demo.graft", mount="iceberg://./demo_iceberg?schema=retail") as db:
    df = db.sql("SELECT * FROM products").pl()
    with db.branch("exp_pricing", create=True) as exp:
        exp.upsert("products", df.with_columns(price=df["price"] * 0.9), keys=["id"])
        exp.commit("10% discount experiment")
        print(exp.diff("main", "exp_pricing", "products").pl())
```

See [docs/python-sdk.md](docs/python-sdk.md) for installation, streaming `.batches()`, multi-branch concurrency, and quant workflows.

### Wire Proxies (`psql`, `psycopg`, `mysql`, `pymysql`)

```bash
# PostgreSQL Wire v3 — pin sessions via `-c branch=<name>`
graft serve --protocol pg --mount "postgres://postgres:graft@127.0.0.1:5432/demo?schema=crm" --store demo.graft --listen 127.0.0.1:5433
psql "postgres://postgres@127.0.0.1:5433/demo?options=-c%20branch%3Dq4_sim"

# MySQL Wire v10 — pin sessions via `db/branch` or `db@branch`
graft serve --protocol mysql --mount "mysql://root:graft@127.0.0.1:3307/inventory" --store demo.graft --listen 127.0.0.1:3308
mysql -h 127.0.0.1 -P 3308 -u root "inventory/q4_sim"
```

For multi-engine federation (`docker compose up -d && python scripts/graft/seed_demo.py`), Python driver examples, TLS, and auth tokens, see [docs/wire-proxies-and-security.md](docs/wire-proxies-and-security.md).

### Native AI Agent MCP Server (`graft mcp`)

Built directly into the `graft` binary (zero Python deps, warm caches, `--sandbox` by default), supporting **Stdio** and **Streamable HTTP** (`--transport stdio|http`) with 11 tools (`graft_query`, `graft_schema`, `graft_diff`, `graft_merge`, `graft_dry_run_push`, and more):

```json
{
  "mcpServers": {
    "graft": {
      "command": "graft",
      "args": ["mcp", "--store", "./agent_sandbox.graft"],
      "env": { "GRAFT_MOUNT_URI": "iceberg://./demo_iceberg?schema=retail" }
    }
  }
}
```

```bash
# Or run as a Streamable HTTP MCP server
graft mcp --transport http --listen 127.0.0.1:8080 --auth-token "$GRAFT_AUTH_TOKEN" --store ./agent_sandbox.graft
```

---

## SQL Reference

| Category | Key Statements |
| :--- | :--- |
| **Mount & Freeze** | `MOUNT '<uri>' [SCHEMA '<name>']` · `SHOW MOUNTED TABLES` · `SELECT * FROM set_table_key('<tbl>', '<cols>')` · `FREEZE TABLE <tbl>` |
| **Branching** | `CREATE BRANCH <name> [FROM <ref>]` · `USE BRANCH <name>` · `COMMIT BRANCH ['<msg>']` · `RESET BRANCH <name> TO COMMIT <id>` · `DROP BRANCH <name>` · `SHOW BRANCHES` · `SHOW BRANCH LOG [<ref>]` · `VACUUM BRANCHES` |
| **Time Travel** | `SELECT ... FROM <tbl> [alias] AT (BRANCH => '<ref>')` · `AT (COMMIT => <id>)` |
| **Diff & Merge** | `SELECT * FROM DIFF('<from>', '<to>' [, '<tbl>'])` · `MERGE BRANCH <src> [WITH STRATEGY '<abort\|ours\|theirs>']` · `SELECT * FROM merge_conflicts()` |
| **Write-Back** | `EXPORT PATCH FROM <base> TO <target> [TABLE '<tbl>']` · `PUSH BRANCH <ref> [TO '<uri>'] [TABLE '<tbl>']` |

---

## Quick Build & Documentation

```bash
cmake --preset reldebug                          # Windows: windows-reldebug (MSVC prompt)
cmake --build build/reldebug --target graft unittest
./build/reldebug/graft --version
```

- **Status (`v0.1-alpha`)**: Ready for local dev, migration dry-runs, quant/data experiments, and AI sandboxes; not yet recommended for unsupervised production write-back. Full GUI catalog reflection (DBeaver/DataGrip/pgAdmin) and CDC sync are planned for `v0.2`.
- **Docs**: [Architecture](docs/architecture.md) · [CoW Branching Kernel](docs/cow-branching-kernel.md) · [Overlay & Engines](docs/overlay-and-engines.md) · [Python SDK](docs/python-sdk.md) · [Wire Proxies, Security & Benchmarks](docs/wire-proxies-and-security.md) · [Contributing](CONTRIBUTING.md)

Built on [DuckDB 2.0 LTS (`v2.0-cyanoptera`)](https://github.com/duckdb/duckdb) · Released under the [MIT License](LICENSE).
