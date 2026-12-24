# Graft Architecture Overview

Graft is built in C++ on top of **DuckDB 2.0 LTS (`v2.0-cyanoptera`)**. It combines a single-file Copy-on-Write (CoW) branching storage kernel with an upstream Merge-on-Read overlay engine, native upstream connectors, first-class SQL grammar extensions, and drop-in wire-protocol proxy servers.

## High-Level System Diagram

```mermaid
flowchart TD
    subgraph Frontends["Drop-in Frontends"]
        CLI["graft CLI (PrettyCompact REPL & --json mode)"]
        WirePG["graft serve --protocol pg (PG Wire v3: psql / psycopg)"]
        WireMySQL["graft serve --protocol mysql (MySQL Wire v10: mysql / pymysql)"]
        MCP["graft mcp (Built-in Stdio & Streamable HTTP MCP Server)"]
    end

    subgraph Session["Multi-Session Branch Coordinator (src/branch/server/)"]
        Runner["GraftSessionRunner (shared_mutex branch pinning & sandbox guardrails)"]
    end

    subgraph SQL["First-Class Branch SQL (DuckDB 2.0 PEG Parser)"]
        PEG["MOUNT / SHOW MOUNTED TABLES / CREATE|USE|DROP|COMMIT|RESET|MERGE|PUSH BRANCH / DIFF / EXPORT PATCH / FREEZE TABLE / VACUUM BRANCHES / AT (BRANCH|COMMIT => ...)"]
    end

    subgraph Overlay["Upstream Overlay & Diff/Merge Engine (src/branch/pg_overlay/ + branch_diff_merge.cpp)"]
        Scan["Vectorized Merge-on-Read Scan (Pushdown + DeltaPkMask)"]
        DML["DML Interceptor (Zero upstream writes to __graft.__delta_*)"]
        DiffMerge["Fast O(|Delta|) DIFF, LCA 3-Way MERGE, OCC EXPORT PATCH & Atomic PUSH"]
    end

    subgraph Connectors["Native Upstream Connectors (src/branch/upstream/, pg_wire/, mysql_wire/, iceberg/)"]
        Pool["UpstreamConnectionPool (PG Wire v3 & MySQL Wire v10 clients + TLS)"]
        Iceberg["Native Apache Iceberg v1/v2 Engine (Avro OCF, REST/Local, Parquet field_id, v2 Deletes)"]
    end

    subgraph Kernel["Single-File CoW Branching Kernel (src/branch/ + DuckDB Storage)"]
        DAG["BranchSuperblock + 2-Parent Commit DAG + LRU Snapshot Catalog Cache"]
        Blocks["GRAFTCOW DatabaseHeader + Immutable Sealed MetadataBlocks + Mark-and-Sweep GC"]
    end

    Upstream[("Live Upstreams: Apache Iceberg v1/v2 · PostgreSQL · MySQL 8.0")]

    CLI --> PEG
    WirePG --> Runner
    WireMySQL --> Runner
    MCP --> Runner
    Runner --> PEG
    PEG --> Scan & DML & DiffMerge
    Scan --> Pool & Iceberg
    Pool -->|"Read-only SELECT (pushdown)"| Upstream
    Iceberg -->|"Manifest pruning + Parquet/Delete scan"| Upstream
    DiffMerge -.->|"Explicit PUSH BRANCH (TX / REST / OCC)"| Upstream
    DML & DiffMerge --> DAG --> Blocks
```

## End-to-End Request Lifecycle

1. **Ingress & Session Isolation**
   - Direct CLI invocations run against a local DuckDB `DatabaseInstance` backed by a persistent single-file store (default `./graft.db`).
   - Wire proxy connections (`graft serve`) are managed by `GraftWireServerBase` and scheduled through `GraftSessionRunner`, which pins each client session to a requested branch (via PG startup options `-c branch=...` or MySQL database syntax `db/branch` / `db@branch`).
   - AI Agent requests arrive via the built-in `graft mcp` subcommand (Stdio or Streamable HTTP `2025-03-26`), running in-process through `GraftMcpEngine` and `GraftSessionRunner` in `--sandbox` mode by default with persistent connection/cache reuse.
2. **Parsing & Planning**
   - Graft extends DuckDB 2.0's PEG parser (`src/parser/peg/grammar/statements/branch.gram`) with native branching, mounting, diff/merge, and push statements, as well as `AT (BRANCH => ...)` and `AT (COMMIT => ...)` table time-travel clauses.
   - During binding, live mounted tables are identified by catalog tags (`graft_overlay`). Reads bind to Graft's Merge-on-Read table function; `INSERT`, `UPDATE`, and `DELETE` bind to Graft's DML intercept operators.
3. **Execution (Zero Writes to Upstream)**
   - **Reads** push safe filter predicates and column projections to the upstream engine (or prune Iceberg manifests and scan Parquet files with v2 delete application), then merge upstream chunks with branch-local deltas (`__graft.__delta_<T>`) using vectorized `DeltaPkMask` filtering.
   - **Writes** never touch the upstream database or warehouse. Instead, they append canonicalized delta rows (including SHA-256 base-row hashes and JSON snapshots) into the active branch's local CoW storage.
4. **Branching, Diff, Merge & Write-Back**
   - `CREATE BRANCH` and `COMMIT BRANCH` seal immutable CoW metadata/data blocks and update the `BranchSuperblock` Commit DAG atomically inside the single store file.
   - `DIFF` compares only per-PK delta logs across two resolved catalogs (`O(|Delta|)` without scanning unchanged upstream rows).
   - `MERGE BRANCH` computes the Lowest Common Ancestor (LCA) in the Commit DAG, performs a PK-keyed 3-way merge, and seals a 2-parent merge commit.
   - `EXPORT PATCH`, read-only `dry_run_push_branch`, and `PUSH BRANCH` preflight, generate, or execute OCC-guarded changes against the upstream database or Iceberg catalog, verifying live base-row hashes or snapshot IDs before committing.

## Repository Module Map

| Path | Responsibility |
| :--- | :--- |
| `src/branch/branch_types.cpp`, `src/include/duckdb/branch/branch_types.hpp` | `BranchSuperblock`, `BranchRef`, `CommitEntry`, `GraftContextDiagnosticsState`, `GraftCredentialCache` (encrypted `.graft_creds` sidecar), and `SafeParse*` numeric parsers |
| `src/branch/branch_manager.cpp`, `src/include/duckdb/branch/branch_manager.hpp` | `BranchManager`: CoW checkpoint hooks, branch CRUD, LCA traversal, LRU read-only snapshot `DuckCatalog` cache, and Mark-and-Sweep GC |
| `src/branch/branch_functions.cpp` | SQL table functions (`SHOW BRANCHES`, `SHOW BRANCH LOG`, `VACUUM BRANCHES`, branch helpers) |
| `src/branch/branch_diff_merge.cpp` | Delta-only `DIFF`, LCA 3-way `MERGE`, `merge_conflicts()`, OCC `EXPORT PATCH`, read-only `dry_run_push_branch`, and atomic `PUSH BRANCH` |
| `src/branch/pg_overlay/` | Overlay catalog management (`MOUNT`, `FREEZE TABLE`, `set_table_key`, `SHOW MOUNTED TABLES`), vectorized Merge-on-Read scanner (`pg_overlay_scan.cpp`), and DML interceptor (`pg_overlay_dml.cpp`) |
| `src/branch/upstream/` | Engine-agnostic `UpstreamClient`, `UpstreamDialect`, `UpstreamFactory`, `OverlayValueCodec`, and `UpstreamConnectionPool` |
| `src/branch/pg_wire/` | Native zero-dependency PostgreSQL Wire v3 client & codec |
| `src/branch/mysql_wire/` | Native zero-dependency MySQL 8.0 Wire v10 client & codec |
| `src/branch/iceberg/` | Native Apache Iceberg v1/v2 engine: Avro OCF codec, URI/path resolution, Local & REST/HTTPS catalog client, metadata/manifest parser, Parquet scan engine with `field_id` evolution & v2 deletes, and atomic OCC commit writer |
| `src/branch/server/` | `GraftWireServerBase`, `GraftSessionRunner`, PostgreSQL Wire v3 server (`pg_wire_server.cpp`), MySQL 8.0 Wire v10 server (`mysql_wire_server.cpp`, codec & result encoder), and native MCP server (`mcp_server.cpp`, `mcp_http_server.cpp`) |
| `src/branch/net/` | Cross-platform RAII `TcpSocket` with OpenSSL 3 (POSIX) and native SChannel (Windows) TLS |
| `src/parser/peg/grammar/statements/branch.gram` | Native PEG grammar rules for Graft branch/mount/diff/merge/push SQL syntax |
| `src/storage/`, `src/include/duckdb/storage/storage_info.hpp` | `DatabaseHeader` `GRAFTCOW` magic, `branch_root_meta_block`, checkpoint integration, and block reclamation |
| `tools/graft/graft_main.cpp` | `graft` CLI shell (ClickHouse-style PrettyCompact output, `--json`, `--sandbox`, `graft serve`, `graft mcp`) |
| `scripts/graft/` | Demo seeders, end-to-end integration tests, and reproducible performance benchmarks |
| `test/sql/branch/`, `test/api/test_*` | Sqllogictest SQL suites and Catch2 C++ API test suites |

## Deep-Dive Documentation

- **[Single-File CoW Branching Kernel](cow-branching-kernel.md)** — On-disk `GRAFTCOW` header layout, `BranchSuperblock` & 2-parent Commit DAG, snapshot catalog LRU cache, time-travel, PEG grammar, and Mark-and-Sweep GC.
- **[Overlay Engine, Connectors & Data PRs](overlay-and-engines.md)** — `__graft` delta tables, vectorized Merge-on-Read, DML interception, connection pooling, native Apache Iceberg v1/v2 engine, `DIFF`, LCA 3-way `MERGE`, and OCC `EXPORT PATCH` / `PUSH BRANCH`.
- **[Wire Proxies, Security, MCP & Developer Guide](wire-proxies-and-security.md)** — PG Wire v3 & MySQL Wire v10 servers, multi-session branch concurrency, TLS transport, `--sandbox` & credential sidecar encryption, MCP server internals, building, testing, and benchmarks.
