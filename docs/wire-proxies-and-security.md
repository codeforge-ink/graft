# Wire Proxies, Concurrency, Security, MCP & Developer Guide

This document covers Graft's wire-protocol proxy servers, multi-session concurrency model, TLS transport, security architecture, MCP server internals, and developer build/test/benchmark workflows.

## Wire Proxy Architecture (`src/branch/server/`)

### Shared Server Runtime (`GraftWireServerBase`)

Both PostgreSQL and MySQL wire servers inherit from `GraftWireServerBase` (`src/branch/server/graft_server_base.cpp`):

- **Accept loop & lifecycle**: Binds IPv4/IPv6 via `TcpSocket::Listen` (supporting ephemeral port `0` for tests), spawns one worker thread per client connection, and reaps finished workers.
- **Resource bounds**: Enforces `max_connections = 64` and `max_message_bytes = 64 MiB` by default (`GraftServerConfig`) to guard against memory exhaustion and connection floods.
- **Graceful shutdown**: Each worker registers its socket through an RAII `ActiveClientGuard`. `Stop()` flips `running = false`, wakes the accept loop and all active client sockets via `TcpSocket::ShutdownFd`, and joins every thread before returning.

### Multi-Session Branch Concurrency (`GraftSessionRunner`)

DuckDB's storage file tracks one active writable branch at a time, while multiple wire clients can simultaneously connect to different branches. `GraftSessionRunner` (`src/branch/server/session_runner.cpp`) bridges this cleanly using a `std::shared_mutex`:

- **Session pinning**: Each `GraftSessionState` owns its own DuckDB `Connection` and records its pinned `session_branch`.
- **Concurrent reads on the active branch**: Read-only queries targeting the already-active branch acquire a **shared lock**, allowing parallel client execution without contention.
- **Exclusive branch switches & mutations**: When a session targets a different branch (or executes a statement matching `IsMutatingSqlKeyword` / branch-state operations), `GraftSessionRunner` acquires an **exclusive lock**, switches the active branch via `EnsureSessionBranchActive` if needed, executes the statement, and propagates `--sandbox` configuration to the session connection.

### PostgreSQL Wire v3 Proxy (`pg_wire_server.cpp`)

- **Branch routing**: Clients pin their session branch at connect time via standard PG startup options (`options=-c branch=<name>`), or switch mid-session with `USE BRANCH <name>`.
- **Protocols**: Supports both **Simple Query** (`'Q'`) and **Extended Query** (`Parse` `'P'`, `Bind` `'B'`, `Describe` `'D'`, `Execute` `'E'`, `Sync` `'S'`, `Close` `'C'`) with prepared statement caching (`ParsedPreparedStmt`) and named portals (`BoundPortal`), supporting `psql` and Python `psycopg` v3.
- **Compatibility & error mapping**: Handles PG `SSLRequest` / `CancelRequest` preambles, emits standard `ParameterStatus` / `ReadyForQuery` (`'I'` / `'T'` / `'E'`) frames, maps DuckDB exception types to standard PostgreSQL `SQLSTATE` codes (`23505`, `42P01`, `42601`, `40001`, `42703`, `22P02`, `42501`), and compares auth tokens in constant time (`ConstantTimeEquals`).

### MySQL 8.0 Wire v10 Proxy (`mysql_wire_server.cpp`)

- **Handshake & auth**: Emits a MySQL `HandshakeV10` greeting with a 20-byte printable ASCII scramble (`[0x21..0x7E]`) and authenticates `HandshakeResponse41` clients using `mysql_native_password` verification against `--auth-token` when enabled.
- **Branch routing**: Parses branch suffixes directly from the connection database name (`db/branch` or `db@branch`) as well as `USE` / `USE BRANCH`.
- **Commands & encoding**: Implemented across `mysql_wire_server.cpp`, `mysql_wire_codec_server.cpp`, and `mysql_wire_result_encoder.cpp`, supporting text queries (`COM_QUERY`), prepared statements (`COM_STMT_PREPARE`, `COM_STMT_EXECUTE`, `COM_STMT_CLOSE`, `COM_STMT_RESET`) with binary result encoding, `CLIENT_DEPRECATE_EOF`, and client compatibility queries for `mysql` CLI, `pymysql`, and `mysql-connector-python`.

### Cross-Platform Transport & TLS (`src/branch/net/tcp_socket.cpp`)

`TcpSocket` provides a unified RAII TCP + TLS layer used by upstream PG/MySQL/Iceberg-HTTPS clients and wire servers:

- **Linux & macOS**: Links against **OpenSSL 3** (`libssl` / `libcrypto`).
- **Windows**: Uses native **Windows SChannel** (zero external OpenSSL dependency on Windows).
- Supports client TLS upgrades (`StartTls` with configurable `verify_peer` / `verify_hostname` mapped from `sslmode=disable|require|verify-ca|verify-full`) and server TLS upgrades (`AcceptTls` with cert/key files or ephemeral self-signed certs).

## Security Architecture

### Wire Authentication & Loopback Binding Guard

- `--auth-token <token>`, `--auth-token-file <path>`, or `GRAFT_AUTH_TOKEN` enables authentication on `graft serve` connections.
- Binding `--listen` to any non-loopback interface (`!TcpSocket::IsLoopbackHost(host)`) **refuses to start** without an authentication token unless `--allow-unauthenticated` is explicitly passed.
- `--mount-file <path>` and `GRAFT_MOUNT_URI` allow passing upstream connection URIs without exposing passwords in process `argv`.

### `--sandbox` Mode

When `--sandbox` is enabled (in CLI, `graft serve`, or by default in `graft mcp`), Graft locks down every session:

- Sets DuckDB `enable_external_access = false` and `lock_configuration = true`.
- Blocks `MOUNT`, `PUSH BRANCH`, `COPY ... TO`, and `EXPORT DATABASE` at execution/binding guardrails.
- Permits read-only scans of **already-mounted** Iceberg tables and full local CoW DML/DDL/branching/diff/merge/export-patch workflows.

### Credential Redaction & Encrypted Sidecar (`GraftCredentialCache`)

Graft never persists cleartext upstream passwords or OAuth tokens into DuckDB catalog tags or `SHOW MOUNTED TABLES` output:

- Catalog `graft_conn` tags store only the **redacted URI** (`UpstreamConnectionParams::ToRedactedString()`).
- Full URIs are kept in `GraftCredentialCache` (a per-`DatabaseInstance` `ObjectCacheEntry`) and persisted to a sibling `<store>.graft_creds` sidecar file created with **`0600`** permissions (`_S_IREAD | _S_IWRITE` on Windows).
- The sidecar uses magic `GCRED01\0` and encrypts the JSON URI map with **AES-256-GCM** (12-byte random nonce, 16-byte authentication tag via mbedTLS).

### Strict Input Parsing

Numeric wire/config/metadata parsing in `src/branch/**` avoids `std::stoi`/`stoll`/`stod` in favor of `SafeParseInt64`, `SafeParseInt32`, `SafeParseUint32`, `SafeParseUint16`, and `SafeParseDouble` (using `std::from_chars` / strict bounds checks that throw `InvalidInputException`).

## Native AI Agent MCP Server Internals (`graft mcp`)

Graft embeds an in-process Model Context Protocol (MCP) server directly in `src/branch/server/mcp_server.cpp` and `src/branch/server/mcp_http_server.cpp`, launched via `graft mcp`:

- **Zero cold-start persistent runtime (`GraftMcpEngine`)**: Runs inside the single `graft` process and executes all tools through `GraftSessionRunner`, reusing the open `.graft` store, `UpstreamConnectionPool`, Iceberg `ObjectCache`, and per-session `GraftContextDiagnosticsState` (so `graft_merge_conflicts` persists seamlessly after `graft_merge`).
- **Dual transports**:
  - **Stdio (`--transport stdio`, default)**: Line-delimited JSON-RPC 2.0 on `stdin`/`stdout` (single persistent session, all diagnostic logs directed to `stderr`, never polluting `stdout`).
  - **Streamable HTTP (`--transport http`, MCP `2025-03-26`)**: Built on `GraftWireServerBase`, serving `POST /mcp` (JSON and `text/event-stream` SSE responses, `202 Accepted` for notifications, JSON-RPC batch arrays, `Content-Length` & `Transfer-Encoding: chunked`), `DELETE /mcp` session termination, `GET /health`, stateful `Mcp-Session-Id` tracking with bounded LRU eviction, constant-time `Authorization: Bearer` checks, non-loopback bind guard, and `Origin` DNS-rebinding protection.
- **Default sandbox**: `--sandbox` is enabled automatically in `graft mcp` (use `--no-sandbox` to disable). `graft_dry_run_push` runs strictly read-only OCC preflight checks against already-mounted upstreams (zero upstream writes) while blocking arbitrary `target_uri` overrides in sandbox mode.
- **Exposed tools (11)**:
  - `graft_list_branches` — lists all CoW branches and HEAD commits.
  - `graft_create_branch` — creates an O(1) branch from the active or specified parent branch.
  - `graft_query` — executes SQL (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `ALTER TABLE`) inside a chosen branch with zero upstream writes.
  - `graft_schema` — inspects tables, columns, primary keys, and redacted mount metadata on any branch without scanning upstream rows.
  - `graft_branch_log` — inspects the Commit DAG history of a branch with optional `limit`.
  - `graft_reset_branch` — rewinds a branch HEAD pointer to an earlier commit ID.
  - `graft_diff` — runs fast delta-only `DIFF` between two branches/commits.
  - `graft_export_patch` — exports an OCC-guarded SQL patch for human review.
  - `graft_merge` — runs LCA-based 3-way merge (`abort` / `ours` / `theirs`).
  - `graft_merge_conflicts` — inspects unresolved or auto-resolved 3-way conflicts recorded by the last `graft_merge` in the session.
  - `graft_dry_run_push` — runs a read-only OCC drift preflight check against live upstream PostgreSQL, MySQL, or Apache Iceberg (0 upstream writes).

---

## Building, Testing, and Benchmarks

### Prerequisites

- **macOS (Apple Silicon & Intel)**: Xcode Command Line Tools + Homebrew Ninja & OpenSSL 3 (`brew install ninja openssl@3`; CMake auto-detects Homebrew OpenSSL 3 for TLS).
- **Linux (Ubuntu / Debian)**: `g++` or `clang++`, `cmake >= 3.25`, `ninja-build`, `libssl-dev`, `pkg-config`.
- **Windows**: Visual Studio 2022 Build Tools (x64 Native Tools Command Prompt), `cmake >= 3.25`, `ninja` (`pip install ninja`). Uses native Windows SChannel for TLS.

### Building `graft` & `unittest`

Using `CMakePresets.json`:

```bash
# Linux & macOS
cmake --preset reldebug
cmake --build build/reldebug --target graft unittest

# Windows (inside MSVC x64 Native Tools prompt)
cmake --preset windows-reldebug
cmake --build build/reldebug --target graft unittest
```

Or invoking CMake directly:

```bash
cmake -B build/reldebug -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBUILD_UNITTESTS=ON -DBUILD_SHELL=ON
cmake --build build/reldebug --target graft unittest
```

Verify the binary:

```bash
./build/reldebug/graft --version
```

### Test Suites

```bash
# Graft SQL branch tests (sqllogictest)
./build/reldebug/test/unittest "test/sql/branch/*"

# Graft C++ API suites (Catch2)
./build/reldebug/test/unittest "[pg_overlay]"
./build/reldebug/test/unittest "[pg_diff_merge_push]"
./build/reldebug/test/unittest "[graft_pg_server]"
./build/reldebug/test/unittest "[mysql_overlay]"
./build/reldebug/test/unittest "[mysql_diff_merge_push]"
./build/reldebug/test/unittest "[graft_mysql_server]"
./build/reldebug/test/unittest "[iceberg_overlay]"
./build/reldebug/test/unittest "[iceberg_diff_merge_push]"
./build/reldebug/test/unittest "[graft_perf]"
./build/reldebug/test/unittest "[graft_concurrency]"
./build/reldebug/test/unittest "[graft_tls]"
./build/reldebug/test/unittest "[graft_mcp]"

# Core DuckDB regression smoke check (storage WAL, catalog, alter)
./build/reldebug/test/unittest "test/sql/storage/wal/*,test/sql/catalog/*,test/sql/alter/*"

# Python end-to-end integration tests
python scripts/graft/test_iceberg_integration.py
python scripts/graft/test_mysql_integration.py
python scripts/graft/test_mcp_and_cli.py
```

### Reproducible Benchmarks

Benchmark scripts live in `scripts/graft/`:

- **`scripts/graft/benchmark_graft.py`**: Benchmarks 50,000-row PostgreSQL `MOUNT`, 20× `CREATE BRANCH`, `USE BRANCH`, `DIFF`, `FREEZE TABLE`, and compares Live PG Overlay `GROUP BY` vs. Frozen DuckDB `GROUP BY` with equal warmup and 5 timed runs for both paths.
- **`scripts/graft/benchmark_graft_perf.py`**: Benchmarks 8-table 3-engine cross-branch `JOIN`, warm pooled PG/MySQL scans, and 1,000,000-row Apache Iceberg v2 Merge-on-Read (empty delta, 2,000-row DML delta, `DIFF`, and cross-branch 1M `JOIN`).
