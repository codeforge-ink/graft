# Graft Security Policy

## Upstream Attribution & Foundation

Graft (`codeforge-ink/graft`) is built on top of **DuckDB 2.0 LTS (`v2.0-cyanoptera`)**. It inherits DuckDB's core embedded-engine execution and storage security model (see [Securing DuckDB](https://duckdb.org/docs/current/operations_manual/securing_duckdb/overview)) while adding Copy-on-Write branching, upstream overlay adapters, wire-protocol proxy servers, and an MCP agent server.

## Graft Threat Model & Security Boundaries

### 1. Wire-Protocol Proxy (`graft serve`)
- **Authentication & Bind Guard**: When exposing `graft serve` on a non-loopback address (`--listen 0.0.0.0:...` or any non-loopback host), Graft requires authentication (`--auth-token`, `--auth-token-file`, or `GRAFT_AUTH_TOKEN`) and refuses to start unauthenticated unless `--allow-unauthenticated` is explicitly passed.
- **Protocol Bounds & DoS Protections**: PostgreSQL Wire v3 (`RecvPgMessage`) and MySQL Wire v10 (`RecvMysqlPacket`) enforce strict maximum message/packet size caps (default `64 MiB`, configurable up to `256 MiB` for PG) and bounded concurrent connection limits (`max_connections`, default `64`).
- **Sandbox Mode (`--sandbox`)**: Enabling `--sandbox` locks DuckDB external access (`enable_external_access = false`, `lock_configuration = true`), restricts `FILE` access to canonicalized directories of already-mounted local Iceberg tables, and blocks `MOUNT`, `PUSH BRANCH`, `COPY ... TO`, and `EXPORT DATABASE` so untrusted SQL clients or agents cannot exfiltrate local files or mutate upstream systems.
- **Transport Security**: Use TLS (`?sslmode=require` / `verify-full` for PostgreSQL/MySQL, `iceberg+https://` for Iceberg REST) or SSH/mTLS tunnels when connecting to remote upstream databases or catalogs.

### 2. Upstream Database Credentials
- **Redaction**: Upstream passwords, OAuth2 secrets, and bearer tokens are stripped from catalog `tags` and `SHOW MOUNTED TABLES` output (`ToRedactedString()`).
- **Local Credential Sidecar (`.graft_creds`)**: For persistent `.graft` stores, full upstream credentials may be cached locally in an owner-only (`0600`) sidecar file (`<store>.graft_creds`), which is excluded from git via `.gitignore` (`*.graft_creds`). Never commit `.graft_creds` files or expose them to untrusted local users.
- **CLI / Env Passing**: Prefer `GRAFT_MOUNT_URI`, `--mount-file`, or `GRAFT_AUTH_TOKEN` over passing raw secrets on command-line arguments in multi-user environments.

### 3. Native AI Agent MCP Server (`graft mcp`)
- `graft mcp` defaults to `--sandbox` mode (disabling `MOUNT`, `PUSH BRANCH`, `COPY TO`, `EXPORT DATABASE`, and custom `target_uri` overrides in `graft_dry_run_push`) unless `--no-sandbox` is explicitly passed by the operator.
- When running Streamable HTTP (`graft mcp --transport http`), binding to a non-loopback host refuses to start without `--auth-token` / `--auth-token-file` / `GRAFT_AUTH_TOKEN` (unless `--allow-unauthenticated` is explicitly passed), and unauthenticated loopback servers reject non-loopback `Origin` headers to defend against DNS rebinding.
- Running an LLM agent against an unsandboxed store or with `--no-sandbox` grants the agent the host user's SQL and network privileges. Always run untrusted agent workloads in `--sandbox` mode and inside an OS container/VM when stronger isolation is required.

### 4. `.graft` Store Files & Data Files
- A `.graft` database file is a DuckDB single-file CoW database that can contain stored SQL objects (views, macros, triggers) and mounted table definitions. Opening or attaching an untrusted `.graft` file is equivalent to executing untrusted SQL in the host process. Do not open `.graft` or `.graft_creds` files from untrusted sources.
- Format readers (Parquet, Avro OCF, Iceberg metadata, CSV, JSON) assume well-formed metadata from trusted writers; however, memory corruption, out-of-bounds reads/writes, or credential leakage triggered by column values or wire-protocol framing from a well-formed peer are in scope.

### 5. SQL Execution Boundary
- Outside `--sandbox`, SQL is executable code capable of reading/writing local files and opening network connections. Untrusted SQL must always be run with `--sandbox` and/or OS-level isolation (container or VM).

### In Scope
- Memory safety bugs (out-of-bounds access, use-after-free, integer overflow in wire/Avro/Iceberg parsers)
- Authentication bypass or sandbox escape in `graft serve --sandbox` or `graft mcp`
- Credential leakage in `.graft` checkpoints, catalog tags, `SHOW MOUNTED TABLES`, logs, or error messages
- Missing or broken TLS / cryptographic verification when `sslmode=require` / `verify-ca` / `verify-full` or `iceberg+https://` is enabled

### Out of Scope
- Arbitrary local file/network access via SQL when `--sandbox` is disabled
- Crashes or resource exhaustion on deliberately corrupted `.graft` store files or malformed local config files
- Issues solely affecting unmodified upstream DuckDB extensions that are not part of Graft (please report upstream DuckDB core bugs appropriately after verifying whether they affect Graft)

## Reporting a Vulnerability

Please report security vulnerabilities privately using GitHub's security advisory form for Graft:
**[https://github.com/codeforge-ink/graft/security/advisories/new](https://github.com/codeforge-ink/graft/security/advisories/new)**

Please include:
1. Graft version (`graft --version`) and operating system / architecture
2. A clear description of the vulnerability and affected component (`graft`, `graft serve`, `graft mcp`, wire client, Iceberg/PG/MySQL overlay)
3. Minimal reproduction steps or proof-of-concept

We will acknowledge receipt, investigate the report, coordinate a fix and CVE if applicable, and disclose publicly only after a patched release is available.
