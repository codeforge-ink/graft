# Upstream Overlay Engine, Connectors & Data PRs

Graft overlays live external tables from **Apache Iceberg v1/v2**, **PostgreSQL**, and **MySQL 8.0** directly into DuckDB's catalog without copying rows up front and without ever mutating the upstream source during branch exploration.

## Catalog Metadata & Delta Log Schema (`__graft`)

When `MOUNT '<uri>' [SCHEMA '<name>']` runs (`src/branch/pg_overlay/pg_overlay_manager.cpp`):

1. Graft introspects the upstream schema, column types, and primary keys (or Iceberg `identifier-field-ids`). **Zero table rows are copied.**
2. For each discovered table `T`, Graft creates:
   - A catalog table entry `main.T` with matching DuckDB column definitions and key-value catalog tags (`PgOverlayTagKeys`):
     - `graft_overlay` (`"true"`), `graft_frozen` (`"false"` / `"true"`)
     - `graft_engine` (`postgres` / `mysql` / `iceberg`), `graft_conn` (redacted URI — secrets stay in `GraftCredentialCache`), `graft_schema`, `graft_table`
     - `graft_pk` (PK column list), `graft_cols` (original upstream column list), `graft_native_types` (parallel lower-case upstream type names used for pushdown safety)
     - Iceberg-specific tags: `graft_iceberg_loc`, `graft_iceberg_meta_loc`, `graft_iceberg_snapshot_id`, `graft_iceberg_schema_id`, `graft_iceberg_ref`
   - An append-only local CoW delta log table `__graft.__delta_<T>` storing `(seq, pk_key, op, base_row_hash, row_json, base_row_json)`.
3. Legacy `__pgbranch` schemas and `pgbranch_*` catalog tags are recognized automatically for backward compatibility.
4. For upstream tables without declared primary keys (common in Iceberg), `SELECT * FROM set_table_key('tbl', 'col1,col2')` updates `graft_pk` so DML, `DIFF`, `MERGE`, and `PUSH BRANCH` can identify rows deterministically.

Because `__graft.__delta_<T>` and the catalog tags on `main.T` are ordinary DuckDB CoW tables/metadata, branching (`CREATE BRANCH`), schema evolution (`ALTER TABLE`), and time travel (`AT (BRANCH => ...)`) isolate both schema changes and row deltas automatically per branch.

## Engine Abstraction & Connection Pooling

### `UpstreamClient` & `UpstreamDialect`

Defined in `src/include/duckdb/branch/upstream/upstream_client.hpp`:

- **`UpstreamDialect`** encapsulates engine-specific identifier quoting, table qualification, SQL literal formatting, DuckDB-to-upstream type mapping, wire value parsing, `ALTER TABLE ADD COLUMN` DDL generation, transaction semantics (`SupportsTransactionalDdl`, `SelectForUpdateSuffix`), and filter pushdown safety (`CanPushFilterOp`).
- **`UpstreamClient`** provides a uniform interface (`Connect`, `Query`, `IntrospectSchema`, `FetchTableRows`, `ColumnExists`) implemented by Graft's zero-dependency **PostgreSQL Wire v3** client (`src/branch/pg_wire/`) and **MySQL 8.0 Wire v10** client (`src/branch/mysql_wire/`). Clients never reconnect implicitly mid-transaction so broken transactions always surface cleanly.
- **`OverlayValueCodec`** canonically encodes values into JSON strings for delta storage and PK keys across all engines.

### `UpstreamConnectionPool`

Defined in `src/include/duckdb/branch/upstream/upstream_pool.hpp`, Graft maintains a per-`DatabaseInstance` connection pool for PostgreSQL and MySQL upstreams:

- **Bounds**: `MAX_IDLE_PER_KEY = 4`, `MAX_TOTAL_IDLE = 32`, `IDLE_TTL_SECONDS = 60`.
- **Liveness**: Connections idle for more than `LIVENESS_PROBE_THRESHOLD_SECONDS = 5` are verified before reuse; dirty or broken sockets are discarded via RAII `PooledUpstreamClient`.
- **Safe read retry**: `UpstreamConnectionPool::ExecuteReadOnly` retries **once** on a fresh connection only if a reused socket fails with `IOException` and is no longer connected.

## Vectorized Merge-on-Read Scan (`pg_overlay_scan.cpp`)

Live overlay scans combine upstream data with the active branch's delta log without mutating upstream:

1. **Dialect-Safe Predicate & Projection Pushdown**
   - Only requested columns (plus PK columns when deltas exist or when DML requires row identity) are fetched.
   - DuckDB `TableFilterSet` filters are translated into upstream `WHERE` clauses only when `dialect.CanPushFilterOp(col_type, native_type, expr_type)` guarantees identical semantics (preventing false row drops on mismatched types such as JSON, unsigned integers, or MySQL `YEAR`).
2. **Columnar Batching & Vectorized Delta Masking**
   - Upstream results (or zero-copy cached Iceberg `ColumnDataCollection`s) are scanned in `STANDARD_VECTOR_SIZE` batches.
   - If `__graft.__delta_<T>` is empty, upstream chunks pass straight through with minimal overhead.
   - When deltas exist, `DeltaPkMask` builds a typed fast-path lookup set (`INT64`, `UINT64`, `VARCHAR`, or composite `GENERAL` fallback) over modified/deleted PKs, masking out overridden upstream rows via a `SelectionVector` using DuckDB's modern `Vector::Values<T>()` / `FlatVector::Writer<T>()` API.
   - Non-deleted `INSERT` and `UPDATE` rows from the branch's delta map are then emitted (applying local DuckDB filters and filling default values for columns added via local `ALTER TABLE`).

## DML Interception & `FREEZE TABLE`

### Zero-Write DML Interception (`pg_overlay_dml.cpp`)

`INSERT`, `UPDATE`, and `DELETE` against a live overlay table are intercepted at binding/execution time:

- During `UPDATE` and `DELETE` scans, `PgOverlayScan` registers each emitted row's PK, origin (`came_from_pg`), SHA-256 `base_row_hash`, and pre-image values in `PgOverlayContextState` (a mutex-protected per-`ClientContext` registry that auto-clears in `QueryEnd()`), emitting a synthetic `row_t`.
- The DML sink looks up the synthetic `row_t`, computes the updated row JSON (preserving `orig_base_hash` and `orig_base_json` from the first touch of an upstream row), and buffers `PendingDeltaRow` records.
- Deltas are flushed in `STANDARD_VECTOR_SIZE` chunks directly into `__graft.__delta_<T>` inside the caller's active DuckDB transaction via `LocalAppend`.

### `FREEZE TABLE`

`FREEZE TABLE <tbl>` materializes the current merged view (upstream rows + local branch deltas) into `main.<tbl>`'s native DuckDB columnar CoW storage, marks `graft_frozen = "true"`, and clears the live overlay scan path for that branch. Subsequent analytical queries run purely against local DuckDB columnar storage while other branches can remain live overlays.

## Native Apache Iceberg v1/v2 Engine (`src/branch/iceberg/`)

Graft includes a zero-dependency native Apache Iceberg v1/v2 engine supporting local filesystem tables/warehouses (`iceberg://`), Iceberg REST Catalogs (`iceberg+rest://`), and HTTPS/OAuth2 endpoints (`iceberg+https://`):

- **Avro OCF Codec (`avro_ocf.cpp`)**: Built-in reader and writer for Iceberg manifest lists and manifest files (`Obj\x01`), supporting `null`, `deflate` (`miniz`), and `zstd` codecs with a 256 MiB per-block safety bound.
- **Metadata & Manifest Pruning (`iceberg_metadata.cpp`, `iceberg_scan_engine.cpp`)**: Parses Iceberg v1/v2 JSON metadata, resolves snapshots/refs (`?snapshot=`, `?ref=`), and evaluates DuckDB `TableFilterSet` bounds against manifest `lower_bounds`/`upper_bounds` to skip non-matching Parquet data files.
- **Parquet `field_id` Schema Evolution**: Inspects Parquet top-level field IDs (cached in DuckDB's `ObjectCache` as `IcebergParquetSchemaCacheEntry`, validated by file size + mtime) so renamed, reordered, or newly added columns resolve accurately by Iceberg `field_id`.
- **v2 Position & Equality Deletes**: Applies Iceberg v2 Position Delete files (using cross-platform canonicalized path keys) and Equality Delete files during snapshot scanning, reporting scan counters via `IcebergScanStats`.
- **Zero-Copy Snapshot Cache**: Caches scanned snapshot `ColumnDataCollection`s in `ObjectCache` (`IcebergSnapshotDataCacheEntry`) guarded by per-key `IcebergSnapshotGateEntry` mutexes, enabling zero-copy multi-branch joins and repeated Merge-on-Read scans.
- **Atomic OCC Commit Writer (`iceberg_commit_writer.cpp`)**: Writes new Parquet data/delete files, Avro manifests, manifest lists, and metadata JSON. Commits atomically via:
  - **Local filesystem**: Cross-platform exclusive file lock (`.graft-commit.lock` using `LockFileEx` on Windows and `flock` on POSIX) plus base-snapshot OCC validation.
  - **Iceberg REST Catalog**: Standard REST commit endpoint with snapshot requirements (`assert-ref-snapshot-id`) and OAuth2 bearer authentication.

## Fast `DIFF`, LCA 3-Way `MERGE`, `EXPORT PATCH` & `PUSH BRANCH`

Implemented in `src/branch/branch_diff_merge.cpp`:

### Delta-Only `DIFF(from, to [, table])`

- Resolves `from` and `to` (branch names, commit IDs, or `HEAD`) to their live or cached snapshot `DuckCatalog`s.
- For live overlay tables, reads only `__graft.__delta_<T>` from both catalogs and compares net per-PK states (`ADDED`, `MODIFIED`, `DELETED`) in **O(|Delta|) time** without scanning untouched upstream rows or base Parquet files.
- For frozen/native DuckDB tables, compares materialized table snapshots directly.

### LCA 3-Way `MERGE BRANCH`

1. Computes `lca_commit_id = BranchManager::FindLCA(target_head, source_head)` on the Commit DAG.
2. Compares per-PK states across `LCA`, `ours` (active branch), and `theirs` (source branch).
3. Non-overlapping changes apply cleanly; when both sides modify or delete the same PK differently, Graft handles conflicts according to `WITH STRATEGY '<abort|ours|theirs>'`:
   - `abort` (default): Records all `BranchMergeConflict` entries in per-context `GraftContextDiagnosticsState` (inspectable via `SELECT * FROM merge_conflicts()`) and leaves the active branch unmodified.
   - `ours` / `theirs`: Resolves conflicts automatically, applies changes, and seals a **2-parent merge commit** (`CommitMerge`).

### OCC-Guarded `EXPORT PATCH` & Atomic `PUSH BRANCH`

- **`EXPORT PATCH`**: Compiles schema additions (`ALTER TABLE ... ADD COLUMN`) and row-level DML (`INSERT`, `UPDATE`, `DELETE`) into dialect-specific SQL wrapped in a transaction. `UPDATE` and `DELETE` statements embed OCC predicates checking original column values from `orig_base_json` so concurrent upstream edits are caught before applying.
- **`PUSH BRANCH`**:
  - **PostgreSQL & MySQL**: Opens a dedicated transaction (`BEGIN` / `START TRANSACTION`), re-reads live upstream rows for every modified/deleted PK with `SELECT ... FOR UPDATE`, recomputes SHA-256 hashes against `orig_base_hash`, and aborts + rolls back immediately if any upstream row drifted since branching. DDL additions and DML changes are applied atomically.
  - **Apache Iceberg**: Invokes `IcebergCatalogClient::CommitChanges` with `base_snapshot_id` OCC checks and writes a new Iceberg snapshot (data files, delete files, manifests, and evolved schema if columns were added).
