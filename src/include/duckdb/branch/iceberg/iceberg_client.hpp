//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/iceberg/iceberg_client.hpp
//
// Apache Iceberg URI parser, local filesystem & REST Catalog client,
// Parquet data/delete scan engine (with field_id schema evolution and
// Position/Equality delete application), and atomic OCC commit writer.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/branch/iceberg/iceberg_types.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <functional>

namespace duckdb {

class ClientContext;
class Connection;

struct IcebergUri {
	bool is_rest = false;
	bool use_https = false;
	string scheme;
	string host;
	uint16_t port = 8181;
	string user;
	string password;
	string token;
	string prefix;
	string warehouse;
	//! Local filesystem path for iceberg:// URIs (normalized for the host OS).
	string local_path;
	//! Optional namespace/schema filter (?schema=... or ?namespace=...).
	string schema;
	//! Optional table name override (?table=...).
	string table;
	//! Optional pinned snapshot ID (?snapshot=...).
	int64_t snapshot_id = -1;
	//! Optional Iceberg branch or tag ref (?ref=...).
	string ref;
	//! Optional user-declared logical primary key columns (?key=col1,col2).
	vector<string> key_columns;
	//! Optional TLS verification mode (?sslmode=disable|require|verify-ca|verify-full).
	string sslmode;

	static bool IsIcebergScheme(const string &conn_str);
	static IcebergUri Parse(const string &conn_str);
	string ToRedactedString() const;
};

struct IcebergPathUtil {
	//! Converts a file:// URI or filesystem path into a host-native local path.
	static string UriToLocalPath(const string &uri_or_path);
	//! Converts a host-native local path into a normalized file:// URI for Iceberg metadata/manifests.
	static string LocalPathToFileUri(const string &local_path);
	//! Resolves a relative or absolute Iceberg entry path against the table location.
	static string ResolveToLocalPath(const string &table_location, const string &entry_path);
	//! Canonicalizes a file path for cross-platform Position Delete matching.
	static string CanonicalizePathKey(const string &path);
	//! Joins directory + child using forward slashes.
	static string JoinPath(const string &dir, const string &child);
	//! Extracts basename of a path (stripping trailing slashes).
	static string BaseName(const string &path);
	//! Extracts parent directory of a path.
	static string ParentDir(const string &path);
};

struct IcebergLoadedTable {
	string namespace_name;
	string table_name;
	string table_location;
	string metadata_location;
	IcebergTableMetadata metadata;
};

struct IcebergScanStats {
	idx_t total_data_files = 0;
	idx_t pruned_data_files = 0;
	idx_t scanned_data_files = 0;
	idx_t position_delete_files = 0;
	idx_t equality_delete_files = 0;
	idx_t rows_deleted_by_pos = 0;
	idx_t rows_deleted_by_eq = 0;
};

struct IcebergCommitRowChange {
	enum class Kind : uint8_t { INSERT, UPDATE, DELETE_ROW };
	Kind kind = Kind::INSERT;
	string pk_key;
	string orig_base_hash;
	unordered_map<string, Value> orig_base_vals;
	unordered_map<string, Value> new_row_vals;
};

struct IcebergCommitRequest {
	string namespace_name;
	string table_name;
	string table_location;
	string target_ref = "main";
	int64_t base_snapshot_id = -1;
	int32_t base_schema_id = 0;
	vector<string> pk_columns;
	vector<string> orig_upstream_columns;
	vector<ColumnDefinition> active_columns;
	vector<ColumnDefinition> added_columns;
	vector<IcebergCommitRowChange> row_changes;
};

struct IcebergCommitResult {
	int64_t new_snapshot_id = -1;
	int32_t new_schema_id = 0;
	string new_metadata_location;
	idx_t inserted_rows = 0;
	idx_t updated_rows = 0;
	idx_t deleted_rows = 0;
	idx_t ddl_statements = 0;
	idx_t data_files_written = 0;
	idx_t delete_files_written = 0;
};

//! Unified Iceberg catalog client supporting both local filesystem tables/warehouses and Iceberg REST Catalogs.
class IcebergCatalogClient {
public:
	explicit IcebergCatalogClient(const IcebergUri &uri);

	//! Discovers and loads metadata for all matching tables (single table, local warehouse, or REST namespace).
	vector<IcebergLoadedTable> IntrospectTables(const string &schema_override = "", const string &table_filter = "",
	                                            optional_ptr<ClientContext> context = nullptr);

	//! Loads current metadata for a specific table (or pinned local metadata_location if provided).
	//! When context != nullptr, local metadata files are cached in ObjectCache (validated by size + mtime).
	IcebergLoadedTable LoadTable(const string &namespace_name, const string &table_name,
	                             const string &pinned_metadata_loc = "", const string &table_location_hint = "",
	                             optional_ptr<ClientContext> context = nullptr);

	//! Commits a new snapshot / evolved schema atomically via local OCC or Iceberg REST Catalog API.
	IcebergCommitResult CommitChanges(const IcebergCommitRequest &req, optional_ptr<ClientContext> context = nullptr);

	//! Helper to initialize a new valid local Iceberg v2 table (with optional initial rows) on disk.
	static IcebergLoadedTable CreateLocalTable(const string &table_dir, const IcebergSchema &schema,
	                                           const vector<unordered_map<string, Value>> &initial_rows = {},
	                                           const IcebergPartitionSpec &partition_spec = IcebergPartitionSpec(),
	                                           int32_t format_version = 2,
	                                           optional_ptr<ClientContext> context = nullptr);

	struct SqlCreateResult {
		IcebergLoadedTable loaded;
		idx_t exported_rows = 0;
		idx_t files_written = 0;
	};

	//! Vectorized streaming Iceberg v2 table builder executing COPY (source_select_sql) TO Parquet with FIELD_IDS.
	static SqlCreateResult CreateLocalTableFromSql(Connection &conn, const string &table_dir,
	                                               const string &source_select_sql, const IcebergSchema &schema,
	                                               const IcebergPartitionSpec &partition_spec = IcebergPartitionSpec(),
	                                               int32_t format_version = 2,
	                                               optional_ptr<ClientContext> context = nullptr);

private:
	IcebergUri uri;
	string resolved_prefix;
	string resolved_token;
	bool rest_initialized = false;

	void EnsureRestInitialized();
	string RestBasePath() const;
	string RestGet(const string &path) const;
	string RestPost(const string &path, const string &body, const string &content_type, int &out_status) const;

	static string FindLatestLocalMetadataFile(const string &table_dir, optional_ptr<ClientContext> context = nullptr);
	static int64_t ExtractMetadataVersion(const string &filename);
};

struct IcebergSnapshotScanResult {
	//! When non-null, callers scan directly via ColumnDataCollection::InitializeScan(..., ALLOW_ZERO_COPY).
	shared_ptr<const ColumnDataCollection> collection;
	//! Held alive for cached collections so ObjectCache eviction cannot free buffers mid-scan.
	shared_ptr<void> cache_pin;
	//! Column names parallel to collection->Types() (for mapping requested column_ids).
	vector<string> column_names;
};

//! Scans an Iceberg snapshot with manifest min/max pruning, Parquet field_id schema evolution, and v2 delete files.
struct IcebergScanEngine {
	using RowCallback =
	    std::function<void(unordered_map<string, Value> &row_vals, const string &data_file_path, int64_t file_pos)>;

	static void ScanSnapshot(ClientContext &context, const IcebergTableMetadata &meta, int64_t snapshot_id,
	                         const string &ref_name, const vector<string> &fetch_cols, const ColumnList &table_columns,
	                         const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
	                         const RowCallback &callback, optional_ptr<IcebergScanStats> out_stats = nullptr);

	static void AcquireSnapshotForScan(ClientContext &context, const IcebergTableMetadata &meta, int64_t snapshot_id,
	                                   const string &ref_name, const vector<string> &fetch_cols,
	                                   const ColumnList &table_columns, const vector<column_t> &column_ids,
	                                   optional_ptr<TableFilterSet> filters, IcebergSnapshotScanResult &out_result,
	                                   optional_ptr<IcebergScanStats> out_stats = nullptr);

	//! Returns the last scan stats for the given ClientContext (or global fallback).
	static IcebergScanStats GetLastScanStats(ClientContext &context);
	static IcebergScanStats GetLastScanStats();

	//! Returns Iceberg ObjectCache hit/miss & merged Parquet batch counters.
	static IcebergCacheStats GetCacheStats();
	static void ResetCacheStats();
};

} // namespace duckdb
