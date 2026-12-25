//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/parquet/parquet_overlay.hpp
//
// Native parquet:// URI parser, local/glob/Hive-partitioned Parquet discovery,
// zero-copy schema introspection, and ObjectCache-backed pruning scan engine.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {

class ClientContext;
struct DBConfig;
struct PgOverlayTableConfig;

enum class ParquetHiveMode : uint8_t { AUTO = 0, ENABLED = 1, DISABLED = 2 };

struct ParquetUri {
	//! Raw decoded path or glob pattern from the URI (may be relative).
	string raw_path;
	//! Normalized absolute path or glob pattern (forward slashes, no trailing slash).
	string resolved_path;
	//! Base directory stripped of wildcards and trailing Hive key=value segments.
	string root_dir;
	bool is_glob = false;
	//! Optional logical schema name (?schema=...).
	string schema;
	//! Optional local table name override (?table=...).
	string table;
	//! Optional user-declared logical primary key columns (?key=col1,col2).
	vector<string> key_columns;
	//! Hive partitioning mode (?hive_partitioning=auto|true|false).
	ParquetHiveMode hive_mode = ParquetHiveMode::AUTO;
	//! Explicit Hive partition column type overrides (?hive_types=col:TYPE,...).
	unordered_map<string, string> hive_types;
	//! Whether to auto-cast unspecified Hive partition columns (?hive_types_autocast=true|false).
	bool hive_types_autocast = true;
	//! Whether to unify columns by name across heterogeneous Parquet files (?union_by_name=true|false).
	bool union_by_name = true;

	static bool IsParquetScheme(const string &conn_str);
	static ParquetUri Parse(const string &conn_str);
	string ToRedactedString() const;
};

struct ParquetDiscoveredFile {
	string path;
	string canonical_path;
	//! Path relative to root_dir (used for ordered Hive segment extraction).
	string relative_path;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();
	//! Ordered Hive (key, raw_value) pairs extracted from relative_path directory segments.
	vector<pair<string, string>> hive_segments;
};

struct ParquetLoadedTable {
	string schema_name;
	string table_name;
	string source_path;
	string root_dir;
	bool hive_enabled = false;
	vector<string> hive_columns;
	//! Effective resolved Hive column types (column_name -> DuckDB type string).
	unordered_map<string, string> hive_types;
	bool union_by_name = true;
	vector<UpstreamTableColumnMeta> columns;
	vector<string> primary_key_columns;
	vector<ParquetDiscoveredFile> files;
};

struct ParquetScanStats {
	idx_t total_data_files = 0;
	idx_t pruned_by_hive = 0;
	idx_t pruned_by_stats = 0;
	idx_t scanned_data_files = 0;
	bool used_snapshot_cache = false;
};

struct ParquetCacheStats {
	idx_t file_stats_hits = 0;
	idx_t file_stats_misses = 0;
	idx_t snapshot_data_hits = 0;
	idx_t snapshot_data_misses = 0;
	idx_t merged_parquet_batches = 0;
};

struct ParquetCacheMetrics {
	static ParquetCacheStats Snapshot();
	static void Reset();
	static void RecordFileStatsHit();
	static void RecordFileStatsMiss();
	static void RecordSnapshotDataHit();
	static void RecordSnapshotDataMiss();
	static void RecordMergedParquetBatch();
};

//! Discovers loose / directory / glob / Hive-partitioned Parquet tables and performs zero-copy schema introspection.
class ParquetCatalogClient {
public:
	explicit ParquetCatalogClient(const ParquetUri &uri);

	//! Discovers and introspects matching Parquet table(s) without reading row data.
	vector<ParquetLoadedTable> IntrospectTables(ClientContext &context, const string &schema_override = "",
	                                            const string &table_filter = "");

	//! Discovers all Parquet files matching a mounted path/glob and populates size, mtime, and relative Hive segments.
	static vector<ParquetDiscoveredFile> DiscoverFiles(const string &path_or_glob, const string &root_dir,
	                                                   optional_ptr<ClientContext> context = nullptr);

	//! Computes a deterministic SHA-256 fingerprint over sorted (canonical_path, size, mtime) entries.
	static string ComputeFingerprint(const vector<ParquetDiscoveredFile> &files);

	//! Parses Hive key=value directory segments from a relative path in directory hierarchy order.
	static vector<pair<string, string>> ParseOrderedHiveSegments(const string &relative_path);

	//! Returns true if path contains glob wildcard characters (*, ?, [).
	static bool HasGlobWildcards(const string &path);

	//! Computes the base directory before wildcards and trailing Hive key=value segments.
	static string ComputeRootDir(const string &resolved_path);

	//! Computes the tightest mounted local scope (strips wildcards only; preserves single files and Hive segments).
	static string ComputeMountBasePath(const string &resolved_path);

	//! Whitelists only the tightest mounted Parquet file or directory in sandbox mode.
	static void AllowMountedPathInSandbox(DBConfig &config, const string &parquet_path, const string &parquet_root);

	//! Serializes/deserializes hive_types map as JSON for table tag persistence.
	static string SerializeHiveTypesJson(const unordered_map<string, string> &hive_types);
	static unordered_map<string, string> DeserializeHiveTypesJson(const string &json);

private:
	ParquetUri uri;

	ParquetLoadedTable IntrospectSingleTable(ClientContext &context, const string &schema_name,
	                                         const string &table_name, const string &source_path,
	                                         const string &root_dir, vector<ParquetDiscoveredFile> pre_discovered = {});
};

//! Scans a mounted parquet:// dataset with Hive path pruning, cached footer min/max pruning, and snapshot caching.
struct ParquetScanEngine {
	static void AcquireDatasetForScan(ClientContext &context, const PgOverlayTableConfig &cfg,
	                                  const vector<string> &fetch_cols, const ColumnList &table_columns,
	                                  const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
	                                  const string &pushed_where_sql, IcebergSnapshotScanResult &out_result,
	                                  optional_ptr<ParquetScanStats> out_stats = nullptr);

	static ParquetScanStats GetLastScanStats(ClientContext &context);
	static ParquetScanStats GetLastScanStats();
	static ParquetCacheStats GetCacheStats();
	static void ResetCacheStats();
};

} // namespace duckdb
