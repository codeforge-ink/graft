//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/iceberg/iceberg_metadata.hpp
//
// Iceberg v1/v2 metadata.json serializer/parser, Appendix D binary bounds
// codec, Avro manifest list/file reader & writer, and file pruning.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/iceberg/iceberg_types.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {

class ClientContext;

struct IcebergCacheStats {
	idx_t metadata_hits = 0;
	idx_t metadata_misses = 0;
	idx_t manifest_list_hits = 0;
	idx_t manifest_list_misses = 0;
	idx_t manifest_hits = 0;
	idx_t manifest_misses = 0;
	idx_t parquet_schema_hits = 0;
	idx_t parquet_schema_misses = 0;
	idx_t snapshot_data_hits = 0;
	idx_t snapshot_data_misses = 0;
	idx_t merged_parquet_batches = 0;
};

struct IcebergCacheMetrics {
	static IcebergCacheStats Snapshot();
	static void Reset();
	static void RecordMetadataHit();
	static void RecordMetadataMiss();
	static void RecordManifestListHit();
	static void RecordManifestListMiss();
	static void RecordManifestHit();
	static void RecordManifestMiss();
	static void RecordParquetSchemaHit();
	static void RecordParquetSchemaMiss();
	static void RecordSnapshotDataHit();
	static void RecordSnapshotDataMiss();
	static void RecordMergedParquetBatch();
};

struct IcebergBoundsCodec {
	//! Decodes an Iceberg Appendix D single-value binary bound into a DuckDB Value. Returns NULL on failure.
	static Value DecodeValue(const string &raw_bytes, const LogicalType &target_type);

	//! Encodes a non-null DuckDB Value into Iceberg Appendix D binary bytes. Returns empty if unsupported.
	static string EncodeValue(const Value &val, const LogicalType &target_type);
};

struct IcebergMetadataCodec {
	//! Parses Iceberg v1 or v2 metadata.json text.
	static IcebergTableMetadata ParseMetadataJson(const string &json_text);

	//! Parses metadata.json from a local filesystem path (optionally cached in ObjectCache when context != nullptr).
	static IcebergTableMetadata ReadMetadataFile(const string &path, optional_ptr<ClientContext> context = nullptr);

	//! Serializes IcebergTableMetadata to spec-compliant JSON.
	static string WriteMetadataJson(const IcebergTableMetadata &meta, bool pretty = true);

	//! Serializes a single IcebergSchema to JSON (used in metadata.json, Avro manifest header, and REST updates).
	static string SerializeSchemaJson(const IcebergSchema &schema);

	//! Serializes a single IcebergPartitionSpec fields array to JSON (for Avro manifest header).
	static string SerializePartitionSpecFieldsJson(const IcebergPartitionSpec &spec);

	//! Serializes a single IcebergSnapshot to JSON (for REST add-snapshot update).
	static string SerializeSnapshotJson(const IcebergSnapshot &snap, int32_t format_version = 2);

	//! Parses an Iceberg type name string (e.g., "decimal(10, 2)", "timestamptz") into a DuckDB LogicalType.
	static LogicalType IcebergPrimitiveToDuckType(const string &type_name);

	//! Converts a DuckDB LogicalType into its Iceberg primitive type string (for simple types).
	static string DuckTypeToIcebergPrimitive(const LogicalType &type);
};

struct IcebergManifestCodec {
	//! Reads all manifest list entries from an Iceberg v1/v2 manifest list Avro file.
	static vector<IcebergManifestListEntry> ReadManifestList(const string &path,
	                                                         optional_ptr<ClientContext> context = nullptr);

	//! Reads all non-deleted manifest entries from an Iceberg v1/v2 manifest Avro file.
	static vector<IcebergManifestEntry> ReadManifestFile(const string &path, const IcebergManifestListEntry &list_entry,
	                                                     optional_ptr<ClientContext> context = nullptr);

	//! Writes a v2 manifest Avro file and returns its byte length.
	static int64_t WriteManifestFile(const string &path, const IcebergTableMetadata &meta, const IcebergSchema &schema,
	                                 int64_t snapshot_id, IcebergManifestContent content,
	                                 const vector<IcebergManifestEntry> &entries, const string &codec = "deflate",
	                                 optional_ptr<ClientContext> context = nullptr);

	//! Writes a v2 manifest list Avro file.
	static void WriteManifestList(const string &path, const vector<IcebergManifestListEntry> &entries,
	                              int64_t snapshot_id, int64_t parent_snapshot_id, int64_t sequence_number,
	                              const string &codec = "deflate", optional_ptr<ClientContext> context = nullptr);
};

struct IcebergManifestPruner {
	//! Returns false if column min/max/null bounds provably exclude all rows matching expr.
	static bool ExprCouldMatchBounds(const Expression &expr, const LogicalType &col_type, const Value &lower,
	                                 const Value &upper, bool has_bounds, bool has_value_count, int64_t value_count,
	                                 bool has_null_count, int64_t null_count, bool may_have_nan = false);

	//! Returns false if column min/max/null bounds provably exclude all rows matching a TableFilter.
	static bool FilterMatchesBounds(const TableFilter &filter, const LogicalType &col_type, const Value &lower,
	                                const Value &upper, bool has_bounds, bool has_value_count, int64_t value_count,
	                                bool has_null_count, int64_t null_count, bool may_have_nan = false);

	//! Returns false if the data file's manifest bounds provably exclude all rows matching filters.
	static bool FileMatchesFilters(ClientContext &context, const IcebergDataFile &file, const IcebergSchema &schema,
	                               const ColumnList &table_columns, const vector<column_t> &column_ids,
	                               optional_ptr<TableFilterSet> filters);
};

} // namespace duckdb
