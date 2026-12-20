//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/iceberg/iceberg_types.hpp
//
// Core data structures for Apache Iceberg v1/v2 metadata, schemas,
// snapshots, manifests, and binary single-value bounds.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

static constexpr int32_t ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID = 2147483546;
static constexpr int32_t ICEBERG_POS_DELETE_POS_FIELD_ID = 2147483545;

enum class IcebergManifestContent : int32_t { DATA = 0, DELETES = 1 };

enum class IcebergDataFileContent : int32_t { DATA = 0, POSITION_DELETES = 1, EQUALITY_DELETES = 2 };

enum class IcebergManifestStatus : int32_t { EXISTING = 0, ADDED = 1, DELETED = 2 };

struct IcebergField {
	int32_t id = 0;
	string name;
	bool required = false;
	//! Lower-case Iceberg type string ("int", "long", "string", "decimal(10, 2)", "struct", "list", "map", ...).
	string iceberg_type;
	LogicalType duck_type = LogicalType::VARCHAR;

	// Nested type metadata
	vector<IcebergField> struct_fields;
	int32_t element_id = 0;
	bool element_required = false;
	shared_ptr<IcebergField> list_element;
	int32_t key_id = 0;
	int32_t value_id = 0;
	bool value_required = false;
	shared_ptr<IcebergField> map_key;
	shared_ptr<IcebergField> map_value;

	static IcebergField FromDuckType(const string &name, const LogicalType &type, int32_t &next_field_id,
	                                 bool required = false);
};

struct IcebergSchema {
	int32_t schema_id = 0;
	vector<int32_t> identifier_field_ids;
	vector<IcebergField> fields;

	optional_ptr<const IcebergField> FindFieldById(int32_t field_id) const;
	optional_ptr<const IcebergField> FindFieldByName(const string &name) const;
	vector<string> GetIdentifierColumnNames() const;
	int32_t MaxFieldId() const;
	//! Builds DuckDB COPY (FORMAT PARQUET, FIELD_IDS { ... }) struct literal for this schema.
	string BuildParquetFieldIdsSql() const;
};

struct IcebergPartitionField {
	int32_t source_id = 0;
	int32_t field_id = 1000;
	string name;
	string transform = "identity";
};

struct IcebergPartitionSpec {
	int32_t spec_id = 0;
	vector<IcebergPartitionField> fields;
};

struct IcebergSnapshot {
	int64_t snapshot_id = -1;
	int64_t parent_snapshot_id = -1;
	int64_t sequence_number = 0;
	int64_t timestamp_ms = 0;
	string manifest_list;
	unordered_map<string, string> summary;
	int32_t schema_id = 0;
};

struct IcebergSnapshotRef {
	int64_t snapshot_id = -1;
	string type = "branch"; // "branch" or "tag"
	int64_t max_ref_age_ms = -1;
	int64_t max_snapshot_age_ms = -1;
	int32_t min_snapshots_to_keep = -1;
};

struct IcebergMetadataLogEntry {
	int64_t timestamp_ms = 0;
	string metadata_file;
};

struct IcebergSnapshotLogEntry {
	int64_t timestamp_ms = 0;
	int64_t snapshot_id = -1;
};

struct IcebergTableMetadata {
	int32_t format_version = 2;
	string table_uuid;
	string location;
	int64_t last_sequence_number = 0;
	int64_t last_updated_ms = 0;
	int32_t last_column_id = 0;

	int32_t current_schema_id = 0;
	vector<IcebergSchema> schemas;

	int32_t default_spec_id = 0;
	vector<IcebergPartitionSpec> partition_specs;
	int32_t last_partition_id = 999;

	int32_t default_sort_order_id = 0;
	string sort_orders_json = "[{\"order-id\":0,\"fields\":[]}]";

	unordered_map<string, string> properties;

	int64_t current_snapshot_id = -1;
	vector<IcebergSnapshot> snapshots;
	vector<IcebergSnapshotLogEntry> snapshot_log;
	vector<IcebergMetadataLogEntry> metadata_log;
	unordered_map<string, IcebergSnapshotRef> refs;

	const IcebergSchema &GetCurrentSchema() const;
	const IcebergSchema &GetSchemaById(int32_t schema_id) const;
	const IcebergPartitionSpec &GetDefaultPartitionSpec() const;
	optional_ptr<const IcebergSnapshot> FindSnapshot(int64_t snapshot_id) const;
	optional_ptr<const IcebergSnapshot> ResolveSnapshot(int64_t snapshot_id_override = -1,
	                                                    const string &ref_override = "") const;
};

struct IcebergManifestListEntry {
	string manifest_path;
	int64_t manifest_length = 0;
	int32_t partition_spec_id = 0;
	IcebergManifestContent content = IcebergManifestContent::DATA;
	int64_t sequence_number = 0;
	int64_t min_sequence_number = 0;
	int64_t added_snapshot_id = 0;
	int32_t added_files_count = 0;
	int32_t existing_files_count = 0;
	int32_t deleted_files_count = 0;
	int64_t added_rows_count = 0;
	int64_t existing_rows_count = 0;
	int64_t deleted_rows_count = 0;
};

struct IcebergDataFile {
	IcebergDataFileContent content = IcebergDataFileContent::DATA;
	string file_path;
	string file_format = "PARQUET";
	int64_t record_count = 0;
	int64_t file_size_in_bytes = 0;

	unordered_map<int32_t, int64_t> column_sizes;
	unordered_map<int32_t, int64_t> value_counts;
	unordered_map<int32_t, int64_t> null_value_counts;
	unordered_map<int32_t, int64_t> nan_value_counts;
	unordered_map<int32_t, string> lower_bounds;
	unordered_map<int32_t, string> upper_bounds;
	vector<int32_t> equality_ids;
	unordered_map<string, Value> partition_values;
};

struct IcebergManifestEntry {
	IcebergManifestStatus status = IcebergManifestStatus::ADDED;
	int64_t snapshot_id = -1;
	int64_t sequence_number = -1;
	int64_t file_sequence_number = -1;
	IcebergDataFile data_file;
};

} // namespace duckdb
