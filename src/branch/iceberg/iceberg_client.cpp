#include "duckdb/branch/iceberg/iceberg_client.hpp"

#include "duckdb.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "httplib.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cmath>
#include <set>

namespace duckdb {

using namespace duckdb_yyjson;

namespace {

mutex g_iceberg_stats_lock;
IcebergScanStats g_last_iceberg_scan_stats;

bool IsAsciiAlpha(char c) {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

bool IsHexChar(char c) {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

uint8_t HexVal(char c) {
	if (c >= '0' && c <= '9') {
		return static_cast<uint8_t>(c - '0');
	}
	if (c >= 'a' && c <= 'f') {
		return static_cast<uint8_t>(10 + c - 'a');
	}
	return static_cast<uint8_t>(10 + c - 'A');
}

string IcebergUrlDecode(const string &in) {
	string out;
	out.reserve(in.size());
	for (idx_t i = 0; i < in.size(); i++) {
		if (in[i] == '%' && i + 2 < in.size() && IsHexChar(in[i + 1]) && IsHexChar(in[i + 2])) {
			out.push_back(static_cast<char>((HexVal(in[i + 1]) << 4) | HexVal(in[i + 2])));
			i += 2;
		} else {
			out.push_back(in[i]);
		}
	}
	return out;
}

string UrlEncodeComponent(const string &in) {
	static const char HEX[] = "0123456789ABCDEF";
	string out;
	out.reserve(in.size() * 2);
	for (unsigned char c : in) {
		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' ||
		    c == '.' || c == '~') {
			out.push_back(static_cast<char>(c));
		} else {
			out.push_back('%');
			out.push_back(HEX[(c >> 4) & 0xF]);
			out.push_back(HEX[c & 0xF]);
		}
	}
	return out;
}

//! Encodes a dot-separated Iceberg namespace for REST path segments using unit separator %1F.
string EncodeRestNamespace(const string &ns) {
	auto parts = StringUtil::Split(ns, '.');
	vector<string> enc;
	enc.reserve(parts.size());
	for (auto &p : parts) {
		enc.push_back(UrlEncodeComponent(p));
	}
	return StringUtil::Join(enc, "%1F");
}

string SqlEscapeString(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

string SqlQuoteIdent(const string &ident) {
	return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
}

string NormalizeSlashes(string path) {
	for (auto &ch : path) {
		if (ch == '\\') {
			ch = '/';
		}
	}
	return path;
}

string StripTrailingSlashes(string path) {
	while (path.size() > 1 && (path.back() == '/' || path.back() == '\\')) {
		if (path.size() == 3 && IsAsciiAlpha(path[0]) && path[1] == ':') {
			break;
		}
		path.pop_back();
	}
	return path;
}

int64_t CurrentEpochMillis() {
	auto now = std::chrono::system_clock::now();
	return std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
}

int64_t GeneratePositiveSnapshotId() {
	RandomEngine rng;
	uint64_t v = 0;
	rng.RandomData(reinterpret_cast<uint8_t *>(&v), sizeof(v));
	int64_t id = static_cast<int64_t>(v & 0x7FFFFFFFFFFFFFFFULL);
	return id == 0 ? 1 : id;
}

string GenerateUuidString() {
	RandomEngine rng;
	return UUID::ToString(UUID::GenerateRandomUUID(rng));
}

void WriteLocalTextFileAtomic(const string &path, const string &content) {
	auto fs = FileSystem::CreateLocal();
	string tmp_path = path + "." + GenerateUuidString().substr(0, 8) + ".tmp";
	{
		auto handle =
		    fs->OpenFile(tmp_path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
		string mutable_buf = content;
		if (!mutable_buf.empty()) {
			fs->Write(*handle, &mutable_buf[0], static_cast<int64_t>(mutable_buf.size()), 0);
		}
		handle->Sync();
	}
	fs->MoveFile(tmp_path, path);
}

string ReadLocalTextFile(const string &path) {
	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t sz = fs->GetFileSize(*handle);
	if (sz < 0) {
		throw IOException("Failed to read file size of \"%s\"", path);
	}
	string buf(static_cast<idx_t>(sz), '\0');
	if (sz > 0) {
		fs->Read(*handle, &buf[0], sz, 0);
	}
	return buf;
}

//===--------------------------------------------------------------------===//
// Parquet Top-Level Schema Inspection & ObjectCache Entries
//===--------------------------------------------------------------------===//
struct ParquetTopLevelSchema {
	unordered_map<int32_t, string> field_id_to_name;
	unordered_map<string, string> lower_name_to_name;
	unordered_map<string, string> name_to_duckdb_type;
};

struct RawParquetSchemaRow {
	string name;
	int64_t num_children = 0;
	bool has_field_id = false;
	int32_t field_id = -1;
	string duckdb_type;
};

void SkipParquetSubtree(const vector<RawParquetSchemaRow> &rows, idx_t &idx) {
	if (idx >= rows.size()) {
		return;
	}
	int64_t children = rows[idx].num_children;
	idx++;
	for (int64_t i = 0; i < children && idx < rows.size(); i++) {
		SkipParquetSubtree(rows, idx);
	}
}

class IcebergParquetSchemaCacheEntry final : public ObjectCacheEntry {
public:
	ParquetTopLevelSchema schema;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "iceberg_pqschema";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 256 + schema.field_id_to_name.size() * 64 + schema.lower_name_to_name.size() * 64;
	}
};

class IcebergSnapshotDataCacheEntry final : public ObjectCacheEntry {
public:
	shared_ptr<ColumnDataCollection> collection;
	vector<string> column_names;
	vector<LogicalType> column_types;
	IcebergScanStats snapshot_stats;

	static string ObjectType() {
		return "iceberg_snap_cdc";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return collection ? collection->AllocationSize() : 0;
	}
};

class IcebergSnapshotGateEntry final : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "iceberg_snap_gate";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

	shared_ptr<mutex> AcquireKeyMutex(const string &key) {
		lock_guard<mutex> guard(table_lock);
		auto &wp = key_mutexes[key];
		auto sp = wp.lock();
		if (!sp) {
			sp = make_shared_ptr<mutex>();
			wp = sp;
		}
		if (key_mutexes.size() > 128) {
			for (auto it = key_mutexes.begin(); it != key_mutexes.end();) {
				if (it->second.expired()) {
					it = key_mutexes.erase(it);
				} else {
					++it;
				}
			}
		}
		return sp;
	}

private:
	mutex table_lock;
	unordered_map<string, weak_ptr<mutex>> key_mutexes;
};

bool TryGetIcebergLocalFileStats(const string &path, int64_t &out_size, timestamp_t &out_mtime) {
	auto fs = FileSystem::CreateLocal();
	auto meta = fs->GetStatsIfExists(OpenFileInfo(path));
	if (!meta || meta->file_size < 0) {
		return false;
	}
	out_size = meta->file_size;
	out_mtime = meta->last_modification_time;
	return true;
}

ParquetTopLevelSchema InspectParquetTopLevelSchemaCached(ClientContext &context, unique_ptr<Connection> &pq_conn,
                                                         const string &local_file_path) {
	string cache_key = "iceberg_pqschema|" + IcebergPathUtil::CanonicalizePathKey(local_file_path);
	int64_t stat_size = -1;
	timestamp_t stat_mtime = timestamp_t::ninfinity();
	bool has_stats = TryGetIcebergLocalFileStats(local_file_path, stat_size, stat_mtime);
	if (has_stats) {
		auto cached = ObjectCache::GetObjectCache(context).Get<IcebergParquetSchemaCacheEntry>(cache_key);
		if (cached && cached->file_size == stat_size && cached->last_modified == stat_mtime) {
			IcebergCacheMetrics::RecordParquetSchemaHit();
			return cached->schema;
		}
	}
	IcebergCacheMetrics::RecordParquetSchemaMiss();

	if (!pq_conn) {
		pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
	}
	auto res = pq_conn->Query("SELECT name, num_children, field_id, duckdb_type FROM parquet_schema(" +
	                          SqlEscapeString(local_file_path) + ");");
	if (res->HasError()) {
		throw IOException("Failed to inspect Parquet schema of \"%s\": %s", local_file_path, res->GetError());
	}
	vector<RawParquetSchemaRow> rows;
	for (auto &chunk : res->Collection().Chunks()) {
		auto names = chunk.data[0].Values<string_t>();
		auto num_children = chunk.data[1].Values<int64_t>();
		auto field_ids = chunk.data[2].Values<int64_t>();
		auto duck_types = chunk.data[3].Values<string_t>();
		for (idx_t r = 0; r < chunk.size(); r++) {
			RawParquetSchemaRow row;
			row.name = names[r].IsValid() ? names[r].GetValue().GetString() : "";
			row.num_children = num_children[r].IsValid() ? num_children[r].GetValue() : 0;
			if (field_ids[r].IsValid()) {
				row.has_field_id = true;
				row.field_id = static_cast<int32_t>(field_ids[r].GetValue());
			}
			row.duckdb_type = duck_types[r].IsValid() ? duck_types[r].GetValue().GetString() : "";
			rows.push_back(std::move(row));
		}
	}

	ParquetTopLevelSchema out;
	if (!rows.empty()) {
		int64_t top_count = rows[0].num_children;
		idx_t idx = 1;
		for (int64_t i = 0; i < top_count && idx < rows.size(); i++) {
			auto &top = rows[idx];
			if (top.has_field_id) {
				out.field_id_to_name[top.field_id] = top.name;
			}
			out.lower_name_to_name[StringUtil::Lower(top.name)] = top.name;
			out.name_to_duckdb_type[top.name] = top.duckdb_type;
			SkipParquetSubtree(rows, idx);
		}
	}

	if (has_stats) {
		auto entry = make_shared_ptr<IcebergParquetSchemaCacheEntry>();
		entry->schema = out;
		entry->file_size = stat_size;
		entry->last_modified = stat_mtime;
		ObjectCache::GetObjectCache(context).Put(cache_key, std::move(entry));
	}
	return out;
}

void AppendIcebergJsonEscapedString(string &out, const char *data, idx_t len) {
	static const char HEX[] = "0123456789abcdef";
	out.push_back('"');
	for (idx_t i = 0; i < len; i++) {
		unsigned char c = static_cast<unsigned char>(data[i]);
		switch (c) {
		case '"':
			out.append("\\\"");
			break;
		case '\\':
			out.append("\\\\");
			break;
		case '\b':
			out.append("\\b");
			break;
		case '\f':
			out.append("\\f");
			break;
		case '\n':
			out.append("\\n");
			break;
		case '\r':
			out.append("\\r");
			break;
		case '\t':
			out.append("\\t");
			break;
		default:
			if (c < 0x20) {
				out.append("\\u00");
				out.push_back(HEX[(c >> 4) & 0xF]);
				out.push_back(HEX[c & 0xF]);
			} else {
				out.push_back(static_cast<char>(c));
			}
			break;
		}
	}
	out.push_back('"');
}

struct IcebergChunkColFormat {
	UnifiedVectorFormat format;
	LogicalTypeId type_id = LogicalTypeId::INVALID;
};

void AppendIcebergFormattedColToKey(DataChunk &chunk, const vector<IcebergChunkColFormat> &col_formats, idx_t col_idx,
                                    idx_t row_idx, string &scratch) {
	const auto &uf = col_formats[col_idx].format;
	idx_t sel_idx = uf.sel->get_index(row_idx);
	if (!uf.validity.RowIsValid(sel_idx)) {
		scratch.append("null");
		return;
	}
	switch (col_formats[col_idx].type_id) {
	case LogicalTypeId::BOOLEAN: {
		bool v = UnifiedVectorFormat::GetData<bool>(uf)[sel_idx];
		scratch.append(v ? "\"true\"" : "\"false\"");
		return;
	}
	case LogicalTypeId::TINYINT: {
		int8_t v = UnifiedVectorFormat::GetData<int8_t>(uf)[sel_idx];
		scratch.push_back('"');
		scratch.append(to_string(v));
		scratch.push_back('"');
		return;
	}
	case LogicalTypeId::SMALLINT: {
		int16_t v = UnifiedVectorFormat::GetData<int16_t>(uf)[sel_idx];
		scratch.push_back('"');
		scratch.append(to_string(v));
		scratch.push_back('"');
		return;
	}
	case LogicalTypeId::INTEGER: {
		int32_t v = UnifiedVectorFormat::GetData<int32_t>(uf)[sel_idx];
		scratch.push_back('"');
		scratch.append(to_string(v));
		scratch.push_back('"');
		return;
	}
	case LogicalTypeId::BIGINT: {
		int64_t v = UnifiedVectorFormat::GetData<int64_t>(uf)[sel_idx];
		scratch.push_back('"');
		scratch.append(to_string(v));
		scratch.push_back('"');
		return;
	}
	case LogicalTypeId::VARCHAR: {
		const auto &sv = UnifiedVectorFormat::GetData<string_t>(uf)[sel_idx];
		AppendIcebergJsonEscapedString(scratch, sv.GetData(), sv.GetSize());
		return;
	}
	default: {
		Value v = chunk.GetValue(col_idx, row_idx);
		if (v.IsNull()) {
			scratch.append("null");
		} else {
			string s = OverlayValueCodec::FormatCanonicalJsonText(v);
			AppendIcebergJsonEscapedString(scratch, s.data(), s.size());
		}
		return;
	}
	}
}

void FormatIcebergKeyFromFormats(DataChunk &chunk, const vector<IcebergChunkColFormat> &col_formats,
                                 const vector<idx_t> &col_indices, idx_t row_idx, string &scratch) {
	scratch.clear();
	scratch.push_back('[');
	for (idx_t i = 0; i < col_indices.size(); i++) {
		if (i > 0) {
			scratch.push_back(',');
		}
		AppendIcebergFormattedColToKey(chunk, col_formats, col_indices[i], row_idx, scratch);
	}
	scratch.push_back(']');
}

//! Writes a batch of rows as an Iceberg-compliant Parquet file with exact FIELD_IDS and computes manifest stats.
IcebergDataFile WriteParquetDataFileWithStats(const string &local_out_path, const string &manifest_file_path,
                                              const IcebergSchema &schema,
                                              const vector<unordered_map<string, Value>> &rows,
                                              const unordered_map<string, Value> &partition_vals = {}) {
	DuckDB scratch(nullptr);
	Connection conn(scratch);

	vector<string> col_defs;
	col_defs.reserve(schema.fields.size());
	for (auto &f : schema.fields) {
		col_defs.push_back(SqlQuoteIdent(f.name) + " " + f.duck_type.ToString());
	}
	auto create_res = conn.Query("CREATE TABLE __iceberg_write (" + StringUtil::Join(col_defs, ", ") + ");");
	if (create_res->HasError()) {
		throw IOException("Failed to create scratch table for Iceberg Parquet write: %s", create_res->GetError());
	}

	// Track per-column manifest statistics while appending rows (initialize 0 counts per Iceberg spec).
	unordered_map<int32_t, int64_t> value_counts;
	unordered_map<int32_t, int64_t> null_counts;
	unordered_map<int32_t, Value> min_vals;
	unordered_map<int32_t, Value> max_vals;
	for (auto &f : schema.fields) {
		value_counts[f.id] = 0;
		null_counts[f.id] = 0;
	}

	{
		Appender appender(conn, "__iceberg_write");
		for (auto &row : rows) {
			appender.BeginRow();
			for (auto &f : schema.fields) {
				value_counts[f.id]++;
				auto vit = row.find(f.name);
				Value v = (vit != row.end()) ? vit->second : Value(f.duck_type);
				if (!v.IsNull() && v.type() != f.duck_type) {
					v = v.DefaultCastAs(f.duck_type);
				}
				if (v.IsNull()) {
					null_counts[f.id]++;
				} else {
					bool is_nan = false;
					if (f.duck_type.id() == LogicalTypeId::FLOAT && std::isnan(FloatValue::Get(v))) {
						is_nan = true;
					} else if (f.duck_type.id() == LogicalTypeId::DOUBLE && std::isnan(DoubleValue::Get(v))) {
						is_nan = true;
					}
					if (!is_nan && f.duck_type.id() != LogicalTypeId::STRUCT &&
					    f.duck_type.id() != LogicalTypeId::LIST && f.duck_type.id() != LogicalTypeId::MAP) {
						auto min_it = min_vals.find(f.id);
						if (min_it == min_vals.end() || v < min_it->second) {
							min_vals[f.id] = v;
						}
						auto max_it = max_vals.find(f.id);
						if (max_it == max_vals.end() || v > max_it->second) {
							max_vals[f.id] = v;
						}
					}
				}
				appender.Append(v);
			}
			appender.EndRow();
		}
		appender.Close();
	}

	string field_ids_sql = schema.BuildParquetFieldIdsSql();
	string copy_sql = StringUtil::Format("COPY __iceberg_write TO %s (FORMAT PARQUET, FIELD_IDS %s);",
	                                     SqlEscapeString(local_out_path), field_ids_sql);
	auto copy_res = conn.Query(copy_sql);
	if (copy_res->HasError()) {
		throw IOException("Failed to write Iceberg Parquet data file \"%s\": %s", local_out_path, copy_res->GetError());
	}

	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(local_out_path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t file_size = fs->GetFileSize(*handle);

	IcebergDataFile df;
	df.content = IcebergDataFileContent::DATA;
	df.file_path = manifest_file_path;
	df.file_format = "PARQUET";
	df.record_count = static_cast<int64_t>(rows.size());
	df.file_size_in_bytes = file_size;
	df.value_counts = std::move(value_counts);
	df.null_value_counts = std::move(null_counts);
	df.partition_values = partition_vals;

	for (auto &f : schema.fields) {
		auto min_it = min_vals.find(f.id);
		if (min_it != min_vals.end()) {
			string enc = IcebergBoundsCodec::EncodeValue(min_it->second, f.duck_type);
			if (!enc.empty() || f.duck_type.id() == LogicalTypeId::VARCHAR || f.duck_type.id() == LogicalTypeId::BLOB) {
				df.lower_bounds[f.id] = std::move(enc);
			}
		}
		auto max_it = max_vals.find(f.id);
		if (max_it != max_vals.end()) {
			string enc = IcebergBoundsCodec::EncodeValue(max_it->second, f.duck_type);
			if (!enc.empty() || f.duck_type.id() == LogicalTypeId::VARCHAR || f.duck_type.id() == LogicalTypeId::BLOB) {
				df.upper_bounds[f.id] = std::move(enc);
			}
		}
	}

	return df;
}

//! Writes an Iceberg v2 Position Delete Parquet file sorted by (file_path, pos) with spec field IDs.
IcebergDataFile WritePositionDeleteParquetFile(const string &local_out_path, const string &manifest_file_path,
                                               vector<pair<string, int64_t>> deletes) {
	std::sort(deletes.begin(), deletes.end());
	deletes.erase(std::unique(deletes.begin(), deletes.end()), deletes.end());

	DuckDB scratch(nullptr);
	Connection conn(scratch);
	auto create_res = conn.Query("CREATE TABLE __iceberg_pos_del (file_path VARCHAR, pos BIGINT);");
	if (create_res->HasError()) {
		throw IOException("Failed to create scratch table for Iceberg position deletes: %s", create_res->GetError());
	}

	{
		Appender appender(conn, "__iceberg_pos_del");
		for (auto &dp : deletes) {
			appender.BeginRow();
			appender.Append(Value(dp.first));
			appender.Append(Value::BIGINT(dp.second));
			appender.EndRow();
		}
		appender.Close();
	}

	string copy_sql = StringUtil::Format(
	    "COPY __iceberg_pos_del TO %s (FORMAT PARQUET, FIELD_IDS {'file_path': %d, 'pos': %d});",
	    SqlEscapeString(local_out_path), ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID, ICEBERG_POS_DELETE_POS_FIELD_ID);
	auto copy_res = conn.Query(copy_sql);
	if (copy_res->HasError()) {
		throw IOException("Failed to write Iceberg position delete file \"%s\": %s", local_out_path,
		                  copy_res->GetError());
	}

	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(local_out_path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t file_size = fs->GetFileSize(*handle);

	IcebergDataFile df;
	df.content = IcebergDataFileContent::POSITION_DELETES;
	df.file_path = manifest_file_path;
	df.file_format = "PARQUET";
	df.record_count = static_cast<int64_t>(deletes.size());
	df.file_size_in_bytes = file_size;
	df.value_counts[ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID] = df.record_count;
	df.value_counts[ICEBERG_POS_DELETE_POS_FIELD_ID] = df.record_count;
	df.null_value_counts[ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID] = 0;
	df.null_value_counts[ICEBERG_POS_DELETE_POS_FIELD_ID] = 0;
	if (!deletes.empty()) {
		df.lower_bounds[ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID] = deletes.front().first;
		df.upper_bounds[ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID] = deletes.back().first;
		int64_t min_pos = deletes.front().second;
		int64_t max_pos = deletes.front().second;
		for (auto &dp : deletes) {
			min_pos = MinValue<int64_t>(min_pos, dp.second);
			max_pos = MaxValue<int64_t>(max_pos, dp.second);
		}
		df.lower_bounds[ICEBERG_POS_DELETE_POS_FIELD_ID] =
		    IcebergBoundsCodec::EncodeValue(Value::BIGINT(min_pos), LogicalType::BIGINT);
		df.upper_bounds[ICEBERG_POS_DELETE_POS_FIELD_ID] =
		    IcebergBoundsCodec::EncodeValue(Value::BIGINT(max_pos), LogicalType::BIGINT);
	}
	return df;
}

//! Builds the Iceberg REST CommitTableRequest JSON payload with requirements and updates.
string BuildRestCommitPayload(const IcebergTableMetadata &meta, const string &namespace_name, const string &table_name,
                              const string &target_ref, int64_t expected_ref_snapshot_id, bool ref_existed,
                              bool schema_evolved, const IcebergSchema &evolved_schema, int32_t expected_schema_id,
                              const optional_ptr<const IcebergSnapshot> &new_snapshot) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	struct MutGuard {
		yyjson_mut_doc *d;
		~MutGuard() {
			yyjson_mut_doc_free(d);
		}
	} guard {doc};

	yyjson_mut_val *root = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, root);

	// identifier
	yyjson_mut_val *ident = yyjson_mut_obj(doc);
	yyjson_mut_val *ns_arr = yyjson_mut_arr(doc);
	for (auto &part : StringUtil::Split(namespace_name, '.')) {
		yyjson_mut_arr_add_strcpy(doc, ns_arr, part.c_str());
	}
	yyjson_mut_obj_add_val(doc, ident, "namespace", ns_arr);
	yyjson_mut_obj_add_strcpy(doc, ident, "name", table_name.c_str());
	yyjson_mut_obj_add_val(doc, root, "identifier", ident);

	// requirements (OCC assertions enforced atomically by the REST catalog server)
	yyjson_mut_val *reqs = yyjson_mut_arr(doc);
	if (!meta.table_uuid.empty()) {
		yyjson_mut_val *r_uuid = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, r_uuid, "type", "assert-table-uuid");
		yyjson_mut_obj_add_strcpy(doc, r_uuid, "uuid", meta.table_uuid.c_str());
		yyjson_mut_arr_append(reqs, r_uuid);
	}
	{
		yyjson_mut_val *r_ref = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, r_ref, "type", "assert-ref-snapshot-id");
		yyjson_mut_obj_add_strcpy(doc, r_ref, "ref", target_ref.c_str());
		if (ref_existed && expected_ref_snapshot_id >= 0) {
			yyjson_mut_obj_add_sint(doc, r_ref, "snapshot-id", expected_ref_snapshot_id);
		} else {
			yyjson_mut_obj_add_null(doc, r_ref, "snapshot-id");
		}
		yyjson_mut_arr_append(reqs, r_ref);
	}
	if (schema_evolved) {
		yyjson_mut_val *r_schema = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, r_schema, "type", "assert-current-schema-id");
		yyjson_mut_obj_add_sint(doc, r_schema, "current-schema-id", expected_schema_id);
		yyjson_mut_arr_append(reqs, r_schema);
	}
	yyjson_mut_obj_add_val(doc, root, "requirements", reqs);

	// updates
	yyjson_mut_val *updates = yyjson_mut_arr(doc);
	if (schema_evolved) {
		string schema_json = IcebergMetadataCodec::SerializeSchemaJson(evolved_schema);
		yyjson_doc *sdoc = yyjson_read(schema_json.data(), schema_json.size(), 0);
		yyjson_mut_val *u_add_schema = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, u_add_schema, "action", "add-schema");
		yyjson_mut_obj_add_val(doc, u_add_schema, "schema", yyjson_val_mut_copy(doc, yyjson_doc_get_root(sdoc)));
		yyjson_mut_obj_add_sint(doc, u_add_schema, "last-column-id", meta.last_column_id);
		yyjson_mut_arr_append(updates, u_add_schema);
		yyjson_doc_free(sdoc);

		yyjson_mut_val *u_set_schema = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, u_set_schema, "action", "set-current-schema");
		yyjson_mut_obj_add_sint(doc, u_set_schema, "schema-id", evolved_schema.schema_id);
		yyjson_mut_arr_append(updates, u_set_schema);
	}
	if (new_snapshot) {
		string snap_json = IcebergMetadataCodec::SerializeSnapshotJson(*new_snapshot, meta.format_version);
		yyjson_doc *ndoc = yyjson_read(snap_json.data(), snap_json.size(), 0);
		yyjson_mut_val *u_add_snap = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, u_add_snap, "action", "add-snapshot");
		yyjson_mut_obj_add_val(doc, u_add_snap, "snapshot", yyjson_val_mut_copy(doc, yyjson_doc_get_root(ndoc)));
		yyjson_mut_arr_append(updates, u_add_snap);
		yyjson_doc_free(ndoc);

		yyjson_mut_val *u_set_ref = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, u_set_ref, "action", "set-snapshot-ref");
		yyjson_mut_obj_add_strcpy(doc, u_set_ref, "ref-name", target_ref.c_str());
		yyjson_mut_obj_add_str(doc, u_set_ref, "type", "branch");
		yyjson_mut_obj_add_sint(doc, u_set_ref, "snapshot-id", new_snapshot->snapshot_id);
		yyjson_mut_arr_append(updates, u_set_ref);
	}
	yyjson_mut_obj_add_val(doc, root, "updates", updates);

	char *raw = yyjson_mut_write(doc, 0, nullptr);
	string out(raw);
	free(raw);
	return out;
}

} // namespace

//===--------------------------------------------------------------------===//
// IcebergPathUtil
//===--------------------------------------------------------------------===//
string IcebergPathUtil::UriToLocalPath(const string &uri_or_path) {
	string s = uri_or_path;
	StringUtil::Trim(s);
	if (StringUtil::StartsWith(StringUtil::Lower(s), "file://")) {
		s = s.substr(7);
		// Handle file://localhost/...
		if (StringUtil::StartsWith(StringUtil::Lower(s), "localhost/")) {
			s = s.substr(9);
		}
	}
	// Strip leading slash before Windows drive letter: /C:/... -> C:/...
	if (s.size() >= 3 && s[0] == '/' && IsAsciiAlpha(s[1]) && s[2] == ':') {
		s = s.substr(1);
	}
	return StripTrailingSlashes(NormalizeSlashes(s));
}

string IcebergPathUtil::LocalPathToFileUri(const string &local_path) {
	string norm = StripTrailingSlashes(NormalizeSlashes(local_path));
	if (StringUtil::StartsWith(StringUtil::Lower(norm), "file://")) {
		return norm;
	}
	bool is_abs = (!norm.empty() && norm[0] == '/') || (norm.size() >= 2 && IsAsciiAlpha(norm[0]) && norm[1] == ':');
	if (!is_abs) {
		norm = JoinPath(FileSystem::GetWorkingDirectory(), norm);
	}
	if (norm.size() >= 2 && IsAsciiAlpha(norm[0]) && norm[1] == ':') {
		return "file:///" + norm;
	}
	if (!norm.empty() && norm[0] == '/') {
		return "file://" + norm;
	}
	return "file:///" + norm;
}

string IcebergPathUtil::ResolveToLocalPath(const string &table_location, const string &entry_path) {
	string s = entry_path;
	StringUtil::Trim(s);
	string lower = StringUtil::Lower(s);
	if (StringUtil::StartsWith(lower, "s3://") || StringUtil::StartsWith(lower, "s3a://") ||
	    StringUtil::StartsWith(lower, "gs://") || StringUtil::StartsWith(lower, "gcs://") ||
	    StringUtil::StartsWith(lower, "abfs://") || StringUtil::StartsWith(lower, "abfss://") ||
	    StringUtil::StartsWith(lower, "http://") || StringUtil::StartsWith(lower, "https://")) {
		return s;
	}
	if (StringUtil::StartsWith(lower, "file://")) {
		return UriToLocalPath(s);
	}
	string norm = NormalizeSlashes(s);
	bool is_abs = (!norm.empty() && norm[0] == '/') || (norm.size() >= 2 && IsAsciiAlpha(norm[0]) && norm[1] == ':');
	if (is_abs) {
		return StripTrailingSlashes(norm);
	}
	return JoinPath(UriToLocalPath(table_location), norm);
}

string IcebergPathUtil::CanonicalizePathKey(const string &path) {
	string local = UriToLocalPath(path);
#ifdef _WIN32
	local = StringUtil::Lower(local);
#endif
	return local;
}

string IcebergPathUtil::JoinPath(const string &dir, const string &child) {
	string d = StripTrailingSlashes(NormalizeSlashes(dir));
	string c = NormalizeSlashes(child);
	while (!c.empty() && c[0] == '/') {
		c = c.substr(1);
	}
	if (d.empty()) {
		return c;
	}
	if (c.empty()) {
		return d;
	}
	return d + "/" + c;
}

string IcebergPathUtil::BaseName(const string &path) {
	string norm = StripTrailingSlashes(NormalizeSlashes(path));
	auto pos = norm.rfind('/');
	if (pos == string::npos) {
		return norm;
	}
	return norm.substr(pos + 1);
}

string IcebergPathUtil::ParentDir(const string &path) {
	string norm = StripTrailingSlashes(NormalizeSlashes(path));
	auto pos = norm.rfind('/');
	if (pos == string::npos) {
		return "";
	}
	if (pos == 0) {
		return "/";
	}
	return norm.substr(0, pos);
}

//===--------------------------------------------------------------------===//
// IcebergUri
//===--------------------------------------------------------------------===//
bool IcebergUri::IsIcebergScheme(const string &conn_str) {
	string trimmed = conn_str;
	StringUtil::Trim(trimmed);
	auto pos = trimmed.find("://");
	if (pos == string::npos) {
		return false;
	}
	string scheme = StringUtil::Lower(trimmed.substr(0, pos));
	return scheme == "iceberg" || scheme == "iceberg+rest" || scheme == "iceberg+http" || scheme == "iceberg+https";
}

IcebergUri IcebergUri::Parse(const string &conn_str) {
	string trimmed = conn_str;
	StringUtil::Trim(trimmed);
	auto scheme_pos = trimmed.find("://");
	if (scheme_pos == string::npos) {
		throw InvalidInputException("Invalid Iceberg URI \"%s\": expected iceberg:// or iceberg+rest:// scheme",
		                            conn_str);
	}

	IcebergUri uri;
	uri.scheme = StringUtil::Lower(trimmed.substr(0, scheme_pos));
	string rest = trimmed.substr(scheme_pos + 3);

	string query_part;
	auto qpos = rest.find('?');
	if (qpos != string::npos) {
		query_part = rest.substr(qpos + 1);
		rest = rest.substr(0, qpos);
	}

	if (uri.scheme == "iceberg") {
		uri.is_rest = false;
		uri.local_path = IcebergPathUtil::UriToLocalPath(IcebergUrlDecode(rest));
		if (uri.local_path.empty()) {
			throw InvalidInputException("Iceberg local URI \"%s\" is missing a filesystem path", conn_str);
		}
	} else if (uri.scheme == "iceberg+rest" || uri.scheme == "iceberg+http" || uri.scheme == "iceberg+https") {
		uri.is_rest = true;
		uri.use_https = (uri.scheme == "iceberg+https");
		uri.port = uri.use_https ? 443 : 8181;

		auto at_pos = rest.rfind('@');
		if (at_pos != string::npos) {
			string userinfo = rest.substr(0, at_pos);
			rest = rest.substr(at_pos + 1);
			auto cpos = userinfo.find(':');
			if (cpos != string::npos) {
				uri.user = IcebergUrlDecode(userinfo.substr(0, cpos));
				uri.password = IcebergUrlDecode(userinfo.substr(cpos + 1));
			} else {
				uri.user = IcebergUrlDecode(userinfo);
			}
		}

		auto slash_pos = rest.find('/');
		if (slash_pos != string::npos) {
			uri.prefix = StripTrailingSlashes(rest.substr(slash_pos + 1));
			rest = rest.substr(0, slash_pos);
		}

		if (rest.empty()) {
			throw InvalidInputException("Iceberg REST URI \"%s\" is missing host", conn_str);
		}
		if (rest[0] == '[') {
			auto close_b = rest.find(']');
			if (close_b == string::npos) {
				throw InvalidInputException("Invalid IPv6 host in Iceberg REST URI \"%s\"", conn_str);
			}
			uri.host = rest.substr(1, close_b - 1);
			if (close_b + 1 < rest.size() && rest[close_b + 1] == ':') {
				uri.port = static_cast<uint16_t>(std::stoi(rest.substr(close_b + 2)));
			}
		} else {
			auto colon = rest.rfind(':');
			if (colon != string::npos) {
				uri.host = rest.substr(0, colon);
				uri.port = static_cast<uint16_t>(std::stoi(rest.substr(colon + 1)));
			} else {
				uri.host = rest;
			}
		}
	} else {
		throw InvalidInputException("Unsupported Iceberg URI scheme \"%s://\"", uri.scheme);
	}

	if (!query_part.empty()) {
		for (auto &pair : StringUtil::Split(query_part, '&')) {
			auto eq = pair.find('=');
			if (eq == string::npos) {
				continue;
			}
			string k = StringUtil::Lower(pair.substr(0, eq));
			string v = IcebergUrlDecode(pair.substr(eq + 1));
			if ((k == "schema" || k == "namespace") && !v.empty()) {
				uri.schema = v;
			} else if (k == "table" && !v.empty()) {
				uri.table = v;
			} else if (k == "snapshot" && !v.empty()) {
				uri.snapshot_id = std::stoll(v);
			} else if (k == "ref" && !v.empty()) {
				uri.ref = v;
			} else if (k == "warehouse" && !v.empty()) {
				uri.warehouse = v;
			} else if (k == "token" && !v.empty()) {
				uri.token = v;
			} else if (k == "prefix" && !v.empty()) {
				uri.prefix = v;
			} else if (k == "key" && !v.empty()) {
				uri.key_columns.clear();
				for (auto col : StringUtil::Split(v, ',')) {
					StringUtil::Trim(col);
					if (!col.empty()) {
						uri.key_columns.push_back(std::move(col));
					}
				}
			}
		}
	}

	return uri;
}

string IcebergUri::ToRedactedString() const {
	if (!is_rest) {
		string out = "iceberg://" + local_path;
		vector<string> q;
		if (!schema.empty()) {
			q.push_back("schema=" + schema);
		}
		if (snapshot_id >= 0) {
			q.push_back("snapshot=" + to_string(snapshot_id));
		}
		if (!ref.empty()) {
			q.push_back("ref=" + ref);
		}
		if (!q.empty()) {
			out += "?" + StringUtil::Join(q, "&");
		}
		return out;
	}
	string out = StringUtil::Format("%s://%s:%u", scheme, host, port);
	if (!prefix.empty()) {
		out += "/" + prefix;
	}
	vector<string> q;
	if (!warehouse.empty()) {
		q.push_back("warehouse=" + warehouse);
	}
	if (!schema.empty()) {
		q.push_back("schema=" + schema);
	}
	if (!ref.empty()) {
		q.push_back("ref=" + ref);
	}
	if (!q.empty()) {
		out += "?" + StringUtil::Join(q, "&");
	}
	return out;
}

//===--------------------------------------------------------------------===//
// IcebergCatalogClient
//===--------------------------------------------------------------------===//
IcebergCatalogClient::IcebergCatalogClient(const IcebergUri &uri_p) : uri(uri_p), resolved_token(uri_p.token) {
}

int64_t IcebergCatalogClient::ExtractMetadataVersion(const string &filename) {
	string base = IcebergPathUtil::BaseName(filename);
	if (!StringUtil::EndsWith(base, ".metadata.json")) {
		return -1;
	}
	// Pattern 1: v123.metadata.json
	if (base.size() > 1 && (base[0] == 'v' || base[0] == 'V')) {
		string digits;
		idx_t i = 1;
		while (i < base.size() && std::isdigit(static_cast<unsigned char>(base[i]))) {
			digits.push_back(base[i++]);
		}
		if (!digits.empty() && base.substr(i) == ".metadata.json") {
			return std::stoll(digits);
		}
	}
	// Pattern 2: 00003-<uuid>.metadata.json
	string digits;
	idx_t i = 0;
	while (i < base.size() && std::isdigit(static_cast<unsigned char>(base[i]))) {
		digits.push_back(base[i++]);
	}
	if (!digits.empty() && (base[i] == '-' || base.substr(i) == ".metadata.json")) {
		return std::stoll(digits);
	}
	return 0;
}

string IcebergCatalogClient::FindLatestLocalMetadataFile(const string &table_dir) {
	auto fs = FileSystem::CreateLocal();
	if (StringUtil::EndsWith(table_dir, ".metadata.json") && fs->FileExists(table_dir)) {
		return table_dir;
	}
	string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
	if (!fs->DirectoryExists(meta_dir)) {
		throw IOException("Iceberg metadata directory \"%s\" does not exist", meta_dir);
	}

	// 1. Check version-hint.text first.
	string hint_path = IcebergPathUtil::JoinPath(meta_dir, "version-hint.text");
	if (fs->FileExists(hint_path)) {
		string hint = ReadLocalTextFile(hint_path);
		StringUtil::Trim(hint);
		if (!hint.empty()) {
			// Direct filename inside metadata/
			string direct = IcebergPathUtil::JoinPath(meta_dir, hint);
			if (fs->FileExists(direct)) {
				return direct;
			}
			// Version number (e.g. "3" -> v3.metadata.json or 00003-*.metadata.json)
			string vname = IcebergPathUtil::JoinPath(meta_dir, "v" + hint + ".metadata.json");
			if (fs->FileExists(vname)) {
				return vname;
			}
			bool all_digits = true;
			for (char c : hint) {
				if (!std::isdigit(static_cast<unsigned char>(c))) {
					all_digits = false;
					break;
				}
			}
			if (all_digits) {
				int64_t target_ver = std::stoll(hint);
				string matched;
				fs->ListFiles(meta_dir, [&](const string &fname, bool is_dir) {
					if (is_dir || !matched.empty()) {
						return;
					}
					if (ExtractMetadataVersion(fname) == target_ver) {
						matched = IcebergPathUtil::JoinPath(meta_dir, fname);
					}
				});
				if (!matched.empty()) {
					return matched;
				}
			}
		}
	}

	// 2. Fallback: scan metadata/ for highest version *.metadata.json.
	int64_t best_ver = -1;
	string best_file;
	fs->ListFiles(meta_dir, [&](const string &fname, bool is_dir) {
		if (is_dir || !StringUtil::EndsWith(fname, ".metadata.json")) {
			return;
		}
		int64_t ver = ExtractMetadataVersion(fname);
		if (ver > best_ver || (ver == best_ver && fname > IcebergPathUtil::BaseName(best_file))) {
			best_ver = ver;
			best_file = IcebergPathUtil::JoinPath(meta_dir, fname);
		}
	});
	if (best_file.empty()) {
		throw IOException("No Iceberg *.metadata.json file found in \"%s\"", meta_dir);
	}
	return best_file;
}

void IcebergCatalogClient::EnsureRestInitialized() {
	if (rest_initialized || !uri.is_rest) {
		return;
	}
	if (uri.use_https) {
		throw NotImplementedException(
		    "iceberg+https:// requires TLS support not enabled in built-in httplib; use iceberg+rest:// / "
		    "iceberg+http:// or connect via a local TLS proxy");
	}

	// OAuth2 client-credentials exchange if user:password supplied without an explicit token.
	if (resolved_token.empty() && !uri.user.empty() && !uri.password.empty()) {
		string form = "grant_type=client_credentials&client_id=" + UrlEncodeComponent(uri.user) +
		              "&client_secret=" + UrlEncodeComponent(uri.password) + "&scope=catalog";
		int status = 0;
		string resp = RestPost("/v1/oauth/tokens", form, "application/x-www-form-urlencoded", status);
		if (status >= 200 && status < 300) {
			yyjson_doc *doc = yyjson_read(resp.data(), resp.size(), 0);
			if (doc) {
				yyjson_val *tok = yyjson_obj_get(yyjson_doc_get_root(doc), "access_token");
				if (tok && yyjson_is_str(tok)) {
					resolved_token.assign(yyjson_get_str(tok), yyjson_get_len(tok));
				}
				yyjson_doc_free(doc);
			}
		} else {
			throw IOException("Iceberg REST OAuth2 token exchange failed (HTTP %d): %s", status, resp);
		}
	}

	resolved_prefix = uri.prefix;
	// Query /v1/config to discover catalog prefix overrides/defaults.
	string cfg_path = "/v1/config";
	if (!uri.warehouse.empty()) {
		cfg_path += "?warehouse=" + UrlEncodeComponent(uri.warehouse);
	}
	try {
		string body = RestGet(cfg_path);
		yyjson_doc *doc = yyjson_read(body.data(), body.size(), 0);
		if (doc) {
			yyjson_val *root = yyjson_doc_get_root(doc);
			auto read_prefix = [&](const char *section) {
				yyjson_val *obj = yyjson_obj_get(root, section);
				if (obj && yyjson_is_obj(obj)) {
					yyjson_val *p = yyjson_obj_get(obj, "prefix");
					if (p && yyjson_is_str(p) && yyjson_get_len(p) > 0) {
						resolved_prefix.assign(yyjson_get_str(p), yyjson_get_len(p));
					}
				}
			};
			if (resolved_prefix.empty()) {
				read_prefix("defaults");
			}
			read_prefix("overrides");
			yyjson_doc_free(doc);
		}
	} catch (const IOException &) {
		// Some lightweight REST servers omit /v1/config when an explicit prefix is already supplied.
	}

	rest_initialized = true;
}

string IcebergCatalogClient::RestBasePath() const {
	if (resolved_prefix.empty()) {
		return "/v1";
	}
	string p = resolved_prefix;
	while (!p.empty() && p.front() == '/') {
		p = p.substr(1);
	}
	while (!p.empty() && p.back() == '/') {
		p.pop_back();
	}
	return p.empty() ? "/v1" : ("/v1/" + p);
}

string IcebergCatalogClient::RestGet(const string &path) const {
	string base_url = StringUtil::Format("http://%s:%u", uri.host, uri.port);
	duckdb_httplib::Client http(base_url);
	http.set_connection_timeout(15, 0);
	http.set_read_timeout(30, 0);
	duckdb_httplib::Headers headers;
	headers.emplace("Accept", "application/json");
	if (!resolved_token.empty()) {
		headers.emplace("Authorization", "Bearer " + resolved_token);
	}
	auto res = http.Get(path, headers);
	if (!res) {
		throw IOException("Iceberg REST GET %s%s failed: connection error", base_url, path);
	}
	if (res->status < 200 || res->status >= 300) {
		throw IOException("Iceberg REST GET %s failed (HTTP %d): %s", path, res->status, res->body);
	}
	return res->body;
}

string IcebergCatalogClient::RestPost(const string &path, const string &body, const string &content_type,
                                      int &out_status) const {
	string base_url = StringUtil::Format("http://%s:%u", uri.host, uri.port);
	duckdb_httplib::Client http(base_url);
	http.set_connection_timeout(15, 0);
	http.set_read_timeout(30, 0);
	duckdb_httplib::Headers headers;
	headers.emplace("Accept", "application/json");
	if (!resolved_token.empty()) {
		headers.emplace("Authorization", "Bearer " + resolved_token);
	}
	auto res = http.Post(path, headers, body, content_type);
	if (!res) {
		throw IOException("Iceberg REST POST %s%s failed: connection error", base_url, path);
	}
	out_status = res->status;
	return res->body;
}

IcebergLoadedTable IcebergCatalogClient::LoadTable(const string &namespace_name, const string &table_name,
                                                   const string &pinned_metadata_loc, const string &table_location_hint,
                                                   optional_ptr<ClientContext> context) {
	if (!pinned_metadata_loc.empty()) {
		string local_meta = IcebergPathUtil::UriToLocalPath(pinned_metadata_loc);
		auto fs = FileSystem::CreateLocal();
		if (fs->FileExists(local_meta)) {
			IcebergLoadedTable loaded;
			loaded.namespace_name = namespace_name;
			loaded.table_name = table_name;
			loaded.metadata_location = local_meta;
			loaded.metadata = IcebergMetadataCodec::ReadMetadataFile(local_meta, context);
			loaded.table_location = loaded.metadata.location.empty()
			                            ? IcebergPathUtil::ParentDir(IcebergPathUtil::ParentDir(local_meta))
			                            : loaded.metadata.location;
			return loaded;
		}
	}

	if (!uri.is_rest) {
		string table_dir =
		    table_location_hint.empty() ? uri.local_path : IcebergPathUtil::UriToLocalPath(table_location_hint);
		auto fs = FileSystem::CreateLocal();
		if (!StringUtil::EndsWith(table_dir, ".metadata.json") &&
		    !fs->DirectoryExists(IcebergPathUtil::JoinPath(table_dir, "metadata"))) {
			// Resolve inside warehouse directory.
			string candidate =
			    namespace_name.empty() || namespace_name == "default"
			        ? IcebergPathUtil::JoinPath(table_dir, table_name)
			        : IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(table_dir, namespace_name), table_name);
			if (fs->DirectoryExists(IcebergPathUtil::JoinPath(candidate, "metadata"))) {
				table_dir = candidate;
			} else {
				string flat = IcebergPathUtil::JoinPath(table_dir, table_name);
				if (fs->DirectoryExists(IcebergPathUtil::JoinPath(flat, "metadata"))) {
					table_dir = flat;
				}
			}
		}

		string meta_file = FindLatestLocalMetadataFile(table_dir);
		IcebergLoadedTable loaded;
		loaded.namespace_name = namespace_name.empty() ? "default" : namespace_name;
		loaded.table_name = table_name.empty() ? IcebergPathUtil::BaseName(table_dir) : table_name;
		loaded.metadata_location = meta_file;
		loaded.metadata = IcebergMetadataCodec::ReadMetadataFile(meta_file, context);
		loaded.table_location = loaded.metadata.location.empty() ? IcebergPathUtil::LocalPathToFileUri(table_dir)
		                                                         : loaded.metadata.location;
		if (loaded.metadata.location.empty()) {
			loaded.metadata.location = loaded.table_location;
		}
		return loaded;
	}

	// REST Catalog GET /v1/{prefix}/namespaces/{ns}/tables/{table}
	EnsureRestInitialized();
	string ns = namespace_name.empty() ? (uri.schema.empty() ? "default" : uri.schema) : namespace_name;
	string path = StringUtil::Format("%s/namespaces/%s/tables/%s", RestBasePath(), EncodeRestNamespace(ns),
	                                 UrlEncodeComponent(table_name));
	string body = RestGet(path);

	yyjson_doc *doc = yyjson_read(body.data(), body.size(), 0);
	if (!doc) {
		throw IOException("Invalid JSON returned by Iceberg REST LoadTable(%s.%s)", ns, table_name);
	}
	struct DocGuard {
		yyjson_doc *d;
		~DocGuard() {
			yyjson_doc_free(d);
		}
	} guard {doc};

	yyjson_val *root = yyjson_doc_get_root(doc);
	IcebergLoadedTable loaded;
	loaded.namespace_name = ns;
	loaded.table_name = table_name;

	yyjson_val *mloc = yyjson_obj_get(root, "metadata-location");
	if (mloc && yyjson_is_str(mloc)) {
		loaded.metadata_location.assign(yyjson_get_str(mloc), yyjson_get_len(mloc));
	}

	yyjson_val *meta_val = yyjson_obj_get(root, "metadata");
	if (meta_val && yyjson_is_obj(meta_val)) {
		char *raw = yyjson_val_write(meta_val, 0, nullptr);
		if (!raw) {
			throw IOException("Failed to extract inline Iceberg metadata JSON from REST response");
		}
		string meta_str(raw);
		free(raw);
		loaded.metadata = IcebergMetadataCodec::ParseMetadataJson(meta_str);
	} else if (!loaded.metadata_location.empty()) {
		loaded.metadata =
		    IcebergMetadataCodec::ReadMetadataFile(IcebergPathUtil::UriToLocalPath(loaded.metadata_location), context);
	} else {
		throw IOException("Iceberg REST LoadTable response missing both \"metadata\" and \"metadata-location\"");
	}
	loaded.table_location = loaded.metadata.location;
	return loaded;
}

vector<IcebergLoadedTable> IcebergCatalogClient::IntrospectTables(const string &schema_override,
                                                                  const string &table_filter) {
	vector<IcebergLoadedTable> tables;
	string eff_schema = !schema_override.empty() ? schema_override : uri.schema;
	string eff_table = !table_filter.empty() ? table_filter : uri.table;

	if (!uri.is_rest) {
		auto fs = FileSystem::CreateLocal();
		string root = uri.local_path;

		// Case 1: direct *.metadata.json file
		if (StringUtil::EndsWith(root, ".metadata.json") && fs->FileExists(root)) {
			string table_dir = IcebergPathUtil::ParentDir(IcebergPathUtil::ParentDir(root));
			string tname = eff_table.empty() ? IcebergPathUtil::BaseName(table_dir) : eff_table;
			string ns = eff_schema.empty() ? "default" : eff_schema;
			tables.push_back(LoadTable(ns, tname, root, table_dir));
			return tables;
		}

		// Case 2: single Iceberg table directory (<root>/metadata exists)
		if (fs->DirectoryExists(IcebergPathUtil::JoinPath(root, "metadata"))) {
			string tname = eff_table.empty() ? IcebergPathUtil::BaseName(root) : eff_table;
			string ns = eff_schema.empty() ? "default" : eff_schema;
			tables.push_back(LoadTable(ns, tname, "", root));
			return tables;
		}

		// Case 3: local warehouse directory
		if (!fs->DirectoryExists(root)) {
			throw IOException("Iceberg path \"%s\" does not exist", root);
		}

		auto scan_namespace_dir = [&](const string &ns_name, const string &ns_dir) {
			fs->ListFiles(ns_dir, [&](const string &entry, bool is_dir) {
				if (!is_dir) {
					return;
				}
				if (!eff_table.empty() && !StringUtil::CIEquals(entry, eff_table)) {
					return;
				}
				string candidate = IcebergPathUtil::JoinPath(ns_dir, entry);
				if (fs->DirectoryExists(IcebergPathUtil::JoinPath(candidate, "metadata"))) {
					tables.push_back(LoadTable(ns_name, entry, "", candidate));
				}
			});
		};

		if (!eff_schema.empty()) {
			string ns_dir = IcebergPathUtil::JoinPath(root, eff_schema);
			if (fs->DirectoryExists(ns_dir)) {
				scan_namespace_dir(eff_schema, ns_dir);
			}
		} else {
			// Scan direct child tables (default namespace) AND nested <ns>/<table> directories.
			fs->ListFiles(root, [&](const string &entry, bool is_dir) {
				if (!is_dir) {
					return;
				}
				string sub = IcebergPathUtil::JoinPath(root, entry);
				if (fs->DirectoryExists(IcebergPathUtil::JoinPath(sub, "metadata"))) {
					if (eff_table.empty() || StringUtil::CIEquals(entry, eff_table)) {
						tables.push_back(LoadTable("default", entry, "", sub));
					}
				} else {
					scan_namespace_dir(entry, sub);
				}
			});
		}

		std::sort(tables.begin(), tables.end(),
		          [](const IcebergLoadedTable &a, const IcebergLoadedTable &b) { return a.table_name < b.table_name; });
		return tables;
	}

	// REST Catalog discovery
	EnsureRestInitialized();
	vector<string> namespaces;
	if (!eff_schema.empty()) {
		namespaces.push_back(eff_schema);
	} else {
		string body = RestGet(RestBasePath() + "/namespaces");
		yyjson_doc *doc = yyjson_read(body.data(), body.size(), 0);
		if (doc) {
			yyjson_val *ns_arr = yyjson_obj_get(yyjson_doc_get_root(doc), "namespaces");
			if (ns_arr && yyjson_is_arr(ns_arr)) {
				idx_t idx = 0;
				idx_t max = 0;
				yyjson_val *ns_item = nullptr;
				yyjson_arr_foreach(ns_arr, idx, max, ns_item) {
					if (yyjson_is_arr(ns_item)) {
						vector<string> parts;
						idx_t pidx = 0;
						idx_t pmax = 0;
						yyjson_val *p = nullptr;
						yyjson_arr_foreach(ns_item, pidx, pmax, p) {
							if (yyjson_is_str(p)) {
								parts.emplace_back(yyjson_get_str(p), yyjson_get_len(p));
							}
						}
						if (!parts.empty()) {
							namespaces.push_back(StringUtil::Join(parts, "."));
						}
					}
				}
			}
			yyjson_doc_free(doc);
		}
	}

	for (auto &ns : namespaces) {
		if (!eff_table.empty()) {
			tables.push_back(LoadTable(ns, eff_table));
			continue;
		}
		string path = StringUtil::Format("%s/namespaces/%s/tables", RestBasePath(), EncodeRestNamespace(ns));
		string body = RestGet(path);
		yyjson_doc *doc = yyjson_read(body.data(), body.size(), 0);
		if (!doc) {
			continue;
		}
		yyjson_val *idents = yyjson_obj_get(yyjson_doc_get_root(doc), "identifiers");
		if (idents && yyjson_is_arr(idents)) {
			idx_t idx = 0;
			idx_t max = 0;
			yyjson_val *ident = nullptr;
			yyjson_arr_foreach(idents, idx, max, ident) {
				yyjson_val *name_v = yyjson_obj_get(ident, "name");
				if (name_v && yyjson_is_str(name_v)) {
					string tname(yyjson_get_str(name_v), yyjson_get_len(name_v));
					tables.push_back(LoadTable(ns, tname));
				}
			}
		}
		yyjson_doc_free(doc);
	}

	std::sort(tables.begin(), tables.end(),
	          [](const IcebergLoadedTable &a, const IcebergLoadedTable &b) { return a.table_name < b.table_name; });
	return tables;
}

//===--------------------------------------------------------------------===//
// IcebergScanEngine
//===--------------------------------------------------------------------===//
namespace {

using IcebergPosDeleteMap = unordered_map<string, unordered_map<int64_t, int64_t>>;

struct IcebergLoadedEqDeleteSet {
	int64_t sequence_number = 0;
	vector<string> col_names;
	unordered_set<string> deleted_keys;
};

struct IcebergGroupFileInfo {
	const IcebergManifestEntry *entry = nullptr;
	string resolved_data_path;
	string canon_resolved_path;
	const unordered_map<int64_t, int64_t> *pos_del_map = nullptr;
};

bool HasStaticNonOptionalFilters(optional_ptr<TableFilterSet> filters) {
	if (!filters) {
		return false;
	}
	for (auto &kv : *filters) {
		if (!ExpressionFilter::IsOptionalFilter(kv.Filter())) {
			return true;
		}
	}
	return false;
}

string MakeIcebergSnapshotCacheKey(const IcebergTableMetadata &meta, const IcebergSnapshot &snap) {
	return StringUtil::Format("iceberg_snap_cdc|%s|%s|snap=%lld|schema=%d|ml=%s",
	                          IcebergPathUtil::CanonicalizePathKey(meta.location), meta.table_uuid, snap.snapshot_id,
	                          snap.schema_id, IcebergPathUtil::CanonicalizePathKey(snap.manifest_list));
}

void LoadSnapshotManifests(ClientContext &context, const IcebergTableMetadata &meta, const IcebergSnapshot &snap,
                           const IcebergSchema &schema, const ColumnList &table_columns,
                           const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
                           bool prune_data_files, vector<IcebergManifestEntry> &out_data_entries,
                           vector<const IcebergManifestEntry *> &out_surviving_data,
                           vector<IcebergManifestEntry> &out_pos_deletes, vector<IcebergManifestEntry> &out_eq_deletes,
                           IcebergScanStats &stats) {
	string manifest_list_path = IcebergPathUtil::ResolveToLocalPath(meta.location, snap.manifest_list);
	auto manifest_list = IcebergManifestCodec::ReadManifestList(manifest_list_path, &context);

	for (auto &ml : manifest_list) {
		string mpath = IcebergPathUtil::ResolveToLocalPath(meta.location, ml.manifest_path);
		auto entries = IcebergManifestCodec::ReadManifestFile(mpath, ml, &context);
		for (auto &e : entries) {
			if (e.data_file.content == IcebergDataFileContent::DATA) {
				out_data_entries.push_back(std::move(e));
			} else if (e.data_file.content == IcebergDataFileContent::POSITION_DELETES) {
				out_pos_deletes.push_back(std::move(e));
			} else if (e.data_file.content == IcebergDataFileContent::EQUALITY_DELETES) {
				out_eq_deletes.push_back(std::move(e));
			}
		}
	}

	stats.total_data_files = out_data_entries.size();
	stats.position_delete_files = out_pos_deletes.size();
	stats.equality_delete_files = out_eq_deletes.size();

	out_surviving_data.reserve(out_data_entries.size());
	for (auto &de : out_data_entries) {
		if (!prune_data_files || IcebergManifestPruner::FileMatchesFilters(context, de.data_file, schema, table_columns,
		                                                                   column_ids, filters)) {
			out_surviving_data.push_back(&de);
		} else {
			stats.pruned_data_files++;
		}
	}
	stats.scanned_data_files = out_surviving_data.size();
}

void LoadSnapshotDeletes(ClientContext &context, const IcebergTableMetadata &meta, const IcebergSchema &schema,
                         unique_ptr<Connection> &pq_conn, const vector<IcebergManifestEntry> &pos_delete_entries,
                         const vector<IcebergManifestEntry> &eq_delete_entries, IcebergPosDeleteMap &pos_deletes,
                         vector<IcebergLoadedEqDeleteSet> &eq_delete_sets, unordered_set<string> &extra_eq_cols) {
	// 1. Load Position Delete maps: canonical_data_file_path -> (pos -> max_delete_sequence_number).
	for (auto &pde : pos_delete_entries) {
		string del_path = IcebergPathUtil::ResolveToLocalPath(meta.location, pde.data_file.file_path);
		auto pq_schema = InspectParquetTopLevelSchemaCached(context, pq_conn, del_path);
		string fp_col = "file_path";
		string pos_col = "pos";
		auto fp_it = pq_schema.field_id_to_name.find(ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID);
		if (fp_it != pq_schema.field_id_to_name.end()) {
			fp_col = fp_it->second;
		}
		auto pos_it = pq_schema.field_id_to_name.find(ICEBERG_POS_DELETE_POS_FIELD_ID);
		if (pos_it != pq_schema.field_id_to_name.end()) {
			pos_col = pos_it->second;
		}
		if (!pq_conn) {
			pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
		}
		string sql = StringUtil::Format("SELECT CAST(%s AS VARCHAR), CAST(%s AS BIGINT) FROM read_parquet(%s);",
		                                SqlQuoteIdent(fp_col), SqlQuoteIdent(pos_col), SqlEscapeString(del_path));
		auto res = pq_conn->Query(sql);
		if (res->HasError()) {
			throw IOException("Failed to read Iceberg position delete file \"%s\": %s", del_path, res->GetError());
		}
		string last_raw_fp;
		unordered_map<int64_t, int64_t> *last_file_map = nullptr;
		for (auto &chunk : res->Collection().Chunks()) {
			auto fp_vals = chunk.data[0].Values<string_t>();
			auto pos_vals = chunk.data[1].Values<int64_t>();
			for (idx_t r = 0; r < chunk.size(); r++) {
				auto fp_e = fp_vals[r];
				auto pos_e = pos_vals[r];
				if (!fp_e.IsValid() || !pos_e.IsValid()) {
					continue;
				}
				const auto &sv = fp_e.GetValue();
				if (!last_file_map || sv.GetSize() != last_raw_fp.size() ||
				    memcmp(sv.GetData(), last_raw_fp.data(), sv.GetSize()) != 0) {
					last_raw_fp.assign(sv.GetData(), sv.GetSize());
					string resolved_fp = IcebergPathUtil::ResolveToLocalPath(meta.location, last_raw_fp);
					string canon_fp = IcebergPathUtil::CanonicalizePathKey(resolved_fp);
					last_file_map = &pos_deletes[canon_fp];
				}
				int64_t pos_idx = pos_e.GetValue();
				auto existing = last_file_map->find(pos_idx);
				if (existing == last_file_map->end() || pde.sequence_number > existing->second) {
					(*last_file_map)[pos_idx] = pde.sequence_number;
				}
			}
		}
	}

	// 2. Load Equality Delete sets (each keyed on its equality_ids fields).
	string key_scratch;
	for (auto &ede : eq_delete_entries) {
		if (ede.data_file.equality_ids.empty()) {
			continue;
		}
		string del_path = IcebergPathUtil::ResolveToLocalPath(meta.location, ede.data_file.file_path);
		auto pq_schema = InspectParquetTopLevelSchemaCached(context, pq_conn, del_path);

		IcebergLoadedEqDeleteSet eq_set;
		eq_set.sequence_number = ede.sequence_number;
		vector<string> select_exprs;
		vector<idx_t> eq_col_indices;
		for (int32_t eid : ede.data_file.equality_ids) {
			auto f = schema.FindFieldById(eid);
			if (!f) {
				continue;
			}
			string pq_col;
			auto fid_it = pq_schema.field_id_to_name.find(eid);
			if (fid_it != pq_schema.field_id_to_name.end()) {
				pq_col = fid_it->second;
			} else {
				auto nm_it = pq_schema.lower_name_to_name.find(StringUtil::Lower(f->name));
				if (nm_it != pq_schema.lower_name_to_name.end()) {
					pq_col = nm_it->second;
				}
			}
			if (pq_col.empty()) {
				continue;
			}
			eq_col_indices.push_back(eq_set.col_names.size());
			eq_set.col_names.push_back(f->name);
			extra_eq_cols.insert(f->name);
			select_exprs.push_back(
			    StringUtil::Format("CAST(%s AS %s)", SqlQuoteIdent(pq_col), f->duck_type.ToString()));
		}
		if (select_exprs.empty()) {
			continue;
		}
		if (!pq_conn) {
			pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
		}
		string sql = StringUtil::Format("SELECT %s FROM read_parquet(%s);", StringUtil::Join(select_exprs, ", "),
		                                SqlEscapeString(del_path));
		auto res = pq_conn->Query(sql);
		if (res->HasError()) {
			throw IOException("Failed to read Iceberg equality delete file \"%s\": %s", del_path, res->GetError());
		}
		for (auto &chunk : res->Collection().Chunks()) {
			vector<IcebergChunkColFormat> col_formats(eq_set.col_names.size());
			for (idx_t c = 0; c < eq_set.col_names.size(); c++) {
				chunk.data[c].ToUnifiedFormat(col_formats[c].format);
				col_formats[c].type_id = chunk.data[c].GetType().id();
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				FormatIcebergKeyFromFormats(chunk, col_formats, eq_col_indices, r, key_scratch);
				eq_set.deleted_keys.insert(key_scratch);
			}
		}
		if (!eq_set.deleted_keys.empty()) {
			eq_delete_sets.push_back(std::move(eq_set));
		}
	}
}

using IcebergChunkConsumer =
    std::function<void(DataChunk &chunk, idx_t nrows, const vector<const IcebergGroupFileInfo *> *row_files,
                       const vector<int64_t> *row_positions, const SelectionVector *keep_sel, idx_t keep_count)>;

void ExecuteMergedParquetGroups(ClientContext &context, const IcebergTableMetadata &meta, const IcebergSchema &schema,
                                unique_ptr<Connection> &pq_conn,
                                const vector<const IcebergManifestEntry *> &surviving_data,
                                const vector<string> &read_cols, const vector<LogicalType> &read_types,
                                bool need_file_row_number, const IcebergPosDeleteMap &pos_deletes,
                                const vector<IcebergLoadedEqDeleteSet> &eq_delete_sets, IcebergScanStats &stats,
                                const IcebergChunkConsumer &on_chunk) {
	// Precompute identity partition source field -> partition name map (for partition column backfill).
	unordered_map<int32_t, string> identity_part_by_source_id;
	for (auto &ps : meta.partition_specs) {
		for (auto &pf : ps.fields) {
			if (StringUtil::CIEquals(pf.transform, "identity")) {
				identity_part_by_source_id[pf.source_id] = pf.name;
			}
		}
	}

	unordered_map<string, idx_t> col_name_to_read_idx;
	col_name_to_read_idx.reserve(read_cols.size());
	for (idx_t c = 0; c < read_cols.size(); c++) {
		col_name_to_read_idx[StringUtil::Lower(read_cols[c])] = c;
	}

	// Precompute equality delete column indices inside read_cols + track which columns need ToUnifiedFormat.
	vector<vector<idx_t>> eq_col_indices(eq_delete_sets.size());
	vector<bool> need_eq_col_format(read_cols.size(), false);
	for (idx_t s = 0; s < eq_delete_sets.size(); s++) {
		eq_col_indices[s].reserve(eq_delete_sets[s].col_names.size());
		for (auto &cn : eq_delete_sets[s].col_names) {
			auto it = col_name_to_read_idx.find(StringUtil::Lower(cn));
			idx_t idx = (it != col_name_to_read_idx.end()) ? it->second : DConstants::INVALID_INDEX;
			eq_col_indices[s].push_back(idx);
			if (idx != DConstants::INVALID_INDEX) {
				need_eq_col_format[idx] = true;
			}
		}
	}

	struct ParquetProjectionGroup {
		vector<string> select_exprs;
		vector<IcebergGroupFileInfo> files;
		string filename_col = "__graft_iceberg_filename";
		bool file_row_num_collision = false;
		bool has_pos_deletes = false;
		int64_t min_sequence_number = NumericLimits<int64_t>::Maximum();
	};

	vector<string> group_order;
	unordered_map<string, ParquetProjectionGroup> groups;

	for (auto *de : surviving_data) {
		string data_path = IcebergPathUtil::ResolveToLocalPath(meta.location, de->data_file.file_path);
		string canon_resolved = IcebergPathUtil::CanonicalizePathKey(data_path);
		auto pq_schema = InspectParquetTopLevelSchemaCached(context, pq_conn, data_path);

		const unordered_map<int64_t, int64_t> *pos_del_ptr = nullptr;
		auto pd_it = pos_deletes.find(canon_resolved);
		if (pd_it != pos_deletes.end()) {
			pos_del_ptr = &pd_it->second;
		} else {
			string canon_entry = IcebergPathUtil::CanonicalizePathKey(de->data_file.file_path);
			auto pd_fallback = pos_deletes.find(canon_entry);
			if (pd_fallback != pos_deletes.end()) {
				pos_del_ptr = &pd_fallback->second;
			}
		}

		bool has_file_row_num_col =
		    (pq_schema.lower_name_to_name.find("file_row_number") != pq_schema.lower_name_to_name.end());
		bool potential_frn_collision = (need_file_row_number || !pos_deletes.empty()) && has_file_row_num_col;

		string filename_col = "__graft_iceberg_filename";
		idx_t fn_suffix = 1;
		while (pq_schema.lower_name_to_name.find(filename_col) != pq_schema.lower_name_to_name.end()) {
			filename_col = "__graft_iceberg_filename_" + to_string(fn_suffix++);
		}

		vector<string> select_exprs;
		select_exprs.reserve(read_cols.size() + 2);
		string sig;
		sig.reserve(read_cols.size() * 32 + 64);

		for (idx_t c = 0; c < read_cols.size(); c++) {
			const auto &col_name = read_cols[c];
			const auto &target_type = read_types[c];
			auto ice_f = schema.FindFieldByName(col_name);

			string pq_col;
			if (ice_f) {
				auto fid_it = pq_schema.field_id_to_name.find(ice_f->id);
				if (fid_it != pq_schema.field_id_to_name.end()) {
					pq_col = fid_it->second;
				}
			}
			if (pq_col.empty()) {
				auto nm_it = pq_schema.lower_name_to_name.find(StringUtil::Lower(col_name));
				if (nm_it != pq_schema.lower_name_to_name.end()) {
					pq_col = nm_it->second;
				}
			}

			if (!pq_col.empty()) {
				string pq_type;
				auto pt_it = pq_schema.name_to_duckdb_type.find(pq_col);
				if (pt_it != pq_schema.name_to_duckdb_type.end()) {
					pq_type = pt_it->second;
				}
				select_exprs.push_back(
				    StringUtil::Format("CAST(%s AS %s)", SqlQuoteIdent(pq_col), target_type.ToString()));
				sig += pq_col;
				sig.push_back('|');
				sig += pq_type;
				sig.push_back('|');
				sig += target_type.ToString();
				sig += "||";
			} else {
				Value part_val;
				bool found_part = false;
				if (ice_f) {
					auto pid_it = identity_part_by_source_id.find(ice_f->id);
					if (pid_it != identity_part_by_source_id.end()) {
						auto pvit = de->data_file.partition_values.find(pid_it->second);
						if (pvit != de->data_file.partition_values.end() && !pvit->second.IsNull()) {
							part_val = pvit->second.DefaultCastAs(target_type);
							found_part = true;
						}
					}
				}
				string backfill_sql =
				    found_part ? StringUtil::Format("CAST(%s AS %s)", part_val.ToSQLString(), target_type.ToString())
				               : ("CAST(NULL AS " + target_type.ToString() + ")");
				select_exprs.push_back(backfill_sql);
				sig += "||";
				sig += target_type.ToString();
				sig.push_back('|');
				sig += backfill_sql;
				sig.push_back('|');
			}
		}

		sig += "|frn=";
		sig += potential_frn_collision ? ("1|" + canon_resolved) : "0";
		sig += "|fn=" + filename_col;

		auto git = groups.find(sig);
		if (git == groups.end()) {
			group_order.push_back(sig);
			ParquetProjectionGroup g;
			g.select_exprs = std::move(select_exprs);
			g.filename_col = filename_col;
			g.file_row_num_collision = potential_frn_collision;
			git = groups.emplace(sig, std::move(g)).first;
		}
		auto &grp = git->second;
		if (pos_del_ptr && !pos_del_ptr->empty()) {
			grp.has_pos_deletes = true;
		}
		grp.min_sequence_number = MinValue<int64_t>(grp.min_sequence_number, de->sequence_number);

		IcebergGroupFileInfo fi;
		fi.entry = de;
		fi.resolved_data_path = std::move(data_path);
		fi.canon_resolved_path = std::move(canon_resolved);
		fi.pos_del_map = pos_del_ptr;
		grp.files.push_back(std::move(fi));
	}

	if (!pq_conn) {
		pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
	}

	string key_scratch;
	SelectionVector keep_sel(STANDARD_VECTOR_SIZE);
	vector<const IcebergGroupFileInfo *> row_files;
	vector<int64_t> row_positions;

	for (const auto &sig : group_order) {
		auto &grp = groups.at(sig);
		bool group_needs_pos = need_file_row_number || grp.has_pos_deletes;
		bool group_needs_eq = false;
		for (auto &eq_set : eq_delete_sets) {
			if (eq_set.sequence_number > grp.min_sequence_number) {
				group_needs_eq = true;
				break;
			}
		}
		bool group_needs_filename =
		    (grp.files.size() > 1) && (need_file_row_number || group_needs_pos || group_needs_eq);
		bool use_row_number_window = grp.file_row_num_collision && group_needs_pos;

		unordered_map<string, const IcebergGroupFileInfo *> path_to_file;
		if (group_needs_filename) {
			path_to_file.reserve(grp.files.size());
			for (auto &fi : grp.files) {
				path_to_file[fi.canon_resolved_path] = &fi;
			}
		}

		vector<string> exprs = grp.select_exprs;
		if (exprs.empty()) {
			exprs.push_back("1 AS __graft_dummy");
		}
		idx_t filename_col_idx = DConstants::INVALID_INDEX;
		if (group_needs_filename) {
			filename_col_idx = exprs.size();
			exprs.push_back(SqlQuoteIdent(grp.filename_col));
		}
		idx_t pos_col_idx = DConstants::INVALID_INDEX;
		if (group_needs_pos) {
			pos_col_idx = exprs.size();
			if (use_row_number_window) {
				exprs.push_back("CAST((row_number() OVER () - 1) AS BIGINT)");
			} else {
				exprs.push_back("CAST(file_row_number AS BIGINT)");
			}
		}

		string from_arg;
		if (grp.files.size() == 1) {
			from_arg = SqlEscapeString(grp.files[0].resolved_data_path);
		} else {
			vector<string> quoted_paths;
			quoted_paths.reserve(grp.files.size());
			for (auto &fi : grp.files) {
				quoted_paths.push_back(SqlEscapeString(fi.resolved_data_path));
			}
			from_arg = "[" + StringUtil::Join(quoted_paths, ", ") + "]";
		}

		string read_opts;
		if (group_needs_filename) {
			read_opts += ", filename=" + SqlEscapeString(grp.filename_col);
		}
		if (group_needs_pos && !use_row_number_window) {
			read_opts += ", file_row_number=true";
		}

		string sql = StringUtil::Format("SELECT %s FROM read_parquet(%s%s);", StringUtil::Join(exprs, ", "), from_arg,
		                                read_opts);
		auto res = pq_conn->Query(sql);
		if (res->HasError()) {
			throw IOException("Failed to read Iceberg Parquet data batch: %s", res->GetError());
		}
		IcebergCacheMetrics::RecordMergedParquetBatch();

		string last_raw_fn;
		const IcebergGroupFileInfo *last_file_info = (grp.files.size() == 1) ? &grp.files[0] : nullptr;

		for (auto &chunk : res->Collection().Chunks()) {
			idx_t nrows = chunk.size();
			if (nrows == 0) {
				continue;
			}

			if (!need_file_row_number && !group_needs_pos && !group_needs_eq) {
				on_chunk(chunk, nrows, nullptr, nullptr, nullptr, nrows);
				continue;
			}

			unique_ptr<VectorIterator<string_t>> fn_iter;
			if (group_needs_filename) {
				fn_iter = make_uniq<VectorIterator<string_t>>(chunk.data[filename_col_idx]);
			}
			unique_ptr<VectorIterator<int64_t>> pos_iter;
			if (group_needs_pos) {
				pos_iter = make_uniq<VectorIterator<int64_t>>(chunk.data[pos_col_idx]);
			}

			vector<IcebergChunkColFormat> col_formats;
			if (group_needs_eq) {
				col_formats.resize(read_cols.size());
				for (idx_t c = 0; c < read_cols.size(); c++) {
					if (need_eq_col_format[c]) {
						chunk.data[c].ToUnifiedFormat(col_formats[c].format);
						col_formats[c].type_id = chunk.data[c].GetType().id();
					}
				}
			}

			bool track_row_meta = need_file_row_number;
			if (track_row_meta) {
				row_files.resize(nrows);
				row_positions.resize(nrows);
			}

			idx_t keep_count = 0;
			for (idx_t r = 0; r < nrows; r++) {
				const IcebergGroupFileInfo *file_info = last_file_info;
				if (group_needs_filename) {
					auto fn_e = (*fn_iter)[r];
					if (fn_e.IsValid()) {
						const auto &sv = fn_e.GetValue();
						if (!last_file_info || sv.GetSize() != last_raw_fn.size() ||
						    memcmp(sv.GetData(), last_raw_fn.data(), sv.GetSize()) != 0) {
							last_raw_fn.assign(sv.GetData(), sv.GetSize());
							string canon_fn = IcebergPathUtil::CanonicalizePathKey(last_raw_fn);
							auto fit = path_to_file.find(canon_fn);
							if (fit == path_to_file.end()) {
								throw IOException("Iceberg merged Parquet scan could not map filename \"%s\"",
								                  last_raw_fn);
							}
							last_file_info = fit->second;
						}
						file_info = last_file_info;
					}
				}

				int64_t file_pos = -1;
				if (group_needs_pos) {
					auto pos_e = (*pos_iter)[r];
					if (pos_e.IsValid()) {
						file_pos = pos_e.GetValue();
					}
				}

				if (file_info && file_info->pos_del_map) {
					auto pit = file_info->pos_del_map->find(file_pos);
					if (pit != file_info->pos_del_map->end() && pit->second >= file_info->entry->sequence_number) {
						stats.rows_deleted_by_pos++;
						continue;
					}
				}

				if (group_needs_eq && file_info) {
					bool eq_deleted = false;
					for (idx_t s = 0; s < eq_delete_sets.size(); s++) {
						const auto &eq_set = eq_delete_sets[s];
						if (eq_set.sequence_number > file_info->entry->sequence_number) {
							bool valid_cols = true;
							for (auto idx : eq_col_indices[s]) {
								if (idx == DConstants::INVALID_INDEX) {
									valid_cols = false;
									break;
								}
							}
							if (!valid_cols) {
								continue;
							}
							FormatIcebergKeyFromFormats(chunk, col_formats, eq_col_indices[s], r, key_scratch);
							if (eq_set.deleted_keys.count(key_scratch)) {
								eq_deleted = true;
								break;
							}
						}
					}
					if (eq_deleted) {
						stats.rows_deleted_by_eq++;
						continue;
					}
				}

				if (track_row_meta) {
					row_files[r] = file_info;
					row_positions[r] = file_pos;
				}
				keep_sel.set_index(keep_count++, r);
			}

			if (keep_count > 0) {
				on_chunk(chunk, nrows, track_row_meta ? &row_files : nullptr, track_row_meta ? &row_positions : nullptr,
				         (keep_count == nrows ? nullptr : &keep_sel), keep_count);
			}
		}
	}
}

void AppendProjectedChunkToCollection(DataChunk &chunk, idx_t nrows, const vector<idx_t> &proj_indices,
                                      const vector<LogicalType> &target_types, const SelectionVector *keep_sel,
                                      idx_t keep_count, ColumnDataCollection &target,
                                      ColumnDataAppendState &append_state) {
	if (keep_count == 0) {
		return;
	}
	DataChunk proj_chunk;
	proj_chunk.InitializeEmpty(target_types);
	for (idx_t c = 0; c < proj_indices.size(); c++) {
		proj_chunk.data[c].Reference(chunk.data[proj_indices[c]]);
	}
	proj_chunk.SetCardinalityUnsafe(nrows);
	if (keep_sel && keep_count < nrows) {
		proj_chunk.Slice(*keep_sel, keep_count);
	}
	target.Append(append_state, proj_chunk);
}

} // namespace

IcebergScanStats IcebergScanEngine::GetLastScanStats() {
	lock_guard<mutex> guard(g_iceberg_stats_lock);
	return g_last_iceberg_scan_stats;
}

IcebergCacheStats IcebergScanEngine::GetCacheStats() {
	return IcebergCacheMetrics::Snapshot();
}

void IcebergScanEngine::ResetCacheStats() {
	IcebergCacheMetrics::Reset();
}

void IcebergScanEngine::ScanSnapshot(ClientContext &context, const IcebergTableMetadata &meta, int64_t snapshot_id,
                                     const string &ref_name, const vector<string> &fetch_cols,
                                     const ColumnList &table_columns, const vector<column_t> &column_ids,
                                     optional_ptr<TableFilterSet> filters, const RowCallback &callback,
                                     optional_ptr<IcebergScanStats> out_stats) {
	IcebergScanStats stats;
	auto record_stats = [&]() {
		if (out_stats) {
			*out_stats = stats;
		}
		lock_guard<mutex> guard(g_iceberg_stats_lock);
		g_last_iceberg_scan_stats = stats;
	};

	auto snap = meta.ResolveSnapshot(snapshot_id, ref_name);
	if (!snap || snap->manifest_list.empty()) {
		record_stats();
		return;
	}

	const auto &schema = meta.GetSchemaById(snap->schema_id);
	vector<IcebergManifestEntry> data_entries;
	vector<const IcebergManifestEntry *> surviving_data;
	vector<IcebergManifestEntry> pos_delete_entries;
	vector<IcebergManifestEntry> eq_delete_entries;
	LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, true, data_entries,
	                      surviving_data, pos_delete_entries, eq_delete_entries, stats);
	if (surviving_data.empty()) {
		record_stats();
		return;
	}

	unique_ptr<Connection> pq_conn;
	IcebergPosDeleteMap pos_deletes;
	vector<IcebergLoadedEqDeleteSet> eq_delete_sets;
	unordered_set<string> extra_eq_cols;
	LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
	                    eq_delete_sets, extra_eq_cols);

	vector<string> read_cols = fetch_cols;
	unordered_set<string> read_col_set(read_cols.begin(), read_cols.end());
	for (auto &ec : extra_eq_cols) {
		if (!read_col_set.count(ec)) {
			read_cols.push_back(ec);
			read_col_set.insert(ec);
		}
	}

	vector<LogicalType> read_types;
	read_types.reserve(read_cols.size());
	for (auto &col_name : read_cols) {
		auto ice_f = schema.FindFieldByName(col_name);
		LogicalType target_type = LogicalType::VARCHAR;
		if (table_columns.ColumnExists(Identifier(col_name))) {
			target_type = table_columns.GetColumn(Identifier(col_name)).Type();
		} else if (ice_f) {
			target_type = ice_f->duck_type;
		}
		read_types.push_back(target_type);
	}

	idx_t out_col_count = fetch_cols.size();
	ExecuteMergedParquetGroups(
	    context, meta, schema, pq_conn, surviving_data, read_cols, read_types, true, pos_deletes, eq_delete_sets, stats,
	    [&](DataChunk &chunk, idx_t nrows, const vector<const IcebergGroupFileInfo *> *row_files,
	        const vector<int64_t> *row_positions, const SelectionVector *keep_sel, idx_t keep_count) {
		    for (idx_t i = 0; i < keep_count; i++) {
			    idx_t r = keep_sel ? keep_sel->get_index(i) : i;
			    unordered_map<string, Value> row_vals;
			    row_vals.reserve(out_col_count);
			    for (idx_t c = 0; c < out_col_count; c++) {
				    row_vals[fetch_cols[c]] = chunk.GetValue(c, r);
			    }
			    const string &fpath = (*row_files)[r]->entry->data_file.file_path;
			    int64_t fpos = (*row_positions)[r];
			    callback(row_vals, fpath, fpos);
		    }
	    });

	record_stats();
}

void IcebergScanEngine::AcquireSnapshotForScan(ClientContext &context, const IcebergTableMetadata &meta,
                                               int64_t snapshot_id, const string &ref_name,
                                               const vector<string> &fetch_cols, const ColumnList &table_columns,
                                               const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
                                               IcebergSnapshotScanResult &out_result,
                                               optional_ptr<IcebergScanStats> out_stats) {
	IcebergScanStats stats;
	auto record_stats = [&]() {
		if (out_stats) {
			*out_stats = stats;
		}
		lock_guard<mutex> guard(g_iceberg_stats_lock);
		g_last_iceberg_scan_stats = stats;
	};

	auto build_fetch_types = [&](const IcebergSchema &schema) {
		vector<LogicalType> types;
		types.reserve(fetch_cols.size());
		for (auto &col_name : fetch_cols) {
			auto ice_f = schema.FindFieldByName(col_name);
			LogicalType t = LogicalType::VARCHAR;
			if (table_columns.ColumnExists(Identifier(col_name))) {
				t = table_columns.GetColumn(Identifier(col_name)).Type();
			} else if (ice_f) {
				t = ice_f->duck_type;
			}
			types.push_back(t);
		}
		return types;
	};

	auto snap = meta.ResolveSnapshot(snapshot_id, ref_name);
	if (!snap || snap->manifest_list.empty()) {
		const auto &schema = snap ? meta.GetSchemaById(snap->schema_id) : meta.GetCurrentSchema();
		auto fetch_types = build_fetch_types(schema);
		out_result.collection = make_shared_ptr<ColumnDataCollection>(
		    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
		record_stats();
		return;
	}

	const auto &schema = meta.GetSchemaById(snap->schema_id);
	const string snap_key = MakeIcebergSnapshotCacheKey(meta, *snap);
	auto &obj_cache = ObjectCache::GetObjectCache(context);

	if (HasStaticNonOptionalFilters(filters)) {
		// Run manifest pruning first so graft_iceberg_scan_stats() always reflects pruned/scanned file counts.
		vector<IcebergManifestEntry> data_entries;
		vector<const IcebergManifestEntry *> surviving_data;
		vector<IcebergManifestEntry> pos_delete_entries;
		vector<IcebergManifestEntry> eq_delete_entries;
		LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, true, data_entries,
		                      surviving_data, pos_delete_entries, eq_delete_entries, stats);
		if (surviving_data.empty()) {
			auto fetch_types = build_fetch_types(schema);
			out_result.collection = make_shared_ptr<ColumnDataCollection>(
			    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
			out_result.cache_pin.reset();
			out_result.column_names = fetch_cols;
			record_stats();
			return;
		}

		if (auto cached = obj_cache.Get<IcebergSnapshotDataCacheEntry>(snap_key)) {
			IcebergCacheMetrics::RecordSnapshotDataHit();
			stats.rows_deleted_by_pos = cached->snapshot_stats.rows_deleted_by_pos;
			stats.rows_deleted_by_eq = cached->snapshot_stats.rows_deleted_by_eq;
			out_result.collection = cached->collection;
			out_result.cache_pin = cached;
			out_result.column_names = cached->column_names;
			record_stats();
			return;
		}

		// Filtered cold scan: scan only surviving_data with fetch_cols into query-local collection (do NOT cache).
		unique_ptr<Connection> pq_conn;
		IcebergPosDeleteMap pos_deletes;
		vector<IcebergLoadedEqDeleteSet> eq_delete_sets;
		unordered_set<string> extra_eq_cols;
		LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
		                    eq_delete_sets, extra_eq_cols);

		vector<string> read_cols = fetch_cols;
		unordered_set<string> read_col_set(read_cols.begin(), read_cols.end());
		for (auto &ec : extra_eq_cols) {
			if (!read_col_set.count(ec)) {
				read_cols.push_back(ec);
				read_col_set.insert(ec);
			}
		}

		vector<LogicalType> read_types;
		read_types.reserve(read_cols.size());
		for (auto &col_name : read_cols) {
			auto ice_f = schema.FindFieldByName(col_name);
			LogicalType t = LogicalType::VARCHAR;
			if (table_columns.ColumnExists(Identifier(col_name))) {
				t = table_columns.GetColumn(Identifier(col_name)).Type();
			} else if (ice_f) {
				t = ice_f->duck_type;
			}
			read_types.push_back(t);
		}

		vector<LogicalType> fetch_types(read_types.begin(), read_types.begin() + fetch_cols.size());
		vector<idx_t> fetch_proj_indices(fetch_cols.size());
		for (idx_t c = 0; c < fetch_cols.size(); c++) {
			fetch_proj_indices[c] = c;
		}

		auto local_collection = make_shared_ptr<ColumnDataCollection>(
		    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
		ColumnDataAppendState append_state;
		local_collection->InitializeAppend(append_state);

		ExecuteMergedParquetGroups(context, meta, schema, pq_conn, surviving_data, read_cols, read_types, false,
		                           pos_deletes, eq_delete_sets, stats,
		                           [&](DataChunk &chunk, idx_t nrows, const vector<const IcebergGroupFileInfo *> *,
		                               const vector<int64_t> *, const SelectionVector *keep_sel, idx_t keep_count) {
			                           AppendProjectedChunkToCollection(chunk, nrows, fetch_proj_indices, fetch_types,
			                                                            keep_sel, keep_count, *local_collection,
			                                                            append_state);
		                           });

		out_result.collection = std::move(local_collection);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
		record_stats();
		return;
	}

	// Unfiltered or OptionalFilter-only path: check snapshot cache first (0 Parquet / Avro I/O on hit).
	if (auto cached = obj_cache.Get<IcebergSnapshotDataCacheEntry>(snap_key)) {
		IcebergCacheMetrics::RecordSnapshotDataHit();
		stats = cached->snapshot_stats;
		out_result.collection = cached->collection;
		out_result.cache_pin = cached;
		out_result.column_names = cached->column_names;
		record_stats();
		return;
	}

	// Single-flight cold build gate (never holds ObjectCache::lock_mutex during Parquet I/O).
	auto gate = obj_cache.GetOrCreate<IcebergSnapshotGateEntry>("iceberg_snap_gate");
	auto key_mutex = gate->AcquireKeyMutex(snap_key);
	lock_guard<mutex> key_guard(*key_mutex);

	if (auto cached = obj_cache.Get<IcebergSnapshotDataCacheEntry>(snap_key)) {
		IcebergCacheMetrics::RecordSnapshotDataHit();
		stats = cached->snapshot_stats;
		out_result.collection = cached->collection;
		out_result.cache_pin = cached;
		out_result.column_names = cached->column_names;
		record_stats();
		return;
	}

	IcebergCacheMetrics::RecordSnapshotDataMiss();

	vector<IcebergManifestEntry> data_entries;
	vector<const IcebergManifestEntry *> surviving_data;
	vector<IcebergManifestEntry> pos_delete_entries;
	vector<IcebergManifestEntry> eq_delete_entries;
	LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, false, data_entries,
	                      surviving_data, pos_delete_entries, eq_delete_entries, stats);

	vector<string> full_cols;
	vector<LogicalType> full_types;
	full_cols.reserve(schema.fields.size());
	full_types.reserve(schema.fields.size());
	unordered_map<string, idx_t> full_col_map;
	for (idx_t i = 0; i < schema.fields.size(); i++) {
		full_cols.push_back(schema.fields[i].name);
		full_types.push_back(schema.fields[i].duck_type);
		full_col_map[StringUtil::Lower(schema.fields[i].name)] = i;
	}

	auto &buf_mgr = BufferManager::GetBufferManager(context);
	const idx_t max_snapshot_bytes = MinValue<idx_t>(256ULL * 1024ULL * 1024ULL, buf_mgr.GetMaxMemory() / 4);

	if (surviving_data.empty()) {
		auto full_collection =
		    make_shared_ptr<ColumnDataCollection>(buf_mgr, full_types, ColumnDataCollectionLifetime::REGULAR);
		auto entry = make_shared_ptr<IcebergSnapshotDataCacheEntry>();
		entry->collection = full_collection;
		entry->column_names = full_cols;
		entry->column_types = full_types;
		entry->snapshot_stats = stats;
		obj_cache.Put(snap_key, entry);
		out_result.collection = entry->collection;
		out_result.cache_pin = entry;
		out_result.column_names = entry->column_names;
		record_stats();
		return;
	}

	unique_ptr<Connection> pq_conn;
	IcebergPosDeleteMap pos_deletes;
	vector<IcebergLoadedEqDeleteSet> eq_delete_sets;
	unordered_set<string> extra_eq_cols;
	LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
	                    eq_delete_sets, extra_eq_cols);

	vector<string> read_cols = full_cols;
	unordered_set<string> read_col_set;
	for (auto &fc : read_cols) {
		read_col_set.insert(StringUtil::Lower(fc));
	}
	for (auto &ec : extra_eq_cols) {
		if (!read_col_set.count(StringUtil::Lower(ec))) {
			read_cols.push_back(ec);
			read_col_set.insert(StringUtil::Lower(ec));
		}
	}

	vector<LogicalType> read_types = full_types;
	for (idx_t i = full_cols.size(); i < read_cols.size(); i++) {
		auto ice_f = schema.FindFieldByName(read_cols[i]);
		read_types.push_back(ice_f ? ice_f->duck_type : LogicalType::VARCHAR);
	}

	vector<idx_t> full_proj_indices(full_cols.size());
	for (idx_t i = 0; i < full_cols.size(); i++) {
		full_proj_indices[i] = i;
	}

	// Prepare optional fetch_cols projection in case snapshot exceeds max_snapshot_bytes.
	bool can_project_fetch = true;
	vector<idx_t> fetch_indices_in_full;
	vector<LogicalType> fetch_types;
	fetch_indices_in_full.reserve(fetch_cols.size());
	fetch_types.reserve(fetch_cols.size());
	for (auto &fc : fetch_cols) {
		auto it = full_col_map.find(StringUtil::Lower(fc));
		if (it == full_col_map.end()) {
			can_project_fetch = false;
			break;
		}
		fetch_indices_in_full.push_back(it->second);
		fetch_types.push_back(full_types[it->second]);
	}

	auto full_collection =
	    make_shared_ptr<ColumnDataCollection>(buf_mgr, full_types, ColumnDataCollectionLifetime::REGULAR);
	ColumnDataAppendState full_append_state;
	full_collection->InitializeAppend(full_append_state);

	shared_ptr<ColumnDataCollection> local_collection;
	ColumnDataAppendState local_append_state;
	bool exceeded_budget = false;

	ExecuteMergedParquetGroups(
	    context, meta, schema, pq_conn, surviving_data, read_cols, read_types, false, pos_deletes, eq_delete_sets,
	    stats,
	    [&](DataChunk &chunk, idx_t nrows, const vector<const IcebergGroupFileInfo *> *, const vector<int64_t> *,
	        const SelectionVector *keep_sel, idx_t keep_count) {
		    if (!exceeded_budget) {
			    AppendProjectedChunkToCollection(chunk, nrows, full_proj_indices, full_types, keep_sel, keep_count,
			                                     *full_collection, full_append_state);
			    if (full_collection->AllocationSize() > max_snapshot_bytes) {
				    exceeded_budget = true;
				    if (can_project_fetch) {
					    local_collection = make_shared_ptr<ColumnDataCollection>(buf_mgr, fetch_types,
					                                                             ColumnDataCollectionLifetime::REGULAR);
					    local_collection->InitializeAppend(local_append_state);
					    if (full_collection->Count() > 0 && !fetch_indices_in_full.empty()) {
						    vector<column_t> scan_cids(fetch_indices_in_full.begin(), fetch_indices_in_full.end());
						    ColumnDataScanState scan_state;
						    full_collection->InitializeScan(scan_state, scan_cids,
						                                    ColumnDataScanProperties::ALLOW_ZERO_COPY);
						    DataChunk copy_chunk;
						    full_collection->InitializeScanChunk(scan_state, copy_chunk);
						    while (full_collection->Scan(scan_state, copy_chunk)) {
							    local_collection->Append(local_append_state, copy_chunk);
						    }
					    } else if (full_collection->Count() > 0 && fetch_indices_in_full.empty()) {
						    DataChunk empty_chunk;
						    empty_chunk.InitializeEmpty({});
						    idx_t rem = full_collection->Count();
						    while (rem > 0) {
							    idx_t n = MinValue<idx_t>(rem, STANDARD_VECTOR_SIZE);
							    empty_chunk.SetCardinalityUnsafe(n);
							    local_collection->Append(local_append_state, empty_chunk);
							    rem -= n;
						    }
					    }
					    full_collection.reset();
				    }
			    }
		    } else if (local_collection) {
			    AppendProjectedChunkToCollection(chunk, nrows, fetch_indices_in_full, fetch_types, keep_sel, keep_count,
			                                     *local_collection, local_append_state);
		    } else {
			    AppendProjectedChunkToCollection(chunk, nrows, full_proj_indices, full_types, keep_sel, keep_count,
			                                     *full_collection, full_append_state);
		    }
	    });

	record_stats();

	if (!exceeded_budget && full_collection && full_collection->AllocationSize() <= max_snapshot_bytes) {
		auto entry = make_shared_ptr<IcebergSnapshotDataCacheEntry>();
		entry->collection = std::move(full_collection);
		entry->column_names = std::move(full_cols);
		entry->column_types = std::move(full_types);
		entry->snapshot_stats = stats;
		obj_cache.Put(snap_key, entry);
		out_result.collection = entry->collection;
		out_result.cache_pin = entry;
		out_result.column_names = entry->column_names;
	} else if (local_collection) {
		out_result.collection = std::move(local_collection);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
	} else {
		out_result.collection = std::move(full_collection);
		out_result.cache_pin.reset();
		out_result.column_names = std::move(full_cols);
	}
}

//===--------------------------------------------------------------------===//
// IcebergCatalogClient::CommitChanges (Atomic OCC PUSH BRANCH to Iceberg!)
//===--------------------------------------------------------------------===//
IcebergCommitResult IcebergCatalogClient::CommitChanges(const IcebergCommitRequest &req) {
	IcebergCommitResult result;
	string target_ref = req.target_ref.empty() ? "main" : req.target_ref;

	// 1. Load latest upstream metadata and verify snapshot/schema OCC.
	auto loaded = LoadTable(req.namespace_name, req.table_name, "", req.table_location);
	IcebergTableMetadata meta = loaded.metadata;
	if (meta.format_version < 2) {
		meta.format_version = 2; // Upgrade to v2 to support Position Delete files & sequence numbers.
	}

	bool ref_existed = false;
	int64_t current_ref_snap = -1;
	if (target_ref == "main") {
		current_ref_snap = meta.current_snapshot_id;
		ref_existed = (meta.current_snapshot_id >= 0) || (meta.refs.find("main") != meta.refs.end());
	} else {
		auto rit = meta.refs.find(target_ref);
		if (rit != meta.refs.end()) {
			ref_existed = true;
			current_ref_snap = rit->second.snapshot_id;
		} else {
			// Creating a brand-new Iceberg branch ref from base_snapshot_id: verify main hasn't diverged unexpectedly
			// only if base_snapshot_id does not exist in snapshots at all.
			if (req.base_snapshot_id >= 0 && !meta.FindSnapshot(req.base_snapshot_id)) {
				throw TransactionException(
				    "OCC conflict pushing to Iceberg table \"%s\": base snapshot %lld no longer exists upstream",
				    req.table_name, req.base_snapshot_id);
			}
			current_ref_snap = req.base_snapshot_id;
		}
	}

	if (ref_existed && current_ref_snap != req.base_snapshot_id) {
		throw TransactionException(
		    "OCC conflict pushing to Iceberg table \"%s\" (ref=%s): upstream snapshot changed from %lld to %lld",
		    req.table_name, target_ref, req.base_snapshot_id, current_ref_snap);
	}
	if (!req.added_columns.empty() && meta.current_schema_id != req.base_schema_id) {
		throw TransactionException(
		    "OCC conflict pushing schema evolution on Iceberg table \"%s\": upstream schema-id changed from %d to %d",
		    req.table_name, req.base_schema_id, meta.current_schema_id);
	}

	// 2. Scan base snapshot to verify row-level OCC and resolve exact (file_path, pos) for Position Deletes.
	vector<pair<string, int64_t>> pos_deletes;
	vector<unordered_map<string, Value>> rows_to_write;

	if (!req.row_changes.empty()) {
		// Index PKs we need to verify or locate in base snapshot.
		unordered_map<string, const IcebergCommitRowChange *> changes_by_pk;
		for (auto &ch : req.row_changes) {
			changes_by_pk[ch.pk_key] = &ch;
		}

		struct BaseRowLoc {
			string file_path;
			int64_t pos = -1;
			string row_hash;
		};
		unordered_map<string, BaseRowLoc> base_locs;

		if (req.base_snapshot_id >= 0) {
			ColumnList base_col_list;
			auto &base_schema = meta.GetCurrentSchema();
			for (auto &f : base_schema.fields) {
				base_col_list.AddColumn(ColumnDefinition(Identifier(f.name), f.duck_type));
			}
			DuckDB dummy_db(nullptr);
			Connection dummy_conn(dummy_db);
			vector<column_t> all_cids;
			IcebergScanEngine::ScanSnapshot(
			    *dummy_conn.context, meta, req.base_snapshot_id, "", req.orig_upstream_columns, base_col_list, all_cids,
			    nullptr, [&](unordered_map<string, Value> &row_vals, const string &data_file_path, int64_t file_pos) {
				    string pk = PgOverlayHelpers::ComputePkKey(req.pk_columns, row_vals);
				    if (changes_by_pk.find(pk) != changes_by_pk.end()) {
					    BaseRowLoc loc;
					    loc.file_path = data_file_path;
					    loc.pos = file_pos;
					    loc.row_hash = PgOverlayHelpers::ComputeRowHash(req.orig_upstream_columns, row_vals);
					    base_locs[pk] = std::move(loc);
				    }
			    });
		}

		for (auto &ch : req.row_changes) {
			if (ch.kind == IcebergCommitRowChange::Kind::INSERT) {
				if (base_locs.find(ch.pk_key) != base_locs.end()) {
					throw TransactionException(
					    "OCC conflict pushing INSERT on Iceberg table \"%s\" (pk=%s): primary key already exists",
					    req.table_name, ch.pk_key);
				}
				rows_to_write.push_back(ch.new_row_vals);
				result.inserted_rows++;
			} else if (ch.kind == IcebergCommitRowChange::Kind::DELETE_ROW) {
				auto bit = base_locs.find(ch.pk_key);
				if (bit == base_locs.end()) {
					throw TransactionException(
					    "OCC conflict pushing DELETE on Iceberg table \"%s\" (pk=%s): row not found in base snapshot",
					    req.table_name, ch.pk_key);
				}
				if (!ch.orig_base_hash.empty() && bit->second.row_hash != ch.orig_base_hash) {
					throw TransactionException(
					    "OCC conflict pushing DELETE on Iceberg table \"%s\" (pk=%s): row hash mismatch",
					    req.table_name, ch.pk_key);
				}
				pos_deletes.emplace_back(bit->second.file_path, bit->second.pos);
				result.deleted_rows++;
			} else {
				// UPDATE = Position Delete old row + Data File append new row.
				auto bit = base_locs.find(ch.pk_key);
				if (bit == base_locs.end()) {
					throw TransactionException(
					    "OCC conflict pushing UPDATE on Iceberg table \"%s\" (pk=%s): row not found in base snapshot",
					    req.table_name, ch.pk_key);
				}
				if (!ch.orig_base_hash.empty() && bit->second.row_hash != ch.orig_base_hash) {
					throw TransactionException(
					    "OCC conflict pushing UPDATE on Iceberg table \"%s\" (pk=%s): row hash mismatch",
					    req.table_name, ch.pk_key);
				}
				pos_deletes.emplace_back(bit->second.file_path, bit->second.pos);
				rows_to_write.push_back(ch.new_row_vals);
				result.updated_rows++;
			}
		}
	}

	// 3. Evolve Iceberg schema if local ALTER TABLE ADD COLUMN statements occurred.
	bool schema_evolved = false;
	int32_t expected_schema_id = meta.current_schema_id;
	IcebergSchema active_schema = meta.GetCurrentSchema();
	if (!req.added_columns.empty()) {
		int32_t max_sid = 0;
		for (auto &s : meta.schemas) {
			max_sid = MaxValue<int32_t>(max_sid, s.schema_id);
		}
		int32_t next_fid = MaxValue<int32_t>(meta.last_column_id, active_schema.MaxFieldId()) + 1;
		for (auto &col : req.added_columns) {
			const auto &cname = col.Name().GetIdentifierName();
			if (!active_schema.FindFieldByName(cname)) {
				active_schema.fields.push_back(IcebergField::FromDuckType(cname, col.Type(), next_fid, false));
				schema_evolved = true;
				result.ddl_statements++;
			}
		}
		if (schema_evolved) {
			active_schema.schema_id = max_sid + 1;
			meta.last_column_id = next_fid - 1;
			meta.current_schema_id = active_schema.schema_id;
			meta.schemas.push_back(active_schema);
		}
	}

	result.new_schema_id = active_schema.schema_id;
	if (!schema_evolved && rows_to_write.empty() && pos_deletes.empty()) {
		result.new_snapshot_id = current_ref_snap;
		result.new_metadata_location = loaded.metadata_location;
		return result;
	}

	// Ensure data/ and metadata/ directories exist locally.
	string table_local_dir = IcebergPathUtil::UriToLocalPath(meta.location);
	string data_dir = IcebergPathUtil::JoinPath(table_local_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(table_local_dir, "metadata");
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(data_dir);
	fs->CreateDirectoriesRecursive(meta_dir);

	bool use_file_uri = StringUtil::StartsWith(StringUtil::Lower(meta.location), "file://");
	auto format_manifest_path = [&](const string &local_path) {
		return use_file_uri ? IcebergPathUtil::LocalPathToFileUri(local_path) : local_path;
	};

	int64_t now_ms = CurrentEpochMillis();
	meta.last_updated_ms = now_ms;

	IcebergSnapshot new_snap;
	bool has_new_snapshot = (!rows_to_write.empty() || !pos_deletes.empty());

	if (has_new_snapshot) {
		int64_t new_seq = meta.last_sequence_number + 1;
		int64_t new_snap_id = GeneratePositiveSnapshotId();
		while (meta.FindSnapshot(new_snap_id)) {
			new_snap_id = GeneratePositiveSnapshotId();
		}

		// Carry forward previous snapshot's manifest list entries.
		vector<IcebergManifestListEntry> new_manifest_list;
		if (req.base_snapshot_id >= 0) {
			auto base_snap = meta.FindSnapshot(req.base_snapshot_id);
			if (base_snap && !base_snap->manifest_list.empty()) {
				string prev_ml = IcebergPathUtil::ResolveToLocalPath(meta.location, base_snap->manifest_list);
				new_manifest_list = IcebergManifestCodec::ReadManifestList(prev_ml);
			}
		}

		auto &part_spec = meta.GetDefaultPartitionSpec();
		// Validate partition transforms for newly written data files.
		for (auto &pf : part_spec.fields) {
			string tr = StringUtil::Lower(pf.transform);
			if (tr != "identity" && tr != "void") {
				throw NotImplementedException(
				    "PUSH BRANCH to Iceberg table \"%s\" does not yet support non-identity partition transform \"%s\"",
				    req.table_name, pf.transform);
			}
		}

		// 4. Write new Parquet Data File(s) and Data Manifest.
		if (!rows_to_write.empty()) {
			// Group rows by identity partition values (single group if unpartitioned).
			vector<string> group_order;
			unordered_map<string, vector<unordered_map<string, Value>>> grouped_rows;
			unordered_map<string, unordered_map<string, Value>> group_part_vals;

			vector<string> part_col_names;
			for (auto &pf : part_spec.fields) {
				if (StringUtil::CIEquals(pf.transform, "identity")) {
					auto src = active_schema.FindFieldById(pf.source_id);
					if (src) {
						part_col_names.push_back(src->name);
					}
				}
			}

			for (auto &r : rows_to_write) {
				string pkey = part_col_names.empty() ? "" : PgOverlayHelpers::ComputePkKey(part_col_names, r);
				if (grouped_rows.find(pkey) == grouped_rows.end()) {
					group_order.push_back(pkey);
					unordered_map<string, Value> pvals;
					for (auto &pf : part_spec.fields) {
						if (StringUtil::CIEquals(pf.transform, "identity")) {
							auto src = active_schema.FindFieldById(pf.source_id);
							if (src) {
								auto vit = r.find(src->name);
								pvals[pf.name] = (vit != r.end()) ? vit->second : Value(src->duck_type);
							}
						}
					}
					group_part_vals[pkey] = std::move(pvals);
				}
				grouped_rows[pkey].push_back(r);
			}

			vector<IcebergManifestEntry> data_manifest_entries;
			int64_t added_rows_total = 0;
			for (auto &pkey : group_order) {
				string data_fname = GenerateUuidString() + "-data.parquet";
				string data_local = IcebergPathUtil::JoinPath(data_dir, data_fname);
				string data_uri = format_manifest_path(data_local);
				auto df = WriteParquetDataFileWithStats(data_local, data_uri, active_schema, grouped_rows[pkey],
				                                        group_part_vals[pkey]);
				added_rows_total += df.record_count;
				IcebergManifestEntry me;
				me.status = IcebergManifestStatus::ADDED;
				me.snapshot_id = new_snap_id;
				me.sequence_number = new_seq;
				me.file_sequence_number = new_seq;
				me.data_file = std::move(df);
				data_manifest_entries.push_back(std::move(me));
				result.data_files_written++;
			}

			string data_manifest_local = IcebergPathUtil::JoinPath(meta_dir, GenerateUuidString() + "-m0.avro");
			int64_t manifest_len =
			    IcebergManifestCodec::WriteManifestFile(data_manifest_local, meta, active_schema, new_snap_id,
			                                            IcebergManifestContent::DATA, data_manifest_entries);

			IcebergManifestListEntry mle;
			mle.manifest_path = format_manifest_path(data_manifest_local);
			mle.manifest_length = manifest_len;
			mle.partition_spec_id = meta.default_spec_id;
			mle.content = IcebergManifestContent::DATA;
			mle.sequence_number = new_seq;
			mle.min_sequence_number = new_seq;
			mle.added_snapshot_id = new_snap_id;
			mle.added_files_count = static_cast<int32_t>(data_manifest_entries.size());
			mle.added_rows_count = added_rows_total;
			new_manifest_list.push_back(std::move(mle));
		}

		// 5. Write new Parquet Position Delete File and Delete Manifest.
		if (!pos_deletes.empty()) {
			string del_fname = GenerateUuidString() + "-deletes.parquet";
			string del_local = IcebergPathUtil::JoinPath(data_dir, del_fname);
			string del_uri = format_manifest_path(del_local);
			auto del_df = WritePositionDeleteParquetFile(del_local, del_uri, pos_deletes);
			result.delete_files_written++;

			IcebergManifestEntry me;
			me.status = IcebergManifestStatus::ADDED;
			me.snapshot_id = new_snap_id;
			me.sequence_number = new_seq;
			me.file_sequence_number = new_seq;
			me.data_file = std::move(del_df);

			string del_manifest_local = IcebergPathUtil::JoinPath(meta_dir, GenerateUuidString() + "-m1.avro");
			int64_t manifest_len = IcebergManifestCodec::WriteManifestFile(
			    del_manifest_local, meta, active_schema, new_snap_id, IcebergManifestContent::DELETES, {me});

			IcebergManifestListEntry mle;
			mle.manifest_path = format_manifest_path(del_manifest_local);
			mle.manifest_length = manifest_len;
			mle.partition_spec_id = meta.default_spec_id;
			mle.content = IcebergManifestContent::DELETES;
			mle.sequence_number = new_seq;
			mle.min_sequence_number = new_seq;
			mle.added_snapshot_id = new_snap_id;
			mle.added_files_count = 1;
			mle.added_rows_count = static_cast<int64_t>(pos_deletes.size());
			new_manifest_list.push_back(std::move(mle));
		}

		// 6. Write new Manifest List Avro file.
		string ml_fname = StringUtil::Format("snap-%lld-1-%s.avro", new_snap_id, GenerateUuidString());
		string ml_local = IcebergPathUtil::JoinPath(meta_dir, ml_fname);
		IcebergManifestCodec::WriteManifestList(ml_local, new_manifest_list, new_snap_id, req.base_snapshot_id,
		                                        new_seq);

		new_snap.snapshot_id = new_snap_id;
		new_snap.parent_snapshot_id = req.base_snapshot_id;
		new_snap.sequence_number = new_seq;
		new_snap.timestamp_ms = now_ms;
		new_snap.manifest_list = format_manifest_path(ml_local);
		new_snap.schema_id = active_schema.schema_id;
		if (!rows_to_write.empty() && !pos_deletes.empty()) {
			new_snap.summary["operation"] = "overwrite";
		} else if (!pos_deletes.empty()) {
			new_snap.summary["operation"] = "delete";
		} else {
			new_snap.summary["operation"] = "append";
		}
		new_snap.summary["added-data-files"] = to_string(result.data_files_written);
		new_snap.summary["added-delete-files"] = to_string(result.delete_files_written);
		new_snap.summary["added-records"] = to_string(rows_to_write.size());
		new_snap.summary["added-position-deletes"] = to_string(pos_deletes.size());
		new_snap.summary["engine"] = "graft";

		meta.last_sequence_number = new_seq;
		meta.snapshots.push_back(new_snap);
		meta.snapshot_log.push_back({now_ms, new_snap_id});

		IcebergSnapshotRef ref_entry;
		ref_entry.snapshot_id = new_snap_id;
		ref_entry.type = "branch";
		meta.refs[target_ref] = ref_entry;
		if (target_ref == "main") {
			meta.current_snapshot_id = new_snap_id;
		}
		result.new_snapshot_id = new_snap_id;
	} else {
		result.new_snapshot_id = current_ref_snap;
	}

	// 7. Atomic commit via REST Catalog OR local metadata.json + version-hint.text.
	if (uri.is_rest) {
		EnsureRestInitialized();
		string ns = req.namespace_name.empty() ? (uri.schema.empty() ? "default" : uri.schema) : req.namespace_name;
		string payload = BuildRestCommitPayload(
		    meta, ns, req.table_name, target_ref, current_ref_snap, ref_existed, schema_evolved, active_schema,
		    expected_schema_id, has_new_snapshot ? optional_ptr<const IcebergSnapshot>(&new_snap) : nullptr);
		string path = StringUtil::Format("%s/namespaces/%s/tables/%s", RestBasePath(), EncodeRestNamespace(ns),
		                                 UrlEncodeComponent(req.table_name));
		int status = 0;
		string resp = RestPost(path, payload, "application/json", status);
		if (status == 409) {
			throw TransactionException("OCC conflict committing to Iceberg REST catalog (%s.%s): %s", ns,
			                           req.table_name, resp);
		}
		if (status < 200 || status >= 300) {
			throw IOException("Iceberg REST commit failed for %s.%s (HTTP %d): %s", ns, req.table_name, status, resp);
		}
		yyjson_doc *rdoc = yyjson_read(resp.data(), resp.size(), 0);
		if (rdoc) {
			yyjson_val *mloc = yyjson_obj_get(yyjson_doc_get_root(rdoc), "metadata-location");
			if (mloc && yyjson_is_str(mloc)) {
				result.new_metadata_location.assign(yyjson_get_str(mloc), yyjson_get_len(mloc));
			}
			yyjson_doc_free(rdoc);
		}
		return result;
	}

	// Local filesystem atomic commit with final OCC verification.
	string latest_now = FindLatestLocalMetadataFile(table_local_dir);
	auto latest_meta_now = IcebergMetadataCodec::ReadMetadataFile(latest_now);
	int64_t check_snap =
	    (target_ref == "main")
	        ? latest_meta_now.current_snapshot_id
	        : (latest_meta_now.refs.count(target_ref) ? latest_meta_now.refs.at(target_ref).snapshot_id : -1);
	if ((ref_existed || check_snap >= 0) && check_snap != req.base_snapshot_id) {
		throw TransactionException(
		    "OCC conflict pushing to local Iceberg table \"%s\": concurrent commit detected (expected snapshot %lld, "
		    "found %lld)",
		    req.table_name, req.base_snapshot_id, check_snap);
	}

	int64_t prev_ver = ExtractMetadataVersion(latest_now);
	int64_t next_ver = (prev_ver >= 0) ? (prev_ver + 1) : 1;
	meta.metadata_log.push_back({now_ms, format_manifest_path(latest_now)});

	string new_meta_fname = StringUtil::Format("v%lld.metadata.json", next_ver);
	string new_meta_local = IcebergPathUtil::JoinPath(meta_dir, new_meta_fname);
	WriteLocalTextFileAtomic(new_meta_local, IcebergMetadataCodec::WriteMetadataJson(meta, true));

	string hint_path = IcebergPathUtil::JoinPath(meta_dir, "version-hint.text");
	WriteLocalTextFileAtomic(hint_path, to_string(next_ver));

	result.new_metadata_location = new_meta_local;
	return result;
}

//===--------------------------------------------------------------------===//
// IcebergCatalogClient::CreateLocalTable (Spec-Compliant Local Table Builder)
//===--------------------------------------------------------------------===//
IcebergLoadedTable IcebergCatalogClient::CreateLocalTable(const string &table_dir_in, const IcebergSchema &schema,
                                                          const vector<unordered_map<string, Value>> &initial_rows,
                                                          const IcebergPartitionSpec &partition_spec,
                                                          int32_t format_version) {
	string table_dir = IcebergPathUtil::UriToLocalPath(table_dir_in);
	string data_dir = IcebergPathUtil::JoinPath(table_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(data_dir);
	fs->CreateDirectoriesRecursive(meta_dir);

	int64_t now_ms = CurrentEpochMillis();
	IcebergTableMetadata meta;
	meta.format_version = format_version;
	meta.table_uuid = GenerateUuidString();
	meta.location = IcebergPathUtil::LocalPathToFileUri(table_dir);
	meta.last_sequence_number = 0;
	meta.last_updated_ms = now_ms;
	meta.last_column_id = schema.MaxFieldId();
	meta.current_schema_id = schema.schema_id;
	meta.schemas.push_back(schema);
	meta.default_spec_id = partition_spec.spec_id;
	meta.partition_specs.push_back(partition_spec);
	for (auto &pf : partition_spec.fields) {
		meta.last_partition_id = MaxValue<int32_t>(meta.last_partition_id, pf.field_id);
	}

	if (!initial_rows.empty()) {
		int64_t snap_id = GeneratePositiveSnapshotId();
		int64_t seq = 1;
		meta.last_sequence_number = seq;

		vector<string> part_col_names;
		for (auto &pf : partition_spec.fields) {
			if (StringUtil::CIEquals(pf.transform, "identity")) {
				auto src = schema.FindFieldById(pf.source_id);
				if (src) {
					part_col_names.push_back(src->name);
				}
			}
		}

		vector<string> group_order;
		unordered_map<string, vector<unordered_map<string, Value>>> grouped_rows;
		unordered_map<string, unordered_map<string, Value>> group_part_vals;
		for (auto &r : initial_rows) {
			string pkey = part_col_names.empty() ? "" : PgOverlayHelpers::ComputePkKey(part_col_names, r);
			if (grouped_rows.find(pkey) == grouped_rows.end()) {
				group_order.push_back(pkey);
				unordered_map<string, Value> pvals;
				for (auto &pf : partition_spec.fields) {
					if (StringUtil::CIEquals(pf.transform, "identity")) {
						auto src = schema.FindFieldById(pf.source_id);
						if (src) {
							auto vit = r.find(src->name);
							pvals[pf.name] = (vit != r.end()) ? vit->second : Value(src->duck_type);
						}
					}
				}
				group_part_vals[pkey] = std::move(pvals);
			}
			grouped_rows[pkey].push_back(r);
		}

		vector<IcebergManifestEntry> entries;
		for (auto &pkey : group_order) {
			string data_local = IcebergPathUtil::JoinPath(data_dir, GenerateUuidString() + "-data.parquet");
			string data_uri = IcebergPathUtil::LocalPathToFileUri(data_local);
			auto df =
			    WriteParquetDataFileWithStats(data_local, data_uri, schema, grouped_rows[pkey], group_part_vals[pkey]);

			IcebergManifestEntry me;
			me.status = IcebergManifestStatus::ADDED;
			me.snapshot_id = snap_id;
			me.sequence_number = seq;
			me.file_sequence_number = seq;
			me.data_file = std::move(df);
			entries.push_back(std::move(me));
		}

		string manifest_local = IcebergPathUtil::JoinPath(meta_dir, GenerateUuidString() + "-m0.avro");
		int64_t mlen = IcebergManifestCodec::WriteManifestFile(manifest_local, meta, schema, snap_id,
		                                                       IcebergManifestContent::DATA, entries);

		IcebergManifestListEntry mle;
		mle.manifest_path = IcebergPathUtil::LocalPathToFileUri(manifest_local);
		mle.manifest_length = mlen;
		mle.partition_spec_id = partition_spec.spec_id;
		mle.content = IcebergManifestContent::DATA;
		mle.sequence_number = seq;
		mle.min_sequence_number = seq;
		mle.added_snapshot_id = snap_id;
		mle.added_files_count = static_cast<int32_t>(entries.size());
		mle.added_rows_count = static_cast<int64_t>(initial_rows.size());

		string ml_local = IcebergPathUtil::JoinPath(
		    meta_dir, StringUtil::Format("snap-%lld-1-%s.avro", snap_id, GenerateUuidString()));
		IcebergManifestCodec::WriteManifestList(ml_local, {mle}, snap_id, -1, seq);

		IcebergSnapshot snap;
		snap.snapshot_id = snap_id;
		snap.parent_snapshot_id = -1;
		snap.sequence_number = seq;
		snap.timestamp_ms = now_ms;
		snap.manifest_list = IcebergPathUtil::LocalPathToFileUri(ml_local);
		snap.schema_id = schema.schema_id;
		snap.summary["operation"] = "append";
		snap.summary["added-data-files"] = to_string(entries.size());
		snap.summary["added-records"] = to_string(initial_rows.size());

		meta.current_snapshot_id = snap_id;
		meta.snapshots.push_back(snap);
		meta.snapshot_log.push_back({now_ms, snap_id});
		meta.refs["main"] = {snap_id, "branch", -1, -1, -1};
	}

	string meta_local = IcebergPathUtil::JoinPath(meta_dir, "v1.metadata.json");
	WriteLocalTextFileAtomic(meta_local, IcebergMetadataCodec::WriteMetadataJson(meta, true));
	WriteLocalTextFileAtomic(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "1");

	IcebergLoadedTable loaded;
	loaded.namespace_name = "default";
	loaded.table_name = IcebergPathUtil::BaseName(table_dir);
	loaded.table_location = meta.location;
	loaded.metadata_location = meta_local;
	loaded.metadata = std::move(meta);
	return loaded;
}

} // namespace duckdb
