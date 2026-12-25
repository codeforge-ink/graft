#include "iceberg_internal.hpp"

#include "duckdb.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <cstring>
#include <set>

namespace duckdb {

namespace detail {

static mutex g_iceberg_stats_lock;
static IcebergScanStats g_last_iceberg_scan_stats;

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

static void SkipParquetSubtree(const vector<RawParquetSchemaRow> &rows, idx_t &idx) {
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

static bool TryGetIcebergLocalFileStats(const string &path, int64_t &out_size, timestamp_t &out_mtime,
                                        optional_ptr<ClientContext> context = nullptr) {
	try {
		unique_ptr<FileSystem> fallback_local;
		FileSystem &fs = GetIcebergFs(context, fallback_local);
		auto meta = fs.GetStatsIfExists(OpenFileInfo(path));
		if (!meta || meta->file_size < 0) {
			return false;
		}
		out_size = meta->file_size;
		out_mtime = meta->last_modification_time;
		return true;
	} catch (...) {
		return false;
	}
}

static ParquetTopLevelSchema InspectParquetTopLevelSchemaCached(ClientContext &context, unique_ptr<Connection> &pq_conn,
                                                                const string &local_file_path) {
	string cache_key = "iceberg_pqschema|" + IcebergPathUtil::CanonicalizePathKey(local_file_path);
	int64_t stat_size = -1;
	timestamp_t stat_mtime = timestamp_t::ninfinity();
	bool has_stats = TryGetIcebergLocalFileStats(local_file_path, stat_size, stat_mtime, &context);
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

static void AppendIcebergJsonEscapedString(string &out, const char *data, idx_t len) {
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

struct IcebergChunkColReader {
	LogicalTypeId type_id = LogicalTypeId::INVALID;
	unique_ptr<VectorIterator<bool>> bool_it;
	unique_ptr<VectorIterator<int8_t>> i8_it;
	unique_ptr<VectorIterator<int16_t>> i16_it;
	unique_ptr<VectorIterator<int32_t>> i32_it;
	unique_ptr<VectorIterator<int64_t>> i64_it;
	unique_ptr<VectorIterator<string_t>> str_it;
	unique_ptr<VectorValidityIterator> val_it;

	void Bind(const Vector &vec) {
		type_id = vec.GetType().id();
		switch (type_id) {
		case LogicalTypeId::BOOLEAN:
			bool_it = make_uniq<VectorIterator<bool>>(vec);
			break;
		case LogicalTypeId::TINYINT:
			i8_it = make_uniq<VectorIterator<int8_t>>(vec);
			break;
		case LogicalTypeId::SMALLINT:
			i16_it = make_uniq<VectorIterator<int16_t>>(vec);
			break;
		case LogicalTypeId::INTEGER:
			i32_it = make_uniq<VectorIterator<int32_t>>(vec);
			break;
		case LogicalTypeId::BIGINT:
			i64_it = make_uniq<VectorIterator<int64_t>>(vec);
			break;
		case LogicalTypeId::VARCHAR:
			str_it = make_uniq<VectorIterator<string_t>>(vec);
			break;
		default:
			val_it = make_uniq<VectorValidityIterator>(vec);
			break;
		}
	}
};

static void AppendIcebergFormattedColToKey(DataChunk &chunk, const vector<IcebergChunkColReader> &col_readers,
                                           idx_t col_idx, idx_t row_idx, string &scratch) {
	const auto &reader = col_readers[col_idx];
	switch (reader.type_id) {
	case LogicalTypeId::BOOLEAN: {
		auto e = (*reader.bool_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			scratch.append(e.GetValue() ? "\"true\"" : "\"false\"");
		}
		return;
	}
	case LogicalTypeId::TINYINT: {
		auto e = (*reader.i8_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			scratch.push_back('"');
			scratch.append(to_string(e.GetValue()));
			scratch.push_back('"');
		}
		return;
	}
	case LogicalTypeId::SMALLINT: {
		auto e = (*reader.i16_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			scratch.push_back('"');
			scratch.append(to_string(e.GetValue()));
			scratch.push_back('"');
		}
		return;
	}
	case LogicalTypeId::INTEGER: {
		auto e = (*reader.i32_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			scratch.push_back('"');
			scratch.append(to_string(e.GetValue()));
			scratch.push_back('"');
		}
		return;
	}
	case LogicalTypeId::BIGINT: {
		auto e = (*reader.i64_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			scratch.push_back('"');
			scratch.append(to_string(e.GetValue()));
			scratch.push_back('"');
		}
		return;
	}
	case LogicalTypeId::VARCHAR: {
		auto e = (*reader.str_it)[row_idx];
		if (!e.IsValid()) {
			scratch.append("null");
		} else {
			const auto &sv = e.GetValue();
			AppendIcebergJsonEscapedString(scratch, sv.GetData(), sv.GetSize());
		}
		return;
	}
	default: {
		if (!reader.val_it->IsValid(row_idx)) {
			scratch.append("null");
			return;
		}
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

static void FormatIcebergKeyFromReaders(DataChunk &chunk, const vector<IcebergChunkColReader> &col_readers,
                                        const vector<idx_t> &col_indices, idx_t row_idx, string &scratch) {
	scratch.clear();
	scratch.push_back('[');
	for (idx_t i = 0; i < col_indices.size(); i++) {
		if (i > 0) {
			scratch.push_back(',');
		}
		AppendIcebergFormattedColToKey(chunk, col_readers, col_indices[i], row_idx, scratch);
	}
	scratch.push_back(']');
}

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

static bool HasStaticNonOptionalFilters(optional_ptr<TableFilterSet> filters) {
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

static string MakeIcebergSnapshotCacheKey(const IcebergTableMetadata &meta, const IcebergSnapshot &snap) {
	return StringUtil::Format("iceberg_snap_cdc|%s|%s|snap=%lld|schema=%d|ml=%s",
	                          IcebergPathUtil::CanonicalizePathKey(meta.location), meta.table_uuid, snap.snapshot_id,
	                          snap.schema_id, IcebergPathUtil::CanonicalizePathKey(snap.manifest_list));
}

static void LoadSnapshotManifests(ClientContext &context, const IcebergTableMetadata &meta, const IcebergSnapshot &snap,
                                  const IcebergSchema &schema, const ColumnList &table_columns,
                                  const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
                                  bool prune_data_files, vector<IcebergManifestEntry> &out_data_entries,
                                  vector<const IcebergManifestEntry *> &out_surviving_data,
                                  vector<IcebergManifestEntry> &out_pos_deletes,
                                  vector<IcebergManifestEntry> &out_eq_deletes, IcebergScanStats &stats) {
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

static void LoadSnapshotDeletes(ClientContext &context, const IcebergTableMetadata &meta, const IcebergSchema &schema,
                                unique_ptr<Connection> &pq_conn, const vector<IcebergManifestEntry> &pos_delete_entries,
                                const vector<IcebergManifestEntry> &eq_delete_entries, IcebergPosDeleteMap &pos_deletes,
                                vector<IcebergLoadedEqDeleteSet> &eq_delete_sets,
                                unordered_set<string> &extra_eq_cols) {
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
			vector<IcebergChunkColReader> col_readers(eq_set.col_names.size());
			for (idx_t c = 0; c < eq_set.col_names.size(); c++) {
				col_readers[c].Bind(chunk.data[c]);
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				FormatIcebergKeyFromReaders(chunk, col_readers, eq_col_indices, r, key_scratch);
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

static void ExecuteMergedParquetGroups(ClientContext &context, const IcebergTableMetadata &meta,
                                       const IcebergSchema &schema, unique_ptr<Connection> &pq_conn,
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

	// Precompute equality delete column indices inside read_cols + track which columns need readers.
	vector<vector<idx_t>> eq_col_indices(eq_delete_sets.size());
	vector<bool> need_eq_col_reader(read_cols.size(), false);
	for (idx_t s = 0; s < eq_delete_sets.size(); s++) {
		eq_col_indices[s].reserve(eq_delete_sets[s].col_names.size());
		for (auto &cn : eq_delete_sets[s].col_names) {
			auto it = col_name_to_read_idx.find(StringUtil::Lower(cn));
			idx_t idx = (it != col_name_to_read_idx.end()) ? it->second : DConstants::INVALID_INDEX;
			eq_col_indices[s].push_back(idx);
			if (idx != DConstants::INVALID_INDEX) {
				need_eq_col_reader[idx] = true;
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

			vector<IcebergChunkColReader> col_readers;
			if (group_needs_eq) {
				col_readers.resize(read_cols.size());
				for (idx_t c = 0; c < read_cols.size(); c++) {
					if (need_eq_col_reader[c]) {
						col_readers[c].Bind(chunk.data[c]);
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
							FormatIcebergKeyFromReaders(chunk, col_readers, eq_col_indices[s], r, key_scratch);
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

static void AppendProjectedChunkToCollection(DataChunk &chunk, idx_t nrows, const vector<idx_t> &proj_indices,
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

} // namespace detail

IcebergScanStats IcebergScanEngine::GetLastScanStats(ClientContext &context) {
	return GraftContextDiagnosticsState::Get(context).last_iceberg_scan_stats;
}

IcebergScanStats IcebergScanEngine::GetLastScanStats() {
	lock_guard<mutex> guard(detail::g_iceberg_stats_lock);
	return detail::g_last_iceberg_scan_stats;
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
		auto &ctx_stats = GraftContextDiagnosticsState::Get(context).last_iceberg_scan_stats;
		ctx_stats = stats;
		if (out_stats && out_stats.get() != &ctx_stats) {
			*out_stats = stats;
		}
		lock_guard<mutex> guard(detail::g_iceberg_stats_lock);
		detail::g_last_iceberg_scan_stats = stats;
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
	detail::LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, true, data_entries,
	                              surviving_data, pos_delete_entries, eq_delete_entries, stats);
	if (surviving_data.empty()) {
		record_stats();
		return;
	}

	unique_ptr<Connection> pq_conn;
	detail::IcebergPosDeleteMap pos_deletes;
	vector<detail::IcebergLoadedEqDeleteSet> eq_delete_sets;
	unordered_set<string> extra_eq_cols;
	detail::LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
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
	detail::ExecuteMergedParquetGroups(
	    context, meta, schema, pq_conn, surviving_data, read_cols, read_types, true, pos_deletes, eq_delete_sets, stats,
	    [&](DataChunk &chunk, idx_t nrows, const vector<const detail::IcebergGroupFileInfo *> *row_files,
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
		auto &ctx_stats = GraftContextDiagnosticsState::Get(context).last_iceberg_scan_stats;
		ctx_stats = stats;
		if (out_stats && out_stats.get() != &ctx_stats) {
			*out_stats = stats;
		}
		lock_guard<mutex> guard(detail::g_iceberg_stats_lock);
		detail::g_last_iceberg_scan_stats = stats;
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
	const string snap_key = detail::MakeIcebergSnapshotCacheKey(meta, *snap);
	auto &obj_cache = ObjectCache::GetObjectCache(context);

	if (detail::HasStaticNonOptionalFilters(filters)) {
		// Run manifest pruning first so graft_iceberg_scan_stats() always reflects pruned/scanned file counts.
		vector<IcebergManifestEntry> data_entries;
		vector<const IcebergManifestEntry *> surviving_data;
		vector<IcebergManifestEntry> pos_delete_entries;
		vector<IcebergManifestEntry> eq_delete_entries;
		detail::LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, true,
		                              data_entries, surviving_data, pos_delete_entries, eq_delete_entries, stats);
		if (surviving_data.empty()) {
			auto fetch_types = build_fetch_types(schema);
			out_result.collection = make_shared_ptr<ColumnDataCollection>(
			    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
			out_result.cache_pin.reset();
			out_result.column_names = fetch_cols;
			record_stats();
			return;
		}

		if (auto cached = obj_cache.Get<detail::IcebergSnapshotDataCacheEntry>(snap_key)) {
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
		detail::IcebergPosDeleteMap pos_deletes;
		vector<detail::IcebergLoadedEqDeleteSet> eq_delete_sets;
		unordered_set<string> extra_eq_cols;
		detail::LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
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

		detail::ExecuteMergedParquetGroups(
		    context, meta, schema, pq_conn, surviving_data, read_cols, read_types, false, pos_deletes, eq_delete_sets,
		    stats,
		    [&](DataChunk &chunk, idx_t nrows, const vector<const detail::IcebergGroupFileInfo *> *,
		        const vector<int64_t> *, const SelectionVector *keep_sel, idx_t keep_count) {
			    detail::AppendProjectedChunkToCollection(chunk, nrows, fetch_proj_indices, fetch_types, keep_sel,
			                                             keep_count, *local_collection, append_state);
		    });

		out_result.collection = std::move(local_collection);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
		record_stats();
		return;
	}

	// Unfiltered or OptionalFilter-only path: check snapshot cache first (0 Parquet / Avro I/O on hit).
	if (auto cached = obj_cache.Get<detail::IcebergSnapshotDataCacheEntry>(snap_key)) {
		IcebergCacheMetrics::RecordSnapshotDataHit();
		stats = cached->snapshot_stats;
		out_result.collection = cached->collection;
		out_result.cache_pin = cached;
		out_result.column_names = cached->column_names;
		record_stats();
		return;
	}

	// Single-flight cold build gate (never holds ObjectCache::lock_mutex during Parquet I/O).
	auto gate = obj_cache.GetOrCreate<detail::IcebergSnapshotGateEntry>("iceberg_snap_gate");
	auto key_mutex = gate->AcquireKeyMutex(snap_key);
	lock_guard<mutex> key_guard(*key_mutex);

	if (auto cached = obj_cache.Get<detail::IcebergSnapshotDataCacheEntry>(snap_key)) {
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
	detail::LoadSnapshotManifests(context, meta, *snap, schema, table_columns, column_ids, filters, false, data_entries,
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

	auto &buf_mgr = BufferManager::GetBufferManager(*context.db);
	const idx_t max_snapshot_bytes = MinValue<idx_t>(256ULL * 1024ULL * 1024ULL, buf_mgr.GetMaxMemory() / 4);

	if (surviving_data.empty()) {
		auto full_collection =
		    make_shared_ptr<ColumnDataCollection>(buf_mgr, full_types, ColumnDataCollectionLifetime::REGULAR);
		auto entry = make_shared_ptr<detail::IcebergSnapshotDataCacheEntry>();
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
	detail::IcebergPosDeleteMap pos_deletes;
	vector<detail::IcebergLoadedEqDeleteSet> eq_delete_sets;
	unordered_set<string> extra_eq_cols;
	detail::LoadSnapshotDeletes(context, meta, schema, pq_conn, pos_delete_entries, eq_delete_entries, pos_deletes,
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

	detail::ExecuteMergedParquetGroups(
	    context, meta, schema, pq_conn, surviving_data, read_cols, read_types, false, pos_deletes, eq_delete_sets,
	    stats,
	    [&](DataChunk &chunk, idx_t nrows, const vector<const detail::IcebergGroupFileInfo *> *,
	        const vector<int64_t> *, const SelectionVector *keep_sel, idx_t keep_count) {
		    if (!exceeded_budget) {
			    detail::AppendProjectedChunkToCollection(chunk, nrows, full_proj_indices, full_types, keep_sel,
			                                             keep_count, *full_collection, full_append_state);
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
			    detail::AppendProjectedChunkToCollection(chunk, nrows, fetch_indices_in_full, fetch_types, keep_sel,
			                                             keep_count, *local_collection, local_append_state);
		    } else {
			    detail::AppendProjectedChunkToCollection(chunk, nrows, full_proj_indices, full_types, keep_sel,
			                                             keep_count, *full_collection, full_append_state);
		    }
	    });

	record_stats();

	if (!exceeded_budget && full_collection && full_collection->AllocationSize() <= max_snapshot_bytes) {
		auto entry = make_shared_ptr<detail::IcebergSnapshotDataCacheEntry>();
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

} // namespace duckdb
