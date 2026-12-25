#include "duckdb/branch/parquet/parquet_overlay.hpp"

#include "duckdb.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <algorithm>
#include <cmath>

namespace duckdb {

namespace {

struct ParquetCacheCounters {
	atomic<idx_t> file_stats_hits {0};
	atomic<idx_t> file_stats_misses {0};
	atomic<idx_t> snapshot_data_hits {0};
	atomic<idx_t> snapshot_data_misses {0};
	atomic<idx_t> merged_parquet_batches {0};
};

ParquetCacheCounters g_parquet_cache_counters;
mutex g_parquet_stats_lock;
ParquetScanStats g_last_parquet_scan_stats;

string SqlEscapeStr(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

string SqlQuoteId(const string &ident) {
	return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
}

bool HasStaticNonOptionalFiltersLocal(optional_ptr<TableFilterSet> filters) {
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

bool PathContainsEqualsSegment(const string &path) {
	for (auto &seg : StringUtil::Split(path, '/')) {
		auto eq = seg.find('=');
		if (eq != string::npos && eq > 0 && seg.find('=', eq + 1) == string::npos) {
			return true;
		}
	}
	return false;
}

//===--------------------------------------------------------------------===//
// ObjectCache Entries: Per-File Schema, Per-File Row-Group Stats, Full Snapshot
//===--------------------------------------------------------------------===//
struct ParquetFileSchemaInfo {
	unordered_map<string, string> lower_to_exact_name;
	unordered_map<string, string> lower_to_duck_type;
};

class ParquetFileSchemaCacheEntry final : public ObjectCacheEntry {
public:
	ParquetFileSchemaInfo schema;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "graft_pq_schema";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 256 + schema.lower_to_exact_name.size() * 64;
	}
};

struct ParquetRowGroupColStat {
	int64_t num_values = 0;
	bool has_null_count = false;
	int64_t null_count = 0;
	bool has_nan_count = false;
	int64_t nan_count = 0;
	bool has_min_value = false;
	string min_value;
	bool has_max_value = false;
	string max_value;
	bool has_legacy_min = false;
	string legacy_min;
	bool has_legacy_max = false;
	string legacy_max;
	bool min_exact_set = false;
	bool min_is_exact = true;
	bool max_exact_set = false;
	bool max_is_exact = true;
};

struct ParquetFileStatsInfo {
	idx_t num_row_groups = 0;
	//! lower_col_name -> stats indexed by row_group_id
	unordered_map<string, vector<ParquetRowGroupColStat>> col_rg_stats;
};

class ParquetFileStatsCacheEntry final : public ObjectCacheEntry {
public:
	ParquetFileStatsInfo stats;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "graft_pq_fstats";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 512 + stats.col_rg_stats.size() * 128;
	}
};

class ParquetSnapshotDataCacheEntry final : public ObjectCacheEntry {
public:
	shared_ptr<ColumnDataCollection> collection;
	vector<string> column_names;
	vector<LogicalType> column_types;
	ParquetScanStats snapshot_stats;

	static string ObjectType() {
		return "graft_pq_snap_cdc";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return collection ? collection->AllocationSize() : 0;
	}
};

class ParquetSnapshotGateEntry final : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "graft_pq_snap_gate";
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

struct RawPqSchemaRow {
	string name;
	int64_t num_children = 0;
	string duckdb_type;
};

void SkipPqSubtree(const vector<RawPqSchemaRow> &rows, idx_t &idx) {
	if (idx >= rows.size()) {
		return;
	}
	int64_t children = rows[idx].num_children;
	idx++;
	for (int64_t i = 0; i < children && idx < rows.size(); i++) {
		SkipPqSubtree(rows, idx);
	}
}

ParquetFileSchemaInfo InspectParquetFileSchemaCached(ClientContext &context, unique_ptr<Connection> &pq_conn,
                                                     const ParquetDiscoveredFile &file) {
	string cache_key = "graft_pq_schema|" + file.canonical_path;
	bool has_stats = (file.file_size >= 0);
	if (has_stats) {
		auto cached = ObjectCache::GetObjectCache(context).Get<ParquetFileSchemaCacheEntry>(cache_key);
		if (cached && cached->file_size == file.file_size && cached->last_modified == file.last_modified) {
			return cached->schema;
		}
	}

	if (!pq_conn) {
		pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
	}
	auto res =
	    pq_conn->Query("SELECT name, num_children, duckdb_type FROM parquet_schema(" + SqlEscapeStr(file.path) + ");");
	if (res->HasError()) {
		throw IOException("Failed to inspect Parquet schema of \"%s\": %s", file.path, res->GetError());
	}
	vector<RawPqSchemaRow> rows;
	for (auto &chunk : res->Collection().Chunks()) {
		auto names = chunk.data[0].Values<string_t>();
		auto num_children = chunk.data[1].Values<int64_t>();
		auto duck_types = chunk.data[2].Values<string_t>();
		for (idx_t r = 0; r < chunk.size(); r++) {
			RawPqSchemaRow row;
			row.name = names[r].IsValid() ? names[r].GetValue().GetString() : "";
			row.num_children = num_children[r].IsValid() ? num_children[r].GetValue() : 0;
			row.duckdb_type = duck_types[r].IsValid() ? duck_types[r].GetValue().GetString() : "";
			rows.push_back(std::move(row));
		}
	}

	ParquetFileSchemaInfo out;
	if (!rows.empty()) {
		int64_t top_count = rows[0].num_children;
		idx_t idx = 1;
		for (int64_t i = 0; i < top_count && idx < rows.size(); i++) {
			auto &top = rows[idx];
			auto lower = StringUtil::Lower(top.name);
			out.lower_to_exact_name[lower] = top.name;
			out.lower_to_duck_type[lower] = top.duckdb_type;
			SkipPqSubtree(rows, idx);
		}
	}

	if (has_stats) {
		auto entry = make_shared_ptr<ParquetFileSchemaCacheEntry>();
		entry->schema = out;
		entry->file_size = file.file_size;
		entry->last_modified = file.last_modified;
		ObjectCache::GetObjectCache(context).Put(cache_key, std::move(entry));
	}
	return out;
}

ParquetFileStatsInfo InspectParquetFileStatsCached(ClientContext &context, unique_ptr<Connection> &pq_conn,
                                                   const ParquetDiscoveredFile &file) {
	string cache_key = "graft_pq_fstats|" + file.canonical_path;
	bool has_stats = (file.file_size >= 0);
	if (has_stats) {
		auto cached = ObjectCache::GetObjectCache(context).Get<ParquetFileStatsCacheEntry>(cache_key);
		if (cached && cached->file_size == file.file_size && cached->last_modified == file.last_modified) {
			ParquetCacheMetrics::RecordFileStatsHit();
			return cached->stats;
		}
	}
	ParquetCacheMetrics::RecordFileStatsMiss();

	if (!pq_conn) {
		pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
	}
	string sql = "SELECT row_group_id, path_in_schema, num_values, stats_null_count, stats_nan_count, stats_min_value, "
	             "stats_max_value, stats_min, stats_max, min_is_exact, max_is_exact FROM parquet_metadata(" +
	             SqlEscapeStr(file.path) + ");";
	auto res = pq_conn->Query(sql);
	if (res->HasError()) {
		throw IOException("Failed to inspect Parquet metadata of \"%s\": %s", file.path, res->GetError());
	}

	ParquetFileStatsInfo info;
	for (auto &chunk : res->Collection().Chunks()) {
		auto rg_ids = chunk.data[0].Values<int64_t>();
		auto paths = chunk.data[1].Values<string_t>();
		auto num_vals = chunk.data[2].Values<int64_t>();
		auto null_cnts = chunk.data[3].Values<int64_t>();
		auto nan_cnts = chunk.data[4].Values<int64_t>();
		auto min_vals = chunk.data[5].Values<string_t>();
		auto max_vals = chunk.data[6].Values<string_t>();
		auto leg_mins = chunk.data[7].Values<string_t>();
		auto leg_maxs = chunk.data[8].Values<string_t>();
		auto min_ex = chunk.data[9].Values<bool>();
		auto max_ex = chunk.data[10].Values<bool>();

		for (idx_t r = 0; r < chunk.size(); r++) {
			if (!rg_ids[r].IsValid() || !paths[r].IsValid()) {
				continue;
			}
			int64_t rg_id = rg_ids[r].GetValue();
			if (rg_id < 0) {
				continue;
			}
			idx_t rg_idx = static_cast<idx_t>(rg_id);
			if (rg_idx + 1 > info.num_row_groups) {
				info.num_row_groups = rg_idx + 1;
			}

			string col_path = paths[r].GetValue().GetString();
			// Skip nested column paths ("parent, child"); only prune on top-level primitive columns.
			if (col_path.find(", ") != string::npos) {
				continue;
			}
			string lower_col = StringUtil::Lower(col_path);
			auto &rg_vec = info.col_rg_stats[lower_col];
			if (rg_vec.size() <= rg_idx) {
				rg_vec.resize(rg_idx + 1);
			}
			auto &st = rg_vec[rg_idx];
			st.num_values = num_vals[r].IsValid() ? num_vals[r].GetValue() : 0;
			if (null_cnts[r].IsValid()) {
				st.has_null_count = true;
				st.null_count = null_cnts[r].GetValue();
			}
			if (nan_cnts[r].IsValid()) {
				st.has_nan_count = true;
				st.nan_count = nan_cnts[r].GetValue();
			}
			if (min_vals[r].IsValid()) {
				st.has_min_value = true;
				st.min_value = min_vals[r].GetValue().GetString();
			}
			if (max_vals[r].IsValid()) {
				st.has_max_value = true;
				st.max_value = max_vals[r].GetValue().GetString();
			}
			if (leg_mins[r].IsValid()) {
				st.has_legacy_min = true;
				st.legacy_min = leg_mins[r].GetValue().GetString();
			}
			if (leg_maxs[r].IsValid()) {
				st.has_legacy_max = true;
				st.legacy_max = leg_maxs[r].GetValue().GetString();
			}
			if (min_ex[r].IsValid()) {
				st.min_exact_set = true;
				st.min_is_exact = min_ex[r].GetValue();
			}
			if (max_ex[r].IsValid()) {
				st.max_exact_set = true;
				st.max_is_exact = max_ex[r].GetValue();
			}
		}
	}

	if (has_stats) {
		auto entry = make_shared_ptr<ParquetFileStatsCacheEntry>();
		entry->stats = info;
		entry->file_size = file.file_size;
		entry->last_modified = file.last_modified;
		ObjectCache::GetObjectCache(context).Put(cache_key, std::move(entry));
	}
	return info;
}

bool IsFixedWidthStatsSafeType(LogicalTypeId id) {
	switch (id) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::UUID:
		return true;
	default:
		return false;
	}
}

bool IsLegacyStatsSafeType(LogicalTypeId id) {
	switch (id) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		return true;
	default:
		return false;
	}
}

struct ActiveColumnFilter {
	string col_name;
	string lower_col;
	LogicalType col_type;
	const TableFilter *filter = nullptr;
	bool is_hive_col = false;
};

bool FileMatchesHiveFilters(ClientContext &context, const ParquetDiscoveredFile &file,
                            const vector<ActiveColumnFilter> &hive_filters) {
	if (hive_filters.empty()) {
		return true;
	}
	unordered_map<string, string> lower_hive_vals;
	lower_hive_vals.reserve(file.hive_segments.size());
	for (auto &seg : file.hive_segments) {
		lower_hive_vals[StringUtil::Lower(seg.first)] = seg.second;
	}
	for (auto &hf : hive_filters) {
		auto it = lower_hive_vals.find(hf.lower_col);
		if (it == lower_hive_vals.end()) {
			continue;
		}
		Value hive_val;
		try {
			hive_val = HivePartitioning::GetValue(context, hf.col_name, it->second, hf.col_type);
		} catch (Exception &) {
			continue;
		}
		bool is_null = hive_val.IsNull();
		if (!IcebergManifestPruner::FilterMatchesBounds(*hf.filter, hf.col_type, hive_val, hive_val, !is_null, true, 1,
		                                                true, is_null ? 1 : 0, false)) {
			return false;
		}
	}
	return true;
}

bool FileMatchesFooterStatsFilters(ClientContext &context, unique_ptr<Connection> &pq_conn,
                                   const ParquetDiscoveredFile &file, const vector<ActiveColumnFilter> &data_filters) {
	if (data_filters.empty()) {
		return true;
	}
	auto fstats = InspectParquetFileStatsCached(context, pq_conn, file);
	if (fstats.num_row_groups == 0) {
		return false;
	}

	bool loaded_file_schema = false;
	ParquetFileSchemaInfo file_schema;
	auto is_column_absent_in_file = [&](const string &lower_col) -> bool {
		if (!loaded_file_schema) {
			file_schema = InspectParquetFileSchemaCached(context, pq_conn, file);
			loaded_file_schema = true;
		}
		return file_schema.lower_to_exact_name.find(lower_col) == file_schema.lower_to_exact_name.end();
	};

	// File survives if AT LEAST ONE row group could match all data filters.
	for (idx_t rg = 0; rg < fstats.num_row_groups; rg++) {
		bool rg_possible = true;
		for (auto &df : data_filters) {
			if (df.col_type.IsNested()) {
				continue;
			}
			auto cit = fstats.col_rg_stats.find(df.lower_col);
			if (cit == fstats.col_rg_stats.end()) {
				// Only treat as all-NULL when the column is genuinely absent from this file's top-level schema.
				if (!is_column_absent_in_file(df.lower_col)) {
					continue;
				}
				if (!IcebergManifestPruner::FilterMatchesBounds(*df.filter, df.col_type, Value(), Value(), false, true,
				                                                1, true, 1, false)) {
					rg_possible = false;
					break;
				}
				continue;
			}
			if (rg >= cit->second.size()) {
				continue;
			}
			const auto &st = cit->second[rg];
			bool has_vc = (st.num_values > 0);
			bool has_nc = st.has_null_count;
			int64_t vc = st.num_values;
			int64_t nc = st.null_count;

			Value lower;
			Value upper;
			bool has_bounds = false;
			bool is_var_len = (df.col_type.id() == LogicalTypeId::VARCHAR || df.col_type.id() == LogicalTypeId::BLOB);
			bool is_float = (df.col_type.id() == LogicalTypeId::FLOAT || df.col_type.id() == LogicalTypeId::DOUBLE);
			bool may_have_nan = is_float && (!st.has_nan_count || st.nan_count > 0);

			string raw_min;
			string raw_max;
			bool got_raw = false;
			if (st.has_min_value && st.has_max_value) {
				// Match DuckDB's conservative rule: string/blob bounds require explicit exactness flags.
				if (!is_var_len || (st.min_exact_set && st.min_is_exact && st.max_exact_set && st.max_is_exact)) {
					raw_min = st.min_value;
					raw_max = st.max_value;
					got_raw = true;
				}
			} else if (IsLegacyStatsSafeType(df.col_type.id()) && st.has_legacy_min && st.has_legacy_max) {
				raw_min = st.legacy_min;
				raw_max = st.legacy_max;
				got_raw = true;
			}

			if (got_raw) {
				try {
					if (df.col_type.id() == LogicalTypeId::VARCHAR) {
						lower = Value(raw_min);
						upper = Value(raw_max);
						has_bounds = true;
					} else if (IsFixedWidthStatsSafeType(df.col_type.id())) {
						auto lo_opt = Value(raw_min).TryCastAs(context, df.col_type);
						auto hi_opt = Value(raw_max).TryCastAs(context, df.col_type);
						if (lo_opt.has_value() && hi_opt.has_value() && !lo_opt->IsNull() && !hi_opt->IsNull()) {
							lower = std::move(*lo_opt);
							upper = std::move(*hi_opt);
							has_bounds = true;
						}
					}
				} catch (Exception &) {
					has_bounds = false;
				}
			}

			if (!has_bounds && !has_vc && !has_nc) {
				continue;
			}
			if (!IcebergManifestPruner::FilterMatchesBounds(*df.filter, df.col_type, lower, upper, has_bounds, has_vc,
			                                                vc, has_nc, nc, may_have_nan)) {
				rg_possible = false;
				break;
			}
		}
		if (rg_possible) {
			return true;
		}
	}
	return false;
}

string BuildHiveTypesOptionSql(const unordered_map<string, string> &hive_types,
                               const vector<string> &active_hive_cols) {
	if (active_hive_cols.empty()) {
		return "";
	}
	unordered_map<string, string> lower_types;
	for (auto &kv : hive_types) {
		lower_types[StringUtil::Lower(kv.first)] = kv.second;
	}
	vector<string> items;
	items.reserve(active_hive_cols.size());
	for (auto &hc : active_hive_cols) {
		auto it = lower_types.find(StringUtil::Lower(hc));
		string type_str = (it != lower_types.end()) ? it->second : "VARCHAR";
		items.push_back(SqlEscapeStr(hc) + ": " + SqlEscapeStr(type_str));
	}
	return ", hive_types={" + StringUtil::Join(items, ", ") + "}";
}

using ParquetChunkConsumer = std::function<void(DataChunk &chunk)>;

void ExecuteMergedParquetScan(ClientContext &context, const PgOverlayTableConfig &cfg, unique_ptr<Connection> &pq_conn,
                              const vector<const ParquetDiscoveredFile *> &surviving_files,
                              const vector<string> &read_cols, const vector<LogicalType> &read_types,
                              const string &pushed_where_sql, const ParquetChunkConsumer &on_chunk) {
	if (surviving_files.empty()) {
		return;
	}

	unordered_set<string> lower_hive_set;
	for (auto &hc : cfg.parquet_hive_columns) {
		lower_hive_set.insert(StringUtil::Lower(hc));
	}

	// Check whether native DuckDB hive_partitioning can be used safely across all surviving files.
	bool root_has_equals = PathContainsEqualsSegment(cfg.parquet_root);
	bool can_use_native_hive = cfg.parquet_hive_partitioning && !cfg.parquet_hive_columns.empty() && !root_has_equals;
	if (can_use_native_hive) {
		for (auto *f : surviving_files) {
			if (f->hive_segments.size() != cfg.parquet_hive_columns.size()) {
				can_use_native_hive = false;
				break;
			}
			for (idx_t k = 0; k < cfg.parquet_hive_columns.size(); k++) {
				if (!StringUtil::CIEquals(f->hive_segments[k].first, cfg.parquet_hive_columns[k])) {
					can_use_native_hive = false;
					break;
				}
			}
			if (!can_use_native_hive) {
				break;
			}
		}
	}

	// Group surviving files by projection signature so homogeneous files execute in one merged read_parquet([...]).
	struct ParquetBatchGroup {
		vector<string> select_exprs;
		vector<string> file_paths;
		bool use_native_hive = false;
	};
	vector<string> group_order;
	unordered_map<string, ParquetBatchGroup> groups;

	for (auto *f : surviving_files) {
		auto pq_schema = InspectParquetFileSchemaCached(context, pq_conn, *f);

		unordered_map<string, string> file_hive_map;
		if (cfg.parquet_hive_partitioning) {
			for (auto &seg : f->hive_segments) {
				file_hive_map[StringUtil::Lower(seg.first)] = seg.second;
			}
		}

		vector<string> select_exprs;
		select_exprs.reserve(read_cols.size());
		string sig;
		sig.reserve(read_cols.size() * 24 + 32);

		for (idx_t c = 0; c < read_cols.size(); c++) {
			const auto &col_name = read_cols[c];
			const auto &target_type = read_types[c];
			string lower_name = StringUtil::Lower(col_name);
			string target_type_str = target_type.ToString();

			auto pit = pq_schema.lower_to_exact_name.find(lower_name);
			if (pit != pq_schema.lower_to_exact_name.end()) {
				const string &pq_col = pit->second;
				string pq_type;
				auto tit = pq_schema.lower_to_duck_type.find(lower_name);
				if (tit != pq_schema.lower_to_duck_type.end()) {
					pq_type = tit->second;
				}
				// Omit redundant CAST when physical type matches target_type so DuckDB pushes row-group filters.
				string expr;
				if (!pq_type.empty() && StringUtil::CIEquals(pq_type, target_type_str)) {
					expr = (pq_col == col_name) ? SqlQuoteId(pq_col)
					                            : (SqlQuoteId(pq_col) + " AS " + SqlQuoteId(col_name));
				} else {
					expr = StringUtil::Format("CAST(%s AS %s) AS %s", SqlQuoteId(pq_col), target_type_str,
					                          SqlQuoteId(col_name));
				}
				select_exprs.push_back(expr);
				sig += pq_col + "|" + pq_type + "|" + target_type_str + "||";
			} else if (cfg.parquet_hive_partitioning && lower_hive_set.count(lower_name)) {
				if (can_use_native_hive) {
					select_exprs.push_back(StringUtil::Format("CAST(%s AS %s) AS %s", SqlQuoteId(col_name),
					                                          target_type_str, SqlQuoteId(col_name)));
					sig += "HIVE|" + col_name + "|" + target_type_str + "||";
				} else {
					auto hvit = file_hive_map.find(lower_name);
					string backfill;
					if (hvit != file_hive_map.end()) {
						Value hv = HivePartitioning::GetValue(context, col_name, hvit->second, target_type);
						backfill = hv.IsNull()
						               ? ("CAST(NULL AS " + target_type_str + ")")
						               : StringUtil::Format("CAST(%s AS %s)", hv.ToSQLString(), target_type_str);
					} else {
						backfill = "CAST(NULL AS " + target_type_str + ")";
					}
					select_exprs.push_back(backfill + " AS " + SqlQuoteId(col_name));
					sig += "HVAL|" + backfill + "||";
				}
			} else {
				string null_expr = "CAST(NULL AS " + target_type_str + ") AS " + SqlQuoteId(col_name);
				select_exprs.push_back(null_expr);
				sig += "NULL|" + target_type_str + "||";
			}
		}

		sig += can_use_native_hive ? "|NH1" : "|NH0";
		auto git = groups.find(sig);
		if (git == groups.end()) {
			group_order.push_back(sig);
			ParquetBatchGroup g;
			g.select_exprs = std::move(select_exprs);
			g.use_native_hive = can_use_native_hive;
			git = groups.emplace(sig, std::move(g)).first;
		}
		git->second.file_paths.push_back(f->path);
	}

	if (!pq_conn) {
		pq_conn = make_uniq<Connection>(Connection::CreateInternal(*context.db));
	}

	for (const auto &sig : group_order) {
		auto &grp = groups.at(sig);
		string from_arg;
		if (grp.file_paths.size() == 1) {
			from_arg = SqlEscapeStr(grp.file_paths[0]);
		} else {
			vector<string> quoted;
			quoted.reserve(grp.file_paths.size());
			for (auto &fp : grp.file_paths) {
				quoted.push_back(SqlEscapeStr(fp));
			}
			from_arg = "[" + StringUtil::Join(quoted, ", ") + "]";
		}

		string opts;
		if (grp.use_native_hive) {
			opts += ", hive_partitioning=true";
			opts += BuildHiveTypesOptionSql(cfg.parquet_hive_types, cfg.parquet_hive_columns);
		} else {
			opts += ", hive_partitioning=false";
		}
		if (cfg.parquet_union_by_name && grp.file_paths.size() > 1) {
			opts += ", union_by_name=true";
		}

		string inner_sql = StringUtil::Format(
		    "SELECT %s FROM read_parquet(%s%s)",
		    grp.select_exprs.empty() ? "1 AS __graft_dummy" : StringUtil::Join(grp.select_exprs, ", "), from_arg, opts);
		string sql = pushed_where_sql.empty() ? (inner_sql + ";")
		                                      : StringUtil::Format("SELECT * FROM (%s) AS __graft_pq WHERE %s;",
		                                                           inner_sql, pushed_where_sql);

		auto res = pq_conn->Query(sql);
		if (res->HasError()) {
			throw IOException("Failed to read Parquet overlay batch: %s", res->GetError());
		}
		ParquetCacheMetrics::RecordMergedParquetBatch();

		for (auto &chunk : res->Collection().Chunks()) {
			if (chunk.size() == 0) {
				continue;
			}
			on_chunk(chunk);
		}
	}
}

void AppendChunkProjected(DataChunk &chunk, const vector<idx_t> &proj_indices, const vector<LogicalType> &target_types,
                          ColumnDataCollection &target, ColumnDataAppendState &append_state) {
	if (chunk.size() == 0) {
		return;
	}
	DataChunk proj;
	proj.InitializeEmpty(target_types);
	for (idx_t c = 0; c < proj_indices.size(); c++) {
		proj.data[c].Reference(chunk.data[proj_indices[c]]);
	}
	proj.SetCardinalityUnsafe(chunk.size());
	target.Append(append_state, proj);
}

} // namespace

//===--------------------------------------------------------------------===//
// ParquetCacheMetrics
//===--------------------------------------------------------------------===//
ParquetCacheStats ParquetCacheMetrics::Snapshot() {
	ParquetCacheStats s;
	s.file_stats_hits = g_parquet_cache_counters.file_stats_hits.load(std::memory_order_relaxed);
	s.file_stats_misses = g_parquet_cache_counters.file_stats_misses.load(std::memory_order_relaxed);
	s.snapshot_data_hits = g_parquet_cache_counters.snapshot_data_hits.load(std::memory_order_relaxed);
	s.snapshot_data_misses = g_parquet_cache_counters.snapshot_data_misses.load(std::memory_order_relaxed);
	s.merged_parquet_batches = g_parquet_cache_counters.merged_parquet_batches.load(std::memory_order_relaxed);
	return s;
}

void ParquetCacheMetrics::Reset() {
	g_parquet_cache_counters.file_stats_hits.store(0, std::memory_order_relaxed);
	g_parquet_cache_counters.file_stats_misses.store(0, std::memory_order_relaxed);
	g_parquet_cache_counters.snapshot_data_hits.store(0, std::memory_order_relaxed);
	g_parquet_cache_counters.snapshot_data_misses.store(0, std::memory_order_relaxed);
	g_parquet_cache_counters.merged_parquet_batches.store(0, std::memory_order_relaxed);
}

void ParquetCacheMetrics::RecordFileStatsHit() {
	g_parquet_cache_counters.file_stats_hits.fetch_add(1, std::memory_order_relaxed);
}
void ParquetCacheMetrics::RecordFileStatsMiss() {
	g_parquet_cache_counters.file_stats_misses.fetch_add(1, std::memory_order_relaxed);
}
void ParquetCacheMetrics::RecordSnapshotDataHit() {
	g_parquet_cache_counters.snapshot_data_hits.fetch_add(1, std::memory_order_relaxed);
}
void ParquetCacheMetrics::RecordSnapshotDataMiss() {
	g_parquet_cache_counters.snapshot_data_misses.fetch_add(1, std::memory_order_relaxed);
}
void ParquetCacheMetrics::RecordMergedParquetBatch() {
	g_parquet_cache_counters.merged_parquet_batches.fetch_add(1, std::memory_order_relaxed);
}

//===--------------------------------------------------------------------===//
// ParquetScanEngine
//===--------------------------------------------------------------------===//
ParquetScanStats ParquetScanEngine::GetLastScanStats(ClientContext &context) {
	return GraftContextDiagnosticsState::Get(context).last_parquet_scan_stats;
}

ParquetScanStats ParquetScanEngine::GetLastScanStats() {
	lock_guard<mutex> guard(g_parquet_stats_lock);
	return g_last_parquet_scan_stats;
}

ParquetCacheStats ParquetScanEngine::GetCacheStats() {
	return ParquetCacheMetrics::Snapshot();
}

void ParquetScanEngine::ResetCacheStats() {
	ParquetCacheMetrics::Reset();
}

void ParquetScanEngine::AcquireDatasetForScan(ClientContext &context, const PgOverlayTableConfig &cfg,
                                              const vector<string> &fetch_cols, const ColumnList &table_columns,
                                              const vector<column_t> &column_ids, optional_ptr<TableFilterSet> filters,
                                              const string &pushed_where_sql, IcebergSnapshotScanResult &out_result,
                                              optional_ptr<ParquetScanStats> out_stats) {
	ParquetScanStats stats;
	auto record_stats = [&]() {
		auto &ctx_stats = GraftContextDiagnosticsState::Get(context).last_parquet_scan_stats;
		ctx_stats = stats;
		if (out_stats && out_stats.get() != &ctx_stats) {
			*out_stats = stats;
		}
		lock_guard<mutex> guard(g_parquet_stats_lock);
		g_last_parquet_scan_stats = stats;
	};

	auto resolve_col_types = [&](const vector<string> &cols) {
		vector<LogicalType> types;
		types.reserve(cols.size());
		for (auto &c : cols) {
			if (table_columns.ColumnExists(Identifier(c))) {
				types.push_back(table_columns.GetColumn(Identifier(c)).Type());
			} else {
				types.push_back(LogicalType::VARCHAR);
			}
		}
		return types;
	};

	string source_path = cfg.parquet_path;
	string root_dir = cfg.parquet_root;
	if (source_path.empty() && !cfg.conn_str.empty()) {
		auto parsed = ParquetUri::Parse(cfg.conn_str);
		source_path = parsed.resolved_path;
		root_dir = parsed.root_dir;
	}

	auto files = ParquetCatalogClient::DiscoverFiles(source_path, root_dir, &context);
	stats.total_data_files = files.size();

	if (files.empty()) {
		auto fetch_types = resolve_col_types(fetch_cols);
		out_result.collection = make_shared_ptr<ColumnDataCollection>(
		    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
		record_stats();
		return;
	}

	string fingerprint = ParquetCatalogClient::ComputeFingerprint(files);
	auto pg_col_types = resolve_col_types(cfg.pg_columns);
	string schema_sig;
	schema_sig.reserve(cfg.pg_columns.size() * 24);
	for (idx_t i = 0; i < cfg.pg_columns.size(); i++) {
		if (i > 0) {
			schema_sig.push_back(',');
		}
		schema_sig += StringUtil::Lower(cfg.pg_columns[i]);
		schema_sig.push_back(':');
		schema_sig += pg_col_types[i].ToString();
	}
	string hive_types_sig = ParquetCatalogClient::SerializeHiveTypesJson(cfg.parquet_hive_types);
	string snap_key =
	    StringUtil::Format("graft_pq_snap_cdc|%s|root=%s|hive=%d|ht=%s|union=%d|schema=%s|fp=%s",
	                       IcebergPathUtil::CanonicalizePathKey(source_path),
	                       IcebergPathUtil::CanonicalizePathKey(root_dir), cfg.parquet_hive_partitioning ? 1 : 0,
	                       hive_types_sig, cfg.parquet_union_by_name ? 1 : 0, schema_sig, fingerprint);
	auto &obj_cache = ObjectCache::GetObjectCache(context);

	if (HasStaticNonOptionalFiltersLocal(filters)) {
		// Build separated Hive vs non-Hive filter lists on upstream columns only.
		unordered_set<string> lower_pg_cols;
		for (auto &c : cfg.pg_columns) {
			lower_pg_cols.insert(StringUtil::Lower(c));
		}
		unordered_set<string> lower_hive_cols;
		for (auto &hc : cfg.parquet_hive_columns) {
			lower_hive_cols.insert(StringUtil::Lower(hc));
		}

		vector<ActiveColumnFilter> hive_filters;
		vector<ActiveColumnFilter> data_filters;
		for (auto &kv : *filters) {
			if (ExpressionFilter::IsOptionalFilter(kv.Filter())) {
				continue;
			}
			idx_t proj_idx = kv.GetIndex();
			if (proj_idx >= column_ids.size()) {
				continue;
			}
			auto col_id = column_ids[proj_idx];
			if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id == COLUMN_IDENTIFIER_EMPTY ||
			    col_id >= table_columns.PhysicalColumnCount()) {
				continue;
			}
			auto &col_def = table_columns.GetColumn(PhysicalIndex(col_id));
			const auto &cname = col_def.Name().GetIdentifierName();
			string lower_cname = StringUtil::Lower(cname);
			if (!lower_pg_cols.count(lower_cname)) {
				continue; // Locally added column via ALTER TABLE; cannot prune source Parquet.
			}
			ActiveColumnFilter af;
			af.col_name = cname;
			af.lower_col = lower_cname;
			af.col_type = col_def.Type();
			af.filter = &kv.Filter();
			af.is_hive_col = cfg.parquet_hive_partitioning && lower_hive_cols.count(lower_cname) > 0;
			if (af.is_hive_col) {
				hive_filters.push_back(std::move(af));
			} else {
				data_filters.push_back(std::move(af));
			}
		}

		// L0: Zero-I/O Hive partition path pruning.
		vector<const ParquetDiscoveredFile *> after_hive;
		after_hive.reserve(files.size());
		for (auto &f : files) {
			if (FileMatchesHiveFilters(context, f, hive_filters)) {
				after_hive.push_back(&f);
			} else {
				stats.pruned_by_hive++;
			}
		}

		if (after_hive.empty()) {
			auto fetch_types = resolve_col_types(fetch_cols);
			out_result.collection = make_shared_ptr<ColumnDataCollection>(
			    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
			out_result.cache_pin.reset();
			out_result.column_names = fetch_cols;
			record_stats();
			return;
		}

		// If full dataset snapshot is already warm in ObjectCache, serve zero-I/O before reading file footers.
		if (auto cached = obj_cache.Get<ParquetSnapshotDataCacheEntry>(snap_key)) {
			ParquetCacheMetrics::RecordSnapshotDataHit();
			stats.scanned_data_files = 0;
			stats.used_snapshot_cache = true;
			out_result.collection = cached->collection;
			out_result.cache_pin = cached;
			out_result.column_names = cached->column_names;
			record_stats();
			return;
		}

		// L1: Cached Parquet footer min/max/null/nan row-group pruning on surviving files.
		unique_ptr<Connection> pq_conn;
		vector<const ParquetDiscoveredFile *> surviving_files;
		surviving_files.reserve(after_hive.size());
		for (auto *f : after_hive) {
			if (FileMatchesFooterStatsFilters(context, pq_conn, *f, data_filters)) {
				surviving_files.push_back(f);
			} else {
				stats.pruned_by_stats++;
			}
		}
		stats.scanned_data_files = surviving_files.size();

		if (surviving_files.empty()) {
			auto fetch_types = resolve_col_types(fetch_cols);
			out_result.collection = make_shared_ptr<ColumnDataCollection>(
			    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
			out_result.cache_pin.reset();
			out_result.column_names = fetch_cols;
			record_stats();
			return;
		}

		// Cold filtered scan: read ONLY surviving files with fetch_cols and safe WHERE pushdown.
		// Include any columns referenced by pushed_where_sql so subquery WHERE binds cleanly.
		vector<string> read_cols = fetch_cols;
		unordered_set<string> read_lower;
		for (auto &rc : read_cols) {
			read_lower.insert(StringUtil::Lower(rc));
		}
		for (auto &hf : hive_filters) {
			if (read_lower.insert(hf.lower_col).second) {
				read_cols.push_back(hf.col_name);
			}
		}
		for (auto &df : data_filters) {
			if (read_lower.insert(df.lower_col).second) {
				read_cols.push_back(df.col_name);
			}
		}
		auto read_types = resolve_col_types(read_cols);
		vector<LogicalType> fetch_types(read_types.begin(), read_types.begin() + fetch_cols.size());
		vector<idx_t> fetch_proj_indices(fetch_cols.size());
		for (idx_t c = 0; c < fetch_cols.size(); c++) {
			fetch_proj_indices[c] = c;
		}

		auto local_collection = make_shared_ptr<ColumnDataCollection>(
		    BufferManager::GetBufferManager(context), fetch_types, ColumnDataCollectionLifetime::REGULAR);
		ColumnDataAppendState append_state;
		local_collection->InitializeAppend(append_state);

		ExecuteMergedParquetScan(
		    context, cfg, pq_conn, surviving_files, read_cols, read_types, pushed_where_sql, [&](DataChunk &chunk) {
			    AppendChunkProjected(chunk, fetch_proj_indices, fetch_types, *local_collection, append_state);
		    });

		out_result.collection = std::move(local_collection);
		out_result.cache_pin.reset();
		out_result.column_names = fetch_cols;
		record_stats();
		return;
	}

	// Unfiltered or OptionalFilter-only path: check L2 snapshot cache first (0 Parquet I/O on hit).
	if (auto cached = obj_cache.Get<ParquetSnapshotDataCacheEntry>(snap_key)) {
		ParquetCacheMetrics::RecordSnapshotDataHit();
		stats = cached->snapshot_stats;
		stats.used_snapshot_cache = true;
		out_result.collection = cached->collection;
		out_result.cache_pin = cached;
		out_result.column_names = cached->column_names;
		record_stats();
		return;
	}

	// Single-flight cold build gate (never holds ObjectCache::lock_mutex during Parquet I/O).
	auto gate = obj_cache.GetOrCreate<ParquetSnapshotGateEntry>("graft_pq_snap_gate");
	auto key_mutex = gate->AcquireKeyMutex(snap_key);
	lock_guard<mutex> key_guard(*key_mutex);

	if (auto cached = obj_cache.Get<ParquetSnapshotDataCacheEntry>(snap_key)) {
		ParquetCacheMetrics::RecordSnapshotDataHit();
		stats = cached->snapshot_stats;
		stats.used_snapshot_cache = true;
		out_result.collection = cached->collection;
		out_result.cache_pin = cached;
		out_result.column_names = cached->column_names;
		record_stats();
		return;
	}

	ParquetCacheMetrics::RecordSnapshotDataMiss();
	stats.scanned_data_files = files.size();

	vector<const ParquetDiscoveredFile *> all_files;
	all_files.reserve(files.size());
	for (auto &f : files) {
		all_files.push_back(&f);
	}

	vector<string> full_cols = cfg.pg_columns;
	auto full_types = resolve_col_types(full_cols);
	unordered_map<string, idx_t> full_col_map;
	for (idx_t i = 0; i < full_cols.size(); i++) {
		full_col_map[StringUtil::Lower(full_cols[i])] = i;
	}

	auto &buf_mgr = BufferManager::GetBufferManager(*context.db);
	const idx_t max_snapshot_bytes = MinValue<idx_t>(256ULL * 1024ULL * 1024ULL, buf_mgr.GetMaxMemory() / 4);

	vector<idx_t> full_proj_indices(full_cols.size());
	for (idx_t i = 0; i < full_cols.size(); i++) {
		full_proj_indices[i] = i;
	}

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

	unique_ptr<Connection> pq_conn;
	ExecuteMergedParquetScan(context, cfg, pq_conn, all_files, full_cols, full_types, "", [&](DataChunk &chunk) {
		if (!exceeded_budget) {
			AppendChunkProjected(chunk, full_proj_indices, full_types, *full_collection, full_append_state);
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
			AppendChunkProjected(chunk, fetch_indices_in_full, fetch_types, *local_collection, local_append_state);
		} else {
			AppendChunkProjected(chunk, full_proj_indices, full_types, *full_collection, full_append_state);
		}
	});

	record_stats();

	if (!exceeded_budget && full_collection && full_collection->AllocationSize() <= max_snapshot_bytes) {
		auto entry = make_shared_ptr<ParquetSnapshotDataCacheEntry>();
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
