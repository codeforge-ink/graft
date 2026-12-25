#include "iceberg_internal.hpp"

#include "duckdb.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <cerrno>
#include <cmath>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include "duckdb/common/windows_undefs.hpp"
#else
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#endif

namespace duckdb {

using namespace duckdb_yyjson;

namespace detail {

class LocalCommitLockGuard {
public:
	explicit LocalCommitLockGuard(const string &meta_dir) {
		if (meta_dir.empty() || IsRemoteIcebergUri(meta_dir)) {
			return;
		}
		string lock_path = IcebergPathUtil::JoinPath(meta_dir, ".graft-commit.lock");
		string canon_key = IcebergPathUtil::CanonicalizePathKey(lock_path);
		in_proc_mutex = AcquireInProcMutex(canon_key);
		in_proc_lock = unique_lock<mutex>(*in_proc_mutex);
#ifdef _WIN32
		std::wstring wpath;
		int wlen = MultiByteToWideChar(CP_UTF8, 0, lock_path.c_str(), -1, nullptr, 0);
		if (wlen <= 0) {
			throw IOException("Failed to convert Iceberg commit lock path \"%s\" to UTF-16 (error %lu)", lock_path,
			                  GetLastError());
		}
		wpath.resize(static_cast<size_t>(wlen - 1));
		if (MultiByteToWideChar(CP_UTF8, 0, lock_path.c_str(), -1, &wpath[0], wlen) <= 0) {
			throw IOException("Failed to convert Iceberg commit lock path \"%s\" to UTF-16 (error %lu)", lock_path,
			                  GetLastError());
		}
		for (auto &ch : wpath) {
			if (ch == L'/') {
				ch = L'\\';
			}
		}
		DWORD full_len = GetFullPathNameW(wpath.c_str(), 0, nullptr, nullptr);
		if (full_len > 0) {
			std::wstring abs_wpath(static_cast<size_t>(full_len), L'\0');
			DWORD written = GetFullPathNameW(wpath.c_str(), full_len, &abs_wpath[0], nullptr);
			if (written > 0 && written < full_len) {
				abs_wpath.resize(static_cast<size_t>(written));
				wpath = std::move(abs_wpath);
			}
		}
		if (wpath.size() >= 240 && wpath.rfind(L"\\\\?\\", 0) != 0) {
			if (wpath.rfind(L"\\\\", 0) == 0) {
				wpath = L"\\\\?\\UNC\\" + wpath.substr(2);
			} else if (wpath.size() >= 3 && wpath[1] == L':' && wpath[2] == L'\\') {
				wpath = L"\\\\?\\" + wpath;
			}
		}
		win_handle = CreateFileW(wpath.c_str(), GENERIC_READ | GENERIC_WRITE,
		                         FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_ALWAYS,
		                         FILE_ATTRIBUTE_NORMAL, nullptr);
		if (win_handle == INVALID_HANDLE_VALUE) {
			throw IOException("Failed to open Iceberg commit lock file \"%s\" (error %lu)", lock_path, GetLastError());
		}
		OVERLAPPED ov {};
		if (!LockFileEx(win_handle, LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &ov)) {
			DWORD err = GetLastError();
			CloseHandle(win_handle);
			win_handle = INVALID_HANDLE_VALUE;
			throw IOException("Failed to acquire Iceberg commit lock \"%s\" (error %lu)", lock_path, err);
		}
#else
		posix_fd = open(lock_path.c_str(), O_CREAT | O_RDWR, 0644);
		if (posix_fd < 0) {
			throw IOException("Failed to open Iceberg commit lock file \"%s\" (errno %d)", lock_path, errno);
		}
		while (flock(posix_fd, LOCK_EX) != 0) {
			if (errno == EINTR) {
				continue;
			}
			int err = errno;
			close(posix_fd);
			posix_fd = -1;
			throw IOException("Failed to acquire Iceberg commit lock \"%s\" (errno %d)", lock_path, err);
		}
#endif
	}

	~LocalCommitLockGuard() {
#ifdef _WIN32
		if (win_handle != INVALID_HANDLE_VALUE) {
			OVERLAPPED ov {};
			UnlockFileEx(win_handle, 0, 1, 0, &ov);
			CloseHandle(win_handle);
			win_handle = INVALID_HANDLE_VALUE;
		}
#else
		if (posix_fd >= 0) {
			flock(posix_fd, LOCK_UN);
			close(posix_fd);
			posix_fd = -1;
		}
#endif
	}

	LocalCommitLockGuard(const LocalCommitLockGuard &) = delete;
	LocalCommitLockGuard &operator=(const LocalCommitLockGuard &) = delete;

private:
	static shared_ptr<mutex> AcquireInProcMutex(const string &key) {
		static mutex map_lock;
		static unordered_map<string, weak_ptr<mutex>> locks;
		lock_guard<mutex> guard(map_lock);
		auto &wp = locks[key];
		auto sp = wp.lock();
		if (!sp) {
			sp = make_shared_ptr<mutex>();
			wp = sp;
		}
		return sp;
	}

private:
	shared_ptr<mutex> in_proc_mutex;
	unique_lock<mutex> in_proc_lock;
#ifdef _WIN32
	HANDLE win_handle = INVALID_HANDLE_VALUE;
#else
	int posix_fd = -1;
#endif
};

//! Writes a batch of rows as an Iceberg-compliant Parquet file with exact FIELD_IDS and computes manifest stats.
static IcebergDataFile WriteParquetDataFileWithStats(const string &local_out_path, const string &manifest_file_path,
                                                     const IcebergSchema &schema,
                                                     const vector<unordered_map<string, Value>> &rows,
                                                     const unordered_map<string, Value> &partition_vals = {},
                                                     optional_ptr<ClientContext> context = nullptr) {
	unique_ptr<DuckDB> scratch_db;
	unique_ptr<Connection> conn;
	string tmp_tbl;
	if (context && context->db) {
		conn = make_uniq<Connection>(Connection::CreateInternal(*context->db));
		tmp_tbl = "__graft_iceberg_write_" + StringUtil::Replace(GenerateUuidString(), "-", "_");
	} else {
		scratch_db = make_uniq<DuckDB>(nullptr);
		conn = make_uniq<Connection>(*scratch_db);
		tmp_tbl = "__iceberg_write";
	}

	vector<string> col_defs;
	col_defs.reserve(schema.fields.size());
	for (auto &f : schema.fields) {
		col_defs.push_back(SqlQuoteIdent(f.name) + " " + f.duck_type.ToString());
	}
	string create_kw = (context && context->db) ? "CREATE TEMP TABLE " : "CREATE TABLE ";
	auto create_res = conn->Query(create_kw + SqlQuoteIdent(tmp_tbl) + " (" + StringUtil::Join(col_defs, ", ") + ");");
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
		unique_ptr<Appender> appender =
		    (context && context->db)
		        ? make_uniq<Appender>(*conn, Identifier(TEMP_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(tmp_tbl))
		        : make_uniq<Appender>(*conn, Identifier(tmp_tbl));
		for (auto &row : rows) {
			appender->BeginRow();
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
				appender->Append(v);
			}
			appender->EndRow();
		}
		appender->Close();
	}

	string field_ids_sql = schema.BuildParquetFieldIdsSql();
	string copy_sql = StringUtil::Format("COPY %s TO %s (FORMAT PARQUET, FIELD_IDS %s);", SqlQuoteIdent(tmp_tbl),
	                                     SqlEscapeString(local_out_path), field_ids_sql);
	auto copy_res = conn->Query(copy_sql);
	if (context && context->db) {
		conn->Query("DROP TABLE IF EXISTS " + SqlQuoteIdent(tmp_tbl) + ";");
	}
	if (copy_res->HasError()) {
		throw IOException("Failed to write Iceberg Parquet data file \"%s\": %s", local_out_path, copy_res->GetError());
	}

	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetIcebergFs(context, fallback_local);
	auto handle = fs.OpenFile(local_out_path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t file_size = fs.GetFileSize(*handle);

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
static IcebergDataFile WritePositionDeleteParquetFile(const string &local_out_path, const string &manifest_file_path,
                                                      vector<pair<string, int64_t>> deletes,
                                                      optional_ptr<ClientContext> context = nullptr) {
	std::sort(deletes.begin(), deletes.end());
	deletes.erase(std::unique(deletes.begin(), deletes.end()), deletes.end());

	unique_ptr<DuckDB> scratch_db;
	unique_ptr<Connection> conn;
	string tmp_tbl;
	if (context && context->db) {
		conn = make_uniq<Connection>(Connection::CreateInternal(*context->db));
		tmp_tbl = "__graft_iceberg_pos_del_" + StringUtil::Replace(GenerateUuidString(), "-", "_");
	} else {
		scratch_db = make_uniq<DuckDB>(nullptr);
		conn = make_uniq<Connection>(*scratch_db);
		tmp_tbl = "__iceberg_pos_del";
	}
	string create_kw = (context && context->db) ? "CREATE TEMP TABLE " : "CREATE TABLE ";
	auto create_res = conn->Query(create_kw + SqlQuoteIdent(tmp_tbl) + " (file_path VARCHAR, pos BIGINT);");
	if (create_res->HasError()) {
		throw IOException("Failed to create scratch table for Iceberg position deletes: %s", create_res->GetError());
	}

	{
		unique_ptr<Appender> appender =
		    (context && context->db)
		        ? make_uniq<Appender>(*conn, Identifier(TEMP_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(tmp_tbl))
		        : make_uniq<Appender>(*conn, Identifier(tmp_tbl));
		for (auto &dp : deletes) {
			appender->BeginRow();
			appender->Append(Value(dp.first));
			appender->Append(Value::BIGINT(dp.second));
			appender->EndRow();
		}
		appender->Close();
	}

	string copy_sql = StringUtil::Format("COPY %s TO %s (FORMAT PARQUET, FIELD_IDS {'file_path': %d, 'pos': %d});",
	                                     SqlQuoteIdent(tmp_tbl), SqlEscapeString(local_out_path),
	                                     ICEBERG_POS_DELETE_FILE_PATH_FIELD_ID, ICEBERG_POS_DELETE_POS_FIELD_ID);
	auto copy_res = conn->Query(copy_sql);
	if (context && context->db) {
		conn->Query("DROP TABLE IF EXISTS " + SqlQuoteIdent(tmp_tbl) + ";");
	}
	if (copy_res->HasError()) {
		throw IOException("Failed to write Iceberg position delete file \"%s\": %s", local_out_path,
		                  copy_res->GetError());
	}

	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetIcebergFs(context, fallback_local);
	auto handle = fs.OpenFile(local_out_path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t file_size = fs.GetFileSize(*handle);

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
static string BuildRestCommitPayload(const IcebergTableMetadata &meta, const string &namespace_name,
                                     const string &table_name, const string &target_ref,
                                     int64_t expected_ref_snapshot_id, bool ref_existed, bool schema_evolved,
                                     const IcebergSchema &evolved_schema, int32_t expected_schema_id,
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

} // namespace detail

//===--------------------------------------------------------------------===//
// IcebergCatalogClient::CommitChanges (Atomic OCC PUSH BRANCH to Iceberg!)
//===--------------------------------------------------------------------===//
IcebergCommitResult IcebergCatalogClient::CommitChanges(const IcebergCommitRequest &req,
                                                        optional_ptr<ClientContext> context) {
	IcebergCommitResult result;
	string target_ref = req.target_ref.empty() ? "main" : req.target_ref;

	// 1. Load latest upstream metadata and verify snapshot/schema OCC.
	auto loaded = LoadTable(req.namespace_name, req.table_name, "", req.table_location, context);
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
			auto base_snap = meta.FindSnapshot(req.base_snapshot_id);
			auto &base_schema = base_snap ? meta.GetSchemaById(base_snap->schema_id) : meta.GetCurrentSchema();
			for (auto &f : base_schema.fields) {
				base_col_list.AddColumn(ColumnDefinition(Identifier(f.name), f.duck_type));
			}
			unique_ptr<DuckDB> dummy_db;
			unique_ptr<Connection> dummy_conn;
			ClientContext *scan_ctx = context.get();
			if (!scan_ctx) {
				dummy_db = make_uniq<DuckDB>(nullptr);
				dummy_conn = make_uniq<Connection>(*dummy_db);
				scan_ctx = dummy_conn->context.get();
			}
			vector<column_t> all_cids;
			IcebergScanEngine::ScanSnapshot(
			    *scan_ctx, meta, req.base_snapshot_id, "", req.orig_upstream_columns, base_col_list, all_cids, nullptr,
			    [&](unordered_map<string, Value> &row_vals, const string &data_file_path, int64_t file_pos) {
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

	// Ensure data/ and metadata/ directories exist.
	string table_local_dir = IcebergPathUtil::UriToLocalPath(meta.location);
	string data_dir = IcebergPathUtil::JoinPath(table_local_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(table_local_dir, "metadata");
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
	if (!detail::IsRemoteIcebergUri(table_local_dir)) {
		fs.CreateDirectoriesRecursive(data_dir);
		fs.CreateDirectoriesRecursive(meta_dir);
	}

	bool use_file_uri = StringUtil::StartsWith(StringUtil::Lower(meta.location), "file://");
	auto format_manifest_path = [&](const string &local_path) {
		return use_file_uri ? IcebergPathUtil::LocalPathToFileUri(local_path) : local_path;
	};

	int64_t now_ms = detail::CurrentEpochMillis();
	meta.last_updated_ms = now_ms;

	IcebergSnapshot new_snap;
	bool has_new_snapshot = (!rows_to_write.empty() || !pos_deletes.empty());

	if (has_new_snapshot) {
		int64_t new_seq = meta.last_sequence_number + 1;
		int64_t new_snap_id = detail::GeneratePositiveSnapshotId();
		while (meta.FindSnapshot(new_snap_id)) {
			new_snap_id = detail::GeneratePositiveSnapshotId();
		}

		// Carry forward previous snapshot's manifest list entries.
		vector<IcebergManifestListEntry> new_manifest_list;
		if (req.base_snapshot_id >= 0) {
			auto base_snap = meta.FindSnapshot(req.base_snapshot_id);
			if (base_snap && !base_snap->manifest_list.empty()) {
				string prev_ml = IcebergPathUtil::ResolveToLocalPath(meta.location, base_snap->manifest_list);
				new_manifest_list = IcebergManifestCodec::ReadManifestList(prev_ml, context);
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
				string data_fname = detail::GenerateUuidString() + "-data.parquet";
				string data_local = IcebergPathUtil::JoinPath(data_dir, data_fname);
				string data_uri = format_manifest_path(data_local);
				auto df = detail::WriteParquetDataFileWithStats(data_local, data_uri, active_schema, grouped_rows[pkey],
				                                                group_part_vals[pkey], context);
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

			string data_manifest_local = IcebergPathUtil::JoinPath(meta_dir, detail::GenerateUuidString() + "-m0.avro");
			int64_t manifest_len = IcebergManifestCodec::WriteManifestFile(data_manifest_local, meta, active_schema,
			                                                               new_snap_id, IcebergManifestContent::DATA,
			                                                               data_manifest_entries, "deflate", context);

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
			string del_fname = detail::GenerateUuidString() + "-deletes.parquet";
			string del_local = IcebergPathUtil::JoinPath(data_dir, del_fname);
			string del_uri = format_manifest_path(del_local);
			auto del_df = detail::WritePositionDeleteParquetFile(del_local, del_uri, pos_deletes, context);
			result.delete_files_written++;

			IcebergManifestEntry me;
			me.status = IcebergManifestStatus::ADDED;
			me.snapshot_id = new_snap_id;
			me.sequence_number = new_seq;
			me.file_sequence_number = new_seq;
			me.data_file = std::move(del_df);

			string del_manifest_local = IcebergPathUtil::JoinPath(meta_dir, detail::GenerateUuidString() + "-m1.avro");
			int64_t manifest_len =
			    IcebergManifestCodec::WriteManifestFile(del_manifest_local, meta, active_schema, new_snap_id,
			                                            IcebergManifestContent::DELETES, {me}, "deflate", context);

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
		string ml_fname = StringUtil::Format("snap-%lld-1-%s.avro", new_snap_id, detail::GenerateUuidString());
		string ml_local = IcebergPathUtil::JoinPath(meta_dir, ml_fname);
		IcebergManifestCodec::WriteManifestList(ml_local, new_manifest_list, new_snap_id, req.base_snapshot_id, new_seq,
		                                        "deflate", context);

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
		string payload = detail::BuildRestCommitPayload(
		    meta, ns, req.table_name, target_ref, current_ref_snap, ref_existed, schema_evolved, active_schema,
		    expected_schema_id, has_new_snapshot ? optional_ptr<const IcebergSnapshot>(&new_snap) : nullptr);
		string path = StringUtil::Format("%s/namespaces/%s/tables/%s", RestBasePath(), detail::EncodeRestNamespace(ns),
		                                 detail::UrlEncodeComponent(req.table_name));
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

	// Local filesystem atomic commit with advisory file lock + final OCC verification.
	detail::LocalCommitLockGuard commit_lock(meta_dir);
	string latest_now = FindLatestLocalMetadataFile(table_local_dir, context);
	auto latest_meta_now = IcebergMetadataCodec::ReadMetadataFile(latest_now, context);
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
	if (!req.added_columns.empty() && latest_meta_now.current_schema_id != req.base_schema_id) {
		throw TransactionException(
		    "OCC conflict pushing schema evolution on local Iceberg table \"%s\": concurrent commit detected "
		    "(expected schema-id %d, found %d)",
		    req.table_name, req.base_schema_id, latest_meta_now.current_schema_id);
	}
	if (latest_meta_now.current_schema_id != expected_schema_id) {
		throw TransactionException(
		    "OCC conflict pushing to local Iceberg table \"%s\": concurrent schema evolution detected "
		    "(expected schema-id %d, found %d)",
		    req.table_name, expected_schema_id, latest_meta_now.current_schema_id);
	}

	int64_t prev_ver = ExtractMetadataVersion(latest_now);
	int64_t next_ver = (prev_ver >= 0) ? (prev_ver + 1) : 1;
	meta.metadata_log.push_back({now_ms, format_manifest_path(latest_now)});

	string new_meta_fname = StringUtil::Format("v%lld.metadata.json", next_ver);
	string new_meta_local = IcebergPathUtil::JoinPath(meta_dir, new_meta_fname);
	detail::WriteLocalTextFileAtomic(new_meta_local, IcebergMetadataCodec::WriteMetadataJson(meta, true), context);

	string hint_path = IcebergPathUtil::JoinPath(meta_dir, "version-hint.text");
	detail::WriteLocalTextFileAtomic(hint_path, to_string(next_ver), context);

	result.new_metadata_location = new_meta_local;
	return result;
}

//===--------------------------------------------------------------------===//
// IcebergCatalogClient::CreateLocalTable (Spec-Compliant Local Table Builder)
//===--------------------------------------------------------------------===//
IcebergLoadedTable IcebergCatalogClient::CreateLocalTable(const string &table_dir_in, const IcebergSchema &schema,
                                                          const vector<unordered_map<string, Value>> &initial_rows,
                                                          const IcebergPartitionSpec &partition_spec,
                                                          int32_t format_version, optional_ptr<ClientContext> context) {
	string table_dir = IcebergPathUtil::UriToLocalPath(table_dir_in);
	string data_dir = IcebergPathUtil::JoinPath(table_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
	if (!detail::IsRemoteIcebergUri(table_dir)) {
		fs.CreateDirectoriesRecursive(data_dir);
		fs.CreateDirectoriesRecursive(meta_dir);
	}

	int64_t now_ms = detail::CurrentEpochMillis();
	IcebergTableMetadata meta;
	meta.format_version = format_version;
	meta.table_uuid = detail::GenerateUuidString();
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
		int64_t snap_id = detail::GeneratePositiveSnapshotId();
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
			string data_local = IcebergPathUtil::JoinPath(data_dir, detail::GenerateUuidString() + "-data.parquet");
			string data_uri = IcebergPathUtil::LocalPathToFileUri(data_local);
			auto df = detail::WriteParquetDataFileWithStats(data_local, data_uri, schema, grouped_rows[pkey],
			                                                group_part_vals[pkey], context);

			IcebergManifestEntry me;
			me.status = IcebergManifestStatus::ADDED;
			me.snapshot_id = snap_id;
			me.sequence_number = seq;
			me.file_sequence_number = seq;
			me.data_file = std::move(df);
			entries.push_back(std::move(me));
		}

		string manifest_local = IcebergPathUtil::JoinPath(meta_dir, detail::GenerateUuidString() + "-m0.avro");
		int64_t mlen = IcebergManifestCodec::WriteManifestFile(
		    manifest_local, meta, schema, snap_id, IcebergManifestContent::DATA, entries, "deflate", context);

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
		    meta_dir, StringUtil::Format("snap-%lld-1-%s.avro", snap_id, detail::GenerateUuidString()));
		IcebergManifestCodec::WriteManifestList(ml_local, {mle}, snap_id, -1, seq, "deflate", context);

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
	detail::WriteLocalTextFileAtomic(meta_local, IcebergMetadataCodec::WriteMetadataJson(meta, true), context);
	detail::WriteLocalTextFileAtomic(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "1", context);

	IcebergLoadedTable loaded;
	loaded.namespace_name = "default";
	loaded.table_name = IcebergPathUtil::BaseName(table_dir);
	loaded.table_location = meta.location;
	loaded.metadata_location = meta_local;
	loaded.metadata = std::move(meta);
	return loaded;
}

IcebergCatalogClient::SqlCreateResult IcebergCatalogClient::CreateLocalTableFromSql(
    Connection &conn, const string &table_dir_in, const string &source_select_sql, const IcebergSchema &schema,
    const IcebergPartitionSpec &partition_spec, int32_t format_version, optional_ptr<ClientContext> context) {
	string table_dir = IcebergPathUtil::UriToLocalPath(table_dir_in);
	string data_dir = IcebergPathUtil::JoinPath(table_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
	if (fs.DirectoryExists(meta_dir)) {
		throw InvalidInputException(
		    "Target Iceberg directory \"%s\" already contains an Iceberg table; choose a new directory or use PUSH "
		    "BRANCH for existing Iceberg tables",
		    table_dir);
	}
	if (!detail::IsRemoteIcebergUri(table_dir) && fs.DirectoryExists(data_dir)) {
		auto existing_files = ParquetCatalogClient::DiscoverFiles(data_dir, data_dir, context);
		if (!existing_files.empty()) {
			throw InvalidInputException(
			    "Target Iceberg data directory \"%s\" already contains Parquet files; choose an empty directory",
			    data_dir);
		}
	}
	if (!detail::IsRemoteIcebergUri(table_dir)) {
		fs.CreateDirectoriesRecursive(data_dir);
	}

	int64_t now_ms = detail::CurrentEpochMillis();
	IcebergTableMetadata meta;
	meta.format_version = format_version;
	meta.table_uuid = detail::GenerateUuidString();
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

	vector<string> part_col_names;
	unordered_map<string, const IcebergField *> part_source_fields;
	for (auto &pf : partition_spec.fields) {
		if (StringUtil::CIEquals(pf.transform, "identity")) {
			auto src = schema.FindFieldById(pf.source_id);
			if (!src) {
				throw InvalidInputException("Iceberg partition field \"%s\" references unknown source field id %d",
				                            pf.name, pf.source_id);
			}
			part_col_names.push_back(src->name);
			part_source_fields[StringUtil::Lower(pf.name)] = src.get();
		} else if (!StringUtil::CIEquals(pf.transform, "void")) {
			throw NotImplementedException("EXPORT BRANCH TO ICEBERG only supports identity partition transforms");
		}
	}

	string field_ids_sql = schema.BuildParquetFieldIdsSql();
	string single_data_local;
	if (part_col_names.empty()) {
		single_data_local = IcebergPathUtil::JoinPath(data_dir, detail::GenerateUuidString() + "-data.parquet");
		string copy_sql = StringUtil::Format("COPY (%s) TO %s (FORMAT PARQUET, FIELD_IDS %s);", source_select_sql,
		                                     detail::SqlEscapeString(single_data_local), field_ids_sql);
		auto copy_res = conn.Query(copy_sql);
		if (copy_res->HasError()) {
			throw IOException("Failed to export Iceberg Parquet data file \"%s\": %s", single_data_local,
			                  copy_res->GetError());
		}
	} else {
		vector<string> quoted_pcols;
		quoted_pcols.reserve(part_col_names.size());
		for (auto &pc : part_col_names) {
			quoted_pcols.push_back(detail::SqlQuoteIdent(pc));
		}
		string copy_sql = StringUtil::Format(
		    "COPY (%s) TO %s (FORMAT PARQUET, PARTITION_BY (%s), WRITE_PARTITION_COLUMNS true, FIELD_IDS %s, "
		    "FILENAME_PATTERN 'part_{uuid}', OVERWRITE_OR_IGNORE true);",
		    source_select_sql, detail::SqlEscapeString(data_dir), StringUtil::Join(quoted_pcols, ", "), field_ids_sql);
		auto copy_res = conn.Query(copy_sql);
		if (copy_res->HasError()) {
			throw IOException("Failed to export partitioned Iceberg Parquet files to \"%s\": %s", data_dir,
			                  copy_res->GetError());
		}
	}

	// Collect written Parquet files and harvest per-file manifest statistics from Parquet footers.
	auto written_files = ParquetCatalogClient::DiscoverFiles(data_dir, data_dir, context);
	unordered_map<string, const IcebergField *> lower_field_map;
	for (auto &f : schema.fields) {
		lower_field_map[StringUtil::Lower(f.name)] = &f;
	}

	int64_t snap_id = detail::GeneratePositiveSnapshotId();
	int64_t seq = 1;
	vector<IcebergManifestEntry> entries;
	idx_t total_rows = 0;

	for (auto &wf : written_files) {
		auto fmeta_res =
		    conn.Query("SELECT num_rows FROM parquet_file_metadata(" + detail::SqlEscapeString(wf.path) + ");");
		if (fmeta_res->HasError()) {
			throw IOException("Failed to inspect exported Iceberg Parquet file \"%s\": %s", wf.path,
			                  fmeta_res->GetError());
		}
		int64_t file_rows = 0;
		for (auto &chunk : fmeta_res->Collection().Chunks()) {
			if (chunk.size() > 0) {
				auto vals = chunk.data[0].Values<int64_t>();
				if (vals[0].IsValid()) {
					file_rows = vals[0].GetValue();
				}
			}
		}
		if (file_rows == 0) {
			// Remove empty Parquet file so 0-row tables produce a clean empty Iceberg snapshot state.
			fs.TryRemoveFile(wf.path);
			continue;
		}

		IcebergDataFile df;
		df.content = IcebergDataFileContent::DATA;
		df.file_path = IcebergPathUtil::LocalPathToFileUri(wf.path);
		df.file_format = "PARQUET";
		df.record_count = file_rows;
		if (wf.file_size >= 0) {
			df.file_size_in_bytes = wf.file_size;
		} else {
			auto handle = fs.OpenFile(wf.path, FileOpenFlags::FILE_FLAGS_READ);
			df.file_size_in_bytes = fs.GetFileSize(*handle);
		}

		// Populate partition values from Hive directory segments written under data_dir.
		if (!partition_spec.fields.empty()) {
			unordered_map<string, string> seg_map;
			for (auto &seg : wf.hive_segments) {
				seg_map[StringUtil::Lower(seg.first)] = seg.second;
			}
			for (auto &pf : partition_spec.fields) {
				if (!StringUtil::CIEquals(pf.transform, "identity")) {
					continue;
				}
				auto src = schema.FindFieldById(pf.source_id);
				if (!src) {
					continue;
				}
				auto sit = seg_map.find(StringUtil::Lower(src->name));
				if (sit != seg_map.end() && conn.context) {
					df.partition_values[pf.name] =
					    HivePartitioning::GetValue(*conn.context, src->name, sit->second, src->duck_type);
				} else {
					df.partition_values[pf.name] = Value(src->duck_type);
				}
			}
		}

		// Harvest per-column value_counts, null_value_counts, nan_value_counts, lower_bounds, upper_bounds.
		auto pmeta_res = conn.Query(
		    "SELECT path_in_schema, num_values, stats_null_count, stats_nan_count, stats_min_value, stats_max_value, "
		    "min_is_exact, max_is_exact FROM parquet_metadata(" +
		    detail::SqlEscapeString(wf.path) + ");");
		if (pmeta_res->HasError()) {
			throw IOException("Failed to read parquet_metadata for \"%s\": %s", wf.path, pmeta_res->GetError());
		}

		struct AggFieldStats {
			idx_t rg_seen = 0;
			bool all_vc_valid = true;
			bool all_nc_valid = true;
			bool all_nan_valid = true;
			int64_t value_count = 0;
			int64_t null_count = 0;
			int64_t nan_count = 0;
			bool bounds_valid = true;
			bool has_min = false;
			bool has_max = false;
			Value min_val;
			Value max_val;
		};
		unordered_map<int32_t, AggFieldStats> agg_stats;

		for (auto &chunk : pmeta_res->Collection().Chunks()) {
			auto paths = chunk.data[0].Values<string_t>();
			auto nvals = chunk.data[1].Values<int64_t>();
			auto nnulls = chunk.data[2].Values<int64_t>();
			auto nnans = chunk.data[3].Values<int64_t>();
			auto mins = chunk.data[4].Values<string_t>();
			auto maxs = chunk.data[5].Values<string_t>();
			auto min_ex = chunk.data[6].Values<bool>();
			auto max_ex = chunk.data[7].Values<bool>();

			for (idx_t r = 0; r < chunk.size(); r++) {
				if (!paths[r].IsValid()) {
					continue;
				}
				string col_path = paths[r].GetValue().GetString();
				if (col_path.find(", ") != string::npos) {
					continue;
				}
				auto fit = lower_field_map.find(StringUtil::Lower(col_path));
				if (fit == lower_field_map.end()) {
					continue;
				}
				const auto &field = *fit->second;
				if (field.duck_type.IsNested()) {
					continue;
				}
				auto &as = agg_stats[field.id];
				as.rg_seen++;
				if (nvals[r].IsValid()) {
					as.value_count += nvals[r].GetValue();
				} else {
					as.all_vc_valid = false;
				}
				if (nnulls[r].IsValid()) {
					as.null_count += nnulls[r].GetValue();
				} else {
					as.all_nc_valid = false;
				}
				bool is_float =
				    (field.duck_type.id() == LogicalTypeId::FLOAT || field.duck_type.id() == LogicalTypeId::DOUBLE);
				if (is_float) {
					if (nnans[r].IsValid()) {
						as.nan_count += nnans[r].GetValue();
					} else {
						as.all_nan_valid = false;
					}
				}

				if (!as.bounds_valid) {
					continue;
				}
				if (nvals[r].IsValid() && nnulls[r].IsValid() && nvals[r].GetValue() > 0 &&
				    nnulls[r].GetValue() == nvals[r].GetValue()) {
					continue; // All-null row group does not affect non-null min/max bounds.
				}
				bool is_var_len =
				    (field.duck_type.id() == LogicalTypeId::VARCHAR || field.duck_type.id() == LogicalTypeId::BLOB);
				if (!mins[r].IsValid() || !maxs[r].IsValid() ||
				    (is_var_len && (!min_ex[r].IsValid() || !min_ex[r].GetValue() || !max_ex[r].IsValid() ||
				                    !max_ex[r].GetValue()))) {
					as.bounds_valid = false;
					continue;
				}

				string min_s = mins[r].GetValue().GetString();
				string max_s = maxs[r].GetValue().GetString();
				try {
					Value lo = (field.duck_type.id() == LogicalTypeId::VARCHAR)
					               ? Value(min_s)
					               : Value(min_s).DefaultCastAs(field.duck_type);
					Value hi = (field.duck_type.id() == LogicalTypeId::VARCHAR)
					               ? Value(max_s)
					               : Value(max_s).DefaultCastAs(field.duck_type);
					bool nan_val = (field.duck_type.id() == LogicalTypeId::FLOAT &&
					                (std::isnan(FloatValue::Get(lo)) || std::isnan(FloatValue::Get(hi)))) ||
					               (field.duck_type.id() == LogicalTypeId::DOUBLE &&
					                (std::isnan(DoubleValue::Get(lo)) || std::isnan(DoubleValue::Get(hi))));
					if (nan_val) {
						as.bounds_valid = false;
						continue;
					}
					if (!as.has_min || lo < as.min_val) {
						as.min_val = std::move(lo);
						as.has_min = true;
					}
					if (!as.has_max || hi > as.max_val) {
						as.max_val = std::move(hi);
						as.has_max = true;
					}
				} catch (Exception &) {
					as.bounds_valid = false;
				}
			}
		}

		for (auto &f : schema.fields) {
			if (f.duck_type.IsNested()) {
				continue;
			}
			auto ait = agg_stats.find(f.id);
			if (ait == agg_stats.end() || ait->second.rg_seen == 0) {
				continue;
			}
			const auto &as = ait->second;
			if (as.all_vc_valid) {
				df.value_counts[f.id] = as.value_count;
			}
			if (as.all_nc_valid) {
				df.null_value_counts[f.id] = as.null_count;
			}
			if ((f.duck_type.id() == LogicalTypeId::FLOAT || f.duck_type.id() == LogicalTypeId::DOUBLE) &&
			    as.all_nan_valid) {
				df.nan_value_counts[f.id] = as.nan_count;
			}
			if (as.bounds_valid && as.has_min && as.has_max) {
				string lo_enc = IcebergBoundsCodec::EncodeValue(as.min_val, f.duck_type);
				string hi_enc = IcebergBoundsCodec::EncodeValue(as.max_val, f.duck_type);
				if (!lo_enc.empty() || f.duck_type.id() == LogicalTypeId::VARCHAR ||
				    f.duck_type.id() == LogicalTypeId::BLOB) {
					df.lower_bounds[f.id] = std::move(lo_enc);
				}
				if (!hi_enc.empty() || f.duck_type.id() == LogicalTypeId::VARCHAR ||
				    f.duck_type.id() == LogicalTypeId::BLOB) {
					df.upper_bounds[f.id] = std::move(hi_enc);
				}
			}
		}

		IcebergManifestEntry me;
		me.status = IcebergManifestStatus::ADDED;
		me.snapshot_id = snap_id;
		me.sequence_number = seq;
		me.file_sequence_number = seq;
		me.data_file = std::move(df);
		entries.push_back(std::move(me));
		total_rows += static_cast<idx_t>(file_rows);
	}

	// Create metadata/ only after data export & inspection succeed so failed exports don't block retries.
	if (!detail::IsRemoteIcebergUri(table_dir)) {
		fs.CreateDirectoriesRecursive(meta_dir);
	}

	if (!entries.empty()) {
		meta.last_sequence_number = seq;
		string manifest_local = IcebergPathUtil::JoinPath(meta_dir, detail::GenerateUuidString() + "-m0.avro");
		int64_t mlen = IcebergManifestCodec::WriteManifestFile(
		    manifest_local, meta, schema, snap_id, IcebergManifestContent::DATA, entries, "deflate", context);

		IcebergManifestListEntry mle;
		mle.manifest_path = IcebergPathUtil::LocalPathToFileUri(manifest_local);
		mle.manifest_length = mlen;
		mle.partition_spec_id = partition_spec.spec_id;
		mle.content = IcebergManifestContent::DATA;
		mle.sequence_number = seq;
		mle.min_sequence_number = seq;
		mle.added_snapshot_id = snap_id;
		mle.added_files_count = static_cast<int32_t>(entries.size());
		mle.added_rows_count = static_cast<int64_t>(total_rows);

		string ml_local = IcebergPathUtil::JoinPath(
		    meta_dir, StringUtil::Format("snap-%lld-1-%s.avro", snap_id, detail::GenerateUuidString()));
		IcebergManifestCodec::WriteManifestList(ml_local, {mle}, snap_id, -1, seq, "deflate", context);

		IcebergSnapshot snap;
		snap.snapshot_id = snap_id;
		snap.parent_snapshot_id = -1;
		snap.sequence_number = seq;
		snap.timestamp_ms = now_ms;
		snap.manifest_list = IcebergPathUtil::LocalPathToFileUri(ml_local);
		snap.schema_id = schema.schema_id;
		snap.summary["operation"] = "append";
		snap.summary["added-data-files"] = to_string(entries.size());
		snap.summary["added-records"] = to_string(total_rows);

		meta.current_snapshot_id = snap_id;
		meta.snapshots.push_back(snap);
		meta.snapshot_log.push_back({now_ms, snap_id});
		meta.refs["main"] = {snap_id, "branch", -1, -1, -1};
	}

	string meta_local = IcebergPathUtil::JoinPath(meta_dir, "v1.metadata.json");
	detail::WriteLocalTextFileAtomic(meta_local, IcebergMetadataCodec::WriteMetadataJson(meta, true), context);
	detail::WriteLocalTextFileAtomic(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "1", context);

	SqlCreateResult out;
	out.loaded.namespace_name = "default";
	out.loaded.table_name = IcebergPathUtil::BaseName(table_dir);
	out.loaded.table_location = meta.location;
	out.loaded.metadata_location = meta_local;
	out.loaded.metadata = std::move(meta);
	out.exported_rows = total_rows;
	out.files_written = entries.size();
	return out;
}

} // namespace duckdb
