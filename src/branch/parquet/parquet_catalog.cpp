#include "duckdb/branch/parquet/parquet_overlay.hpp"

#include "duckdb.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "mbedtls_wrapper.hpp"
#include "yyjson.hpp"

#include <algorithm>

namespace duckdb {

using namespace duckdb_yyjson;

namespace {

FileSystem &GetParquetFs(optional_ptr<ClientContext> context, unique_ptr<FileSystem> &fallback_local) {
	if (context) {
		return FileSystem::GetFileSystem(*context);
	}
	fallback_local = FileSystem::CreateLocal();
	return *fallback_local;
}

string NormalizeSlashesLocal(string path) {
	for (auto &ch : path) {
		if (ch == '\\') {
			ch = '/';
		}
	}
	return path;
}

string SqlEscapeParquetLiteral(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

bool IsHiddenOrSystemEntry(const string &name) {
	return name.empty() || name[0] == '.' || name[0] == '_';
}

bool IsParquetFilename(const string &name) {
	auto lower = StringUtil::Lower(name);
	return StringUtil::EndsWith(lower, ".parquet") || StringUtil::EndsWith(lower, ".pq");
}

bool IsHiveDirName(const string &name) {
	if (IsHiddenOrSystemEntry(name)) {
		return false;
	}
	auto eq = name.find('=');
	return eq != string::npos && eq > 0 && name.find('=', eq + 1) == string::npos;
}

string DeriveStemName(const string &filename) {
	auto lower = StringUtil::Lower(filename);
	if (StringUtil::EndsWith(lower, ".parquet") && filename.size() > 8) {
		return filename.substr(0, filename.size() - 8);
	}
	if (StringUtil::EndsWith(lower, ".pq") && filename.size() > 3) {
		return filename.substr(0, filename.size() - 3);
	}
	return filename;
}

string ComputeRelativePath(const string &full_path, const string &root_dir) {
	string norm_full = IcebergPathUtil::UriToLocalPath(full_path);
	string norm_root = IcebergPathUtil::UriToLocalPath(root_dir);
	if (norm_root.empty()) {
		return norm_full;
	}
	if (norm_root == "/") {
		return (!norm_full.empty() && norm_full[0] == '/') ? norm_full.substr(1) : norm_full;
	}
	if (norm_full.size() > norm_root.size() && norm_full[norm_root.size()] == '/') {
#ifdef _WIN32
		bool prefix_match = StringUtil::CIEquals(norm_full.substr(0, norm_root.size()), norm_root);
#else
		bool prefix_match = (norm_full.compare(0, norm_root.size(), norm_root) == 0);
#endif
		if (prefix_match) {
			return norm_full.substr(norm_root.size() + 1);
		}
	}
	return IcebergPathUtil::BaseName(norm_full);
}

void CollectParquetFilesRecursive(FileSystem &fs, const string &dir, vector<string> &out_paths) {
	fs.ListFiles(dir, [&](const string &entry, bool is_dir) {
		if (IsHiddenOrSystemEntry(entry)) {
			return;
		}
		string child = IcebergPathUtil::JoinPath(dir, entry);
		if (is_dir) {
			CollectParquetFilesRecursive(fs, child, out_paths);
		} else if (IsParquetFilename(entry)) {
			out_paths.push_back(std::move(child));
		}
	});
}

LogicalType InferHiveColumnType(ClientContext &context, const string &col_name,
                                const vector<ParquetDiscoveredFile> &files, bool autocast) {
	if (!autocast) {
		return LogicalType::VARCHAR;
	}
	const LogicalType candidates[] = {LogicalType::DATE, LogicalType::TIMESTAMP, LogicalType::BIGINT,
	                                  LogicalType::TIME};
	bool has_detected = false;
	LogicalType detected = LogicalType::VARCHAR;

	for (auto &f : files) {
		for (auto &seg : f.hive_segments) {
			if (!StringUtil::CIEquals(seg.first, col_name)) {
				continue;
			}
			if (HivePartitioning::IsNull(seg.second) || seg.second.empty()) {
				continue;
			}
			LogicalType cur_type = LogicalType::VARCHAR;
			Value val(HivePartitioning::Unescape(seg.second));
			for (auto &cand : candidates) {
				if (val.TryCastAs(context, cand, nullptr, true).has_value()) {
					cur_type = cand;
					break;
				}
			}
			if (!has_detected) {
				detected = cur_type;
				has_detected = true;
			} else if (detected != cur_type) {
				return LogicalType::VARCHAR;
			}
		}
	}
	return has_detected ? detected : LogicalType::VARCHAR;
}

} // namespace

vector<pair<string, string>> ParquetCatalogClient::ParseOrderedHiveSegments(const string &relative_path) {
	vector<pair<string, string>> result;
	string norm = NormalizeSlashesLocal(relative_path);
	auto last_slash = norm.rfind('/');
	if (last_slash == string::npos) {
		return result;
	}
	// Only inspect directory components before the filename.
	string dir_part = norm.substr(0, last_slash);
	for (auto &seg : StringUtil::Split(dir_part, '/')) {
		if (!IsHiveDirName(seg)) {
			continue;
		}
		auto eq = seg.find('=');
		string key = seg.substr(0, eq);
		string val = seg.substr(eq + 1);
		result.emplace_back(std::move(key), std::move(val));
	}
	return result;
}

string ParquetCatalogClient::SerializeHiveTypesJson(const unordered_map<string, string> &hive_types) {
	if (hive_types.empty()) {
		return "";
	}
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, obj);
	vector<string> keys;
	keys.reserve(hive_types.size());
	for (auto &kv : hive_types) {
		keys.push_back(kv.first);
	}
	std::sort(keys.begin(), keys.end());
	for (auto &k : keys) {
		const auto &v = hive_types.at(k);
		yyjson_mut_obj_add_strcpy(doc, obj, k.c_str(), v.c_str());
	}
	char *raw = yyjson_mut_write(doc, 0, nullptr);
	string out = raw ? string(raw) : string();
	if (raw) {
		free(raw);
	}
	yyjson_mut_doc_free(doc);
	return out;
}

unordered_map<string, string> ParquetCatalogClient::DeserializeHiveTypesJson(const string &json) {
	unordered_map<string, string> out;
	if (json.empty()) {
		return out;
	}
	yyjson_doc *doc = yyjson_read(json.data(), json.size(), 0);
	if (!doc) {
		throw IOException("Corrupt Parquet overlay hive_types JSON tag");
	}
	yyjson_val *root = yyjson_doc_get_root(doc);
	if (root && yyjson_is_obj(root)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *k = nullptr;
		yyjson_val *v = nullptr;
		yyjson_obj_foreach(root, idx, max, k, v) {
			if (yyjson_is_str(k) && yyjson_is_str(v)) {
				out[string(yyjson_get_str(k), yyjson_get_len(k))] = string(yyjson_get_str(v), yyjson_get_len(v));
			}
		}
	}
	yyjson_doc_free(doc);
	return out;
}

vector<ParquetDiscoveredFile> ParquetCatalogClient::DiscoverFiles(const string &path_or_glob, const string &root_dir,
                                                                  optional_ptr<ClientContext> context) {
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetParquetFs(context, fallback_local);

	vector<string> raw_paths;
	if (HasGlobWildcards(path_or_glob)) {
		auto matches = fs.Glob(path_or_glob);
		for (auto &m : matches) {
			string p = NormalizeSlashesLocal(m.path);
			string base = IcebergPathUtil::BaseName(p);
			if (IsHiddenOrSystemEntry(base)) {
				continue;
			}
			if (fs.DirectoryExists(p)) {
				continue;
			}
			raw_paths.push_back(std::move(p));
		}
	} else if (fs.DirectoryExists(path_or_glob)) {
		CollectParquetFilesRecursive(fs, path_or_glob, raw_paths);
	} else if (fs.FileExists(path_or_glob)) {
		raw_paths.push_back(NormalizeSlashesLocal(path_or_glob));
	} else {
		throw IOException("Parquet path \"%s\" does not exist", path_or_glob);
	}

	vector<ParquetDiscoveredFile> out;
	out.reserve(raw_paths.size());
	unordered_set<string> seen;
	for (auto &p : raw_paths) {
		string canon = IcebergPathUtil::CanonicalizePathKey(p);
		if (!seen.insert(canon).second) {
			continue;
		}
		ParquetDiscoveredFile df;
		df.path = std::move(p);
		df.canonical_path = std::move(canon);
		df.relative_path = ComputeRelativePath(df.path, root_dir);
		df.hive_segments = ParseOrderedHiveSegments(df.relative_path);
		try {
			auto st = fs.GetStatsIfExists(OpenFileInfo(df.path));
			if (st) {
				df.file_size = st->file_size;
				df.last_modified = st->last_modification_time;
			}
		} catch (...) {
			// Best-effort stat retrieval for cache validation.
		}
		out.push_back(std::move(df));
	}

	std::sort(out.begin(), out.end(), [](const ParquetDiscoveredFile &a, const ParquetDiscoveredFile &b) {
		return a.canonical_path < b.canonical_path;
	});
	return out;
}

string ParquetCatalogClient::ComputeFingerprint(const vector<ParquetDiscoveredFile> &files) {
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	for (auto &f : files) {
		sha.AddString(f.canonical_path);
		sha.AddString("|");
		sha.AddString(to_string(f.file_size));
		sha.AddString("|");
		sha.AddString(to_string(f.last_modified.value));
		sha.AddString("\n");
	}
	char hex[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT];
	sha.FinishHex(hex);
	return string(hex, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT);
}

ParquetCatalogClient::ParquetCatalogClient(const ParquetUri &uri_p) : uri(uri_p) {
}

ParquetLoadedTable ParquetCatalogClient::IntrospectSingleTable(ClientContext &context, const string &schema_name,
                                                               const string &table_name, const string &source_path,
                                                               const string &root_dir,
                                                               vector<ParquetDiscoveredFile> pre_discovered) {
	auto files = pre_discovered.empty() ? DiscoverFiles(source_path, root_dir, &context) : std::move(pre_discovered);
	if (files.empty()) {
		throw IOException("No Parquet files matched \"%s\"", source_path);
	}

	// Determine whether Hive partitioning is active and collect ordered partition key names.
	bool hive_enabled = false;
	vector<string> hive_cols;
	if (uri.hive_mode == ParquetHiveMode::ENABLED) {
		unordered_set<string> seen_hive;
		for (auto &f : files) {
			for (auto &s : f.hive_segments) {
				auto lk = StringUtil::Lower(s.first);
				if (seen_hive.insert(lk).second) {
					hive_cols.push_back(s.first);
				}
			}
		}
		if (!hive_cols.empty()) {
			hive_enabled = true;
		} else if (!uri.hive_types.empty()) {
			throw InvalidInputException("Parquet URI specified hive_types, but no Hive partition directories were "
			                            "found under \"%s\"",
			                            root_dir);
		}
	} else if (uri.hive_mode == ParquetHiveMode::AUTO) {
		const auto &first_segs = files[0].hive_segments;
		if (!first_segs.empty()) {
			bool all_consistent = true;
			vector<string> first_lower;
			first_lower.reserve(first_segs.size());
			for (auto &s : first_segs) {
				first_lower.push_back(StringUtil::Lower(s.first));
			}
			for (idx_t i = 1; i < files.size(); i++) {
				if (files[i].hive_segments.size() != first_segs.size()) {
					all_consistent = false;
					break;
				}
				for (idx_t k = 0; k < first_segs.size(); k++) {
					if (StringUtil::Lower(files[i].hive_segments[k].first) != first_lower[k]) {
						all_consistent = false;
						break;
					}
				}
				if (!all_consistent) {
					break;
				}
			}
			if (all_consistent) {
				hive_enabled = true;
				for (auto &s : first_segs) {
					hive_cols.push_back(s.first);
				}
			}
		}
	}

	// Resolve effective Hive partition column types.
	unordered_map<string, LogicalType> hive_col_types;
	unordered_map<string, string> resolved_hive_type_strs;
	unordered_set<string> explicit_hive_override_lower;
	if (hive_enabled) {
		unordered_map<string, string> lower_override_types;
		for (auto &kv : uri.hive_types) {
			auto lk = StringUtil::Lower(kv.first);
			lower_override_types[lk] = kv.second;
			explicit_hive_override_lower.insert(lk);
		}
		unordered_set<string> detected_lower;
		for (auto &hc : hive_cols) {
			auto lh = StringUtil::Lower(hc);
			detected_lower.insert(lh);
			auto oit = lower_override_types.find(lh);
			LogicalType lt;
			if (oit != lower_override_types.end()) {
				lt = TransformStringToLogicalType(oit->second, context);
			} else {
				lt = InferHiveColumnType(context, hc, files, uri.hive_types_autocast);
			}
			hive_col_types[hc] = lt;
			resolved_hive_type_strs[hc] = lt.ToString();
		}
		for (auto &kv : uri.hive_types) {
			if (!detected_lower.count(StringUtil::Lower(kv.first))) {
				throw InvalidInputException("Unknown hive_types column \"%s\": not a discovered Hive partition column",
				                            kv.first);
			}
		}
	}

	// Zero-copy footer-only schema introspection via DuckDB's native read_parquet(...) LIMIT 0.
	Connection pq_conn(Connection::CreateInternal(*context.db));
	string from_arg;
	string opts = ", hive_partitioning=false";
	if (!uri.union_by_name || files.size() == 1) {
		from_arg = SqlEscapeParquetLiteral(files[0].path);
	} else {
		vector<string> quoted;
		quoted.reserve(files.size());
		for (auto &f : files) {
			quoted.push_back(SqlEscapeParquetLiteral(f.path));
		}
		from_arg = "[" + StringUtil::Join(quoted, ", ") + "]";
		opts += ", union_by_name=true";
	}
	string schema_sql = StringUtil::Format("SELECT * FROM read_parquet(%s%s) LIMIT 0;", from_arg, opts);
	auto res = pq_conn.Query(schema_sql);
	if (res->HasError()) {
		throw IOException("Failed to inspect Parquet schema for \"%s\": %s", source_path, res->GetError());
	}

	ParquetLoadedTable loaded;
	loaded.schema_name = schema_name;
	loaded.table_name = table_name;
	loaded.source_path = source_path;
	loaded.root_dir = root_dir;
	loaded.hive_enabled = hive_enabled;
	loaded.hive_columns = hive_cols;
	loaded.union_by_name = uri.union_by_name;
	loaded.files = std::move(files);

	unordered_map<string, idx_t> lower_col_idx;
	const auto &res_names = res->GetNames();
	const auto &res_types = res->GetTypes();
	for (idx_t c = 0; c < res_names.size() && c < res_types.size(); c++) {
		UpstreamTableColumnMeta cm;
		cm.name = res_names[c].GetIdentifierName();
		cm.duck_type = res_types[c];
		cm.native_type_name = StringUtil::Lower(cm.duck_type.ToString());
		cm.nullable = true;
		cm.is_binary = (cm.duck_type.id() == LogicalTypeId::BLOB);
		lower_col_idx[StringUtil::Lower(cm.name)] = loaded.columns.size();
		loaded.columns.push_back(std::move(cm));
	}

	// Merge Hive partition columns without duplicating columns already physically present in Parquet.
	if (hive_enabled) {
		for (auto &hc : hive_cols) {
			auto lh = StringUtil::Lower(hc);
			auto it = lower_col_idx.find(lh);
			if (it != lower_col_idx.end()) {
				if (explicit_hive_override_lower.count(lh)) {
					loaded.columns[it->second].duck_type = hive_col_types[hc];
					loaded.columns[it->second].native_type_name = StringUtil::Lower(hive_col_types[hc].ToString());
					loaded.columns[it->second].is_binary = (hive_col_types[hc].id() == LogicalTypeId::BLOB);
				} else {
					// Reconcile persisted hive_types with the physical Parquet column type.
					resolved_hive_type_strs[hc] = loaded.columns[it->second].duck_type.ToString();
				}
				continue;
			}
			UpstreamTableColumnMeta cm;
			cm.name = hc;
			cm.duck_type = hive_col_types[hc];
			cm.native_type_name = StringUtil::Lower(cm.duck_type.ToString());
			cm.nullable = true;
			cm.is_binary = (cm.duck_type.id() == LogicalTypeId::BLOB);
			lower_col_idx[lh] = loaded.columns.size();
			loaded.columns.push_back(std::move(cm));
		}
	}
	loaded.hive_types = std::move(resolved_hive_type_strs);

	// Resolve, validate, and deduplicate ?key= logical primary key columns (supports Hive partition columns).
	unordered_set<string> seen_pk_lower;
	for (auto &kc : uri.key_columns) {
		auto lk = StringUtil::Lower(kc);
		auto it = lower_col_idx.find(lk);
		if (it == lower_col_idx.end()) {
			throw InvalidInputException("Parquet MOUNT key column \"%s\" not found in table \"%s\"", kc, table_name);
		}
		if (seen_pk_lower.insert(lk).second) {
			loaded.primary_key_columns.push_back(loaded.columns[it->second].name);
		}
	}

	return loaded;
}

vector<ParquetLoadedTable> ParquetCatalogClient::IntrospectTables(ClientContext &context, const string &schema_override,
                                                                  const string &table_filter) {
	vector<ParquetLoadedTable> tables;
	string eff_schema = !schema_override.empty() ? schema_override : (uri.schema.empty() ? "default" : uri.schema);
	string eff_table = !table_filter.empty() ? table_filter : uri.table;

	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetParquetFs(&context, fallback_local);

	// Case 1: Glob pattern -> always single table.
	if (uri.is_glob) {
		string default_tname = IcebergPathUtil::BaseName(uri.root_dir);
		if (default_tname.empty() || default_tname == "/") {
			default_tname = "parquet_table";
		}
		string tname = eff_table.empty() ? default_tname : eff_table;
		tables.push_back(IntrospectSingleTable(context, eff_schema, tname, uri.resolved_path, uri.root_dir));
		return tables;
	}

	// Case 2: Single Parquet file.
	if (fs.FileExists(uri.resolved_path) && !fs.DirectoryExists(uri.resolved_path)) {
		string default_tname = DeriveStemName(IcebergPathUtil::BaseName(uri.resolved_path));
		if (default_tname.empty()) {
			default_tname = "parquet_table";
		}
		string tname = eff_table.empty() ? default_tname : eff_table;
		tables.push_back(IntrospectSingleTable(context, eff_schema, tname, uri.resolved_path, uri.root_dir));
		return tables;
	}

	// Case 3: Directory (single flat/Hive table OR multi-table parent directory).
	if (!fs.DirectoryExists(uri.resolved_path)) {
		throw IOException("Parquet path \"%s\" does not exist", uri.resolved_path);
	}

	bool has_direct_parquet = false;
	bool has_hive_subdir = false;
	vector<string> non_hive_subdirs;
	fs.ListFiles(uri.resolved_path, [&](const string &entry, bool is_dir) {
		if (IsHiddenOrSystemEntry(entry)) {
			return;
		}
		if (is_dir) {
			if (IsHiveDirName(entry)) {
				has_hive_subdir = true;
			} else {
				non_hive_subdirs.push_back(entry);
			}
		} else if (IsParquetFilename(entry)) {
			has_direct_parquet = true;
		}
	});

	bool table_matches_subdir = false;
	if (!eff_table.empty()) {
		for (auto &sub : non_hive_subdirs) {
			if (StringUtil::CIEquals(sub, eff_table)) {
				table_matches_subdir = true;
				break;
			}
		}
	}

	if (has_direct_parquet || has_hive_subdir || non_hive_subdirs.empty() ||
	    (!eff_table.empty() && !table_matches_subdir)) {
		string default_tname = IcebergPathUtil::BaseName(uri.root_dir);
		if (default_tname.empty() || default_tname == "/") {
			default_tname = "parquet_table";
		}
		string tname = eff_table.empty() ? default_tname : eff_table;
		tables.push_back(IntrospectSingleTable(context, eff_schema, tname, uri.resolved_path, uri.root_dir));
		return tables;
	}

	// Multi-table parent directory: mount each subdirectory containing Parquet files as a table.
	std::sort(non_hive_subdirs.begin(), non_hive_subdirs.end());
	for (auto &sub : non_hive_subdirs) {
		if (!eff_table.empty() && !StringUtil::CIEquals(sub, eff_table)) {
			continue;
		}
		string sub_path = IcebergPathUtil::JoinPath(uri.resolved_path, sub);
		auto sub_files = DiscoverFiles(sub_path, sub_path, &context);
		if (sub_files.empty()) {
			continue;
		}
		tables.push_back(IntrospectSingleTable(context, eff_schema, sub, sub_path, sub_path, std::move(sub_files)));
	}

	if (tables.empty()) {
		throw IOException("No Parquet files matched \"%s\"", uri.resolved_path);
	}
	return tables;
}

} // namespace duckdb
