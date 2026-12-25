#include "duckdb/branch/parquet/parquet_overlay.hpp"

#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"

#include <algorithm>
#include <cctype>

namespace duckdb {

namespace {

bool IsHexDigitChar(char c) {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

uint8_t HexNibbleVal(char c) {
	if (c >= '0' && c <= '9') {
		return static_cast<uint8_t>(c - '0');
	}
	if (c >= 'a' && c <= 'f') {
		return static_cast<uint8_t>(10 + c - 'a');
	}
	return static_cast<uint8_t>(10 + c - 'A');
}

string ParquetUrlDecode(const string &in) {
	string out;
	out.reserve(in.size());
	for (idx_t i = 0; i < in.size(); i++) {
		if (in[i] == '%' && i + 2 < in.size() && IsHexDigitChar(in[i + 1]) && IsHexDigitChar(in[i + 2])) {
			out.push_back(static_cast<char>((HexNibbleVal(in[i + 1]) << 4) | HexNibbleVal(in[i + 2])));
			i += 2;
		} else {
			out.push_back(in[i]);
		}
	}
	return out;
}

bool IsAsciiAlphaChar(char c) {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

bool IsRemoteParquetPath(const string &path) {
	string lower = StringUtil::Lower(path);
	return StringUtil::StartsWith(lower, "s3://") || StringUtil::StartsWith(lower, "s3a://") ||
	       StringUtil::StartsWith(lower, "s3n://") || StringUtil::StartsWith(lower, "gs://") ||
	       StringUtil::StartsWith(lower, "gcs://") || StringUtil::StartsWith(lower, "abfs://") ||
	       StringUtil::StartsWith(lower, "abfss://") || StringUtil::StartsWith(lower, "az://") ||
	       StringUtil::StartsWith(lower, "r2://") || StringUtil::StartsWith(lower, "http://") ||
	       StringUtil::StartsWith(lower, "https://");
}

string RedactRemoteUrlCredentials(const string &path) {
	if (!IsRemoteParquetPath(path)) {
		return path;
	}
	auto scheme_pos = path.find("://");
	if (scheme_pos == string::npos) {
		return path;
	}
	auto auth_start = scheme_pos + 3;
	auto slash_pos = path.find('/', auth_start);
	auto at_pos = path.find('@', auth_start);
	if (at_pos != string::npos && (slash_pos == string::npos || at_pos < slash_pos)) {
		return path.substr(0, auth_start) + "***@" + path.substr(at_pos + 1);
	}
	return path;
}

string NormalizeParquetSlashes(string path) {
	for (auto &ch : path) {
		if (ch == '\\') {
			ch = '/';
		}
	}
	return path;
}

string StripTrailingSlashesLocal(string path) {
	while (path.size() > 1 && (path.back() == '/' || path.back() == '\\')) {
		if (path.size() == 3 && IsAsciiAlphaChar(path[0]) && path[1] == ':') {
			break;
		}
		path.pop_back();
	}
	return path;
}

//! Resolves relative local paths against current working directory and normalizes '.' / '..' segments.
string ResolveToAbsoluteLocalPath(const string &raw_in) {
	string s = raw_in;
	StringUtil::Trim(s);
	if (IsRemoteParquetPath(s)) {
		return StripTrailingSlashesLocal(s);
	}
	if (StringUtil::StartsWith(StringUtil::Lower(s), "file://")) {
		s = s.substr(7);
		if (StringUtil::StartsWith(StringUtil::Lower(s), "localhost/")) {
			s = s.substr(9);
		}
	}
	s = NormalizeParquetSlashes(s);
	// Strip leading slash before Windows drive letter: /C:/... -> C:/...
	if (s.size() >= 3 && s[0] == '/' && IsAsciiAlphaChar(s[1]) && s[2] == ':') {
		s = s.substr(1);
	}
	bool is_abs = (!s.empty() && s[0] == '/') || (s.size() >= 2 && IsAsciiAlphaChar(s[0]) && s[1] == ':');
	if (!is_abs) {
		s = IcebergPathUtil::JoinPath(FileSystem::GetWorkingDirectory(), s);
	}

	// Collapse '.' and '..' path components while preserving prefix ('/' or 'X:').
	string prefix;
	idx_t start = 0;
	if (s.size() >= 2 && IsAsciiAlphaChar(s[0]) && s[1] == ':') {
		prefix = s.substr(0, 2);
		start = 2;
		if (start < s.size() && s[start] == '/') {
			prefix.push_back('/');
			start++;
		}
	} else if (!s.empty() && s[0] == '/') {
		prefix = "/";
		start = 1;
	}

	vector<string> parts;
	idx_t i = start;
	while (i <= s.size()) {
		auto slash = s.find('/', i);
		string seg = (slash == string::npos) ? s.substr(i) : s.substr(i, slash - i);
		if (!seg.empty() && seg != ".") {
			if (seg == "..") {
				if (!parts.empty() && parts.back() != ".." && !ParquetCatalogClient::HasGlobWildcards(parts.back())) {
					parts.pop_back();
				} else if (prefix.empty() || (!parts.empty() && ParquetCatalogClient::HasGlobWildcards(parts.back()))) {
					parts.push_back("..");
				}
			} else {
				parts.push_back(std::move(seg));
			}
		}
		if (slash == string::npos) {
			break;
		}
		i = slash + 1;
	}

	string out = prefix;
	for (idx_t p = 0; p < parts.size(); p++) {
		if (p > 0) {
			out.push_back('/');
		}
		out += parts[p];
	}
	return StripTrailingSlashesLocal(out);
}

bool LooksLikeHiveSegment(const string &seg) {
	if (seg.empty() || seg[0] == '.' || seg[0] == '_') {
		return false;
	}
	auto eq = seg.find('=');
	if (eq == string::npos || eq == 0) {
		return false;
	}
	// Multiple '=' signs are not valid Hive key=value partition segments.
	if (seg.find('=', eq + 1) != string::npos) {
		return false;
	}
	return true;
}

bool HasParquetExtension(const string &name) {
	auto lower = StringUtil::Lower(name);
	return StringUtil::EndsWith(lower, ".parquet") || StringUtil::EndsWith(lower, ".pq");
}

bool ParseBoolParam(const string &val, const string &param_name) {
	auto lower = StringUtil::Lower(val);
	if (lower == "true" || lower == "1" || lower == "yes" || lower == "on") {
		return true;
	}
	if (lower == "false" || lower == "0" || lower == "no" || lower == "off") {
		return false;
	}
	throw InvalidInputException("Invalid boolean value \"%s\" for Parquet URI parameter \"%s\"", val, param_name);
}

//! Splits a comma-separated string while ignoring commas nested inside parentheses (e.g. DECIMAL(18,4)).
vector<string> SplitTopLevelComma(const string &in) {
	vector<string> out;
	int depth = 0;
	idx_t start = 0;
	for (idx_t i = 0; i < in.size(); i++) {
		if (in[i] == '(') {
			depth++;
		} else if (in[i] == ')' && depth > 0) {
			depth--;
		} else if (in[i] == ',' && depth == 0) {
			out.push_back(in.substr(start, i - start));
			start = i + 1;
		}
	}
	out.push_back(in.substr(start));
	return out;
}

void SplitPathPrefixAndSegments(const string &resolved_path, string &prefix, vector<string> &segs) {
	prefix.clear();
	segs.clear();
	if (resolved_path.empty()) {
		return;
	}
	idx_t start = 0;
	auto scheme_pos = resolved_path.find("://");
	if (scheme_pos != string::npos) {
		auto after_scheme = scheme_pos + 3;
		auto next_slash = resolved_path.find('/', after_scheme);
		if (next_slash == string::npos) {
			prefix = resolved_path;
			return;
		}
		prefix = resolved_path.substr(0, next_slash + 1);
		start = next_slash + 1;
	} else if (resolved_path.size() >= 2 && IsAsciiAlphaChar(resolved_path[0]) && resolved_path[1] == ':') {
		prefix = resolved_path.substr(0, 2);
		start = 2;
		if (start < resolved_path.size() && resolved_path[start] == '/') {
			prefix.push_back('/');
			start++;
		}
	} else if (resolved_path[0] == '/') {
		prefix = "/";
		start = 1;
	}

	idx_t i = start;
	while (i <= resolved_path.size()) {
		auto slash = resolved_path.find('/', i);
		string seg = (slash == string::npos) ? resolved_path.substr(i) : resolved_path.substr(i, slash - i);
		if (!seg.empty()) {
			segs.push_back(std::move(seg));
		}
		if (slash == string::npos) {
			break;
		}
		i = slash + 1;
	}
}

string JoinPrefixAndSegments(const string &prefix, const vector<string> &segs) {
	string out = prefix;
	for (idx_t s = 0; s < segs.size(); s++) {
		if (s > 0) {
			out.push_back('/');
		}
		out += segs[s];
	}
	return StripTrailingSlashesLocal(out);
}

} // namespace

bool ParquetCatalogClient::HasGlobWildcards(const string &path) {
	return FileSystem::HasGlob(path);
}

string ParquetCatalogClient::ComputeMountBasePath(const string &resolved_path) {
	if (resolved_path.empty()) {
		return "";
	}
	string prefix;
	vector<string> segs;
	SplitPathPrefixAndSegments(resolved_path, prefix, segs);
	for (idx_t s = 0; s < segs.size(); s++) {
		if (HasGlobWildcards(segs[s])) {
			segs.resize(s);
			break;
		}
	}
	return JoinPrefixAndSegments(prefix, segs);
}

string ParquetCatalogClient::ComputeRootDir(const string &resolved_path) {
	if (resolved_path.empty()) {
		return "";
	}
	string prefix;
	vector<string> segs;
	SplitPathPrefixAndSegments(resolved_path, prefix, segs);

	// Truncate at the first segment containing glob wildcards.
	bool had_glob = false;
	for (idx_t s = 0; s < segs.size(); s++) {
		if (HasGlobWildcards(segs[s])) {
			segs.resize(s);
			had_glob = true;
			break;
		}
	}

	// If pointing directly to a Parquet file, drop the filename to get its parent directory.
	if (!had_glob && !segs.empty() && HasParquetExtension(segs.back())) {
		segs.pop_back();
	}

	// Strip trailing Hive key=value directory segments so root_dir sits above the Hive hierarchy.
	while (segs.size() > 1 && LooksLikeHiveSegment(segs.back())) {
		segs.pop_back();
	}

	return JoinPrefixAndSegments(prefix, segs);
}

void ParquetCatalogClient::AllowMountedPathInSandbox(DBConfig &config, const string &parquet_path,
                                                     const string &parquet_root) {
	string raw = !parquet_path.empty() ? parquet_path : parquet_root;
	if (raw.empty()) {
		return;
	}
	string local_loc = IcebergPathUtil::UriToLocalPath(raw);
	if (local_loc.empty() || local_loc.find("://") != string::npos) {
		return;
	}
	if (HasGlobWildcards(local_loc)) {
		string base = ComputeMountBasePath(local_loc);
		if (!base.empty() && base.find("://") == string::npos) {
			config.AddAllowedDirectory(base);
		}
		return;
	}
	auto local_fs = FileSystem::CreateLocal();
	if (local_fs->FileExists(local_loc) && !local_fs->DirectoryExists(local_loc)) {
		config.AddAllowedPath(local_loc);
	} else {
		config.AddAllowedDirectory(local_loc);
	}
}

bool ParquetUri::IsParquetScheme(const string &conn_str) {
	string trimmed = conn_str;
	StringUtil::Trim(trimmed);
	auto pos = trimmed.find("://");
	if (pos == string::npos) {
		return false;
	}
	return StringUtil::Lower(trimmed.substr(0, pos)) == "parquet";
}

ParquetUri ParquetUri::Parse(const string &conn_str) {
	string trimmed = conn_str;
	StringUtil::Trim(trimmed);
	auto scheme_pos = trimmed.find("://");
	if (scheme_pos == string::npos || StringUtil::Lower(trimmed.substr(0, scheme_pos)) != "parquet") {
		throw InvalidInputException("Invalid Parquet URI \"%s\": expected parquet:// scheme", conn_str);
	}

	string rest = trimmed.substr(scheme_pos + 3);
	string query_part;

	// Distinguish URI query string (?key=...) from glob '?' wildcards inside filenames.
	auto qpos = rest.rfind('?');
	if (qpos != string::npos) {
		string candidate_query = rest.substr(qpos + 1);
		auto first_eq = candidate_query.find('=');
		if (first_eq != string::npos && first_eq > 0 && candidate_query.find('/') == string::npos &&
		    candidate_query.find('\\') == string::npos) {
			query_part = candidate_query;
			rest = rest.substr(0, qpos);
		}
	}

	ParquetUri uri;
	uri.raw_path = ParquetUrlDecode(rest);
	StringUtil::Trim(uri.raw_path);
	if (uri.raw_path.empty()) {
		throw InvalidInputException("Parquet URI \"%s\" is missing a filesystem path or glob pattern", conn_str);
	}

	uri.resolved_path = ResolveToAbsoluteLocalPath(uri.raw_path);
	uri.is_glob = ParquetCatalogClient::HasGlobWildcards(uri.resolved_path);
	uri.root_dir = ParquetCatalogClient::ComputeRootDir(uri.resolved_path);

	if (!query_part.empty()) {
		for (auto &pair : StringUtil::Split(query_part, '&')) {
			if (pair.empty()) {
				continue;
			}
			auto eq = pair.find('=');
			if (eq == string::npos) {
				throw InvalidInputException("Malformed Parquet URI query parameter \"%s\" (expected key=value)", pair);
			}
			string k = StringUtil::Lower(pair.substr(0, eq));
			string v = ParquetUrlDecode(pair.substr(eq + 1));
			StringUtil::Trim(k);
			StringUtil::Trim(v);
			if (k.empty()) {
				throw InvalidInputException("Malformed Parquet URI query parameter \"%s\" (missing key)", pair);
			}
			if (k == "schema" || k == "namespace") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"%s\" cannot be empty", k);
				}
				uri.schema = v;
			} else if (k == "table") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"table\" cannot be empty");
				}
				uri.table = v;
			} else if (k == "key") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"key\" cannot be empty");
				}
				uri.key_columns.clear();
				for (auto col : StringUtil::Split(v, ',')) {
					StringUtil::Trim(col);
					if (!col.empty()) {
						uri.key_columns.push_back(std::move(col));
					}
				}
				if (uri.key_columns.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"key\" cannot be empty");
				}
			} else if (k == "hive_partitioning") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"hive_partitioning\" cannot be empty");
				}
				auto lv = StringUtil::Lower(v);
				if (lv == "auto") {
					uri.hive_mode = ParquetHiveMode::AUTO;
				} else {
					uri.hive_mode =
					    ParseBoolParam(v, "hive_partitioning") ? ParquetHiveMode::ENABLED : ParquetHiveMode::DISABLED;
				}
			} else if (k == "hive_types_autocast") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"hive_types_autocast\" cannot be empty");
				}
				uri.hive_types_autocast = ParseBoolParam(v, "hive_types_autocast");
			} else if (k == "union_by_name") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"union_by_name\" cannot be empty");
				}
				uri.union_by_name = ParseBoolParam(v, "union_by_name");
			} else if (k == "hive_types") {
				if (v.empty()) {
					throw InvalidInputException("Parquet URI query parameter \"hive_types\" cannot be empty");
				}
				for (auto item : SplitTopLevelComma(v)) {
					StringUtil::Trim(item);
					if (item.empty()) {
						continue;
					}
					auto colon = item.find(':');
					if (colon == string::npos) {
						throw InvalidInputException(
						    "Invalid hive_types entry \"%s\" in Parquet URI (expected col:TYPE)", item);
					}
					string col = item.substr(0, colon);
					string type_str = item.substr(colon + 1);
					StringUtil::Trim(col);
					StringUtil::Trim(type_str);
					if (col.empty() || type_str.empty()) {
						throw InvalidInputException(
						    "Invalid hive_types entry \"%s\" in Parquet URI (expected col:TYPE)", item);
					}
					uri.hive_types[col] = type_str;
				}
			} else {
				throw InvalidInputException("Unsupported Parquet URI query parameter \"%s\"", k);
			}
		}
	}

	if (!uri.hive_types.empty()) {
		if (uri.hive_mode == ParquetHiveMode::DISABLED) {
			throw InvalidInputException("Cannot combine hive_partitioning=false with hive_types in Parquet URI");
		}
		uri.hive_mode = ParquetHiveMode::ENABLED;
	}

	return uri;
}

string ParquetUri::ToRedactedString() const {
	vector<string> q;
	if (!schema.empty()) {
		q.push_back("schema=" + schema);
	}
	if (!table.empty()) {
		q.push_back("table=" + table);
	}
	if (!key_columns.empty()) {
		q.push_back("key=" + StringUtil::Join(key_columns, ","));
	}
	if (hive_mode == ParquetHiveMode::ENABLED) {
		q.push_back("hive_partitioning=true");
	} else if (hive_mode == ParquetHiveMode::DISABLED) {
		q.push_back("hive_partitioning=false");
	}
	if (!hive_types.empty()) {
		vector<string> ht_keys;
		ht_keys.reserve(hive_types.size());
		for (auto &kv : hive_types) {
			ht_keys.push_back(kv.first);
		}
		std::sort(ht_keys.begin(), ht_keys.end());
		vector<string> ht_pairs;
		ht_pairs.reserve(ht_keys.size());
		for (auto &k : ht_keys) {
			ht_pairs.push_back(k + ":" + hive_types.at(k));
		}
		q.push_back("hive_types=" + StringUtil::Join(ht_pairs, ","));
	}
	if (!hive_types_autocast) {
		q.push_back("hive_types_autocast=false");
	}
	if (!union_by_name) {
		q.push_back("union_by_name=false");
	}
	string out = "parquet://" + RedactRemoteUrlCredentials(resolved_path);
	if (!q.empty()) {
		out += "?" + StringUtil::Join(q, "&");
	}
	return out;
}

} // namespace duckdb
