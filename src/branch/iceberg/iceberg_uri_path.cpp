#include "iceberg_internal.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"

#include <chrono>

namespace duckdb {
namespace detail {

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

bool IsRemoteIcebergUri(const string &path) {
	string lower = StringUtil::Lower(path);
	return StringUtil::StartsWith(lower, "s3://") || StringUtil::StartsWith(lower, "s3a://") ||
	       StringUtil::StartsWith(lower, "s3n://") || StringUtil::StartsWith(lower, "gs://") ||
	       StringUtil::StartsWith(lower, "gcs://") || StringUtil::StartsWith(lower, "abfs://") ||
	       StringUtil::StartsWith(lower, "abfss://") || StringUtil::StartsWith(lower, "az://") ||
	       StringUtil::StartsWith(lower, "r2://") || StringUtil::StartsWith(lower, "http://") ||
	       StringUtil::StartsWith(lower, "https://");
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

FileSystem &GetIcebergFs(optional_ptr<ClientContext> context, unique_ptr<FileSystem> &fallback_local) {
	if (context) {
		return FileSystem::GetFileSystem(*context);
	}
	fallback_local = FileSystem::CreateLocal();
	return *fallback_local;
}

void WriteLocalTextFileAtomic(const string &path, const string &content, optional_ptr<ClientContext> context) {
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetIcebergFs(context, fallback_local);
	string tmp_path = path + "." + GenerateUuidString().substr(0, 8) + ".tmp";
	{
		auto handle =
		    fs.OpenFile(tmp_path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
		string mutable_buf = content;
		idx_t written = 0;
		while (written < mutable_buf.size()) {
			int64_t n = fs.Write(*handle, &mutable_buf[written], static_cast<int64_t>(mutable_buf.size() - written));
			if (n <= 0) {
				throw IOException("Failed to write file \"%s\"", tmp_path);
			}
			written += static_cast<idx_t>(n);
		}
		handle->Sync();
	}
	fs.MoveFile(tmp_path, path);
}

string ReadLocalTextFile(const string &path, optional_ptr<ClientContext> context) {
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = GetIcebergFs(context, fallback_local);
	auto handle = fs.OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t sz = fs.GetFileSize(*handle);
	if (sz < 0) {
		throw IOException("Failed to read file size of \"%s\"", path);
	}
	string buf(static_cast<idx_t>(sz), '\0');
	if (sz > 0) {
		fs.Read(*handle, &buf[0], sz, 0);
	}
	return buf;
}

} // namespace detail

//===--------------------------------------------------------------------===//
// IcebergPathUtil
//===--------------------------------------------------------------------===//
string IcebergPathUtil::UriToLocalPath(const string &uri_or_path) {
	string s = uri_or_path;
	StringUtil::Trim(s);
	if (detail::IsRemoteIcebergUri(s)) {
		return detail::StripTrailingSlashes(s);
	}
	if (StringUtil::StartsWith(StringUtil::Lower(s), "file://")) {
		s = s.substr(7);
		// Handle file://localhost/...
		if (StringUtil::StartsWith(StringUtil::Lower(s), "localhost/")) {
			s = s.substr(9);
		}
	}
	// Strip leading slash before Windows drive letter: /C:/... -> C:/...
	if (s.size() >= 3 && s[0] == '/' && detail::IsAsciiAlpha(s[1]) && s[2] == ':') {
		s = s.substr(1);
	}
	return detail::StripTrailingSlashes(detail::NormalizeSlashes(s));
}

string IcebergPathUtil::LocalPathToFileUri(const string &local_path) {
	if (detail::IsRemoteIcebergUri(local_path)) {
		return detail::StripTrailingSlashes(local_path);
	}
	string norm = detail::StripTrailingSlashes(detail::NormalizeSlashes(local_path));
	if (StringUtil::StartsWith(StringUtil::Lower(norm), "file://")) {
		return norm;
	}
	bool is_abs =
	    (!norm.empty() && norm[0] == '/') || (norm.size() >= 2 && detail::IsAsciiAlpha(norm[0]) && norm[1] == ':');
	if (!is_abs) {
		norm = JoinPath(FileSystem::GetWorkingDirectory(), norm);
	}
	if (norm.size() >= 2 && detail::IsAsciiAlpha(norm[0]) && norm[1] == ':') {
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
	if (detail::IsRemoteIcebergUri(s)) {
		return s;
	}
	string lower = StringUtil::Lower(s);
	if (StringUtil::StartsWith(lower, "file://")) {
		return UriToLocalPath(s);
	}
	string norm = detail::NormalizeSlashes(s);
	bool is_abs =
	    (!norm.empty() && norm[0] == '/') || (norm.size() >= 2 && detail::IsAsciiAlpha(norm[0]) && norm[1] == ':');
	if (is_abs) {
		return detail::StripTrailingSlashes(norm);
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
	string d = detail::StripTrailingSlashes(detail::NormalizeSlashes(dir));
	string c = detail::NormalizeSlashes(child);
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
	string norm = detail::StripTrailingSlashes(detail::NormalizeSlashes(path));
	auto pos = norm.rfind('/');
	if (pos == string::npos) {
		return norm;
	}
	return norm.substr(pos + 1);
}

string IcebergPathUtil::ParentDir(const string &path) {
	string norm = detail::StripTrailingSlashes(detail::NormalizeSlashes(path));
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
		uri.local_path = IcebergPathUtil::UriToLocalPath(detail::IcebergUrlDecode(rest));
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
				uri.user = detail::IcebergUrlDecode(userinfo.substr(0, cpos));
				uri.password = detail::IcebergUrlDecode(userinfo.substr(cpos + 1));
			} else {
				uri.user = detail::IcebergUrlDecode(userinfo);
			}
		}

		auto slash_pos = rest.find('/');
		if (slash_pos != string::npos) {
			uri.prefix = detail::StripTrailingSlashes(rest.substr(slash_pos + 1));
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
				uri.port = SafeParseUint16(rest.substr(close_b + 2), "Iceberg REST port");
				if (uri.port == 0) {
					throw InvalidInputException("Port 0 out of range in Iceberg REST URI \"%s\"", conn_str);
				}
			}
		} else {
			auto colon = rest.rfind(':');
			if (colon != string::npos) {
				uri.host = rest.substr(0, colon);
				uri.port = SafeParseUint16(rest.substr(colon + 1), "Iceberg REST port");
				if (uri.port == 0) {
					throw InvalidInputException("Port 0 out of range in Iceberg REST URI \"%s\"", conn_str);
				}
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
			string v = detail::IcebergUrlDecode(pair.substr(eq + 1));
			if ((k == "schema" || k == "namespace") && !v.empty()) {
				uri.schema = v;
			} else if (k == "table" && !v.empty()) {
				uri.table = v;
			} else if (k == "snapshot" && !v.empty()) {
				uri.snapshot_id = SafeParseInt64(v, "Iceberg snapshot");
			} else if (k == "ref" && !v.empty()) {
				uri.ref = v;
			} else if (k == "warehouse" && !v.empty()) {
				uri.warehouse = v;
			} else if (k == "token" && !v.empty()) {
				uri.token = v;
			} else if (k == "prefix" && !v.empty()) {
				uri.prefix = v;
			} else if (k == "sslmode" && !v.empty()) {
				uri.sslmode = StringUtil::Lower(v);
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
	vector<string> q;
	if (is_rest && !warehouse.empty()) {
		q.push_back("warehouse=" + warehouse);
	}
	if (!schema.empty()) {
		q.push_back("schema=" + schema);
	}
	if (snapshot_id >= 0) {
		q.push_back("snapshot=" + to_string(snapshot_id));
	}
	if (!ref.empty()) {
		q.push_back("ref=" + ref);
	}
	if (!key_columns.empty()) {
		q.push_back("key=" + StringUtil::Join(key_columns, ","));
	}
	if (!sslmode.empty()) {
		q.push_back("sslmode=" + sslmode);
	}
	if (!is_rest) {
		string out = "iceberg://" + local_path;
		if (!q.empty()) {
			out += "?" + StringUtil::Join(q, "&");
		}
		return out;
	}
	string out = StringUtil::Format("%s://%s:%u", scheme, host, port);
	if (!prefix.empty()) {
		out += "/" + prefix;
	}
	if (!q.empty()) {
		out += "?" + StringUtil::Join(q, "&");
	}
	return out;
}

} // namespace duckdb
