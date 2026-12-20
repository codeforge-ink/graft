#include "iceberg_internal.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "httplib.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <cctype>

#ifdef QUERY
#undef QUERY
#endif
#ifdef STATUS
#undef STATUS
#endif
#ifdef UPDATE
#undef UPDATE
#endif
#ifdef NOERROR
#undef NOERROR
#endif

namespace duckdb {

using namespace duckdb_yyjson;

namespace detail {

static string ReadHttpLine(TcpSocket &sock) {
	string line;
	while (true) {
		char ch = 0;
		if (!sock.TryRecvExact(&ch, 1)) {
			throw IOException("Unexpected EOF while reading HTTP response");
		}
		if (ch == '\n') {
			if (!line.empty() && line.back() == '\r') {
				line.pop_back();
			}
			return line;
		}
		if (line.size() > 65536) {
			throw IOException("HTTP response header line exceeded maximum length");
		}
		line.push_back(ch);
	}
}

static idx_t ParseHttpHexChunkSize(const string &line) {
	string hex = line;
	auto semi = hex.find(';');
	if (semi != string::npos) {
		hex = hex.substr(0, semi);
	}
	StringUtil::Trim(hex);
	if (hex.empty()) {
		throw IOException("Invalid empty HTTP chunk size");
	}
	idx_t val = 0;
	for (char c : hex) {
		if (!IsHexChar(c)) {
			throw IOException("Invalid HTTP chunk size \"%s\"", line);
		}
		if (val > (idx_t(1) << 28)) {
			throw IOException("HTTP chunk size exceeds maximum allowed size");
		}
		val = (val << 4) | HexVal(c);
	}
	return val;
}

static string ExecuteHttpsRequest(const IcebergUri &uri, const string &method, const string &path, const string &body,
                                  const string &content_type, const string &bearer_token, int &out_status) {
	bool verify_peer = true;
	bool verify_hostname = true;
	if (uri.sslmode == "require" || uri.sslmode == "no-verify" || uri.sslmode == "allow" || uri.sslmode == "prefer") {
		verify_peer = false;
		verify_hostname = false;
	} else if (uri.sslmode == "verify-ca") {
		verify_peer = true;
		verify_hostname = false;
	} else if (!uri.sslmode.empty() && uri.sslmode != "verify-full" && uri.sslmode != "disable") {
		throw InvalidInputException("Unsupported Iceberg sslmode \"%s\"", uri.sslmode);
	}

	auto sock = TcpSocket::Connect(uri.host, uri.port);
	sock.StartTls(uri.host, verify_peer, verify_hostname);

	string host_hdr = (uri.port == 443) ? uri.host : StringUtil::Format("%s:%u", uri.host, uri.port);
	string req = StringUtil::Format("%s %s HTTP/1.1\r\nHost: %s\r\nAccept: application/json\r\nConnection: close\r\n",
	                                method, path, host_hdr);
	if (!bearer_token.empty()) {
		req += "Authorization: Bearer " + bearer_token + "\r\n";
	}
	if (!content_type.empty()) {
		req += "Content-Type: " + content_type + "\r\n";
	}
	if (method == "POST" || !body.empty()) {
		req += StringUtil::Format("Content-Length: %llu\r\n", body.size());
	}
	req += "\r\n";
	if (!body.empty()) {
		req += body;
	}
	sock.SendAll(req.data(), req.size());

	string status_line = ReadHttpLine(sock);
	auto sp1 = status_line.find(' ');
	if (sp1 == string::npos || !StringUtil::StartsWith(status_line, "HTTP/")) {
		throw IOException("Invalid HTTP status line from Iceberg REST server: \"%s\"", status_line);
	}
	string rest_status = status_line.substr(sp1 + 1);
	StringUtil::Trim(rest_status);
	auto sp2 = rest_status.find(' ');
	string code_str = (sp2 == string::npos) ? rest_status : rest_status.substr(0, sp2);
	out_status = SafeParseInt32(code_str, "HTTP status code");

	bool has_content_length = false;
	idx_t content_length = 0;
	bool is_chunked = false;
	while (true) {
		string hdr = ReadHttpLine(sock);
		if (hdr.empty()) {
			break;
		}
		auto colon = hdr.find(':');
		if (colon == string::npos) {
			continue;
		}
		string k = StringUtil::Lower(hdr.substr(0, colon));
		string v = hdr.substr(colon + 1);
		StringUtil::Trim(k);
		StringUtil::Trim(v);
		if (k == "content-length") {
			int64_t parsed_len = SafeParseInt64(v, "HTTP Content-Length");
			if (parsed_len < 0 || static_cast<idx_t>(parsed_len) > 256ULL * 1024ULL * 1024ULL) {
				throw IOException("Invalid HTTP Content-Length: %lld", parsed_len);
			}
			has_content_length = true;
			content_length = static_cast<idx_t>(parsed_len);
		} else if (k == "transfer-encoding") {
			if (StringUtil::Contains(StringUtil::Lower(v), "chunked")) {
				is_chunked = true;
			}
		}
	}

	string resp_body;
	if (is_chunked) {
		while (true) {
			idx_t chunk_sz = ParseHttpHexChunkSize(ReadHttpLine(sock));
			if (chunk_sz == 0) {
				while (!ReadHttpLine(sock).empty()) {
				}
				break;
			}
			if (resp_body.size() + chunk_sz > 256ULL * 1024ULL * 1024ULL) {
				throw IOException("HTTP chunked response exceeded maximum allowed size");
			}
			idx_t old_sz = resp_body.size();
			resp_body.resize(old_sz + chunk_sz);
			sock.RecvExact(&resp_body[old_sz], chunk_sz);
			char crlf[2];
			sock.RecvExact(crlf, 2);
		}
	} else if (has_content_length) {
		resp_body.resize(content_length);
		if (content_length > 0) {
			sock.RecvExact(&resp_body[0], content_length);
		}
	} else {
		char ch = 0;
		while (sock.TryRecvExact(&ch, 1)) {
			resp_body.push_back(ch);
			if (resp_body.size() > 256ULL * 1024ULL * 1024ULL) {
				throw IOException("HTTP response exceeded maximum allowed size");
			}
		}
	}
	return resp_body;
}

} // namespace detail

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
			return SafeParseInt64(digits, "Iceberg metadata version");
		}
	}
	// Pattern 2: 00003-<uuid>.metadata.json
	string digits;
	idx_t i = 0;
	while (i < base.size() && std::isdigit(static_cast<unsigned char>(base[i]))) {
		digits.push_back(base[i++]);
	}
	if (!digits.empty() && (base[i] == '-' || base.substr(i) == ".metadata.json")) {
		return SafeParseInt64(digits, "Iceberg metadata version");
	}
	return 0;
}

string IcebergCatalogClient::FindLatestLocalMetadataFile(const string &table_dir, optional_ptr<ClientContext> context) {
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
	if (StringUtil::EndsWith(table_dir, ".metadata.json") && fs.FileExists(table_dir)) {
		return table_dir;
	}
	string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
	if (!fs.DirectoryExists(meta_dir)) {
		throw IOException("Iceberg metadata directory \"%s\" does not exist", meta_dir);
	}

	// 1. Check version-hint.text first.
	string hint_path = IcebergPathUtil::JoinPath(meta_dir, "version-hint.text");
	if (fs.FileExists(hint_path)) {
		string hint = detail::ReadLocalTextFile(hint_path, context);
		StringUtil::Trim(hint);
		if (!hint.empty()) {
			// Direct filename inside metadata/
			string direct = IcebergPathUtil::JoinPath(meta_dir, hint);
			if (fs.FileExists(direct)) {
				return direct;
			}
			// Version number (e.g. "3" -> v3.metadata.json or 00003-*.metadata.json)
			string vname = IcebergPathUtil::JoinPath(meta_dir, "v" + hint + ".metadata.json");
			if (fs.FileExists(vname)) {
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
				int64_t target_ver = SafeParseInt64(hint, "Iceberg version-hint");
				string matched;
				fs.ListFiles(meta_dir, [&](const string &fname, bool is_dir) {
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
	fs.ListFiles(meta_dir, [&](const string &fname, bool is_dir) {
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

	// OAuth2 client-credentials exchange if user:password supplied without an explicit token.
	if (resolved_token.empty() && !uri.user.empty() && !uri.password.empty()) {
		string form = "grant_type=client_credentials&client_id=" + detail::UrlEncodeComponent(uri.user) +
		              "&client_secret=" + detail::UrlEncodeComponent(uri.password) + "&scope=catalog";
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
		cfg_path += "?warehouse=" + detail::UrlEncodeComponent(uri.warehouse);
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
	if (uri.use_https) {
		int status = 0;
		string resp_body = detail::ExecuteHttpsRequest(uri, "GET", path, "", "", resolved_token, status);
		if (status < 200 || status >= 300) {
			throw IOException("Iceberg REST GET %s failed (HTTP %d): %s", path, status, resp_body);
		}
		return resp_body;
	}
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
	if (uri.use_https) {
		return detail::ExecuteHttpsRequest(uri, "POST", path, body, content_type, resolved_token, out_status);
	}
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
		unique_ptr<FileSystem> fallback_local;
		FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
		if (fs.FileExists(local_meta)) {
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
		unique_ptr<FileSystem> fallback_local;
		FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
		if (!StringUtil::EndsWith(table_dir, ".metadata.json") &&
		    !fs.DirectoryExists(IcebergPathUtil::JoinPath(table_dir, "metadata"))) {
			// Resolve inside warehouse directory.
			string candidate =
			    namespace_name.empty() || namespace_name == "default"
			        ? IcebergPathUtil::JoinPath(table_dir, table_name)
			        : IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(table_dir, namespace_name), table_name);
			if (fs.DirectoryExists(IcebergPathUtil::JoinPath(candidate, "metadata"))) {
				table_dir = candidate;
			} else {
				string flat = IcebergPathUtil::JoinPath(table_dir, table_name);
				if (fs.DirectoryExists(IcebergPathUtil::JoinPath(flat, "metadata"))) {
					table_dir = flat;
				}
			}
		}

		string meta_file = FindLatestLocalMetadataFile(table_dir, context);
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
	string path = StringUtil::Format("%s/namespaces/%s/tables/%s", RestBasePath(), detail::EncodeRestNamespace(ns),
	                                 detail::UrlEncodeComponent(table_name));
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
                                                                  const string &table_filter,
                                                                  optional_ptr<ClientContext> context) {
	vector<IcebergLoadedTable> tables;
	string eff_schema = !schema_override.empty() ? schema_override : uri.schema;
	string eff_table = !table_filter.empty() ? table_filter : uri.table;

	if (!uri.is_rest) {
		unique_ptr<FileSystem> fallback_local;
		FileSystem &fs = detail::GetIcebergFs(context, fallback_local);
		string root = uri.local_path;

		// Case 1: direct *.metadata.json file
		if (StringUtil::EndsWith(root, ".metadata.json") && fs.FileExists(root)) {
			string table_dir = IcebergPathUtil::ParentDir(IcebergPathUtil::ParentDir(root));
			string tname = eff_table.empty() ? IcebergPathUtil::BaseName(table_dir) : eff_table;
			string ns = eff_schema.empty() ? "default" : eff_schema;
			tables.push_back(LoadTable(ns, tname, root, table_dir, context));
			return tables;
		}

		// Case 2: single Iceberg table directory (<root>/metadata exists)
		if (fs.DirectoryExists(IcebergPathUtil::JoinPath(root, "metadata"))) {
			string tname = eff_table.empty() ? IcebergPathUtil::BaseName(root) : eff_table;
			string ns = eff_schema.empty() ? "default" : eff_schema;
			tables.push_back(LoadTable(ns, tname, "", root, context));
			return tables;
		}

		// Case 3: local warehouse directory
		if (!fs.DirectoryExists(root)) {
			throw IOException("Iceberg path \"%s\" does not exist", root);
		}

		auto scan_namespace_dir = [&](const string &ns_name, const string &ns_dir) {
			fs.ListFiles(ns_dir, [&](const string &entry, bool is_dir) {
				if (!is_dir) {
					return;
				}
				if (!eff_table.empty() && !StringUtil::CIEquals(entry, eff_table)) {
					return;
				}
				string candidate = IcebergPathUtil::JoinPath(ns_dir, entry);
				if (fs.DirectoryExists(IcebergPathUtil::JoinPath(candidate, "metadata"))) {
					tables.push_back(LoadTable(ns_name, entry, "", candidate, context));
				}
			});
		};

		if (!eff_schema.empty()) {
			string ns_dir = IcebergPathUtil::JoinPath(root, eff_schema);
			if (fs.DirectoryExists(ns_dir)) {
				scan_namespace_dir(eff_schema, ns_dir);
			}
		} else {
			// Scan direct child tables (default namespace) AND nested <ns>/<table> directories.
			fs.ListFiles(root, [&](const string &entry, bool is_dir) {
				if (!is_dir) {
					return;
				}
				string sub = IcebergPathUtil::JoinPath(root, entry);
				if (fs.DirectoryExists(IcebergPathUtil::JoinPath(sub, "metadata"))) {
					if (eff_table.empty() || StringUtil::CIEquals(entry, eff_table)) {
						tables.push_back(LoadTable("default", entry, "", sub, context));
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
			tables.push_back(LoadTable(ns, eff_table, "", "", context));
			continue;
		}
		string path = StringUtil::Format("%s/namespaces/%s/tables", RestBasePath(), detail::EncodeRestNamespace(ns));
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
					tables.push_back(LoadTable(ns, tname, "", "", context));
				}
			}
		}
		yyjson_doc_free(doc);
	}

	std::sort(tables.begin(), tables.end(),
	          [](const IcebergLoadedTable &a, const IcebergLoadedTable &b) { return a.table_name < b.table_name; });
	return tables;
}

} // namespace duckdb
