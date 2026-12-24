#include "duckdb/branch/server/mcp_server.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <iostream>

namespace duckdb {

namespace mcp_http_detail {

namespace yy = duckdb_yyjson;

static constexpr idx_t MAX_HTTP_HEADER_BYTES = 64ULL * 1024ULL;

static bool McpConstantTimeEquals(const string &a, const string &b) {
	uint8_t diff = static_cast<uint8_t>(a.size() != b.size());
	idx_t max_len = MaxValue<idx_t>(a.size(), b.size());
	for (idx_t i = 0; i < max_len; i++) {
		uint8_t ca = (i < a.size()) ? static_cast<uint8_t>(a[i]) : 0;
		uint8_t cb = (i < b.size()) ? static_cast<uint8_t>(b[i]) : 0;
		diff |= static_cast<uint8_t>(ca ^ cb);
	}
	return diff == 0;
}

static string NormalizeEndpointPath(string path) {
	StringUtil::Trim(path);
	if (path.empty()) {
		return "/mcp";
	}
	if (path.front() != '/') {
		path = "/" + path;
	}
	while (path.size() > 1 && path.back() == '/') {
		path.pop_back();
	}
	return path;
}

static bool IsAllowedLoopbackOrigin(const string &origin) {
	string low = StringUtil::Lower(origin);
	StringUtil::Trim(low);
	string rest;
	if (StringUtil::StartsWith(low, "http://")) {
		rest = low.substr(7);
	} else if (StringUtil::StartsWith(low, "https://")) {
		rest = low.substr(8);
	} else {
		return false;
	}
	auto slash = rest.find('/');
	if (slash != string::npos) {
		rest = rest.substr(0, slash);
	}
	if (rest.empty()) {
		return false;
	}
	string host;
	if (rest.front() == '[') {
		auto close_pos = rest.find(']');
		if (close_pos == string::npos) {
			return false;
		}
		host = rest.substr(0, close_pos + 1);
	} else {
		auto colon = rest.find(':');
		host = (colon == string::npos) ? rest : rest.substr(0, colon);
	}
	return TcpSocket::IsLoopbackHost(host);
}

static bool ClientPrefersSseOnly(const string &accept_header) {
	if (accept_header.empty()) {
		return false;
	}
	string low = StringUtil::Lower(accept_header);
	bool wants_sse = StringUtil::Contains(low, "text/event-stream");
	bool accepts_json = StringUtil::Contains(low, "application/json") || StringUtil::Contains(low, "*/*");
	return wants_sse && !accepts_json;
}

enum class HttpReadStatus : uint8_t { OK, EOF_CLEAN, BAD_REQUEST, HEADERS_TOO_LARGE, BODY_TOO_LARGE, IO_ERROR };

struct HttpRequest {
	string method;
	string path;
	string version;
	unordered_map<string, string> headers; // lower-cased keys
	string body;
	bool keep_alive = true;

	string GetHeader(const string &lower_key) const {
		auto it = headers.find(lower_key);
		return it != headers.end() ? it->second : string();
	}
};

class HttpBufferedReader {
public:
	explicit HttpBufferedReader(TcpSocket &sock_p) : sock(sock_p) {
	}

	HttpReadStatus ReadRequest(HttpRequest &out, idx_t max_body_bytes) {
		out = HttpRequest();
		string header_block;
		while (true) {
			auto sep = buf.find("\r\n\r\n", pos);
			if (sep != string::npos) {
				if (sep - pos > MAX_HTTP_HEADER_BYTES) {
					return HttpReadStatus::HEADERS_TOO_LARGE;
				}
				header_block = buf.substr(pos, sep - pos);
				pos = sep + 4;
				CompactIfNeeded();
				break;
			}
			if (buf.size() - pos > MAX_HTTP_HEADER_BYTES) {
				return HttpReadStatus::HEADERS_TOO_LARGE;
			}
			if (!FillMore()) {
				return (buf.size() == pos) ? HttpReadStatus::EOF_CLEAN : HttpReadStatus::BAD_REQUEST;
			}
		}

		// Parse request line and headers.
		auto line_end = header_block.find("\r\n");
		string req_line = (line_end == string::npos) ? header_block : header_block.substr(0, line_end);
		auto sp1 = req_line.find(' ');
		if (sp1 == string::npos) {
			return HttpReadStatus::BAD_REQUEST;
		}
		auto sp2 = req_line.find(' ', sp1 + 1);
		if (sp2 == string::npos) {
			return HttpReadStatus::BAD_REQUEST;
		}
		out.method = StringUtil::Upper(req_line.substr(0, sp1));
		string target = req_line.substr(sp1 + 1, sp2 - sp1 - 1);
		out.version = StringUtil::Upper(req_line.substr(sp2 + 1));
		if (out.method.empty() || target.empty() || !StringUtil::StartsWith(out.version, "HTTP/")) {
			return HttpReadStatus::BAD_REQUEST;
		}
		auto qpos = target.find('?');
		out.path = (qpos == string::npos) ? target : target.substr(0, qpos);

		if (line_end != string::npos) {
			idx_t hpos = line_end + 2;
			while (hpos < header_block.size()) {
				auto next_crlf = header_block.find("\r\n", hpos);
				string hline = (next_crlf == string::npos) ? header_block.substr(hpos)
				                                           : header_block.substr(hpos, next_crlf - hpos);
				hpos = (next_crlf == string::npos) ? header_block.size() : next_crlf + 2;
				auto colon = hline.find(':');
				if (colon == string::npos) {
					continue;
				}
				string k = StringUtil::Lower(hline.substr(0, colon));
				string v = hline.substr(colon + 1);
				StringUtil::Trim(k);
				StringUtil::Trim(v);
				if (!k.empty()) {
					out.headers[k] = v;
				}
			}
		}

		string conn_hdr = StringUtil::Lower(out.GetHeader("connection"));
		if (out.version == "HTTP/1.0") {
			out.keep_alive = StringUtil::Contains(conn_hdr, "keep-alive");
		} else {
			out.keep_alive = !StringUtil::Contains(conn_hdr, "close");
		}

		string te = StringUtil::Lower(out.GetHeader("transfer-encoding"));
		string cl_str = out.GetHeader("content-length");
		if (StringUtil::Contains(te, "chunked")) {
			return ReadChunkedBody(out.body, max_body_bytes);
		}
		if (!cl_str.empty()) {
			int64_t cl_val = 0;
			try {
				cl_val = SafeParseInt64(cl_str, "Content-Length");
			} catch (const std::exception &) {
				return HttpReadStatus::BAD_REQUEST;
			}
			if (cl_val < 0) {
				return HttpReadStatus::BAD_REQUEST;
			}
			idx_t need = static_cast<idx_t>(cl_val);
			if (max_body_bytes > 0 && need > max_body_bytes) {
				return HttpReadStatus::BODY_TOO_LARGE;
			}
			if (!ReadExactBytes(need, out.body)) {
				return HttpReadStatus::BAD_REQUEST;
			}
		}
		return HttpReadStatus::OK;
	}

private:
	bool FillMore() {
		char tmp[8192];
		idx_t n = sock.TryRecvSome(tmp, sizeof(tmp));
		if (n == 0) {
			return false;
		}
		buf.append(tmp, n);
		return true;
	}

	void CompactIfNeeded() {
		if (pos == 0) {
			return;
		}
		if (pos == buf.size()) {
			buf.clear();
			pos = 0;
		} else if (pos >= 16384) {
			buf.erase(0, pos);
			pos = 0;
		}
	}

	bool ReadExactBytes(idx_t need, string &out_str) {
		out_str.clear();
		out_str.reserve(need);
		while (out_str.size() < need) {
			idx_t avail = buf.size() - pos;
			if (avail > 0) {
				idx_t take = MinValue<idx_t>(avail, need - out_str.size());
				out_str.append(buf, pos, take);
				pos += take;
				CompactIfNeeded();
				continue;
			}
			if (!FillMore()) {
				return false;
			}
		}
		return true;
	}

	bool ReadLineCrlf(string &line_out) {
		line_out.clear();
		while (true) {
			auto crlf = buf.find("\r\n", pos);
			if (crlf != string::npos) {
				if (crlf - pos > MAX_HTTP_HEADER_BYTES) {
					return false;
				}
				line_out = buf.substr(pos, crlf - pos);
				pos = crlf + 2;
				CompactIfNeeded();
				return true;
			}
			if (buf.size() - pos > MAX_HTTP_HEADER_BYTES) {
				return false;
			}
			if (!FillMore()) {
				return false;
			}
		}
	}

	HttpReadStatus ReadChunkedBody(string &body_out, idx_t max_body_bytes) {
		body_out.clear();
		while (true) {
			string sz_line;
			if (!ReadLineCrlf(sz_line)) {
				return HttpReadStatus::BAD_REQUEST;
			}
			auto semi = sz_line.find(';');
			if (semi != string::npos) {
				sz_line = sz_line.substr(0, semi);
			}
			StringUtil::Trim(sz_line);
			if (sz_line.empty()) {
				return HttpReadStatus::BAD_REQUEST;
			}
			idx_t chunk_sz = 0;
			for (char ch : sz_line) {
				idx_t digit = 0;
				if (ch >= '0' && ch <= '9') {
					digit = static_cast<idx_t>(ch - '0');
				} else if (ch >= 'a' && ch <= 'f') {
					digit = static_cast<idx_t>(10 + (ch - 'a'));
				} else if (ch >= 'A' && ch <= 'F') {
					digit = static_cast<idx_t>(10 + (ch - 'A'));
				} else {
					return HttpReadStatus::BAD_REQUEST;
				}
				if (chunk_sz > (NumericLimits<idx_t>::Maximum() >> 4)) {
					return HttpReadStatus::BODY_TOO_LARGE;
				}
				chunk_sz = (chunk_sz << 4) | digit;
			}
			if (chunk_sz == 0) {
				// Consume optional trailing headers terminated by an empty line.
				string trailer;
				while (ReadLineCrlf(trailer)) {
					if (trailer.empty()) {
						return HttpReadStatus::OK;
					}
				}
				return HttpReadStatus::BAD_REQUEST;
			}
			if (max_body_bytes > 0 && (chunk_sz > max_body_bytes || body_out.size() > max_body_bytes - chunk_sz)) {
				return HttpReadStatus::BODY_TOO_LARGE;
			}
			string chunk_data;
			if (!ReadExactBytes(chunk_sz, chunk_data)) {
				return HttpReadStatus::BAD_REQUEST;
			}
			body_out.append(chunk_data);
			string end_crlf;
			if (!ReadLineCrlf(end_crlf) || !end_crlf.empty()) {
				return HttpReadStatus::BAD_REQUEST;
			}
		}
	}

private:
	TcpSocket &sock;
	string buf;
	idx_t pos = 0;
};

static const char *HttpReasonPhrase(int status_code) {
	switch (status_code) {
	case 200:
		return "OK";
	case 202:
		return "Accepted";
	case 204:
		return "No Content";
	case 400:
		return "Bad Request";
	case 401:
		return "Unauthorized";
	case 403:
		return "Forbidden";
	case 404:
		return "Not Found";
	case 405:
		return "Method Not Allowed";
	case 413:
		return "Payload Too Large";
	case 431:
		return "Request Header Fields Too Large";
	case 500:
		return "Internal Server Error";
	default:
		return "Error";
	}
}

static void SendHttpResponse(TcpSocket &sock, int status_code, const string &content_type, const string &body,
                             const vector<pair<string, string>> &extra_headers, bool keep_alive) {
	string resp = StringUtil::Format("HTTP/1.1 %d %s\r\n", status_code, HttpReasonPhrase(status_code));
	if (!content_type.empty()) {
		resp += "Content-Type: " + content_type + "\r\n";
	}
	resp += "Content-Length: " + to_string(body.size()) + "\r\n";
	resp += "Cache-Control: no-store\r\n";
	resp += string("Connection: ") + (keep_alive ? "keep-alive" : "close") + "\r\n";
	for (auto &kv : extra_headers) {
		resp += kv.first + ": " + kv.second + "\r\n";
	}
	resp += "\r\n";
	resp += body;
	sock.SendAll(resp.data(), resp.size());
}

static string BuildJsonErrorBody(const string &msg) {
	auto *doc = yy::yyjson_mut_doc_new(nullptr);
	auto *root = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_doc_set_root(doc, root);
	yy::yyjson_mut_obj_add_strncpy(doc, root, "error", msg.data(), msg.size());
	char *raw = yy::yyjson_mut_write(doc, 0, nullptr);
	string out = raw ? string(raw) : "{\"error\":\"internal error\"}";
	if (raw) {
		free(raw);
	}
	yy::yyjson_mut_doc_free(doc);
	return out;
}

static GraftServerConfig BuildBaseServerConfig(const GraftMcpConfig &cfg) {
	GraftServerConfig base;
	base.listen_host = cfg.listen_host;
	base.listen_port = cfg.listen_port;
	base.default_branch = cfg.default_branch;
	base.verbose = cfg.verbose;
	base.auth_token = cfg.auth_token;
	base.sandbox = cfg.sandbox;
	base.max_connections = cfg.max_connections;
	base.max_message_bytes = cfg.max_message_bytes;
	return base;
}

static string GenerateSessionUuid() {
	RandomEngine rng;
	return UUID::ToString(UUID::GenerateRandomUUID(rng));
}

} // namespace mcp_http_detail

//===--------------------------------------------------------------------===//
// GraftMcpHttpServer
//===--------------------------------------------------------------------===//
GraftMcpHttpServer::GraftMcpHttpServer(DuckDB &db_p, GraftMcpConfig config_p)
    : GraftWireServerBase(db_p, mcp_http_detail::BuildBaseServerConfig(config_p)), mcp_config(std::move(config_p)),
      engine(db_p, runner, mcp_config) {
	mcp_config.endpoint_path = mcp_http_detail::NormalizeEndpointPath(mcp_config.endpoint_path);
}

GraftMcpHttpServer::~GraftMcpHttpServer() {
	Stop();
}

shared_ptr<GraftMcpHttpServer::HttpSessionEntry>
GraftMcpHttpServer::RegisterHttpSession(unique_ptr<GraftSessionState> state) {
	auto entry = make_shared_ptr<HttpSessionEntry>();
	entry->id = mcp_http_detail::GenerateSessionUuid();
	entry->state = std::move(state);
	entry->last_used_seq = access_seq++;

	lock_guard<mutex> guard(sessions_lock);
	if (mcp_config.max_sessions > 0 && sessions.size() >= mcp_config.max_sessions) {
		// Evict least-recently-used session to bound memory.
		string victim_id;
		uint64_t oldest_seq = NumericLimits<uint64_t>::Maximum();
		for (auto &kv : sessions) {
			if (kv.second->last_used_seq < oldest_seq) {
				oldest_seq = kv.second->last_used_seq;
				victim_id = kv.first;
			}
		}
		if (!victim_id.empty()) {
			sessions.erase(victim_id);
		}
	}
	sessions[entry->id] = entry;
	return entry;
}

shared_ptr<GraftMcpHttpServer::HttpSessionEntry> GraftMcpHttpServer::FindHttpSession(const string &id) {
	lock_guard<mutex> guard(sessions_lock);
	auto it = sessions.find(id);
	if (it == sessions.end()) {
		return nullptr;
	}
	it->second->last_used_seq = access_seq++;
	return it->second;
}

bool GraftMcpHttpServer::DeleteHttpSession(const string &id) {
	lock_guard<mutex> guard(sessions_lock);
	return sessions.erase(id) > 0;
}

void GraftMcpHttpServer::HandleClient(TcpSocket client, uint32_t session_id) {
	ActiveClientGuard guard(*this, session_id, client);
	if (!guard.IsActive()) {
		return;
	}

	mcp_http_detail::HttpBufferedReader reader(client);
	while (running.load()) {
		mcp_http_detail::HttpRequest req;
		mcp_http_detail::HttpReadStatus status = mcp_http_detail::HttpReadStatus::EOF_CLEAN;
		try {
			status = reader.ReadRequest(req, mcp_config.max_message_bytes);
		} catch (const std::exception &) {
			break;
		}
		if (status == mcp_http_detail::HttpReadStatus::EOF_CLEAN) {
			break;
		}
		if (status == mcp_http_detail::HttpReadStatus::HEADERS_TOO_LARGE) {
			mcp_http_detail::SendHttpResponse(
			    client, 431, "application/json; charset=utf-8",
			    mcp_http_detail::BuildJsonErrorBody("Request headers exceed maximum size"), {}, false);
			break;
		}
		if (status == mcp_http_detail::HttpReadStatus::BODY_TOO_LARGE) {
			mcp_http_detail::SendHttpResponse(client, 413, "application/json; charset=utf-8",
			                                  mcp_http_detail::BuildJsonErrorBody("Request body exceeds maximum size"),
			                                  {}, false);
			break;
		}
		if (status != mcp_http_detail::HttpReadStatus::OK) {
			mcp_http_detail::SendHttpResponse(client, 400, "application/json; charset=utf-8",
			                                  mcp_http_detail::BuildJsonErrorBody("Malformed HTTP request"), {}, false);
			break;
		}

		string norm_path = mcp_http_detail::NormalizeEndpointPath(req.path);
		vector<pair<string, string>> extra_headers;

		// Lightweight readiness probe.
		if (req.method == "GET" && norm_path == "/health") {
			auto *doc = mcp_http_detail::yy::yyjson_mut_doc_new(nullptr);
			auto *root = mcp_http_detail::yy::yyjson_mut_obj(doc);
			mcp_http_detail::yy::yyjson_mut_doc_set_root(doc, root);
			mcp_http_detail::yy::yyjson_mut_obj_add_str(doc, root, "status", "ok");
			mcp_http_detail::yy::yyjson_mut_obj_add_str(doc, root, "server", "graft-mcp");
			mcp_http_detail::yy::yyjson_mut_obj_add_strncpy(doc, root, "version", mcp_config.server_version.data(),
			                                                mcp_config.server_version.size());
			mcp_http_detail::yy::yyjson_mut_obj_add_bool(doc, root, "sandbox", mcp_config.sandbox);
			char *raw = mcp_http_detail::yy::yyjson_mut_write(doc, 0, nullptr);
			string body = raw ? string(raw) : "{\"status\":\"ok\"}";
			if (raw) {
				free(raw);
			}
			mcp_http_detail::yy::yyjson_mut_doc_free(doc);
			mcp_http_detail::SendHttpResponse(client, 200, "application/json; charset=utf-8", body, extra_headers,
			                                  req.keep_alive);
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		if (norm_path != mcp_config.endpoint_path) {
			mcp_http_detail::SendHttpResponse(client, 404, "application/json; charset=utf-8",
			                                  mcp_http_detail::BuildJsonErrorBody("Not found"), extra_headers,
			                                  req.keep_alive);
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		// DNS rebinding protection for browser Origin headers when unauthenticated.
		string origin = req.GetHeader("origin");
		if (!origin.empty()) {
			if (mcp_config.auth_token.empty() && !mcp_http_detail::IsAllowedLoopbackOrigin(origin)) {
				mcp_http_detail::SendHttpResponse(
				    client, 403, "application/json; charset=utf-8",
				    mcp_http_detail::BuildJsonErrorBody("Forbidden: non-loopback Origin rejected"), extra_headers,
				    false);
				break;
			}
			extra_headers.emplace_back("Access-Control-Allow-Origin", origin);
			extra_headers.emplace_back("Vary", "Origin");
			extra_headers.emplace_back("Access-Control-Expose-Headers", "Mcp-Session-Id");
		}

		if (req.method == "OPTIONS") {
			extra_headers.emplace_back("Allow", "POST, DELETE, OPTIONS");
			extra_headers.emplace_back("Access-Control-Allow-Methods", "POST, DELETE, OPTIONS");
			extra_headers.emplace_back("Access-Control-Allow-Headers",
			                           "Content-Type, Accept, Authorization, Mcp-Session-Id, MCP-Protocol-Version");
			mcp_http_detail::SendHttpResponse(client, 204, "", "", extra_headers, req.keep_alive);
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		// Constant-time Bearer token authentication when --auth-token is configured.
		if (!mcp_config.auth_token.empty()) {
			string auth = req.GetHeader("authorization");
			bool authorized = false;
			if (auth.size() > 7 && StringUtil::CIEquals(auth.substr(0, 7), "Bearer ")) {
				string provided = auth.substr(7);
				StringUtil::Trim(provided);
				authorized = mcp_http_detail::McpConstantTimeEquals(provided, mcp_config.auth_token);
			}
			if (!authorized) {
				extra_headers.emplace_back("WWW-Authenticate", "Bearer");
				mcp_http_detail::SendHttpResponse(client, 401, "application/json; charset=utf-8",
				                                  mcp_http_detail::BuildJsonErrorBody("Unauthorized"), extra_headers,
				                                  false);
				break;
			}
		}

		if (req.method == "GET") {
			extra_headers.emplace_back("Allow", "POST, DELETE, OPTIONS");
			mcp_http_detail::SendHttpResponse(
			    client, 405, "application/json; charset=utf-8",
			    mcp_http_detail::BuildJsonErrorBody("Method Not Allowed: use POST for MCP Streamable HTTP requests"),
			    extra_headers, req.keep_alive);
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		if (req.method == "DELETE") {
			string req_sid = req.GetHeader("mcp-session-id");
			if (req_sid.empty()) {
				mcp_http_detail::SendHttpResponse(client, 400, "application/json; charset=utf-8",
				                                  mcp_http_detail::BuildJsonErrorBody("Missing Mcp-Session-Id header"),
				                                  extra_headers, req.keep_alive);
			} else if (DeleteHttpSession(req_sid)) {
				mcp_http_detail::SendHttpResponse(client, 200, "application/json; charset=utf-8", "{\"ok\":true}",
				                                  extra_headers, req.keep_alive);
			} else {
				mcp_http_detail::SendHttpResponse(client, 404, "application/json; charset=utf-8",
				                                  mcp_http_detail::BuildJsonErrorBody("MCP session not found"),
				                                  extra_headers, req.keep_alive);
			}
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		if (req.method != "POST") {
			extra_headers.emplace_back("Allow", "POST, DELETE, OPTIONS");
			mcp_http_detail::SendHttpResponse(client, 405, "application/json; charset=utf-8",
			                                  mcp_http_detail::BuildJsonErrorBody("Method Not Allowed"), extra_headers,
			                                  req.keep_alive);
			if (!req.keep_alive) {
				break;
			}
			continue;
		}

		// POST <endpoint_path>: dispatch JSON-RPC 2.0 against stateful or ephemeral MCP session.
		string req_sid = req.GetHeader("mcp-session-id");
		shared_ptr<HttpSessionEntry> session_entry;
		unique_ptr<GraftSessionState> ephemeral_state;
		McpHandleOutcome outcome;

		if (!req_sid.empty()) {
			session_entry = FindHttpSession(req_sid);
			if (!session_entry) {
				mcp_http_detail::SendHttpResponse(
				    client, 404, "application/json; charset=utf-8",
				    mcp_http_detail::BuildJsonErrorBody("MCP session not found or expired"), extra_headers,
				    req.keep_alive);
				if (!req.keep_alive) {
					break;
				}
				continue;
			}
			lock_guard<mutex> sguard(session_entry->session_lock);
			outcome = engine.HandlePayload(*session_entry->state, req.body);
			extra_headers.emplace_back("Mcp-Session-Id", session_entry->id);
		} else {
			string init_err;
			ephemeral_state = engine.CreateSession(next_mcp_session_num++, init_err);
			if (!ephemeral_state) {
				mcp_http_detail::SendHttpResponse(client, 500, "application/json; charset=utf-8",
				                                  mcp_http_detail::BuildJsonErrorBody(init_err), extra_headers,
				                                  req.keep_alive);
				if (!req.keep_alive) {
					break;
				}
				continue;
			}
			outcome = engine.HandlePayload(*ephemeral_state, req.body);
			if (outcome.is_initialize) {
				auto entry = RegisterHttpSession(std::move(ephemeral_state));
				extra_headers.emplace_back("Mcp-Session-Id", entry->id);
			}
		}

		if (!outcome.has_response) {
			mcp_http_detail::SendHttpResponse(client, 202, "", "", extra_headers, req.keep_alive);
		} else if (mcp_http_detail::ClientPrefersSseOnly(req.GetHeader("accept"))) {
			string sse_body = "event: message\ndata: " + outcome.response_json + "\n\n";
			mcp_http_detail::SendHttpResponse(client, 200, "text/event-stream; charset=utf-8", sse_body, extra_headers,
			                                  req.keep_alive);
		} else {
			mcp_http_detail::SendHttpResponse(client, 200, "application/json; charset=utf-8", outcome.response_json,
			                                  extra_headers, req.keep_alive);
		}

		if (!req.keep_alive) {
			break;
		}
	}
}

} // namespace duckdb
