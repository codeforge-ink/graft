#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/server/mcp_server.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "test_helpers.hpp"
#include "yyjson.hpp"

#include <sstream>

using namespace duckdb;
using namespace duckdb_yyjson;

namespace {

string MakeTempIcebergDir(const string &prefix) {
	RandomEngine rng;
	string dir = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(dir);
	return dir;
}

IcebergSchema MakeMcpProductSchema() {
	IcebergSchema s;
	s.schema_id = 0;
	int32_t fid = 1;
	s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
	s.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, fid, false));
	s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, fid, false));
	s.identifier_field_ids = {1};
	return s;
}

struct RawHttpReply {
	int status_code = 0;
	unordered_map<string, string> headers;
	string body;

	string Header(const string &lower_name) const {
		auto it = headers.find(lower_name);
		return it != headers.end() ? it->second : string();
	}
};

RawHttpReply SendRawHttpRequest(uint16_t port, const string &raw_request) {
	TcpSocket sock = TcpSocket::Connect("127.0.0.1", port);
	sock.SendAll(raw_request.data(), raw_request.size());

	string raw_resp;
	char buf[4096];
	while (true) {
		idx_t n = sock.TryRecvSome(buf, sizeof(buf));
		if (n == 0) {
			break;
		}
		raw_resp.append(buf, n);
	}

	RawHttpReply reply;
	auto sep = raw_resp.find("\r\n\r\n");
	REQUIRE(sep != string::npos);
	string head = raw_resp.substr(0, sep);
	reply.body = raw_resp.substr(sep + 4);

	auto line_end = head.find("\r\n");
	string status_line = (line_end == string::npos) ? head : head.substr(0, line_end);
	auto sp1 = status_line.find(' ');
	REQUIRE(sp1 != string::npos);
	auto sp2 = status_line.find(' ', sp1 + 1);
	string code_str = (sp2 == string::npos) ? status_line.substr(sp1 + 1) : status_line.substr(sp1 + 1, sp2 - sp1 - 1);
	reply.status_code = std::stoi(code_str);

	if (line_end != string::npos) {
		idx_t pos = line_end + 2;
		while (pos < head.size()) {
			auto next = head.find("\r\n", pos);
			string hline = (next == string::npos) ? head.substr(pos) : head.substr(pos, next - pos);
			pos = (next == string::npos) ? head.size() : next + 2;
			auto colon = hline.find(':');
			if (colon != string::npos) {
				string k = StringUtil::Lower(hline.substr(0, colon));
				string v = hline.substr(colon + 1);
				StringUtil::Trim(k);
				StringUtil::Trim(v);
				reply.headers[k] = v;
			}
		}
	}
	return reply;
}

string BuildHttpPost(const string &path, const string &body, const vector<pair<string, string>> &extra_headers = {}) {
	string req = "POST " + path + " HTTP/1.1\r\n";
	req += "Host: 127.0.0.1\r\n";
	req += "Content-Type: application/json\r\n";
	req += "Content-Length: " + to_string(body.size()) + "\r\n";
	req += "Connection: close\r\n";
	for (auto &kv : extra_headers) {
		req += kv.first + ": " + kv.second + "\r\n";
	}
	req += "\r\n";
	req += body;
	return req;
}

struct JsonHolder {
	yyjson_doc *doc = nullptr;
	explicit JsonHolder(const string &text) : doc(yyjson_read(text.data(), text.size(), 0)) {
		REQUIRE(doc != nullptr);
	}
	~JsonHolder() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc);
	}
};

string ExtractToolText(const JsonHolder &rpc_resp, bool &out_is_error) {
	yyjson_val *res = yyjson_obj_get(rpc_resp.Root(), "result");
	REQUIRE(res != nullptr);
	yyjson_val *ie = yyjson_obj_get(res, "isError");
	REQUIRE(ie != nullptr);
	out_is_error = yyjson_get_bool(ie);
	yyjson_val *content = yyjson_obj_get(res, "content");
	REQUIRE(content != nullptr);
	REQUIRE(yyjson_arr_size(content) >= 1);
	yyjson_val *item = yyjson_arr_get_first(content);
	yyjson_val *txt = yyjson_obj_get(item, "text");
	REQUIRE(txt != nullptr);
	return string(yyjson_get_str(txt), yyjson_get_len(txt));
}

} // namespace

TEST_CASE("Native Graft MCP Stdio engine: JSON-RPC 2.0, all 11 tools, drift dry-run, and sandbox", "[graft_mcp]") {
	string db_path = TestCreatePath("test_graft_mcp_stdio.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
	TestDeleteFile(db_path + ".graft_creds");

	string ice_dir = MakeTempIcebergDir("mcp_iceberg_products");
	string table_dir = IcebergPathUtil::JoinPath(ice_dir, "products");
	vector<unordered_map<string, Value>> init_rows = {
	    {{"id", Value::INTEGER(1)}, {"name", Value("Coffee")}, {"price", Value::DOUBLE(15.0)}},
	    {{"id", Value::INTEGER(2)}, {"name", Value("Tea")}, {"price", Value::DOUBLE(10.0)}},
	    {{"id", Value::INTEGER(3)}, {"name", Value("Cake")}, {"price", Value::DOUBLE(8.0)}},
	};
	auto initial_ice = IcebergCatalogClient::CreateLocalTable(table_dir, MakeMcpProductSchema(), init_rows);
	int64_t initial_snap_id = initial_ice.metadata.current_snapshot_id;
	REQUIRE(initial_snap_id > 0);

	{
		DuckDB db(db_path);
		Connection init_con(db);
		string uri = "iceberg://" + table_dir;
		REQUIRE_NO_FAIL(*init_con.Query("MOUNT '" + uri + "';"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'initial mount';"));

		GraftMcpConfig cfg;
		cfg.default_branch = "main";
		cfg.server_version = "0.1.0-test";
		cfg.sandbox = true;

		GraftSessionRunner runner;
		GraftMcpEngine engine(db, runner, cfg);
		string err;
		auto session = engine.CreateSession(1, err);
		REQUIRE(err.empty());
		REQUIRE(session != nullptr);

		auto call = [&](const string &json_req) -> McpHandleOutcome {
			return engine.HandlePayload(*session, json_req);
		};

		// 1. JSON-RPC error codes (-32700, -32600, -32601, -32602).
		{
			auto r = call("{bad json");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(yyjson_obj_get(j.Root(), "error"), "code")) == -32700);
		}
		{
			auto r = call("123");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(yyjson_obj_get(j.Root(), "error"), "code")) == -32600);
		}
		{
			auto r = call(R"({"jsonrpc":"1.0","id":1,"method":"tools/list"})");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(yyjson_obj_get(j.Root(), "error"), "code")) == -32600);
		}
		{
			auto r = call(R"({"jsonrpc":"2.0","id":2,"method":"unknown/method"})");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(yyjson_obj_get(j.Root(), "error"), "code")) == -32601);
		}
		{
			auto r = call(
			    R"({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"main"}}})");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(yyjson_obj_get(j.Root(), "error"), "code")) == -32602);
		}

		// 2. initialize (version negotiation), notification (no response), ping, tools/list (all 11 tools).
		{
			auto r =
			    call(R"({"jsonrpc":"2.0","id":10,"method":"initialize","params":{"protocolVersion":"2025-03-26"}})");
			REQUIRE(r.has_response);
			REQUIRE(r.is_initialize);
			JsonHolder j(r.response_json);
			auto *res = yyjson_obj_get(j.Root(), "result");
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(res, "protocolVersion"))) == "2025-03-26");
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(yyjson_obj_get(res, "serverInfo"), "name"))) == "graft-mcp");
		}
		{
			auto r = call(R"({"jsonrpc":"2.0","method":"notifications/initialized"})");
			REQUIRE(!r.has_response);
		}
		{
			auto r = call(R"({"jsonrpc":"2.0","id":11,"method":"ping"})");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			REQUIRE(yyjson_is_obj(yyjson_obj_get(j.Root(), "result")));
		}
		{
			auto r = call(R"({"jsonrpc":"2.0","id":12,"method":"tools/list"})");
			REQUIRE(r.has_response);
			JsonHolder j(r.response_json);
			auto *tools = yyjson_obj_get(yyjson_obj_get(j.Root(), "result"), "tools");
			REQUIRE(yyjson_arr_size(tools) == 11);
			unordered_set<string> names;
			idx_t idx = 0;
			idx_t max = 0;
			yyjson_val *el = nullptr;
			yyjson_arr_foreach(tools, idx, max, el) {
				names.insert(yyjson_get_str(yyjson_obj_get(el, "name")));
			}
			for (const char *expected : {"graft_list_branches", "graft_create_branch", "graft_query", "graft_schema",
			                             "graft_branch_log", "graft_reset_branch", "graft_diff", "graft_export_patch",
			                             "graft_merge", "graft_merge_conflicts", "graft_dry_run_push"}) {
				REQUIRE(names.count(expected) == 1);
			}
		}

		// 3. Create two branches & run isolated DML + DDL on agent_a.
		{
			auto r1 = call(
			    R"({"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"graft_create_branch","arguments":{"branch_name":"agent_a"}}})");
			bool is_err = true;
			ExtractToolText(JsonHolder(r1.response_json), is_err);
			REQUIRE(!is_err);

			auto r2 = call(
			    R"({"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"graft_create_branch","arguments":{"branch_name":"agent_b","from_branch":"main"}}})");
			ExtractToolText(JsonHolder(r2.response_json), is_err);
			REQUIRE(!is_err);
		}

		uint64_t agent_a_commit1 = 0;
		{
			auto r = call(
			    R"({"jsonrpc":"2.0","id":22,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"agent_a","sql":"UPDATE products SET price = 20.0 WHERE id = 1; ALTER TABLE products ADD COLUMN promo VARCHAR DEFAULT 'none';","commit_message":"agent a change"}}})");
			bool is_err = true;
			string txt = ExtractToolText(JsonHolder(r.response_json), is_err);
			REQUIRE(!is_err);
			JsonHolder payload(txt);
			REQUIRE(yyjson_get_bool(yyjson_obj_get(payload.Root(), "ok")));
			auto *first_row = yyjson_arr_get_first(yyjson_obj_get(payload.Root(), "rows"));
			agent_a_commit1 = yyjson_get_uint(yyjson_arr_get(first_row, 0));
			REQUIRE(agent_a_commit1 > 0);
			REQUIRE(string(yyjson_get_str(yyjson_arr_get(first_row, 2))) == "agent a change");
		}

		// 4. graft_schema reflects branch-specific schema evolution without switching branches.
		{
			auto r_a = call(
			    R"({"jsonrpc":"2.0","id":23,"method":"tools/call","params":{"name":"graft_schema","arguments":{"branch":"agent_a","table_name":"products"}}})");
			bool is_err = true;
			JsonHolder pa(ExtractToolText(JsonHolder(r_a.response_json), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(pa.Root(), "table_count")) == 1);
			auto *tbl_a = yyjson_arr_get_first(yyjson_obj_get(pa.Root(), "tables"));
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(tbl_a, "table_kind"))) == "overlay");
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(tbl_a, "source_engine"))) == "iceberg");
			REQUIRE(yyjson_arr_size(yyjson_obj_get(tbl_a, "columns")) == 4);

			auto r_m = call(
			    R"({"jsonrpc":"2.0","id":24,"method":"tools/call","params":{"name":"graft_schema","arguments":{"branch":"main","table_name":"products"}}})");
			JsonHolder pm(ExtractToolText(JsonHolder(r_m.response_json), is_err));
			REQUIRE(!is_err);
			auto *tbl_m = yyjson_arr_get_first(yyjson_obj_get(pm.Root(), "tables"));
			REQUIRE(yyjson_arr_size(yyjson_obj_get(tbl_m, "columns")) == 3);
		}

		// 5. Make a bad second commit on agent_a, verify graft_branch_log + graft_reset_branch rewinds it.
		{
			auto r = call(
			    R"({"jsonrpc":"2.0","id":25,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"agent_a","sql":"UPDATE products SET price = 999.0 WHERE id = 2;","commit_message":"bad edit"}}})");
			bool is_err = true;
			ExtractToolText(JsonHolder(r.response_json), is_err);
			REQUIRE(!is_err);

			auto log_r = call(
			    R"({"jsonrpc":"2.0","id":26,"method":"tools/call","params":{"name":"graft_branch_log","arguments":{"branch":"agent_a","limit":2}}})");
			JsonHolder log_p(ExtractToolText(JsonHolder(log_r.response_json), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(log_p.Root(), "row_count")) == 2);

			string reset_req = StringUtil::Format(
			    R"({"jsonrpc":"2.0","id":27,"method":"tools/call","params":{"name":"graft_reset_branch","arguments":{"branch_name":"agent_a","commit_id":%llu}}})",
			    agent_a_commit1);
			auto reset_r = call(reset_req);
			ExtractToolText(JsonHolder(reset_r.response_json), is_err);
			REQUIRE(!is_err);

			auto chk_r = call(
			    R"({"jsonrpc":"2.0","id":28,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"agent_a","sql":"SELECT price FROM products WHERE id = 2;"}}})");
			JsonHolder chk_p(ExtractToolText(JsonHolder(chk_r.response_json), is_err));
			REQUIRE(!is_err);
			auto *row0 = yyjson_arr_get_first(yyjson_obj_get(chk_p.Root(), "rows"));
			REQUIRE(yyjson_get_real(yyjson_arr_get(row0, 0)) == Approx(10.0));
		}

		// 6. graft_dry_run_push: READY before upstream drift, blocks target_uri in sandbox, CONFLICT after drift!
		{
			auto dr_ok = call(
			    R"({"jsonrpc":"2.0","id":30,"method":"tools/call","params":{"name":"graft_dry_run_push","arguments":{"branch":"agent_a"}}})");
			bool is_err = true;
			JsonHolder dr_p(ExtractToolText(JsonHolder(dr_ok.response_json), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_bool(yyjson_obj_get(dr_p.Root(), "dry_run")) == true);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(dr_p.Root(), "upstream_writes")) == 0);
			REQUIRE(yyjson_get_bool(yyjson_obj_get(dr_p.Root(), "can_push")) == true);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(dr_p.Root(), "total_conflicts")) == 0);
			auto *tbl0 = yyjson_arr_get_first(yyjson_obj_get(dr_p.Root(), "tables"));
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(tbl0, "status"))) == "READY");
			REQUIRE(yyjson_get_uint(yyjson_obj_get(tbl0, "updated_rows")) == 1);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(tbl0, "ddl_statements")) == 1);

			// Custom target_uri must be blocked in sandbox mode.
			auto dr_blk = call(
			    R"({"jsonrpc":"2.0","id":31,"method":"tools/call","params":{"name":"graft_dry_run_push","arguments":{"branch":"agent_a","target_uri":"iceberg:///tmp/other"}}})");
			string blk_txt = ExtractToolText(JsonHolder(dr_blk.response_json), is_err);
			REQUIRE(is_err);
			REQUIRE(StringUtil::Contains(StringUtil::Lower(blk_txt), "sandbox"));

			// Verify zero writes happened on upstream Iceberg.
			IcebergCatalogClient verify_client(IcebergUri::Parse(uri));
			auto live_meta = verify_client.LoadTable("default", "products", "", table_dir);
			REQUIRE(live_meta.metadata.current_snapshot_id == initial_snap_id);

			// Now simulate concurrent upstream write to id=1 on Iceberg.
			IcebergCommitRequest upstream_edit;
			upstream_edit.namespace_name = "default";
			upstream_edit.table_name = "products";
			upstream_edit.table_location = table_dir;
			upstream_edit.base_snapshot_id = initial_snap_id;
			upstream_edit.base_schema_id = 0;
			upstream_edit.pk_columns = {"id"};
			upstream_edit.orig_upstream_columns = {"id", "name", "price"};
			upstream_edit.active_columns.emplace_back(Identifier("id"), LogicalType::INTEGER);
			upstream_edit.active_columns.emplace_back(Identifier("name"), LogicalType::VARCHAR);
			upstream_edit.active_columns.emplace_back(Identifier("price"), LogicalType::DOUBLE);
			IcebergCommitRowChange rc;
			rc.kind = IcebergCommitRowChange::Kind::UPDATE;
			rc.pk_key = "[\"1\"]";
			rc.new_row_vals = {{"id", Value::INTEGER(1)}, {"name", Value("Coffee")}, {"price", Value::DOUBLE(18.5)}};
			upstream_edit.row_changes.push_back(std::move(rc));
			verify_client.CommitChanges(upstream_edit);

			// Dry-run push must now detect BOTH snapshot drift and row conflict with 0 writes.
			auto dr_drift = call(
			    R"({"jsonrpc":"2.0","id":32,"method":"tools/call","params":{"name":"graft_dry_run_push","arguments":{"branch":"agent_a"}}})");
			JsonHolder dr_dp(ExtractToolText(JsonHolder(dr_drift.response_json), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_bool(yyjson_obj_get(dr_dp.Root(), "can_push")) == false);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(dr_dp.Root(), "total_conflicts")) >= 2);
			auto *dtbl0 = yyjson_arr_get_first(yyjson_obj_get(dr_dp.Root(), "tables"));
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(dtbl0, "status"))) == "CONFLICT");
		}

		// 7. 3-way merge conflict followed by stateful graft_merge_conflicts in the same persistent session.
		{
			auto q_b = call(
			    R"({"jsonrpc":"2.0","id":40,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"agent_b","sql":"UPDATE products SET price = 33.0 WHERE id = 1;","commit_message":"agent b edit"}}})");
			bool is_err = true;
			ExtractToolText(JsonHolder(q_b.response_json), is_err);
			REQUIRE(!is_err);

			auto m_r = call(
			    R"({"jsonrpc":"2.0","id":41,"method":"tools/call","params":{"name":"graft_merge","arguments":{"target_branch":"agent_a","source_branch":"agent_b","strategy":"abort"}}})");
			JsonHolder m_p(ExtractToolText(JsonHolder(m_r.response_json), is_err));
			REQUIRE(!is_err);
			auto *mrow = yyjson_arr_get_first(yyjson_obj_get(m_p.Root(), "rows"));
			REQUIRE(string(yyjson_get_str(yyjson_arr_get(mrow, 6))) == "CONFLICT");

			auto c_r = call(
			    R"({"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"graft_merge_conflicts","arguments":{}}})");
			JsonHolder c_p(ExtractToolText(JsonHolder(c_r.response_json), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(c_p.Root(), "row_count")) == 1);
			auto *crow = yyjson_arr_get_first(yyjson_obj_get(c_p.Root(), "rows"));
			REQUIRE(string(yyjson_get_str(yyjson_arr_get(crow, 0))) == "products");
			REQUIRE(string(yyjson_get_str(yyjson_arr_get(crow, 1))) == "[\"1\"]");
			REQUIRE(string(yyjson_get_str(yyjson_arr_get(crow, 5))) == "UNRESOLVED");
		}

		// 8. Sandbox blocks PUSH BRANCH & COPY TO, and ServeStdio handles line-delimited batches cleanly.
		{
			auto push_blk = call(
			    R"({"jsonrpc":"2.0","id":50,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"agent_a","sql":"PUSH BRANCH agent_a;"}}})");
			bool is_err = false;
			string msg = ExtractToolText(JsonHolder(push_blk.response_json), is_err);
			REQUIRE(is_err);
			REQUIRE(StringUtil::Contains(StringUtil::Lower(msg), "sandbox"));

			std::istringstream in_stream(
			    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n"
			    "[{\"jsonrpc\":\"2.0\",\"id\":60,\"method\":\"ping\"},{\"jsonrpc\":\"2.0\",\"id\":61,\"method\":"
			    "\"tools/call\",\"params\":{\"name\":\"graft_list_branches\",\"arguments\":{}}}]\n");
			std::ostringstream out_stream;
			engine.ServeStdio(in_stream, out_stream);
			string out_str = out_stream.str();
			StringUtil::Trim(out_str);
			JsonHolder batch_resp(out_str);
			REQUIRE(yyjson_is_arr(batch_resp.Root()));
			REQUIRE(yyjson_arr_size(batch_resp.Root()) == 2);
		}
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
	TestDeleteFile(db_path + ".graft_creds");
	auto fs = FileSystem::CreateLocal();
	fs->RemoveDirectory(ice_dir);
}

TEST_CASE("Native Graft MCP Streamable HTTP server: sessions, SSE framing, chunked body, auth, Origin, concurrency",
          "[graft_mcp]") {
	string db_path = TestCreatePath("test_graft_mcp_http.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(
		    *init_con.Query("CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner VARCHAR, balance DOUBLE);"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO accounts VALUES (1, 'Alice', 100.0), (2, 'Bob', 200.0);"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed accounts';"));
		REQUIRE_NO_FAIL(*init_con.Query("CREATE BRANCH b1;"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH b1;"));
		REQUIRE_NO_FAIL(*init_con.Query("UPDATE accounts SET balance = 150.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'b1 edit';"));
		REQUIRE_NO_FAIL(*init_con.Query("CREATE BRANCH b2 FROM main;"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH b2;"));
		REQUIRE_NO_FAIL(*init_con.Query("UPDATE accounts SET balance = 175.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'b2 edit';"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH main;"));

		// Part A: Authenticated Streamable HTTP server.
		GraftMcpConfig cfg;
		cfg.listen_host = "127.0.0.1";
		cfg.listen_port = 0;
		cfg.endpoint_path = "/mcp";
		cfg.auth_token = "mcp-secret-token";
		cfg.sandbox = true;

		GraftMcpHttpServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		// 1. GET /health succeeds.
		{
			auto rep = SendRawHttpRequest(port, "GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
			REQUIRE(rep.status_code == 200);
			JsonHolder j(rep.body);
			REQUIRE(string(yyjson_get_str(yyjson_obj_get(j.Root(), "status"))) == "ok");
		}

		// 2. Missing & wrong Bearer auth rejected with 401.
		{
			auto rep1 = SendRawHttpRequest(port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":1,"method":"ping"})"));
			REQUIRE(rep1.status_code == 401);
			auto rep2 = SendRawHttpRequest(port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":1,"method":"ping"})",
			                                                   {{"Authorization", "Bearer wrong-token"}}));
			REQUIRE(rep2.status_code == 401);
		}

		vector<pair<string, string>> auth_hdr = {{"Authorization", "Bearer mcp-secret-token"}};

		// 3. initialize returns Mcp-Session-Id; notifications/initialized returns 202 Accepted.
		string session_id;
		{
			auto rep = SendRawHttpRequest(
			    port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})", auth_hdr));
			REQUIRE(rep.status_code == 200);
			session_id = rep.Header("mcp-session-id");
			REQUIRE(!session_id.empty());

			vector<pair<string, string>> sid_hdr = auth_hdr;
			sid_hdr.emplace_back("Mcp-Session-Id", session_id);
			auto notif_rep = SendRawHttpRequest(
			    port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","method":"notifications/initialized"})", sid_hdr));
			REQUIRE(notif_rep.status_code == 202);
			REQUIRE(notif_rep.body.empty());
		}

		// 4. Stateful merge conflict + graft_merge_conflicts across two separate HTTP requests with Mcp-Session-Id.
		{
			vector<pair<string, string>> sid_hdr = auth_hdr;
			sid_hdr.emplace_back("Mcp-Session-Id", session_id);
			auto m_rep = SendRawHttpRequest(
			    port,
			    BuildHttpPost(
			        "/mcp",
			        R"({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"graft_merge","arguments":{"target_branch":"b1","source_branch":"b2","strategy":"abort"}}})",
			        sid_hdr));
			REQUIRE(m_rep.status_code == 200);

			auto c_rep = SendRawHttpRequest(
			    port,
			    BuildHttpPost(
			        "/mcp",
			        R"({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"graft_merge_conflicts","arguments":{}}})",
			        sid_hdr));
			REQUIRE(c_rep.status_code == 200);
			bool is_err = true;
			JsonHolder cp(ExtractToolText(JsonHolder(c_rep.body), is_err));
			REQUIRE(!is_err);
			REQUIRE(yyjson_get_uint(yyjson_obj_get(cp.Root(), "row_count")) == 1);
		}

		// 5. Accept: text/event-stream returns SSE framing; Transfer-Encoding: chunked body succeeds.
		{
			vector<pair<string, string>> sse_hdr = auth_hdr;
			sse_hdr.emplace_back("Mcp-Session-Id", session_id);
			sse_hdr.emplace_back("Accept", "text/event-stream");
			auto sse_rep =
			    SendRawHttpRequest(port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":4,"method":"ping"})", sse_hdr));
			REQUIRE(sse_rep.status_code == 200);
			REQUIRE(StringUtil::Contains(sse_rep.Header("content-type"), "text/event-stream"));
			REQUIRE(StringUtil::StartsWith(sse_rep.body, "event: message\ndata: "));

			string body = R"({"jsonrpc":"2.0","id":5,"method":"ping"})";
			string chunk_req = "POST /mcp HTTP/1.1\r\n"
			                   "Host: 127.0.0.1\r\n"
			                   "Authorization: Bearer mcp-secret-token\r\n"
			                   "Mcp-Session-Id: " +
			                   session_id +
			                   "\r\n"
			                   "Transfer-Encoding: chunked\r\n"
			                   "Connection: close\r\n\r\n";
			chunk_req += StringUtil::Format("%x\r\n", static_cast<unsigned>(body.size())) + body + "\r\n0\r\n\r\n";
			auto chunk_rep = SendRawHttpRequest(port, chunk_req);
			REQUIRE(chunk_rep.status_code == 200);
			JsonHolder cj(chunk_rep.body);
			REQUIRE(yyjson_get_sint(yyjson_obj_get(cj.Root(), "id")) == 5);
		}

		// 6. GET /mcp -> 405, OPTIONS /mcp -> 204, DELETE /mcp terminates session -> subsequent request returns 404.
		{
			auto get_rep = SendRawHttpRequest(port, "GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer "
			                                        "mcp-secret-token\r\nConnection: close\r\n\r\n");
			REQUIRE(get_rep.status_code == 405);

			auto opt_rep = SendRawHttpRequest(port, "OPTIONS /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: "
			                                        "http://localhost:5173\r\nConnection: close\r\n\r\n");
			REQUIRE(opt_rep.status_code == 204);

			auto del_rep = SendRawHttpRequest(port, "DELETE /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer "
			                                        "mcp-secret-token\r\nMcp-Session-Id: " +
			                                            session_id + "\r\nConnection: close\r\n\r\n");
			REQUIRE(del_rep.status_code == 200);

			vector<pair<string, string>> dead_hdr = auth_hdr;
			dead_hdr.emplace_back("Mcp-Session-Id", session_id);
			auto gone_rep = SendRawHttpRequest(
			    port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":6,"method":"ping"})", dead_hdr));
			REQUIRE(gone_rep.status_code == 404);
		}

		// 7. Concurrent HTTP clients querying different branches simultaneously.
		{
			atomic<int> passed {0};
			thread t1([&]() {
				auto rep = SendRawHttpRequest(
				    port,
				    BuildHttpPost(
				        "/mcp",
				        R"({"jsonrpc":"2.0","id":70,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"b1","sql":"SELECT balance FROM accounts WHERE id = 1;"}}})",
				        auth_hdr));
				bool is_err = true;
				if (rep.status_code == 200) {
					JsonHolder p(ExtractToolText(JsonHolder(rep.body), is_err));
					auto *r0 = yyjson_arr_get_first(yyjson_obj_get(p.Root(), "rows"));
					if (!is_err && yyjson_get_real(yyjson_arr_get(r0, 0)) == Approx(150.0)) {
						passed++;
					}
				}
			});
			thread t2([&]() {
				auto rep = SendRawHttpRequest(
				    port,
				    BuildHttpPost(
				        "/mcp",
				        R"({"jsonrpc":"2.0","id":71,"method":"tools/call","params":{"name":"graft_query","arguments":{"branch":"b2","sql":"SELECT balance FROM accounts WHERE id = 1;"}}})",
				        auth_hdr));
				bool is_err = true;
				if (rep.status_code == 200) {
					JsonHolder p(ExtractToolText(JsonHolder(rep.body), is_err));
					auto *r0 = yyjson_arr_get_first(yyjson_obj_get(p.Root(), "rows"));
					if (!is_err && yyjson_get_real(yyjson_arr_get(r0, 0)) == Approx(175.0)) {
						passed++;
					}
				}
			});
			t1.join();
			t2.join();
			REQUIRE(passed.load() == 2);
		}

		server.Stop();

		// Part B: Unauthenticated loopback server enforces Origin DNS-rebinding protection.
		GraftMcpConfig open_cfg;
		open_cfg.listen_host = "127.0.0.1";
		open_cfg.listen_port = 0;
		open_cfg.sandbox = true;
		GraftMcpHttpServer open_server(db, open_cfg);
		uint16_t open_port = open_server.Start();
		REQUIRE(open_port > 0);

		auto evil_rep =
		    SendRawHttpRequest(open_port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":1,"method":"ping"})",
		                                                {{"Origin", "https://evil.example"}}));
		REQUIRE(evil_rep.status_code == 403);

		auto local_rep =
		    SendRawHttpRequest(open_port, BuildHttpPost("/mcp", R"({"jsonrpc":"2.0","id":1,"method":"ping"})",
		                                                {{"Origin", "http://localhost:5173"}}));
		REQUIRE(local_rep.status_code == 200);
		REQUIRE(local_rep.Header("access-control-allow-origin") == "http://localhost:5173");

		open_server.Stop();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
