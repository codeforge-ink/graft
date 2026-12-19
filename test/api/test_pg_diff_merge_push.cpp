#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "test_helpers.hpp"

#include <cstring>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

using namespace duckdb;

namespace {

//! In-process transactional PostgreSQL Wire v3 server backed by an isolated in-memory DuckDB instance.
class TransactionalMockPgServer {
public:
	TransactionalMockPgServer() : backing_db(nullptr), listen_fd(-1), port(0), running(false), query_count(0) {
		Connection init_con(backing_db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE SCHEMA \"public\";"));
		REQUIRE_NO_FAIL(*init_con.Query(
		    "CREATE TABLE \"public\".\"products\" (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(*init_con.Query(
		    "INSERT INTO \"public\".\"products\" VALUES (1, 'book', 100.0), (2, 'pen', 10.0), (3, 'lamp', 50.0);"));
	}

	~TransactionalMockPgServer() {
		Stop();
	}

	void ExecUpstream(const string &sql) {
		lock_guard<mutex> guard(db_lock);
		Connection con(backing_db);
		REQUIRE_NO_FAIL(*con.Query(sql));
	}

	unique_ptr<QueryResult> QueryUpstream(const string &sql) {
		lock_guard<mutex> guard(db_lock);
		Connection con(backing_db);
		return con.Query(sql);
	}

	uint16_t Start() {
		PgSocket::EnsureNetworkInitialized();
#ifdef _WIN32
		SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
		REQUIRE(s != INVALID_SOCKET);
		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = 0;
		REQUIRE(bind(s, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);
		int addr_len = sizeof(addr);
		REQUIRE(getsockname(s, reinterpret_cast<sockaddr *>(&addr), &addr_len) == 0);
		REQUIRE(listen(s, 16) == 0);
		listen_fd = static_cast<intptr_t>(s);
#else
		int s = socket(AF_INET, SOCK_STREAM, 0);
		REQUIRE(s >= 0);
		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = 0;
		REQUIRE(bind(s, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);
		socklen_t addr_len = sizeof(addr);
		REQUIRE(getsockname(s, reinterpret_cast<sockaddr *>(&addr), &addr_len) == 0);
		REQUIRE(listen(s, 16) == 0);
		listen_fd = static_cast<intptr_t>(s);
#endif
		port = ntohs(addr.sin_port);
		running = true;
		server_thread = std::thread([this]() { ServeLoop(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		if (listen_fd != -1) {
#ifdef _WIN32
			closesocket(static_cast<SOCKET>(listen_fd));
#else
			close(static_cast<int>(listen_fd));
#endif
			listen_fd = -1;
		}
		if (server_thread.joinable()) {
			server_thread.join();
		}
	}

	idx_t GetQueryCount() const {
		return query_count.load();
	}

	void ResetQueryCount() {
		query_count.store(0);
	}

private:
	static void SendRowDescription(PgSocket &client, const vector<pair<string, uint32_t>> &cols) {
		vector<uint8_t> payload;
		PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(cols.size()));
		for (auto &c : cols) {
			PgWireCodec::WriteCString(payload, c.first);
			PgWireCodec::WriteInt32(payload, 0);
			PgWireCodec::WriteInt16(payload, 0);
			PgWireCodec::WriteInt32(payload, static_cast<int32_t>(c.second));
			PgWireCodec::WriteInt16(payload, -1);
			PgWireCodec::WriteInt32(payload, -1);
			PgWireCodec::WriteInt16(payload, 0);
		}
		client.SendPgMessage('T', payload);
	}

	static void SendDataRow(PgSocket &client, const vector<pair<bool, string>> &vals) {
		vector<uint8_t> payload;
		PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(vals.size()));
		for (auto &v : vals) {
			if (v.first) {
				PgWireCodec::WriteInt32(payload, -1);
			} else {
				PgWireCodec::WriteInt32(payload, NumericCast<int32_t>(v.second.size()));
				PgWireCodec::WriteBytes(payload, v.second.data(), v.second.size());
			}
		}
		client.SendPgMessage('D', payload);
	}

	static void SendErrorResponse(PgSocket &client, const string &message) {
		vector<uint8_t> payload;
		payload.push_back('S');
		PgWireCodec::WriteCString(payload, "ERROR");
		payload.push_back('M');
		PgWireCodec::WriteCString(payload, message);
		payload.push_back(0);
		client.SendPgMessage('E', payload);
	}

	static void SendCommandComplete(PgSocket &client, const string &tag) {
		vector<uint8_t> payload;
		PgWireCodec::WriteCString(payload, tag);
		client.SendPgMessage('C', payload);
	}

	static void SendReadyForQuery(PgSocket &client) {
		vector<uint8_t> payload {'I'};
		client.SendPgMessage('Z', payload);
	}

	void HandleQuery(PgSocket &client, Connection &session_con, const string &sql) {
		query_count++;

		// 1. PG column introspection
		if (StringUtil::Contains(sql, "pg_catalog.pg_attribute") && StringUtil::Contains(sql, "relkind")) {
			SendRowDescription(client, {{"relname", PgOid::TEXT},
			                            {"attname", PgOid::TEXT},
			                            {"atttypid", PgOid::INT4},
			                            {"nullable", PgOid::BOOL}});
			SendDataRow(client, {{false, "products"}, {false, "id"}, {false, to_string(PgOid::INT4)}, {false, "f"}});
			SendDataRow(client,
			            {{false, "products"}, {false, "name"}, {false, to_string(PgOid::VARCHAR)}, {false, "t"}});
			SendDataRow(client,
			            {{false, "products"}, {false, "price"}, {false, to_string(PgOid::FLOAT8)}, {false, "t"}});
			SendCommandComplete(client, "SELECT 3");
			SendReadyForQuery(client);
			return;
		}

		// 2. PG primary key introspection
		if (StringUtil::Contains(sql, "pg_catalog.pg_index") && StringUtil::Contains(sql, "indisprimary")) {
			SendRowDescription(client, {{"relname", PgOid::TEXT}, {"attname", PgOid::TEXT}});
			SendDataRow(client, {{false, "products"}, {false, "id"}});
			SendCommandComplete(client, "SELECT 1");
			SendReadyForQuery(client);
			return;
		}

		// 3. Execute real SQL (BEGIN / COMMIT / ROLLBACK / SELECT / INSERT / UPDATE / DELETE / ALTER) against
		// backing_db (stripping PG-only FOR UPDATE locking suffix which DuckDB does not parse).
		string exec_sql = sql;
		auto upper_exec = StringUtil::Upper(exec_sql);
		if (StringUtil::EndsWith(upper_exec, " FOR UPDATE")) {
			exec_sql = exec_sql.substr(0, exec_sql.size() - 11);
		}
		lock_guard<mutex> guard(db_lock);
		auto res = session_con.Query(exec_sql);
		if (res->HasError()) {
			SendErrorResponse(client, res->GetError());
			SendReadyForQuery(client);
			return;
		}

		auto trimmed = sql;
		StringUtil::Trim(trimmed);
		auto upper = StringUtil::Upper(trimmed);
		if (StringUtil::StartsWith(upper, "SELECT")) {
			auto &names = res->GetNames();
			auto &types = res->GetTypes();
			vector<pair<string, uint32_t>> cols;
			for (idx_t c = 0; c < res->ColumnCount(); c++) {
				cols.emplace_back(names[c].GetIdentifierName(), PgWireCodec::DuckTypeToPgOid(types[c]));
			}
			SendRowDescription(client, cols);
			idx_t row_count = res->RowCount();
			auto &col_data = res->Collection();
			for (idx_t r = 0; r < row_count; r++) {
				vector<pair<bool, string>> row_vals;
				for (idx_t c = 0; c < res->ColumnCount(); c++) {
					auto val = col_data.GetValue(c, r);
					if (val.IsNull()) {
						row_vals.emplace_back(true, "");
					} else {
						row_vals.emplace_back(false, val.ToString());
					}
				}
				SendDataRow(client, row_vals);
			}
			SendCommandComplete(client, "SELECT " + to_string(row_count));
		} else {
			SendCommandComplete(client, "OK");
		}
		SendReadyForQuery(client);
	}

	void HandleClient(PgSocket client) {
		try {
			uint8_t len_buf[4];
			if (!client.TryRecvExact(len_buf, 4)) {
				return;
			}
			uint32_t startup_len = (uint32_t(len_buf[0]) << 24) | (uint32_t(len_buf[1]) << 16) |
			                       (uint32_t(len_buf[2]) << 8) | uint32_t(len_buf[3]);
			if (startup_len > 4) {
				vector<uint8_t> startup_payload(startup_len - 4);
				client.RecvExact(startup_payload.data(), startup_payload.size());
			}

			vector<uint8_t> auth_ok;
			PgWireCodec::WriteInt32(auth_ok, 0);
			client.SendPgMessage('R', auth_ok);
			SendReadyForQuery(client);

			Connection session_con(backing_db);
			while (running) {
				auto msg = client.RecvPgMessage();
				if (msg.type == 'X') {
					break;
				}
				if (msg.type == 'Q') {
					idx_t pos = 0;
					string sql = PgWireCodec::ReadCString(msg.payload, pos);
					HandleQuery(client, session_con, sql);
				}
			}
		} catch (...) {
			// Client disconnected.
		}
	}

	void ServeLoop() {
		while (running) {
			sockaddr_in cli_addr {};
#ifdef _WIN32
			int cli_len = sizeof(cli_addr);
			SOCKET cli = accept(static_cast<SOCKET>(listen_fd), reinterpret_cast<sockaddr *>(&cli_addr), &cli_len);
			if (cli == INVALID_SOCKET) {
				break;
			}
			PgSocket sock(static_cast<intptr_t>(cli));
#else
			socklen_t cli_len = sizeof(cli_addr);
			int cli = accept(static_cast<int>(listen_fd), reinterpret_cast<sockaddr *>(&cli_addr), &cli_len);
			if (cli < 0) {
				break;
			}
			PgSocket sock(static_cast<intptr_t>(cli));
#endif
			HandleClient(std::move(sock));
		}
	}

private:
	DuckDB backing_db;
	mutex db_lock;
	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> query_count;
	std::thread server_thread;
};

} // namespace

TEST_CASE("M3: Fast DIFF, LCA 3-Way MERGE with conflicts, EXPORT PATCH, and OCC PUSH BRANCH", "[pg_diff_merge_push]") {
	TransactionalMockPgServer mock_pg;
	uint16_t port = mock_pg.Start();
	string conn_str = StringUtil::Format("postgres://postgres@127.0.0.1:%u/app?schema=public", port);

	string db_path = TestCreatePath("test_pg_diff_merge_push.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection con(db);

		// 1. Mount upstream database and commit baseline on main.
		REQUIRE_NO_FAIL(*con.Query("MOUNT '" + conn_str + "';"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'mounted baseline';"));

		// 2. Branch exp_a: update id=1, delete id=2, insert id=4, add column tag.
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH exp_a;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH exp_a;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 80.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 2;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO products VALUES (4, 'desk', 300.0);"));
		REQUIRE_NO_FAIL(*con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'exp_a edits';"));

		// 3. Fast Delta DIFF: MUST execute ZERO queries against upstream PG!
		mock_pg.ResetQueryCount();
		auto diff_res = con.Query("SELECT table_name, diff_type, pk_key, from_row, to_row FROM DIFF('main', 'exp_a', "
		                          "'products') ORDER BY pk_key;");
		REQUIRE_NO_FAIL(*diff_res);
		REQUIRE(mock_pg.GetQueryCount() == 0);
		REQUIRE(diff_res->RowCount() == 3);
		REQUIRE(CHECK_COLUMN(diff_res, 0, {"products", "products", "products"}));
		REQUIRE(CHECK_COLUMN(diff_res, 1, {"MODIFIED", "DELETED", "ADDED"}));
		REQUIRE(CHECK_COLUMN(diff_res, 2, {"[\"1\"]", "[\"2\"]", "[\"4\"]"}));
		// Verify real base_row_json is surfaced in from_row without hitting PG!
		auto &diff_col = diff_res->Collection();
		REQUIRE(StringUtil::Contains(diff_col.GetValue(3, 0).ToString(), "100.0"));
		REQUIRE(StringUtil::Contains(diff_col.GetValue(4, 0).ToString(), "80.0"));
		REQUIRE(StringUtil::Contains(diff_col.GetValue(3, 1).ToString(), "pen"));
		REQUIRE(diff_col.GetValue(4, 1).IsNull());
		REQUIRE(diff_col.GetValue(3, 2).IsNull());
		REQUIRE(StringUtil::Contains(diff_col.GetValue(4, 2).ToString(), "desk"));

		// 4. EXPORT PATCH FROM main TO exp_a: verify BEGIN, DDL, OCC WHERE guards, and COMMIT.
		mock_pg.ResetQueryCount();
		auto patch_res = con.Query("EXPORT PATCH FROM main TO exp_a TABLE products;");
		REQUIRE_NO_FAIL(*patch_res);
		REQUIRE(mock_pg.GetQueryCount() == 0);
		string all_patch_sql;
		auto &patch_col = patch_res->Collection();
		for (idx_t r = 0; r < patch_res->RowCount(); r++) {
			all_patch_sql += patch_col.GetValue(3, r).ToString() + "\n";
		}
		REQUIRE(StringUtil::Contains(all_patch_sql, "BEGIN;"));
		REQUIRE(StringUtil::Contains(
		    all_patch_sql,
		    "ALTER TABLE \"public\".\"products\" ADD COLUMN IF NOT EXISTS \"tag\" TEXT DEFAULT 'sale';"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "UPDATE \"public\".\"products\" SET"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "\"id\" = 1 AND \"name\" = 'book' AND \"price\" = 100.0"));
		REQUIRE(StringUtil::Contains(
		    all_patch_sql,
		    "DELETE FROM \"public\".\"products\" WHERE \"id\" = 2 AND \"name\" = 'pen' AND \"price\" = 10.0;"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "INSERT INTO \"public\".\"products\""));
		REQUIRE(StringUtil::Contains(all_patch_sql, "COMMIT;"));

		// 5. Clean 3-Way MERGE (disjoint PKs): main edits id=3, exp_a edited id=1,2,4 + added column tag.
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH main;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 55.0 WHERE id = 3;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'main update lamp';"));

		auto clean_merge = con.Query("MERGE BRANCH exp_a;");
		REQUIRE_NO_FAIL(*clean_merge);
		REQUIRE(CHECK_COLUMN(clean_merge, 0, {"exp_a"}));
		REQUIRE(CHECK_COLUMN(clean_merge, 1, {"main"}));
		REQUIRE(CHECK_COLUMN(clean_merge, 5, {0}));
		REQUIRE(CHECK_COLUMN(clean_merge, 6, {"MERGED"}));

		// Verify merged main has BOTH main's edit (id=3 -> 55.0) AND exp_a's edits (id=1 -> 80.0, id=2 deleted, id=4
		// inserted, col tag='sale').
		auto merged_rows = con.Query("SELECT id, name, price, tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*merged_rows);
		REQUIRE(CHECK_COLUMN(merged_rows, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(merged_rows, 2, {80.0, 55.0, 300.0}));
		REQUIRE(CHECK_COLUMN(merged_rows, 3, {"sale", "sale", "sale"}));

		// Verify 2-parent merge commit exists in SHOW BRANCH LOG.
		auto log_res = con.Query("SELECT parent_ids, message FROM branch_log('main') LIMIT 1;");
		REQUIRE_NO_FAIL(*log_res);
		auto &log_col = log_res->Collection();
		REQUIRE(StringUtil::Contains(log_col.GetValue(0, 0).ToString(), ","));
		REQUIRE(StringUtil::Contains(log_col.GetValue(1, 0).ToString(), "Merge branch 'exp_a'"));

		// 6. Conflicting 3-Way MERGE: create branch_c and branch_d from main, both edit id=1 differently.
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH branch_c;"));
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH branch_d;"));

		REQUIRE_NO_FAIL(*con.Query("USE BRANCH branch_c;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 71.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'c changes id 1 to 71';"));

		REQUIRE_NO_FAIL(*con.Query("USE BRANCH branch_d;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 72.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'd changes id 1 to 72';"));

		// Switch to branch_c and merge branch_d with default 'abort' strategy -> CONFLICT!
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH branch_c;"));
		auto conflict_merge = con.Query("MERGE BRANCH branch_d;");
		REQUIRE_NO_FAIL(*conflict_merge);
		REQUIRE(CHECK_COLUMN(conflict_merge, 5, {1}));
		REQUIRE(CHECK_COLUMN(conflict_merge, 6, {"CONFLICT"}));

		// Inspect merge_conflicts() and verify branch_c was NOT modified!
		auto conflicts_res =
		    con.Query("SELECT table_name, pk_key, ours_row, theirs_row, resolution FROM merge_conflicts();");
		REQUIRE_NO_FAIL(*conflicts_res);
		REQUIRE(conflicts_res->RowCount() == 1);
		REQUIRE(CHECK_COLUMN(conflicts_res, 0, {"products"}));
		REQUIRE(CHECK_COLUMN(conflicts_res, 1, {"[\"1\"]"}));
		auto &conf_col = conflicts_res->Collection();
		REQUIRE(StringUtil::Contains(conf_col.GetValue(2, 0).ToString(), "71.0"));
		REQUIRE(StringUtil::Contains(conf_col.GetValue(3, 0).ToString(), "72.0"));
		REQUIRE(CHECK_COLUMN(conflicts_res, 4, {"UNRESOLVED"}));

		auto c_still_71 = con.Query("SELECT price FROM products WHERE id = 1;");
		REQUIRE_NO_FAIL(*c_still_71);
		REQUIRE(CHECK_COLUMN(c_still_71, 0, {71.0}));

		// Resolve with STRATEGY 'theirs' -> succeeds and id=1 becomes 72.0!
		auto resolve_merge = con.Query("MERGE BRANCH branch_d WITH STRATEGY 'theirs';");
		REQUIRE_NO_FAIL(*resolve_merge);
		REQUIRE(CHECK_COLUMN(resolve_merge, 5, {1}));
		REQUIRE(CHECK_COLUMN(resolve_merge, 6, {"MERGED"}));

		auto c_now_72 = con.Query("SELECT price FROM products WHERE id = 1;");
		REQUIRE_NO_FAIL(*c_now_72);
		REQUIRE(CHECK_COLUMN(c_now_72, 0, {72.0}));

		// 7a. Cross-engine PUSH target mismatch must be rejected cleanly before touching any upstream.
		auto wrong_engine_push = con.Query("PUSH BRANCH main TO 'mysql://root:pw@127.0.0.1:3306/demo';");
		REQUIRE(wrong_engine_push->HasError());
		REQUIRE(StringUtil::Contains(wrong_engine_push->GetError(), "Cannot PUSH"));

		// 7. OCC Conflict Detection during PUSH BRANCH:
		// Simulate concurrent upstream modification on id=1 (100.0 -> 999.0) before pushing main.
		mock_pg.ExecUpstream("UPDATE \"public\".\"products\" SET price = 999.0 WHERE id = 1;");

		auto push_conflict = con.Query("PUSH BRANCH main TO '" + conn_str + "';");
		REQUIRE(push_conflict->HasError());
		REQUIRE(StringUtil::Contains(push_conflict->GetError(), "OCC conflict"));

		// Verify PG rolled back completely: id=1 is still 999.0, id=2 still exists, id=4 was NOT inserted, no tag
		// column!
		auto pg_after_abort = mock_pg.QueryUpstream("SELECT id, price FROM \"public\".\"products\" ORDER BY id;");
		REQUIRE_NO_FAIL(*pg_after_abort);
		REQUIRE(CHECK_COLUMN(pg_after_abort, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(pg_after_abort, 1, {999.0, 10.0, 50.0}));

		// 8. Happy-path atomic PUSH BRANCH:
		// Restore upstream id=1 back to 100.0 so OCC hash matches, then push main!
		mock_pg.ExecUpstream("UPDATE \"public\".\"products\" SET price = 100.0 WHERE id = 1;");

		auto push_ok = con.Query("PUSH BRANCH main TO '" + conn_str + "';");
		REQUIRE_NO_FAIL(*push_ok);
		REQUIRE(CHECK_COLUMN(push_ok, 0, {"products"}));
		REQUIRE(CHECK_COLUMN(push_ok, 1, {1})); // 1 inserted (id=4)
		REQUIRE(CHECK_COLUMN(push_ok, 2, {2})); // 2 updated (id=1, id=3)
		REQUIRE(CHECK_COLUMN(push_ok, 3, {1})); // 1 deleted (id=2)
		REQUIRE(CHECK_COLUMN(push_ok, 4, {1})); // 1 DDL (ADD COLUMN tag)
		REQUIRE(CHECK_COLUMN(push_ok, 5, {"PUSHED"}));

		// Verify upstream PostgreSQL now contains all pushed changes + new column!
		auto pg_final = mock_pg.QueryUpstream("SELECT id, name, price, tag FROM \"public\".\"products\" ORDER BY id;");
		REQUIRE_NO_FAIL(*pg_final);
		REQUIRE(CHECK_COLUMN(pg_final, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(pg_final, 1, {"book", "lamp", "desk"}));
		REQUIRE(CHECK_COLUMN(pg_final, 2, {80.0, 55.0, 300.0}));
		REQUIRE(CHECK_COLUMN(pg_final, 3, {"sale", "sale", "sale"}));
	}

	mock_pg.Stop();
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
