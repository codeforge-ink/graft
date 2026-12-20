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

//! Minimal in-process PostgreSQL Wire Protocol v3 server for deterministic M2 E2E testing.
class MockPgWireServer {
public:
	MockPgWireServer() : listen_fd(-1), port(0), running(false), write_query_count(0), saw_where_pushdown(false) {
	}

	~MockPgWireServer() {
		Stop();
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

	idx_t GetWriteQueryCount() const {
		return write_query_count.load();
	}

	bool SawWherePushdown() const {
		return saw_where_pushdown.load();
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

	static void SendDataRow(PgSocket &client, const vector<string> &vals) {
		vector<uint8_t> payload;
		PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(vals.size()));
		for (auto &v : vals) {
			PgWireCodec::WriteInt32(payload, NumericCast<int32_t>(v.size()));
			PgWireCodec::WriteBytes(payload, v.data(), v.size());
		}
		client.SendPgMessage('D', payload);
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

	void HandleQuery(PgSocket &client, const string &sql) {
		auto upper = StringUtil::Upper(sql);
		if (StringUtil::Contains(upper, "INSERT ") || StringUtil::Contains(upper, "UPDATE ") ||
		    StringUtil::Contains(upper, "DELETE ") || StringUtil::Contains(upper, "ALTER ")) {
			write_query_count++;
		}
		if (StringUtil::Contains(upper, "WHERE") && StringUtil::Contains(upper, "\"PRICE\" > 20")) {
			saw_where_pushdown = true;
		}

		// 1. Column introspection query
		if (StringUtil::Contains(sql, "pg_catalog.pg_attribute") && StringUtil::Contains(sql, "relkind")) {
			SendRowDescription(client, {{"relname", PgOid::TEXT},
			                            {"attname", PgOid::TEXT},
			                            {"atttypid", PgOid::INT4},
			                            {"nullable", PgOid::BOOL}});
			SendDataRow(client, {"products", "id", to_string(PgOid::INT4), "f"});
			SendDataRow(client, {"products", "name", to_string(PgOid::VARCHAR), "t"});
			SendDataRow(client, {"products", "price", to_string(PgOid::FLOAT8), "t"});
			SendDataRow(client, {"no_pk_log", "msg", to_string(PgOid::VARCHAR), "t"});
			SendCommandComplete(client, "SELECT 4");
			SendReadyForQuery(client);
			return;
		}

		// 2. Primary key introspection query
		if (StringUtil::Contains(sql, "pg_catalog.pg_index") && StringUtil::Contains(sql, "indisprimary")) {
			SendRowDescription(client, {{"relname", PgOid::TEXT}, {"attname", PgOid::TEXT}});
			SendDataRow(client, {"products", "id"});
			SendCommandComplete(client, "SELECT 1");
			SendReadyForQuery(client);
			return;
		}

		// 3. SELECT on products
		if (StringUtil::Contains(sql, "\"public\".\"products\"")) {
			struct ProdRow {
				string id;
				string name;
				string price;
				double price_val;
			};
			vector<ProdRow> all_rows = {
			    {"1", "book", "100.0", 100.0}, {"2", "pen", "10.0", 10.0}, {"3", "lamp", "50.0", 50.0}};

			// Respect requested projection order (id, name, price).
			vector<pair<string, uint32_t>> cols;
			auto select_pos = sql.find("SELECT ");
			auto from_pos = sql.find(" FROM ");
			string proj = (select_pos != string::npos && from_pos != string::npos)
			                  ? sql.substr(select_pos + 7, from_pos - (select_pos + 7))
			                  : "*";
			if (proj == "*") {
				cols = {{"id", PgOid::INT4}, {"name", PgOid::VARCHAR}, {"price", PgOid::FLOAT8}};
			} else {
				for (auto &part : StringUtil::Split(proj, ',')) {
					auto c = part;
					StringUtil::Trim(c);
					c = StringUtil::Replace(c, "\"", "");
					if (c == "id") {
						cols.emplace_back("id", PgOid::INT4);
					} else if (c == "name") {
						cols.emplace_back("name", PgOid::VARCHAR);
					} else if (c == "price") {
						cols.emplace_back("price", PgOid::FLOAT8);
					}
				}
			}
			SendRowDescription(client, cols);
			idx_t emitted = 0;
			for (auto &r : all_rows) {
				if (StringUtil::Contains(upper, "\"PRICE\" > 20") && !(r.price_val > 20.0)) {
					continue;
				}
				vector<string> vals;
				for (auto &c : cols) {
					if (c.first == "id") {
						vals.push_back(r.id);
					} else if (c.first == "name") {
						vals.push_back(r.name);
					} else if (c.first == "price") {
						vals.push_back(r.price);
					}
				}
				SendDataRow(client, vals);
				emitted++;
			}
			SendCommandComplete(client, "SELECT " + to_string(emitted));
			SendReadyForQuery(client);
			return;
		}

		// 4. SELECT on no_pk_log
		if (StringUtil::Contains(sql, "\"public\".\"no_pk_log\"")) {
			SendRowDescription(client, {{"msg", PgOid::VARCHAR}});
			SendDataRow(client, {"pg_event_1"});
			SendCommandComplete(client, "SELECT 1");
			SendReadyForQuery(client);
			return;
		}

		SendCommandComplete(client, "SELECT 0");
		SendReadyForQuery(client);
	}

	void HandleClient(PgSocket client) {
		try {
			// Read StartupMessage (4-byte length + payload)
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

			// Send CleartextPassword challenge (3), receive password, then send AuthenticationOk (0) + ReadyForQuery.
			vector<uint8_t> auth_cleartext;
			PgWireCodec::WriteInt32(auth_cleartext, 3);
			client.SendPgMessage('R', auth_cleartext);

			auto pw_msg = client.RecvPgMessage();
			if (pw_msg.type != 'p') {
				return;
			}

			vector<uint8_t> auth_ok;
			PgWireCodec::WriteInt32(auth_ok, 0);
			client.SendPgMessage('R', auth_ok);
			SendReadyForQuery(client);

			while (running) {
				auto msg = client.RecvPgMessage();
				if (msg.type == 'X') {
					return;
				}
				if (msg.type == 'Q') {
					idx_t pos = 0;
					auto sql = PgWireCodec::ReadCString(msg.payload, pos);
					HandleQuery(client, sql);
				}
			}
		} catch (...) {
		}
	}

	void ServeLoop() {
		while (running) {
#ifdef _WIN32
			SOCKET c = accept(static_cast<SOCKET>(listen_fd), nullptr, nullptr);
			if (c == INVALID_SOCKET) {
				break;
			}
			HandleClient(PgSocket(static_cast<intptr_t>(c)));
#else
			int c = accept(static_cast<int>(listen_fd), nullptr, nullptr);
			if (c < 0) {
				break;
			}
			HandleClient(PgSocket(static_cast<intptr_t>(c)));
#endif
		}
	}

	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> write_query_count;
	atomic<bool> saw_where_pushdown;
	std::thread server_thread;
};

} // namespace

TEST_CASE("Overlay: MOUNT, multi-branch CoW DML isolation, AT time-travel, rollback, and FREEZE TABLE",
          "[pg_overlay]") {
	MockPgWireServer mock_pg;
	auto port = mock_pg.Start();
	string conn_str = StringUtil::Format("postgres://readonly:secret@127.0.0.1:%u/app?schema=public", port);

	string db_path = TestCreatePath("pg_overlay_m2.db");
	DeleteDatabase(db_path);

	{
		DuckDB db(db_path);
		Connection con(db);

		// 0. Unsupported database engine scheme produces a clear error
		auto bad_scheme = con.Query("MOUNT 'oracle://readonly:secret@127.0.0.1:1521/app';");
		REQUIRE(bad_scheme->HasError());
		REQUIRE(StringUtil::Contains(bad_scheme->GetError(), "not yet supported"));

		// 1. Mount running upstream database (0 rows copied)
		auto mount_res = con.Query("MOUNT '" + conn_str + "';");
		REQUIRE_NO_FAIL(*mount_res);
		REQUIRE(mount_res->RowCount() == 2);

		auto show_res = con.Query("SHOW MOUNTED TABLES;");
		REQUIRE_NO_FAIL(*show_res);
		REQUIRE(show_res->RowCount() == 2);
		REQUIRE(show_res->ColumnCount() == 8);
		REQUIRE(show_res->Collection().GetValue(6, 0).GetValue<string>() == "postgres");
		auto pg_source_uri = show_res->Collection().GetValue(7, 0).GetValue<string>();
		REQUIRE(StringUtil::StartsWith(pg_source_uri, "postgres://"));
		REQUIRE(pg_source_uri.find("secret") == string::npos);

		// 2. Live SELECT with WHERE pushdown
		auto sel_res = con.Query("SELECT name, price FROM products WHERE price > 20 ORDER BY id;");
		REQUIRE_NO_FAIL(*sel_res);
		REQUIRE(CHECK_COLUMN(sel_res, 0, {"book", "lamp"}));
		REQUIRE(CHECK_COLUMN(sel_res, 1, {100.0, 50.0}));
		REQUIRE(mock_pg.SawWherePushdown());

		// 3. Create branch exp, mutate PG overlay table in total isolation
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH exp;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH exp;"));

		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 80.0 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 2;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO products VALUES (4, 'desk', 300.0);"));
		REQUIRE_NO_FAIL(*con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'exp pg overlay changes';"));

		// Verify active exp branch sees all local overlay mutations + untouched PG lamp row
		auto exp_res = con.Query("SELECT id, name, price, tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*exp_res);
		REQUIRE(CHECK_COLUMN(exp_res, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(exp_res, 1, {"book", "lamp", "desk"}));
		REQUIRE(CHECK_COLUMN(exp_res, 2, {80.0, 50.0, 300.0}));
		REQUIRE(CHECK_COLUMN(exp_res, 3, {"sale", "sale", "sale"}));

		// Verify AT (BRANCH => 'main') sees original untouched PG state
		auto main_at_res = con.Query("SELECT id, name, price FROM products AT (BRANCH => 'main') ORDER BY id;");
		REQUIRE_NO_FAIL(*main_at_res);
		REQUIRE(CHECK_COLUMN(main_at_res, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(main_at_res, 1, {"book", "pen", "lamp"}));
		REQUIRE(CHECK_COLUMN(main_at_res, 2, {100.0, 10.0, 50.0}));

		// Cross-branch JOIN directly comparing main vs exp over live PG!
		auto diff_join = con.Query("SELECT a.id, a.price, b.price "
		                           "FROM products a AT (BRANCH => 'main') "
		                           "JOIN products b AT (BRANCH => 'exp') USING (id) "
		                           "WHERE a.price <> b.price ORDER BY a.id;");
		REQUIRE_NO_FAIL(*diff_join);
		REQUIRE(CHECK_COLUMN(diff_join, 0, {1}));
		REQUIRE(CHECK_COLUMN(diff_join, 1, {100.0}));
		REQUIRE(CHECK_COLUMN(diff_join, 2, {80.0}));

		// 4. Transaction ROLLBACK on overlay DML must revert delta cleanly
		REQUIRE_NO_FAIL(*con.Query("BEGIN TRANSACTION;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 3;"));
		auto mid_tx = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*mid_tx);
		REQUIRE(CHECK_COLUMN(mid_tx, 0, {2}));
		REQUIRE_NO_FAIL(*con.Query("ROLLBACK;"));
		auto post_rb = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*post_rb);
		REQUIRE(CHECK_COLUMN(post_rb, 0, {3}));

		// 5. Keyless table guardrail: SELECT & INSERT allowed, DELETE/UPDATE blocked with clear guidance
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO no_pk_log VALUES ('local_event_2');"));
		auto log_res = con.Query("SELECT msg FROM no_pk_log ORDER BY msg;");
		REQUIRE_NO_FAIL(*log_res);
		REQUIRE(CHECK_COLUMN(log_res, 0, {"local_event_2", "pg_event_1"}));

		auto bad_del = con.Query("DELETE FROM no_pk_log;");
		REQUIRE(bad_del->HasError());
		REQUIRE(StringUtil::Contains(bad_del->GetError(), "FREEZE TABLE"));

		// 6. Verify live PG received ZERO write statements across the entire workflow!
		REQUIRE(mock_pg.GetWriteQueryCount() == 0);

		// 7. FREEZE TABLE products -> materialize into native CoW columnar storage, then shut down PG!
		auto freeze_res = con.Query("FREEZE TABLE products;");
		REQUIRE_NO_FAIL(*freeze_res);
		REQUIRE(CHECK_COLUMN(freeze_res, 1, {3}));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'frozen products';"));
	}

	// Completely shut down Mock PG server to prove frozen table is 100% offline & durable across restart!
	mock_pg.Stop();

	{
		DuckDB db(db_path);
		Connection con(db);

		auto offline_res = con.Query("SELECT id, name, price, tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*offline_res);
		REQUIRE(CHECK_COLUMN(offline_res, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(offline_res, 1, {"book", "lamp", "desk"}));
		REQUIRE(CHECK_COLUMN(offline_res, 2, {80.0, 50.0, 300.0}));
		REQUIRE(CHECK_COLUMN(offline_res, 3, {"sale", "sale", "sale"}));

		// Native DuckDB DML works seamlessly on the frozen table with PG offline
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 75.0 WHERE id = 1;"));
		auto post_upd = con.Query("SELECT price FROM products WHERE id = 1;");
		REQUIRE_NO_FAIL(*post_upd);
		REQUIRE(CHECK_COLUMN(post_upd, 0, {75.0}));
	}

	DeleteDatabase(db_path);
}
