#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/pg_wire/pg_client.hpp"
#include "duckdb/branch/server/pg_wire_server.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

#include <chrono>

using namespace duckdb;

TEST_CASE("M4: Graft PG Wire v3 Server multi-session branch isolation, startup branch, and Extended Query",
          "[graft_pg_server]") {
	string db_path = TestCreatePath("test_graft_pg_server.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO items VALUES (1, 'coffee', 15.0), (2, 'tea', 10.0);"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed items';"));
		REQUIRE_NO_FAIL(*init_con.Query("CREATE BRANCH exp_price;"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH exp_price;"));
		REQUIRE_NO_FAIL(*init_con.Query("UPDATE items SET price = 22.5 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'raise coffee price';"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH main;"));

		GraftServerConfig cfg;
		cfg.listen_host = "127.0.0.1";
		cfg.listen_port = 0; // ephemeral port
		cfg.default_branch = "main";

		GraftPgWireServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		// 1. Connect client 1 on default branch ('main') via real PG Wire v3 client.
		auto params_main = PgConnectionParams::Parse(StringUtil::Format("postgres://postgres@127.0.0.1:%u/demo", port));
		PgClient client_main(params_main);
		client_main.Connect();

		auto ver_res = client_main.Query("SELECT version();");
		REQUIRE(ver_res.rows.size() == 1);
		REQUIRE(StringUtil::Contains(ver_res.rows[0].values[0], "Graft 0.1"));

		auto main_rows = client_main.Query("SELECT id, price FROM items ORDER BY id;");
		REQUIRE(main_rows.rows.size() == 2);
		REQUIRE(main_rows.rows[0].values[1] == "15.0");
		REQUIRE(main_rows.rows[1].values[1] == "10.0");

		// 2. Connect client 2 using SSLRequest + StartupMessage options="-c branch=exp_price" + Extended Query ($1).
		{
			PgSocket raw = PgSocket::Connect("127.0.0.1", port);

			// Send SSLRequest (len=8, code=80877103) and expect single byte 'N'.
			vector<uint8_t> ssl_req;
			PgWireCodec::WriteInt32(ssl_req, 80877103);
			raw.SendStartupPacket(ssl_req);
			uint8_t ssl_reply = 0;
			raw.RecvExact(&ssl_reply, 1);
			REQUIRE(ssl_reply == 'N');

			// Send StartupMessage selecting branch=exp_price directly (PG Wire v3.0 = 196608).
			vector<uint8_t> startup;
			PgWireCodec::WriteInt32(startup, 196608);
			PgWireCodec::WriteCString(startup, "user");
			PgWireCodec::WriteCString(startup, "postgres");
			PgWireCodec::WriteCString(startup, "database");
			PgWireCodec::WriteCString(startup, "demo");
			PgWireCodec::WriteCString(startup, "options");
			PgWireCodec::WriteCString(startup, "-c branch=exp_price");
			startup.push_back(0);
			raw.SendStartupPacket(startup);

			// Wait for ReadyForQuery ('Z').
			while (true) {
				auto m = raw.RecvPgMessage();
				REQUIRE(m.type != 'E');
				if (m.type == 'Z') {
					break;
				}
			}

			// Send Extended Query: Parse -> Bind ($1 = 1, INT4) -> Describe('P') -> Execute -> Sync.
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "s1");
			PgWireCodec::WriteCString(parse_p, "SELECT name, price FROM items WHERE id = $1");
			PgWireCodec::WriteInt16(parse_p, 1);
			PgWireCodec::WriteInt32(parse_p, static_cast<int32_t>(PgOid::INT4));
			raw.SendPgMessage('P', parse_p);

			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "p1");
			PgWireCodec::WriteCString(bind_p, "s1");
			PgWireCodec::WriteInt16(bind_p, 0); // default text param formats
			PgWireCodec::WriteInt16(bind_p, 1); // 1 param
			PgWireCodec::WriteInt32(bind_p, 1); // len("1")
			PgWireCodec::WriteBytes(bind_p, "1", 1);
			PgWireCodec::WriteInt16(bind_p, 0); // default text result formats
			raw.SendPgMessage('B', bind_p);

			vector<uint8_t> desc_p;
			desc_p.push_back('P');
			PgWireCodec::WriteCString(desc_p, "p1");
			raw.SendPgMessage('D', desc_p);

			vector<uint8_t> exec_p;
			PgWireCodec::WriteCString(exec_p, "p1");
			PgWireCodec::WriteInt32(exec_p, 0);
			raw.SendPgMessage('E', exec_p);

			raw.SendPgMessage('S', {});

			bool saw_parse = false;
			bool saw_bind = false;
			bool saw_row_desc = false;
			string got_name;
			string got_price;
			while (true) {
				auto m = raw.RecvPgMessage();
				REQUIRE(m.type != 'E');
				if (m.type == '1') {
					saw_parse = true;
				} else if (m.type == '2') {
					saw_bind = true;
				} else if (m.type == 'T') {
					saw_row_desc = true;
				} else if (m.type == 'D') {
					idx_t pos = 0;
					auto ncols = PgWireCodec::ReadInt16(m.payload, pos);
					REQUIRE(ncols == 2);
					auto l0 = PgWireCodec::ReadInt32(m.payload, pos);
					got_name = PgWireCodec::ReadBytesAsString(m.payload, pos, static_cast<idx_t>(l0));
					auto l1 = PgWireCodec::ReadInt32(m.payload, pos);
					got_price = PgWireCodec::ReadBytesAsString(m.payload, pos, static_cast<idx_t>(l1));
				} else if (m.type == 'Z') {
					break;
				}
			}
			REQUIRE(saw_parse);
			REQUIRE(saw_bind);
			REQUIRE(saw_row_desc);
			REQUIRE(got_name == "coffee");
			REQUIRE(got_price == "22.5");

			raw.SendPgMessage('X', {});
		}

		// 3. Re-query client 1 — server automatically keeps client 1 pinned to 'main'!
		auto main_again = client_main.Query("SELECT id, price FROM items ORDER BY id;");
		REQUIRE(main_again.rows.size() == 2);
		REQUIRE(main_again.rows[0].values[1] == "15.0");

		// 4. Query DIFF() over PG Wire v3!
		auto diff_rows = client_main.Query("SELECT diff_type, pk_key FROM DIFF('main', 'exp_price', 'items');");
		REQUIRE(diff_rows.rows.size() == 1);
		REQUIRE(diff_rows.rows[0].values[0] == "MODIFIED");

		// 5. INSERT ... RETURNING produces rows rather than affected_rows only.
		auto ret_rows = client_main.Query("INSERT INTO items VALUES (3, 'cookie', 5.0) RETURNING id, name;");
		REQUIRE(ret_rows.rows.size() == 1);
		REQUIRE(ret_rows.rows[0].values[0] == "3");
		REQUIRE(ret_rows.rows[0].values[1] == "cookie");

		// 6. Stop() returns promptly even while an idle client socket remains connected.
		auto stop_start = std::chrono::steady_clock::now();
		server.Stop();
		auto stop_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stop_start)
		        .count();
		REQUIRE(stop_ms < 2000);
		client_main.Close();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
