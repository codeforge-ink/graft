#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/pg_wire/pg_client.hpp"
#include "duckdb/branch/server/pg_wire_server.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

TEST_CASE("M4: Graft PG Wire v3 Server multi-session branch isolation", "[graft_pg_server]") {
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

		// 2. Connect client 2 directly onto branch 'exp_price' and verify isolated view.
		auto params_exp = PgConnectionParams::Parse(StringUtil::Format("postgres://postgres@127.0.0.1:%u/demo", port));
		PgClient client_exp(params_exp);
		client_exp.Connect();
		client_exp.Query("USE BRANCH exp_price;");

		auto exp_rows = client_exp.Query("SELECT id, price FROM items ORDER BY id;");
		REQUIRE(exp_rows.rows.size() == 2);
		REQUIRE(exp_rows.rows[0].values[1] == "22.5");

		// 3. Re-query client 1 — server automatically keeps client 1 pinned to 'main'!
		auto main_again = client_main.Query("SELECT id, price FROM items ORDER BY id;");
		REQUIRE(main_again.rows.size() == 2);
		REQUIRE(main_again.rows[0].values[1] == "15.0");

		// 4. Query DIFF() over PG Wire v3!
		auto diff_rows = client_main.Query("SELECT diff_type, pk_key FROM DIFF('main', 'exp_price', 'items');");
		REQUIRE(diff_rows.rows.size() == 1);
		REQUIRE(diff_rows.rows[0].values[0] == "MODIFIED");

		client_main.Close();
		client_exp.Close();
		server.Stop();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
