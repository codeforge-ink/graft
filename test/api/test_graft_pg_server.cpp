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

namespace {

static void SendPgStartup(PgSocket &sock) {
	vector<uint8_t> startup;
	PgWireCodec::WriteInt32(startup, 196608);
	PgWireCodec::WriteCString(startup, "user");
	PgWireCodec::WriteCString(startup, "postgres");
	PgWireCodec::WriteCString(startup, "database");
	PgWireCodec::WriteCString(startup, "demo");
	startup.push_back(0);
	sock.SendStartupPacket(startup);
}

static PgMessage DrainUntilReady(PgSocket &sock, vector<PgMessage> &collected) {
	collected.clear();
	while (true) {
		auto m = sock.RecvPgMessage();
		if (m.type == 'Z') {
			return m;
		}
		collected.push_back(std::move(m));
	}
}

static string ParsePgErrorSqlState(const vector<uint8_t> &payload) {
	idx_t pos = 0;
	while (pos < payload.size()) {
		char ft = static_cast<char>(payload[pos++]);
		if (ft == 0) {
			break;
		}
		string val = PgWireCodec::ReadCString(payload, pos);
		if (ft == 'C') {
			return val;
		}
	}
	return "";
}

} // namespace

TEST_CASE("Graft PG Wire Server: auth_token, injection defense, non-executing Describe, max_rows, EmptyQuery, "
          "lossless NUMERIC, and RecvPgMessage cap",
          "[graft_pg_server]") {
	// 1. RecvPgMessage oversized length (0xFFFFFFFF) rejection without OOM.
	{
		PgSocket::EnsureNetworkInitialized();
		uint16_t cap_port = 0;
		intptr_t lfd = TcpSocket::Listen("127.0.0.1", 0, cap_port);
		REQUIRE(cap_port > 0);
		std::thread sender([lfd]() {
			auto peer = TcpSocket::Accept(lfd);
			if (peer.IsValid()) {
				uint8_t bad_hdr[5] = {'Q', 0xFF, 0xFF, 0xFF, 0xFF};
				peer.SendAll(bad_hdr, sizeof(bad_hdr));
				peer.Shutdown();
			}
		});
		PgSocket cli = PgSocket::Connect("127.0.0.1", cap_port);
		REQUIRE_THROWS_AS(cli.RecvPgMessage(), IOException);
		cli.Close();
		sender.join();
		TcpSocket::CloseFd(lfd);
	}

	string db_path = TestCreatePath("test_graft_pg_server_sec.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(
		    *init_con.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR, amount DECIMAL(38, 9));"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO items VALUES "
		                                "(1, 'a', 10.000000000), "
		                                "(2, 'b', 20.000000000), "
		                                "(3, 'c', 30.000000000), "
		                                "(4, 'd', 40.000000000), "
		                                "(5, 'e', 50.000000000);"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed sec items';"));

		GraftServerConfig cfg;
		cfg.listen_host = "127.0.0.1";
		cfg.listen_port = 0;
		cfg.default_branch = "main";
		cfg.auth_token = "pg-secret-token";

		GraftPgWireServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		// 1b. Oversized PG_CANCEL_REQUEST_CODE (msg_len = 0xFFFFFFFF) is cleanly rejected/closed without OOM or crash.
		{
			PgSocket cancel_sock = PgSocket::Connect("127.0.0.1", port);
			vector<uint8_t> bad_cancel;
			PgWireCodec::WriteInt32(bad_cancel, static_cast<int32_t>(0xFFFFFFFFu));
			PgWireCodec::WriteInt32(bad_cancel, 80877102); // PG_CANCEL_REQUEST_CODE
			cancel_sock.SendAll(bad_cancel.data(), bad_cancel.size());
			uint8_t probe = 0;
			REQUIRE(!cancel_sock.TryRecvExact(&probe, 1));
			cancel_sock.Close();
		}

		// 2. auth_token enforcement: wrong password -> 28P01; valid password -> OK.
		{
			PgSocket bad_sock = PgSocket::Connect("127.0.0.1", port);
			SendPgStartup(bad_sock);
			auto auth_req = bad_sock.RecvPgMessage();
			REQUIRE(auth_req.type == 'R');
			idx_t pos = 0;
			REQUIRE(PgWireCodec::ReadInt32(auth_req.payload, pos) == 3); // AuthenticationCleartextPassword

			vector<uint8_t> pw_payload;
			PgWireCodec::WriteCString(pw_payload, "wrong-password");
			bad_sock.SendPgMessage('p', pw_payload);
			auto err_msg = bad_sock.RecvPgMessage();
			REQUIRE(err_msg.type == 'E');
			REQUIRE(ParsePgErrorSqlState(err_msg.payload) == "28P01");
		}
		{
			auto good_params = PgConnectionParams::Parse(
			    StringUtil::Format("postgres://postgres:pg-secret-token@127.0.0.1:%u/demo", port));
			PgClient client(good_params);
			client.Connect();
			auto res = client.Query("SELECT count(*) FROM items;");
			REQUIRE(res.rows.size() == 1);
			REQUIRE(res.rows[0].values[0] == "5");
			client.Close();
		}

		// 3. Connect authenticated raw socket for Extended Query checks.
		PgSocket raw = PgSocket::Connect("127.0.0.1", port);
		SendPgStartup(raw);
		{
			auto auth_req = raw.RecvPgMessage();
			REQUIRE(auth_req.type == 'R');
			vector<uint8_t> pw_payload;
			PgWireCodec::WriteCString(pw_payload, "pg-secret-token");
			raw.SendPgMessage('p', pw_payload);
			vector<PgMessage> boot_msgs;
			DrainUntilReady(raw, boot_msgs);
			bool saw_auth_ok = false;
			for (auto &m : boot_msgs) {
				if (m.type == 'R') {
					idx_t p = 0;
					if (PgWireCodec::ReadInt32(m.payload, p) == 0) {
						saw_auth_ok = true;
					}
				}
			}
			REQUIRE(saw_auth_ok);
		}

		// 3a. SQL injection payload via $1 (INT4 = "1; CREATE TABLE pwned(x INT); --") fails safely.
		{
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "inj_stmt");
			PgWireCodec::WriteCString(parse_p, "SELECT name FROM items WHERE id = $1");
			PgWireCodec::WriteInt16(parse_p, 1);
			PgWireCodec::WriteInt32(parse_p, static_cast<int32_t>(PgOid::INT4));
			raw.SendPgMessage('P', parse_p);

			const string inj_val = "1; CREATE TABLE pwned(x INT); --";
			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "inj_portal");
			PgWireCodec::WriteCString(bind_p, "inj_stmt");
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 1);
			PgWireCodec::WriteInt32(bind_p, NumericCast<int32_t>(inj_val.size()));
			PgWireCodec::WriteBytes(bind_p, inj_val.data(), inj_val.size());
			PgWireCodec::WriteInt16(bind_p, 0);
			raw.SendPgMessage('B', bind_p);

			vector<uint8_t> exec_p;
			PgWireCodec::WriteCString(exec_p, "inj_portal");
			PgWireCodec::WriteInt32(exec_p, 0);
			raw.SendPgMessage('E', exec_p);
			raw.SendPgMessage('S', {});

			vector<PgMessage> msgs;
			DrainUntilReady(raw, msgs);
			bool saw_error = false;
			for (auto &m : msgs) {
				if (m.type == 'E') {
					saw_error = true;
				}
			}
			REQUIRE(saw_error);

			// Verify injected CREATE TABLE pwned was NOT executed.
			Connection check_con(db);
			auto check_res = check_con.Query("SELECT * FROM pwned;");
			REQUIRE(check_res->HasError());
		}

		// 3b. 'D' (Describe Statement & Portal) on INSERT/UPDATE must NOT mutate table before 'E'.
		{
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "upd_stmt");
			PgWireCodec::WriteCString(parse_p, "UPDATE items SET name = $1 WHERE id = $2");
			PgWireCodec::WriteInt16(parse_p, 2);
			PgWireCodec::WriteInt32(parse_p, static_cast<int32_t>(PgOid::TEXT));
			PgWireCodec::WriteInt32(parse_p, static_cast<int32_t>(PgOid::INT4));
			raw.SendPgMessage('P', parse_p);

			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "upd_portal");
			PgWireCodec::WriteCString(bind_p, "upd_stmt");
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 2);
			PgWireCodec::WriteInt32(bind_p, 7);
			PgWireCodec::WriteBytes(bind_p, "updated", 7);
			PgWireCodec::WriteInt32(bind_p, 1);
			PgWireCodec::WriteBytes(bind_p, "1", 1);
			PgWireCodec::WriteInt16(bind_p, 0);
			raw.SendPgMessage('B', bind_p);

			vector<uint8_t> desc_s {'S'};
			PgWireCodec::WriteCString(desc_s, "upd_stmt");
			raw.SendPgMessage('D', desc_s);

			vector<uint8_t> desc_p {'P'};
			PgWireCodec::WriteCString(desc_p, "upd_portal");
			raw.SendPgMessage('D', desc_p);
			raw.SendPgMessage('S', {});

			vector<PgMessage> desc_msgs;
			DrainUntilReady(raw, desc_msgs);
			int nodata_cnt = 0;
			bool saw_param_desc = false;
			for (auto &m : desc_msgs) {
				REQUIRE(m.type != 'E');
				if (m.type == 't') {
					saw_param_desc = true;
				} else if (m.type == 'n') {
					nodata_cnt++;
				}
			}
			REQUIRE(saw_param_desc);
			REQUIRE(nodata_cnt == 2);

			// Before Execute: row id=1 must STILL have name == 'a'!
			Connection check_con(db);
			auto before = check_con.Query("SELECT name FROM items WHERE id = 1;");
			REQUIRE_NO_FAIL(*before);
			REQUIRE(before->Collection().GetValue(0, 0).ToString() == "a");

			// Now send Execute ('E') -> mutation takes place!
			vector<uint8_t> exec_p;
			PgWireCodec::WriteCString(exec_p, "upd_portal");
			PgWireCodec::WriteInt32(exec_p, 0);
			raw.SendPgMessage('E', exec_p);
			raw.SendPgMessage('S', {});

			vector<PgMessage> exec_msgs;
			DrainUntilReady(raw, exec_msgs);
			bool saw_cmd_complete = false;
			for (auto &m : exec_msgs) {
				REQUIRE(m.type != 'E');
				if (m.type == 'C') {
					saw_cmd_complete = true;
				}
			}
			REQUIRE(saw_cmd_complete);
			auto after = check_con.Query("SELECT name FROM items WHERE id = 1;");
			REQUIRE_NO_FAIL(*after);
			REQUIRE(after->Collection().GetValue(0, 0).ToString() == "updated");
		}

		// 3c. 'E' max_rows streaming + 's' (PortalSuspended).
		{
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "stream_stmt");
			PgWireCodec::WriteCString(parse_p, "SELECT id FROM items ORDER BY id");
			PgWireCodec::WriteInt16(parse_p, 0);
			raw.SendPgMessage('P', parse_p);

			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "stream_portal");
			PgWireCodec::WriteCString(bind_p, "stream_stmt");
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 0);
			raw.SendPgMessage('B', bind_p);

			auto run_exec_batch = [&](int32_t max_rows, vector<string> &out_vals, bool &out_suspended,
			                          string &out_complete_tag) {
				out_vals.clear();
				out_suspended = false;
				out_complete_tag.clear();
				vector<uint8_t> exec_p;
				PgWireCodec::WriteCString(exec_p, "stream_portal");
				PgWireCodec::WriteInt32(exec_p, max_rows);
				raw.SendPgMessage('E', exec_p);
				raw.SendPgMessage('S', {});
				vector<PgMessage> msgs;
				DrainUntilReady(raw, msgs);
				for (auto &m : msgs) {
					REQUIRE(m.type != 'E');
					if (m.type == 'D') {
						idx_t p = 0;
						REQUIRE(PgWireCodec::ReadInt16(m.payload, p) == 1);
						int32_t l = PgWireCodec::ReadInt32(m.payload, p);
						out_vals.push_back(PgWireCodec::ReadBytesAsString(m.payload, p, static_cast<idx_t>(l)));
					} else if (m.type == 's') {
						out_suspended = true;
					} else if (m.type == 'C') {
						idx_t p = 0;
						out_complete_tag = PgWireCodec::ReadCString(m.payload, p);
					}
				}
			};

			vector<string> vals;
			bool suspended = false;
			string tag;
			// Batch 1: 2 rows + PortalSuspended
			run_exec_batch(2, vals, suspended, tag);
			REQUIRE(vals == vector<string> {"1", "2"});
			REQUIRE(suspended);
			REQUIRE(tag.empty());

			// Batch 2: 2 rows + PortalSuspended
			run_exec_batch(2, vals, suspended, tag);
			REQUIRE(vals == vector<string> {"3", "4"});
			REQUIRE(suspended);
			REQUIRE(tag.empty());

			// Batch 3: remaining 1 row + CommandComplete
			run_exec_batch(2, vals, suspended, tag);
			REQUIRE(vals == vector<string> {"5"});
			REQUIRE(!suspended);
			REQUIRE(tag == "SELECT 5");
		}

		// 3d. EmptyQueryResponse ('I') on empty / semicolon query.
		{
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "empty_stmt");
			PgWireCodec::WriteCString(parse_p, "  ;  ");
			PgWireCodec::WriteInt16(parse_p, 0);
			raw.SendPgMessage('P', parse_p);

			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "empty_portal");
			PgWireCodec::WriteCString(bind_p, "empty_stmt");
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 0);
			raw.SendPgMessage('B', bind_p);

			vector<uint8_t> exec_p;
			PgWireCodec::WriteCString(exec_p, "empty_portal");
			PgWireCodec::WriteInt32(exec_p, 0);
			raw.SendPgMessage('E', exec_p);
			raw.SendPgMessage('S', {});

			vector<PgMessage> msgs;
			DrainUntilReady(raw, msgs);
			bool saw_empty_resp = false;
			for (auto &m : msgs) {
				REQUIRE(m.type != 'E');
				if (m.type == 'I') {
					saw_empty_resp = true;
				}
			}
			REQUIRE(saw_empty_resp);
		}

		// 3e. Lossless NUMERIC binding (arbitrary decimal precision preserved without float truncation).
		{
			const string exact_num = "12345678901234567890123456789.123456789";
			vector<uint8_t> parse_p;
			PgWireCodec::WriteCString(parse_p, "num_stmt");
			PgWireCodec::WriteCString(parse_p,
			                          "INSERT INTO items VALUES (99, 'exact_num', $1) RETURNING amount::VARCHAR");
			PgWireCodec::WriteInt16(parse_p, 1);
			PgWireCodec::WriteInt32(parse_p, static_cast<int32_t>(PgOid::NUMERIC));
			raw.SendPgMessage('P', parse_p);

			vector<uint8_t> bind_p;
			PgWireCodec::WriteCString(bind_p, "num_portal");
			PgWireCodec::WriteCString(bind_p, "num_stmt");
			PgWireCodec::WriteInt16(bind_p, 0);
			PgWireCodec::WriteInt16(bind_p, 1);
			PgWireCodec::WriteInt32(bind_p, NumericCast<int32_t>(exact_num.size()));
			PgWireCodec::WriteBytes(bind_p, exact_num.data(), exact_num.size());
			PgWireCodec::WriteInt16(bind_p, 0);
			raw.SendPgMessage('B', bind_p);

			vector<uint8_t> exec_p;
			PgWireCodec::WriteCString(exec_p, "num_portal");
			PgWireCodec::WriteInt32(exec_p, 0);
			raw.SendPgMessage('E', exec_p);
			raw.SendPgMessage('S', {});

			vector<PgMessage> msgs;
			DrainUntilReady(raw, msgs);
			string got_num;
			for (auto &m : msgs) {
				REQUIRE(m.type != 'E');
				if (m.type == 'D') {
					idx_t p = 0;
					REQUIRE(PgWireCodec::ReadInt16(m.payload, p) == 1);
					int32_t l = PgWireCodec::ReadInt32(m.payload, p);
					got_num = PgWireCodec::ReadBytesAsString(m.payload, p, static_cast<idx_t>(l));
				}
			}
			REQUIRE(got_num == exact_num);
		}

		raw.SendPgMessage('X', {});
		raw.Close();
		server.Stop();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
