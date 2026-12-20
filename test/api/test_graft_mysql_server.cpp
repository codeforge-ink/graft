#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/mysql_wire/mysql_client.hpp"
#include "duckdb/branch/server/mysql_wire_server.hpp"
#include "duckdb/common/string_util.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <cstring>

using namespace duckdb;

namespace {

static constexpr uint8_t CMD_STMT_SEND_LONG_DATA = 0x18;
static constexpr uint8_t CMD_SET_OPTION = 0x1B;
static constexpr uint8_t CMD_RESET_CONNECTION = 0x1F;

//! Helper performing raw MySQL HandshakeV10 + HandshakeResponse41 with custom capabilities, db, and connect_attrs.
MysqlSocket ConnectRawMysqlClient(uint16_t port, const string &database, bool use_deprecate_eof,
                                  const vector<pair<string, string>> &connect_attrs = {},
                                  bool enable_multi_statements = false) {
	MysqlSocket sock = MysqlSocket::Connect("127.0.0.1", port);
	uint8_t seq = 0;
	auto greeting = sock.RecvMysqlPacket(seq);
	REQUIRE(!greeting.empty());
	REQUIRE(greeting[0] == 0x0A);

	uint32_t cli_caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS |
	                    MysqlCap::SECURE_CONNECTION | MysqlCap::PLUGIN_AUTH | MysqlCap::MULTI_RESULTS;
	if (!database.empty()) {
		cli_caps |= MysqlCap::CONNECT_WITH_DB;
	}
	if (use_deprecate_eof) {
		cli_caps |= MysqlCap::DEPRECATE_EOF;
	}
	if (!connect_attrs.empty()) {
		cli_caps |= MysqlCap::CONNECT_ATTRS;
	}
	if (enable_multi_statements) {
		cli_caps |= MysqlCap::MULTI_STATEMENTS;
	}

	vector<uint8_t> resp;
	MysqlWireCodec::WriteUInt32LE(resp, cli_caps);
	MysqlWireCodec::WriteUInt32LE(resp, 0x01000000);
	MysqlWireCodec::WriteUInt8(resp, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
	for (idx_t i = 0; i < 23; i++) {
		resp.push_back(0);
	}
	MysqlWireCodec::WriteNulString(resp, "root");
	MysqlWireCodec::WriteUInt8(resp, 0); // empty auth response
	if (!database.empty()) {
		MysqlWireCodec::WriteNulString(resp, database);
	}
	MysqlWireCodec::WriteNulString(resp, "mysql_native_password");
	if (!connect_attrs.empty()) {
		vector<uint8_t> attr_buf;
		for (auto &kv : connect_attrs) {
			MysqlWireCodec::WriteLenEncString(attr_buf, kv.first);
			MysqlWireCodec::WriteLenEncString(attr_buf, kv.second);
		}
		MysqlWireCodec::WriteLenEncInt(resp, attr_buf.size());
		MysqlWireCodec::WriteBytes(resp, attr_buf.data(), attr_buf.size());
	}

	uint8_t send_seq = static_cast<uint8_t>(seq + 1);
	sock.SendMysqlPacket(resp, send_seq);

	auto auth_ok = sock.RecvMysqlPacket(seq);
	REQUIRE(!auth_ok.empty());
	REQUIRE(auth_ok[0] == 0x00);
	return sock;
}

uint16_t ParseOkStatusFlags(const vector<uint8_t> &pkt, uint64_t &out_affected) {
	REQUIRE(!pkt.empty());
	REQUIRE((pkt[0] == 0x00 || pkt[0] == 0xFE));
	idx_t pos = 1;
	out_affected = MysqlWireCodec::ReadLenEncInt(pkt, pos);
	(void)MysqlWireCodec::ReadLenEncInt(pkt, pos); // last_insert_id
	return MysqlWireCodec::ReadUInt16LE(pkt, pos);
}

uint16_t ParseErrCode(const vector<uint8_t> &pkt) {
	REQUIRE(pkt.size() >= 3);
	REQUIRE(pkt[0] == 0xFF);
	idx_t pos = 1;
	return MysqlWireCodec::ReadUInt16LE(pkt, pos);
}

struct PreparedStmtMeta {
	uint32_t stmt_id = 0;
	uint16_t num_cols = 0;
	uint16_t num_params = 0;
	vector<MysqlColumnDef41> param_defs;
	vector<MysqlColumnDef41> col_defs;
};

PreparedStmtMeta PrepareRawStmt(MysqlSocket &raw, const string &sql, bool deprecate_eof) {
	vector<uint8_t> prep_pkt;
	prep_pkt.push_back(MysqlCmd::STMT_PREPARE);
	MysqlWireCodec::WriteBytes(prep_pkt, sql.data(), sql.size());
	uint8_t seq = 0;
	raw.SendMysqlPacket(prep_pkt, seq);

	uint8_t srv_seq = 0;
	auto prep_ok = raw.RecvMysqlPacket(srv_seq);
	REQUIRE(prep_ok.size() >= 12);
	REQUIRE(prep_ok[0] == 0x00);

	PreparedStmtMeta meta;
	idx_t pos = 1;
	meta.stmt_id = MysqlWireCodec::ReadUInt32LE(prep_ok, pos);
	meta.num_cols = MysqlWireCodec::ReadUInt16LE(prep_ok, pos);
	meta.num_params = MysqlWireCodec::ReadUInt16LE(prep_ok, pos);

	for (uint16_t i = 0; i < meta.num_params; i++) {
		meta.param_defs.push_back(MysqlWireCodec::ParseColumnDef41(raw.RecvMysqlPacket(srv_seq)));
	}
	if (meta.num_params > 0 && !deprecate_eof) {
		REQUIRE(MysqlWireCodec::IsEofPacket(raw.RecvMysqlPacket(srv_seq)));
	}
	for (uint16_t c = 0; c < meta.num_cols; c++) {
		meta.col_defs.push_back(MysqlWireCodec::ParseColumnDef41(raw.RecvMysqlPacket(srv_seq)));
	}
	if (meta.num_cols > 0 && !deprecate_eof) {
		REQUIRE(MysqlWireCodec::IsEofPacket(raw.RecvMysqlPacket(srv_seq)));
	}
	return meta;
}

} // namespace

TEST_CASE("Graft MySQL 8.0 Wire v10 Server: compat queries, db/branch routing, isolation, and Binary Prepared Stmts",
          "[graft_mysql_server]") {
	string db_path = TestCreatePath("test_graft_mysql_server.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(
		    *init_con.Query("INSERT INTO items VALUES (1, 'coffee', 15.0), (2, 'tea', 10.0), (3, 'cake', 25.0);"));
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

		GraftMysqlWireServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		// 1. Connect client 1 on default branch ('main') via MysqlClient and test MySQL 8.0 compat queries + dialect
		// rewrite.
		auto params_main = UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root@127.0.0.1:%u/demo", port));
		MysqlClient client_main(params_main);
		client_main.Connect();
		REQUIRE(client_main.Ping());
		REQUIRE(StringUtil::Contains(client_main.GetServerVersion(), "8.0.36-Graft"));

		auto ver = client_main.Query("SELECT VERSION();");
		REQUIRE(ver.rows.size() == 1);
		REQUIRE(StringUtil::Contains(ver.rows[0].values[0], "8.0.36-Graft"));

		// mysql CLI & JDBC Connector/J startup probes!
		auto vc = client_main.Query("SELECT @@version_comment LIMIT 1");
		REQUIRE(vc.rows.size() == 1);
		REQUIRE(StringUtil::Contains(vc.rows[0].values[0], "Graft"));

		auto multi_sys =
		    client_main.Query("/* mysql-connector-j-8.0 */ SELECT @@session.auto_increment_increment AS aii, "
		                      "@@transaction_isolation AS iso, @@graft_branch AS br");
		REQUIRE(multi_sys.rows.size() == 1);
		REQUIRE(multi_sys.columns.size() == 3);
		REQUIRE(multi_sys.columns[1].name == "iso");
		REQUIRE(multi_sys.rows[0].values[0] == "1");
		REQUIRE(multi_sys.rows[0].values[1] == "REPEATABLE-READ");
		REQUIRE(multi_sys.rows[0].values[2] == "main");

		auto cur_db = client_main.Query("SELECT DATABASE();");
		REQUIRE(cur_db.rows[0].values[0] == "demo");

		auto show_tbls = client_main.Query("SHOW FULL TABLES;");
		REQUIRE(show_tbls.rows.size() == 1);
		REQUIRE(show_tbls.rows[0].values[0] == "items");
		REQUIRE(show_tbls.rows[0].values[1] == "BASE TABLE");

		auto show_like = client_main.Query("SHOW TABLES LIKE 'it%';");
		REQUIRE(show_like.rows.size() == 1);
		REQUIRE(show_like.rows[0].values[0] == "items");
		auto show_like_none = client_main.Query("SHOW TABLES LIKE 'nope%';");
		REQUIRE(show_like_none.rows.empty());

		// SHOW VARIABLES LIKE uses real SQL pattern matching (% and _).
		auto vars_tx = client_main.Query("SHOW VARIABLES LIKE 'tx_%';");
		REQUIRE(vars_tx.rows.size() == 2);
		auto vars_partial = client_main.Query("SHOW VARIABLES LIKE 'tx_isolatio';");
		REQUIRE(vars_partial.rows.empty());
		auto vars_single_char = client_main.Query("SHOW VARIABLES LIKE 'tx_isolatio_';");
		REQUIRE(vars_single_char.rows.size() == 1);

		// DESCRIBE SELECT ... passes through to DuckDB rather than being treated as table name "SELECT".
		auto desc_sel = client_main.Query("DESCRIBE SELECT `id`, `name` FROM `items`;");
		REQUIRE(desc_sel.rows.size() == 2);

		// PEP 249 / PyMySQL autocommit=0 lifecycle: implicit TX on DML -> ROLLBACK -> bare COMMIT no-op!
		REQUIRE(client_main.Query("SET sql_mode = 'STRICT_TRANS_TABLES', autocommit = 0;").command_tag == "OK");
		REQUIRE(client_main.Query("SELECT @@autocommit;").rows[0].values[0] == "0");
		REQUIRE(client_main.Query("UPDATE `items` SET `price` = 999.0 WHERE `id` = 2;").affected_rows == 1);
		REQUIRE(client_main.Query("SELECT `price` FROM `items` WHERE `id` = 2;").rows[0].values[0] == "999.0");
		REQUIRE(client_main.Query("ROLLBACK;").command_tag == "OK");
		REQUIRE(client_main.Query("SELECT `price` FROM `items` WHERE `id` = 2;").rows[0].values[0] == "10.0");
		REQUIRE(client_main.Query("COMMIT;").command_tag == "OK"); // bare COMMIT with no active TX must succeed
		REQUIRE(client_main.Query("SET autocommit = 1;").command_tag == "OK");

		// Unknown / user-variable SET must NOT be silently swallowed as fake OK.
		REQUIRE_THROWS(client_main.Query("SET @foo = 1;"));
		// Session stays alive after error!
		REQUIRE(client_main.Query("SELECT 1;").rows[0].values[0] == "1");

		auto show_cols = client_main.Query("SHOW COLUMNS FROM `items`;");
		REQUIRE(show_cols.rows.size() == 3);
		REQUIRE(show_cols.rows[0].values[0] == "id");

		// MySQL SET NAMES / backtick identifiers / LIMIT offset, count rewrite!
		REQUIRE(client_main.Query("SET NAMES utf8mb4;").command_tag == "OK");
		auto lim_res = client_main.Query("SELECT `id`, `name`, `price` FROM `items` ORDER BY `id` LIMIT 1, 2;");
		REQUIRE(lim_res.rows.size() == 2);
		REQUIRE(lim_res.rows[0].values[0] == "2");
		REQUIRE(lim_res.rows[1].values[0] == "3");

		// 2. Connect client 2 pinned to 'exp_price' via Dolt-style "demo/exp_price" database routing!
		auto params_exp =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root@127.0.0.1:%u/demo%%2Fexp_price", port));
		MysqlClient client_exp(params_exp);
		client_exp.Connect();

		auto exp_br = client_exp.Query("SELECT @@graft_branch;");
		REQUIRE(exp_br.rows[0].values[0] == "exp_price");
		auto exp_price_res = client_exp.Query("SELECT `price` FROM `items` WHERE `id` = 1;");
		REQUIRE(exp_price_res.rows[0].values[0] == "22.5");

		// Verify client 1 is STILL pinned to 'main' (interleaved multi-session isolation)!
		auto main_price_res = client_main.Query("SELECT `price` FROM `items` WHERE `id` = 1;");
		REQUIRE(main_price_res.rows[0].values[0] == "15.0");

		// 3. Connect client 3 pinned to 'exp_price' via "demo@exp_price" routing!
		auto params_at =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root@127.0.0.1:%u/demo%%40exp_price", port));
		MysqlClient client_at(params_at);
		client_at.Connect();
		REQUIRE(client_at.Query("SELECT price FROM items WHERE id = 1;").rows[0].values[0] == "22.5");
		client_at.Close();

		// 4. Connect raw client with CLIENT_CONNECT_ATTRS (branch=exp_price) + CLIENT_DEPRECATE_EOF
		//    and test MySQL Binary Protocol Prepared Statements (COM_STMT_PREPARE / COM_STMT_EXECUTE / COM_STMT_CLOSE)!
		{
			auto raw = ConnectRawMysqlClient(port, "demo", /*use_deprecate_eof=*/true, {{"branch", "exp_price"}});

			// 4a. COM_STMT_PREPARE: SELECT `name`, `price` FROM `items` WHERE `id` = ?
			auto meta = PrepareRawStmt(raw, "SELECT `name`, `price` FROM `items` WHERE `id` = ?", true);
			REQUIRE(meta.stmt_id == 1);
			REQUIRE(meta.num_cols == 2);
			REQUIRE(meta.num_params == 1);
			REQUIRE(meta.col_defs.size() == 2);
			REQUIRE(meta.col_defs[0].name == "name");
			REQUIRE(meta.col_defs[1].name == "price");
			REQUIRE(meta.col_defs[1].field_type == MysqlFieldType::DOUBLE);

			// 4b. COM_STMT_EXECUTE with binary INT4 param = 1
			vector<uint8_t> exec_pkt;
			exec_pkt.push_back(MysqlCmd::STMT_EXECUTE);
			MysqlWireCodec::WriteUInt32LE(exec_pkt, meta.stmt_id);
			MysqlWireCodec::WriteUInt8(exec_pkt, 0);    // flags
			MysqlWireCodec::WriteUInt32LE(exec_pkt, 1); // iteration_count
			MysqlWireCodec::WriteUInt8(exec_pkt, 0x00); // null bitmap (not null)
			MysqlWireCodec::WriteUInt8(exec_pkt, 1);    // new_params_bind_flag = 1
			MysqlWireCodec::WriteUInt8(exec_pkt, MysqlFieldType::LONG);
			MysqlWireCodec::WriteUInt8(exec_pkt, 0x00); // signed
			MysqlWireCodec::WriteUInt32LE(exec_pkt, 1); // id = 1
			uint8_t seq = 0;
			raw.SendMysqlPacket(exec_pkt, seq);

			// Receive Binary Resultset: col_count (2) -> 2 ColumnDef41 -> Binary Row -> OK-EOF (0xFE)
			uint8_t srv_seq = 0;
			auto cnt_pkt = raw.RecvMysqlPacket(srv_seq);
			idx_t cp = 0;
			REQUIRE(MysqlWireCodec::ReadLenEncInt(cnt_pkt, cp) == 2);
			auto c0 = MysqlWireCodec::ParseColumnDef41(raw.RecvMysqlPacket(srv_seq));
			auto c1 = MysqlWireCodec::ParseColumnDef41(raw.RecvMysqlPacket(srv_seq));
			REQUIRE(c0.name == "name");
			REQUIRE(c1.name == "price");
			REQUIRE(c1.field_type == MysqlFieldType::DOUBLE);

			auto bin_row = raw.RecvMysqlPacket(srv_seq);
			REQUIRE(!bin_row.empty());
			REQUIRE(bin_row[0] == 0x00); // Binary row header
			idx_t rp = 1;
			uint8_t null_bitmap = MysqlWireCodec::ReadUInt8(bin_row, rp);
			REQUIRE(null_bitmap == 0);
			string got_name = MysqlWireCodec::ReadLenEncString(bin_row, rp);
			uint64_t dbl_bits = MysqlWireCodec::ReadUInt64LE(bin_row, rp);
			double got_price = 0.0;
			memcpy(&got_price, &dbl_bits, sizeof(got_price));
			REQUIRE(got_name == "coffee");
			REQUIRE(got_price == Approx(22.5));

			auto end_pkt = raw.RecvMysqlPacket(srv_seq);
			REQUIRE(!end_pkt.empty());
			REQUIRE(end_pkt[0] == 0xFE);

			// 4c. COM_STMT_CLOSE (no response)
			vector<uint8_t> close_pkt;
			close_pkt.push_back(MysqlCmd::STMT_CLOSE);
			MysqlWireCodec::WriteUInt32LE(close_pkt, meta.stmt_id);
			seq = 0;
			raw.SendMysqlPacket(close_pkt, seq);

			// 4d. COM_INIT_DB switching dynamically to "demo/main" -> verify branch is now 'main'!
			vector<uint8_t> init_db_pkt;
			init_db_pkt.push_back(MysqlCmd::INIT_DB);
			string target_db = "demo/main";
			MysqlWireCodec::WriteBytes(init_db_pkt, target_db.data(), target_db.size());
			seq = 0;
			raw.SendMysqlPacket(init_db_pkt, seq);
			auto init_ok = raw.RecvMysqlPacket(srv_seq);
			REQUIRE(init_ok[0] == 0x00);

			vector<uint8_t> q_pkt;
			q_pkt.push_back(MysqlCmd::QUERY);
			string q_sql = "SELECT @@graft_branch";
			MysqlWireCodec::WriteBytes(q_pkt, q_sql.data(), q_sql.size());
			seq = 0;
			raw.SendMysqlPacket(q_pkt, seq);
			(void)raw.RecvMysqlPacket(srv_seq); // col count
			(void)raw.RecvMysqlPacket(srv_seq); // col def
			auto br_row = raw.RecvMysqlPacket(srv_seq);
			idx_t bp = 0;
			REQUIRE(MysqlWireCodec::ReadLenEncString(br_row, bp) == "main");
			(void)raw.RecvMysqlPacket(srv_seq); // ok-eof

			seq = 0;
			raw.SendMysqlPacket({MysqlCmd::QUIT}, seq);
		}

		// 5. DIFF() works directly over MySQL Wire v10!
		auto diff_rows = client_main.Query("SELECT diff_type, pk_key FROM DIFF('main', 'exp_price', 'items');");
		REQUIRE(diff_rows.rows.size() == 1);
		REQUIRE(diff_rows.rows[0].values[0] == "MODIFIED");
		REQUIRE(diff_rows.rows[0].values[1] == "[\"1\"]");

		// 6. USE `demo/exp_price` SQL statement switches branch dynamically!
		REQUIRE(client_main.Query("USE `demo/exp_price`;").command_tag == "OK");
		REQUIRE(client_main.Query("SELECT price FROM items WHERE id = 1;").rows[0].values[0] == "22.5");

		client_exp.Close();
		client_main.Close();
		server.Stop();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}

TEST_CASE("Graft MySQL Wire Server: security, prepared metadata, SEND_LONG_DATA, multi-stmt, RETURNING, and Stop()",
          "[graft_mysql_server]") {
	string db_path = TestCreatePath("test_graft_mysql_server_hardening.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO items VALUES (1, 'coffee', 15.0);"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed items';"));

		GraftServerConfig cfg;
		cfg.listen_host = "127.0.0.1";
		cfg.listen_port = 0;
		cfg.default_branch = "main";

		GraftMysqlWireServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		auto params = UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root@127.0.0.1:%u/demo", port));
		MysqlClient client(params);
		client.Connect();

		// 1. Prepared statement SQL injection & backslash corruption defense + PREPARE error/metadata checks.
		{
			auto raw = ConnectRawMysqlClient(port, "demo", /*use_deprecate_eof=*/true);
			uint8_t seq = 0;
			uint8_t srv_seq = 0;

			// 1a. COM_STMT_PREPARE on invalid SQL returns ERR immediately and keeps session alive.
			{
				vector<uint8_t> bad_prep;
				bad_prep.push_back(MysqlCmd::STMT_PREPARE);
				string bad_sql = "SELECT * FROM no_such_table_xyz WHERE id = ?";
				MysqlWireCodec::WriteBytes(bad_prep, bad_sql.data(), bad_sql.size());
				seq = 0;
				raw.SendMysqlPacket(bad_prep, seq);
				auto err_pkt = raw.RecvMysqlPacket(srv_seq);
				uint16_t err_code = ParseErrCode(err_pkt);
				REQUIRE(err_code == 1146);
			}
			{
				vector<uint8_t> syntax_prep;
				syntax_prep.push_back(MysqlCmd::STMT_PREPARE);
				string bad_sql = "SELEC BROKEN SYNTAX";
				MysqlWireCodec::WriteBytes(syntax_prep, bad_sql.data(), bad_sql.size());
				seq = 0;
				raw.SendMysqlPacket(syntax_prep, seq);
				auto err_pkt = raw.RecvMysqlPacket(srv_seq);
				REQUIRE(ParseErrCode(err_pkt) == 1064);
			}

			// 1b. COM_STMT_PREPARE on SELECT reports real column metadata (num_cols == 2).
			auto sel_meta = PrepareRawStmt(raw, "SELECT `id`, `name` FROM `items` WHERE `id` = ?", true);
			REQUIRE(sel_meta.num_cols == 2);
			REQUIRE(sel_meta.num_params == 1);
			REQUIRE(sel_meta.col_defs[0].name == "id");
			REQUIRE(sel_meta.col_defs[1].name == "name");

			// 1c. COM_STMT_PREPARE on INSERT reports 0 columns and 3 params.
			auto ins_meta = PrepareRawStmt(raw, "INSERT INTO `items` VALUES (?, ?, ?)", true);
			REQUIRE(ins_meta.num_cols == 0);
			REQUIRE(ins_meta.num_params == 3);

			auto exec_insert = [&](int32_t id, const string &name, double price, bool send_types) {
				vector<uint8_t> exec_pkt;
				exec_pkt.push_back(MysqlCmd::STMT_EXECUTE);
				MysqlWireCodec::WriteUInt32LE(exec_pkt, ins_meta.stmt_id);
				MysqlWireCodec::WriteUInt8(exec_pkt, 0);    // flags
				MysqlWireCodec::WriteUInt32LE(exec_pkt, 1); // iteration_count
				MysqlWireCodec::WriteUInt8(exec_pkt, 0x00); // null bitmap (3 params -> 1 byte)
				MysqlWireCodec::WriteUInt8(exec_pkt, send_types ? 1 : 0);
				if (send_types) {
					MysqlWireCodec::WriteUInt8(exec_pkt, MysqlFieldType::LONG);
					MysqlWireCodec::WriteUInt8(exec_pkt, 0);
					MysqlWireCodec::WriteUInt8(exec_pkt, MysqlFieldType::VAR_STRING);
					MysqlWireCodec::WriteUInt8(exec_pkt, 0);
					MysqlWireCodec::WriteUInt8(exec_pkt, MysqlFieldType::DOUBLE);
					MysqlWireCodec::WriteUInt8(exec_pkt, 0);
				}
				MysqlWireCodec::WriteUInt32LE(exec_pkt, static_cast<uint32_t>(id));
				MysqlWireCodec::WriteLenEncString(exec_pkt, name);
				uint64_t dbits = 0;
				memcpy(&dbits, &price, sizeof(dbits));
				MysqlWireCodec::WriteUInt64LE(exec_pkt, dbits);
				seq = 0;
				raw.SendMysqlPacket(exec_pkt, seq);
				auto ok_pkt = raw.RecvMysqlPacket(srv_seq);
				uint64_t affected = 0;
				(void)ParseOkStatusFlags(ok_pkt, affected);
				REQUIRE(affected == 1);
			};

			// Injection payload + Windows backslash path must be stored verbatim without DROP or \t corruption.
			const string injection_str = "x\\'; DROP TABLE items; --";
			const string windows_path = "C:\\temp";
			exec_insert(10, injection_str, 1.5, true);
			exec_insert(11, windows_path, 2.5, false); // also tests remembered param_types

			REQUIRE(client.Query("SELECT name FROM items WHERE id = 10;").rows[0].values[0] == injection_str);
			REQUIRE(client.Query("SELECT name FROM items WHERE id = 11;").rows[0].values[0] == windows_path);

			// 2. COM_STMT_SEND_LONG_DATA + COM_STMT_EXECUTE (no response for SEND_LONG_DATA, no desync).
			auto send_long_chunk = [&](uint32_t stmt_id, uint16_t param_id, const string &chunk) {
				vector<uint8_t> ld_pkt;
				ld_pkt.push_back(CMD_STMT_SEND_LONG_DATA);
				MysqlWireCodec::WriteUInt32LE(ld_pkt, stmt_id);
				MysqlWireCodec::WriteUInt16LE(ld_pkt, param_id);
				MysqlWireCodec::WriteBytes(ld_pkt, chunk.data(), chunk.size());
				seq = 0;
				raw.SendMysqlPacket(ld_pkt, seq);
			};
			send_long_chunk(ins_meta.stmt_id, 1, "hello ");
			send_long_chunk(ins_meta.stmt_id, 1, "long\\data'");

			{
				vector<uint8_t> exec_pkt;
				exec_pkt.push_back(MysqlCmd::STMT_EXECUTE);
				MysqlWireCodec::WriteUInt32LE(exec_pkt, ins_meta.stmt_id);
				MysqlWireCodec::WriteUInt8(exec_pkt, 0);
				MysqlWireCodec::WriteUInt32LE(exec_pkt, 1);
				MysqlWireCodec::WriteUInt8(exec_pkt, 0x00); // null bitmap
				MysqlWireCodec::WriteUInt8(exec_pkt, 0);    // reuse param types from previous execute
				MysqlWireCodec::WriteUInt32LE(exec_pkt, 20);
				// param 1 is omitted because it was provided via COM_STMT_SEND_LONG_DATA!
				double price = 4.25;
				uint64_t dbits = 0;
				memcpy(&dbits, &price, sizeof(dbits));
				MysqlWireCodec::WriteUInt64LE(exec_pkt, dbits);
				seq = 0;
				raw.SendMysqlPacket(exec_pkt, seq);
				auto ok_pkt = raw.RecvMysqlPacket(srv_seq);
				uint64_t affected = 0;
				(void)ParseOkStatusFlags(ok_pkt, affected);
				REQUIRE(affected == 1);
			}
			// COM_PING immediately succeeds -> confirms zero protocol desync.
			seq = 0;
			raw.SendMysqlPacket({MysqlCmd::PING}, seq);
			REQUIRE(raw.RecvMysqlPacket(srv_seq)[0] == 0x00);
			REQUIRE(client.Query("SELECT name FROM items WHERE id = 20;").rows[0].values[0] == "hello long\\data'");

			// COM_STMT_RESET clears pending long_data without clearing param_types.
			send_long_chunk(ins_meta.stmt_id, 1, "discarded");
			{
				vector<uint8_t> reset_pkt;
				reset_pkt.push_back(MysqlCmd::STMT_RESET);
				MysqlWireCodec::WriteUInt32LE(reset_pkt, ins_meta.stmt_id);
				seq = 0;
				raw.SendMysqlPacket(reset_pkt, seq);
				REQUIRE(raw.RecvMysqlPacket(srv_seq)[0] == 0x00);
			}
			exec_insert(21, "after_reset", 3.0, false);
			REQUIRE(client.Query("SELECT name FROM items WHERE id = 21;").rows[0].values[0] == "after_reset");

			// COM_RESET_CONNECTION resets session state cleanly.
			seq = 0;
			raw.SendMysqlPacket({CMD_RESET_CONNECTION}, seq);
			REQUIRE(raw.RecvMysqlPacket(srv_seq)[0] == 0x00);

			seq = 0;
			raw.SendMysqlPacket({MysqlCmd::QUIT}, seq);
		}

		// 3. Multi-statement COM_QUERY: rejected when disabled, executes all statements with MORE_RESULTS_EXISTS when
		//    enabled (including via COM_SET_OPTION).
		{
			auto raw = ConnectRawMysqlClient(port, "demo", /*use_deprecate_eof=*/true, {},
			                                 /*enable_multi_statements=*/false);
			uint8_t seq = 0;
			uint8_t srv_seq = 0;

			// Multi-statement rejected when CLIENT_MULTI_STATEMENTS is disabled.
			{
				string batch = "SET NAMES utf8mb4; INSERT INTO `items` VALUES (30, 'blocked', 1.0);";
				vector<uint8_t> q_pkt;
				q_pkt.push_back(MysqlCmd::QUERY);
				MysqlWireCodec::WriteBytes(q_pkt, batch.data(), batch.size());
				seq = 0;
				raw.SendMysqlPacket(q_pkt, seq);
				auto err_pkt = raw.RecvMysqlPacket(srv_seq);
				REQUIRE(ParseErrCode(err_pkt) == 1064);
				REQUIRE(client.Query("SELECT COUNT(*) FROM items WHERE id = 30;").rows[0].values[0] == "0");
			}

			// Enable multi-statements via COM_SET_OPTION (MYSQL_OPTION_MULTI_STATEMENTS_ON = 0).
			{
				vector<uint8_t> opt_pkt;
				opt_pkt.push_back(CMD_SET_OPTION);
				MysqlWireCodec::WriteUInt16LE(opt_pkt, 0);
				seq = 0;
				raw.SendMysqlPacket(opt_pkt, seq);
				auto opt_resp = raw.RecvMysqlPacket(srv_seq);
				REQUIRE(!opt_resp.empty());
				REQUIRE((opt_resp[0] == 0xFE || opt_resp[0] == 0x00));
			}

			// Execute SET NAMES + INSERT + SELECT in one COM_QUERY: INSERT must NOT be dropped and MORE_RESULTS_EXISTS
			// must be set on every non-final result.
			{
				string batch = "SET NAMES utf8mb4; INSERT INTO `items` VALUES (31, 'multi;semi', 7.5); "
				               "SELECT `name` FROM `items` WHERE `id` = 31;";
				vector<uint8_t> q_pkt;
				q_pkt.push_back(MysqlCmd::QUERY);
				MysqlWireCodec::WriteBytes(q_pkt, batch.data(), batch.size());
				seq = 0;
				raw.SendMysqlPacket(q_pkt, seq);

				// Statement 1: SET NAMES -> OK with MORE_RESULTS_EXISTS
				uint64_t aff1 = 0;
				uint16_t st1 = ParseOkStatusFlags(raw.RecvMysqlPacket(srv_seq), aff1);
				REQUIRE((st1 & MysqlServerStatus::MORE_RESULTS_EXISTS) != 0);

				// Statement 2: INSERT -> OK with affected == 1 and MORE_RESULTS_EXISTS
				uint64_t aff2 = 0;
				uint16_t st2 = ParseOkStatusFlags(raw.RecvMysqlPacket(srv_seq), aff2);
				REQUIRE(aff2 == 1);
				REQUIRE((st2 & MysqlServerStatus::MORE_RESULTS_EXISTS) != 0);

				// Statement 3: SELECT -> Text Resultset ending with OK-EOF without MORE_RESULTS_EXISTS
				auto cnt_pkt = raw.RecvMysqlPacket(srv_seq);
				idx_t cp = 0;
				REQUIRE(MysqlWireCodec::ReadLenEncInt(cnt_pkt, cp) == 1);
				(void)raw.RecvMysqlPacket(srv_seq); // col def
				auto row_pkt = raw.RecvMysqlPacket(srv_seq);
				idx_t rp = 0;
				REQUIRE(MysqlWireCodec::ReadLenEncString(row_pkt, rp) == "multi;semi");
				uint64_t aff3 = 0;
				uint16_t st3 = ParseOkStatusFlags(raw.RecvMysqlPacket(srv_seq), aff3);
				REQUIRE((st3 & MysqlServerStatus::MORE_RESULTS_EXISTS) == 0);
			}

			seq = 0;
			raw.SendMysqlPacket({MysqlCmd::QUIT}, seq);
		}

		// 4. INSERT ... RETURNING returns rows (not OK affected_rows).
		auto ret = client.Query("INSERT INTO `items` VALUES (40, 'muffin', 6.5) RETURNING `id`, `name`;");
		REQUIRE(ret.rows.size() == 1);
		REQUIRE(ret.rows[0].values[0] == "40");
		REQUIRE(ret.rows[0].values[1] == "muffin");

		// 5. SET @foo = 1 is not silently swallowed as fake OK.
		REQUIRE_THROWS(client.Query("SET @foo = 1;"));

		// 6. server.Stop() returns promptly even while an idle client socket is still open!
		auto idle_raw = ConnectRawMysqlClient(port, "demo", /*use_deprecate_eof=*/true);
		auto stop_start = std::chrono::steady_clock::now();
		server.Stop();
		auto stop_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - stop_start)
		        .count();
		REQUIRE(stop_ms < 2000);

		idle_raw.Close();
		client.Close();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}

namespace {

static vector<uint8_t> ExtractMysqlGreetingScramble(const vector<uint8_t> &greeting) {
	idx_t pos = 0;
	REQUIRE(MysqlWireCodec::ReadUInt8(greeting, pos) == 0x0A);
	(void)MysqlWireCodec::ReadNulString(greeting, pos); // server_version
	(void)MysqlWireCodec::ReadUInt32LE(greeting, pos);  // conn_id
	string part1 = MysqlWireCodec::ReadBytesAsString(greeting, pos, 8);
	(void)MysqlWireCodec::ReadUInt8(greeting, pos);    // filler
	(void)MysqlWireCodec::ReadUInt16LE(greeting, pos); // cap_low
	(void)MysqlWireCodec::ReadUInt8(greeting, pos);    // charset
	(void)MysqlWireCodec::ReadUInt16LE(greeting, pos); // status
	(void)MysqlWireCodec::ReadUInt16LE(greeting, pos); // cap_high
	(void)MysqlWireCodec::ReadUInt8(greeting, pos);    // auth_data_len
	pos += 10;                                         // reserved
	string part2 = MysqlWireCodec::ReadBytesAsString(greeting, pos, 12);
	vector<uint8_t> scramble(part1.begin(), part1.end());
	scramble.insert(scramble.end(), part2.begin(), part2.end());
	return scramble;
}

static vector<uint8_t> SendRawMysqlAuth(MysqlSocket &sock, uint8_t srv_seq, const vector<uint8_t> &auth_resp) {
	uint32_t cli_caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS |
	                    MysqlCap::SECURE_CONNECTION | MysqlCap::PLUGIN_AUTH | MysqlCap::CONNECT_WITH_DB |
	                    MysqlCap::DEPRECATE_EOF;
	vector<uint8_t> resp;
	MysqlWireCodec::WriteUInt32LE(resp, cli_caps);
	MysqlWireCodec::WriteUInt32LE(resp, 0x01000000);
	MysqlWireCodec::WriteUInt8(resp, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
	for (idx_t i = 0; i < 23; i++) {
		resp.push_back(0);
	}
	MysqlWireCodec::WriteNulString(resp, "root");
	MysqlWireCodec::WriteUInt8(resp, NumericCast<uint8_t>(auth_resp.size()));
	if (!auth_resp.empty()) {
		MysqlWireCodec::WriteBytes(resp, auth_resp.data(), auth_resp.size());
	}
	MysqlWireCodec::WriteNulString(resp, "demo");
	MysqlWireCodec::WriteNulString(resp, "mysql_native_password");

	uint8_t send_seq = static_cast<uint8_t>(srv_seq + 1);
	sock.SendMysqlPacket(resp, send_seq);
	uint8_t reply_seq = 0;
	return sock.RecvMysqlPacket(reply_seq);
}

} // namespace

TEST_CASE("Graft MySQL Wire Server: auth_token enforcement (1045) and RecvMysqlPacket oversized packet rejection",
          "[graft_mysql_server]") {
	// 1. RecvMysqlPacket oversized multi-packet rejection (> 64 MiB).
	{
		MysqlSocket::EnsureNetworkInitialized();
		uint16_t cap_port = 0;
		intptr_t lfd = TcpSocket::Listen("127.0.0.1", 0, cap_port);
		REQUIRE(cap_port > 0);
		std::thread sender([lfd]() {
			auto peer = TcpSocket::Accept(lfd);
			if (!peer.IsValid()) {
				return;
			}
			try {
				static constexpr idx_t FRAME_MAX = MysqlSocket::MAX_PACKET_PAYLOAD; // 0xFFFFFF (~16 MiB)
				vector<uint8_t> chunk(1024 * 1024, 0x41);
				for (uint8_t seq = 0; seq < 4; seq++) {
					uint8_t hdr[4] = {0xFF, 0xFF, 0xFF, seq};
					peer.SendAll(hdr, sizeof(hdr));
					idx_t rem = FRAME_MAX;
					while (rem > 0) {
						idx_t to_send = MinValue<idx_t>(rem, chunk.size());
						peer.SendAll(chunk.data(), to_send);
						rem -= to_send;
					}
				}
				// 5th frame pushes total past 64 MiB -> receiver must reject on header before allocating.
				uint8_t hdr5[4] = {0x10, 0x00, 0x00, 4};
				peer.SendAll(hdr5, sizeof(hdr5));
			} catch (...) {
			}
			peer.Shutdown();
		});
		MysqlSocket cli = MysqlSocket::Connect("127.0.0.1", cap_port);
		uint8_t out_seq = 0;
		REQUIRE_THROWS_AS(cli.RecvMysqlPacket(out_seq), IOException);
		cli.Close();
		sender.join();
		TcpSocket::CloseFd(lfd);
	}

	string db_path = TestCreatePath("test_graft_mysql_server_auth.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE TABLE items (id INTEGER PRIMARY KEY, name VARCHAR);"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO items VALUES (1, 'tea');"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed mysql auth';"));

		GraftServerConfig cfg;
		cfg.listen_host = "127.0.0.1";
		cfg.listen_port = 0;
		cfg.default_branch = "main";
		cfg.auth_token = "mysql-secret-token";

		GraftMysqlWireServer server(db, cfg);
		uint16_t port = server.Start();
		REQUIRE(port > 0);

		// 2a. Wrong password scramble -> ERR 1045.
		{
			MysqlSocket sock = MysqlSocket::Connect("127.0.0.1", port);
			uint8_t srv_seq = 0;
			auto greeting = sock.RecvMysqlPacket(srv_seq);
			auto scramble = ExtractMysqlGreetingScramble(greeting);
			auto bad_resp = MysqlAuthCrypto::ComputeNativePasswordResponse("wrong-pass", scramble);
			auto reply = SendRawMysqlAuth(sock, srv_seq, bad_resp);
			REQUIRE(ParseErrCode(reply) == 1045);
		}

		// 2b. Empty password -> ERR 1045.
		{
			MysqlSocket sock = MysqlSocket::Connect("127.0.0.1", port);
			uint8_t srv_seq = 0;
			(void)sock.RecvMysqlPacket(srv_seq);
			auto reply = SendRawMysqlAuth(sock, srv_seq, {});
			REQUIRE(ParseErrCode(reply) == 1045);
		}

		// 2c. Valid mysql_native_password scramble -> OK (0x00), and MysqlClient query succeeds.
		{
			MysqlSocket sock = MysqlSocket::Connect("127.0.0.1", port);
			uint8_t srv_seq = 0;
			auto greeting = sock.RecvMysqlPacket(srv_seq);
			auto scramble = ExtractMysqlGreetingScramble(greeting);
			auto ok_resp = MysqlAuthCrypto::ComputeNativePasswordResponse("mysql-secret-token", scramble);
			auto reply = SendRawMysqlAuth(sock, srv_seq, ok_resp);
			REQUIRE(!reply.empty());
			REQUIRE(reply[0] == 0x00);
			uint8_t qseq = 0;
			sock.SendMysqlPacket({MysqlCmd::QUIT}, qseq);
		}
		{
			auto params = UpstreamConnectionParams::Parse(
			    StringUtil::Format("mysql://root:mysql-secret-token@127.0.0.1:%u/demo", port));
			MysqlClient client(params);
			client.Connect();
			auto res = client.Query("SELECT name FROM items WHERE id = 1;");
			REQUIRE(res.rows.size() == 1);
			REQUIRE(res.rows[0].values[0] == "tea");
			client.Close();
		}

		server.Stop();
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
