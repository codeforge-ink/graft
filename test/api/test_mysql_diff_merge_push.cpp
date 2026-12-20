#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "test_helpers.hpp"

namespace duckdb {
namespace {

//! In-process transactional Mock MySQL 8.0 server backed by an isolated in-memory DuckDB instance.
class TransactionalMockMysqlServer {
public:
	TransactionalMockMysqlServer()
	    : backing_db(nullptr), listen_fd(TcpSocket::INVALID_FD), port(0), running(false), query_count(0),
	      ddl_query_count(0), select_for_update_count(0), saw_start_transaction(false), saw_session_init(false) {
		Connection init_con(backing_db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE SCHEMA \"shop\";"));
		REQUIRE_NO_FAIL(*init_con.Query(
		    "CREATE TABLE \"shop\".\"products\" (id UINTEGER PRIMARY KEY, name VARCHAR, price DECIMAL(12,2));"));
		REQUIRE_NO_FAIL(*init_con.Query(
		    "INSERT INTO \"shop\".\"products\" VALUES (1, 'book', 100.50), (2, 'pen', 10.25), (3, 'lamp', 50.00);"));
	}

	~TransactionalMockMysqlServer() {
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
		listen_fd = TcpSocket::Listen("127.0.0.1", 0, port, 16);
		running.store(true);
		server_thread = thread([this]() { ServeLoop(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		TcpSocket::ShutdownFd(listen_fd);
		if (server_thread.joinable()) {
			server_thread.join();
		}
		TcpSocket::CloseFd(listen_fd);
	}

	idx_t GetQueryCount() const {
		return query_count.load();
	}
	void ResetCounters() {
		query_count.store(0);
		ddl_query_count.store(0);
		select_for_update_count.store(0);
		saw_start_transaction.store(false);
	}
	idx_t GetDdlQueryCount() const {
		return ddl_query_count.load();
	}
	idx_t GetSelectForUpdateCount() const {
		return select_for_update_count.load();
	}
	bool SawStartTransaction() const {
		return saw_start_transaction.load();
	}
	bool SawSessionInit() const {
		return saw_session_init.load();
	}

private:
	static MysqlColumnDef41 MakeCol(const string &name, uint8_t ftype, uint16_t flags = 0) {
		MysqlColumnDef41 d;
		d.name = d.org_name = name;
		d.field_type = ftype;
		d.flags = flags;
		return d;
	}

	static void SendResultSet(MysqlSocket &client, uint8_t &seq_id, const vector<MysqlColumnDef41> &cols,
	                          const vector<vector<pair<bool, string>>> &rows) {
		vector<uint8_t> cnt;
		MysqlWireCodec::WriteLenEncInt(cnt, cols.size());
		client.SendMysqlPacket(cnt, seq_id);
		for (auto &c : cols) {
			client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
		}
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), seq_id);
		for (auto &r : rows) {
			vector<uint8_t> pkt;
			for (auto &cell : r) {
				if (cell.first) {
					pkt.push_back(0xFB);
				} else {
					MysqlWireCodec::WriteLenEncString(pkt, cell.second);
				}
			}
			client.SendMysqlPacket(pkt, seq_id);
		}
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), seq_id);
	}

	static string RewriteMockMysqlToDuck(const string &sql) {
		string out;
		out.reserve(sql.size() + 16);
		bool in_single = false;
		for (idx_t i = 0; i < sql.size(); i++) {
			char ch = sql[i];
			if (in_single) {
				if (ch == '\\' && i + 1 < sql.size()) {
					char next = sql[++i];
					if (next == '\'') {
						out += "''";
					} else {
						out.push_back(next);
					}
				} else if (ch == '\'') {
					out.push_back('\'');
					if (i + 1 < sql.size() && sql[i + 1] == '\'') {
						out.push_back(sql[++i]);
					} else {
						in_single = false;
					}
				} else {
					out.push_back(ch);
				}
				continue;
			}
			if (ch == '\'') {
				in_single = true;
				out.push_back(ch);
			} else if (ch == '`') {
				out.push_back('"');
			} else {
				out.push_back(ch);
			}
		}
		// Strip trailing " FOR UPDATE" and translate START TRANSACTION -> BEGIN TRANSACTION.
		auto upper = StringUtil::Upper(out);
		if (StringUtil::EndsWith(upper, " FOR UPDATE")) {
			out = out.substr(0, out.size() - 11);
		}
		if (StringUtil::Upper(out) == "START TRANSACTION") {
			return "BEGIN TRANSACTION";
		}
		return out;
	}

	void HandleQuery(MysqlSocket &client, Connection &session_con, uint8_t &seq_id, const string &sql) {
		query_count++;
		auto upper = StringUtil::Upper(sql);
		if (StringUtil::StartsWith(upper, "SET SESSION ")) {
			if (StringUtil::Contains(upper, "NO_BACKSLASH_ESCAPES") && StringUtil::Contains(upper, "TIME_ZONE")) {
				saw_session_init = true;
			}
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
			return;
		}
		if (StringUtil::StartsWith(upper, "ALTER TABLE")) {
			ddl_query_count++;
			// Enforce MySQL 8.0 rule: reject ADD COLUMN IF NOT EXISTS!
			if (StringUtil::Contains(upper, "IF NOT EXISTS")) {
				client.SendMysqlPacket(
				    MysqlWireCodec::BuildErrPacket(1064, "42000", "MySQL 8.0 syntax error near 'IF NOT EXISTS'"),
				    seq_id);
				return;
			}
		}
		if (upper == "START TRANSACTION") {
			saw_start_transaction = true;
		}
		if (StringUtil::Contains(upper, " FOR UPDATE")) {
			select_for_update_count++;
		}

		// 1. Introspection: information_schema.COLUMNS + TABLES
		if (StringUtil::Contains(sql, "information_schema.COLUMNS") && StringUtil::Contains(sql, "BASE TABLE")) {
			vector<MysqlColumnDef41> cols = {MakeCol("TABLE_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("DATA_TYPE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_TYPE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("IS_NULLABLE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("NUMERIC_PRECISION", MysqlFieldType::LONGLONG),
			                                 MakeCol("NUMERIC_SCALE", MysqlFieldType::LONGLONG)};
			vector<vector<pair<bool, string>>> rows = {
			    {{false, "products"},
			     {false, "id"},
			     {false, "int"},
			     {false, "int unsigned"},
			     {false, "NO"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "products"},
			     {false, "name"},
			     {false, "varchar"},
			     {false, "varchar(120)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "products"},
			     {false, "price"},
			     {false, "decimal"},
			     {false, "decimal(12,2)"},
			     {false, "YES"},
			     {false, "12"},
			     {false, "2"}},
			};
			SendResultSet(client, seq_id, cols, rows);
			return;
		}

		// 2. ColumnExists check: SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ... AND COLUMN_NAME =
		// ...
		if (StringUtil::Contains(sql, "information_schema.COLUMNS") && StringUtil::Contains(sql, "COLUMN_NAME =")) {
			lock_guard<mutex> guard(db_lock);
			// Inspect real columns in backing_db shop.products!
			auto res = session_con.Query(
			    "SELECT column_name FROM duckdb_columns() WHERE schema_name = 'shop' AND table_name = 'products';");
			bool found = false;
			if (!res->HasError()) {
				for (idx_t r = 0; r < res->RowCount(); r++) {
					string cname = res->Collection().GetValue(0, r).ToString();
					if (StringUtil::Contains(sql, "COLUMN_NAME = '" + cname + "'")) {
						found = true;
						break;
					}
				}
			}
			vector<vector<pair<bool, string>>> rows;
			if (found) {
				rows.push_back({{false, "1"}});
			}
			SendResultSet(client, seq_id, {MakeCol("1", MysqlFieldType::LONG)}, rows);
			return;
		}

		// 3. Introspection: information_schema.KEY_COLUMN_USAGE
		if (StringUtil::Contains(sql, "information_schema.KEY_COLUMN_USAGE")) {
			SendResultSet(
			    client, seq_id,
			    {MakeCol("TABLE_NAME", MysqlFieldType::VAR_STRING), MakeCol("COLUMN_NAME", MysqlFieldType::VAR_STRING)},
			    {{{false, "products"}, {false, "id"}}});
			return;
		}

		// 4. Execute SQL against backing_db
		string duck_sql = RewriteMockMysqlToDuck(sql);
		lock_guard<mutex> guard(db_lock);
		auto res = session_con.Query(duck_sql);
		if (res->HasError()) {
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1064, "42000", res->GetError()), seq_id);
			return;
		}

		auto trimmed_up = StringUtil::Upper(duck_sql);
		StringUtil::Trim(trimmed_up);
		if (StringUtil::StartsWith(trimmed_up, "SELECT")) {
			auto &names = res->GetNames();
			auto &types = res->GetTypes();
			vector<MysqlColumnDef41> cols;
			for (idx_t c = 0; c < res->ColumnCount(); c++) {
				MysqlColumnDef41 d;
				d.name = d.org_name = names[c].GetIdentifierName();
				MysqlWireCodec::DuckTypeToMysqlField(types[c], d);
				cols.push_back(std::move(d));
			}
			vector<vector<pair<bool, string>>> rows;
			auto &col_data = res->Collection();
			for (idx_t r = 0; r < res->RowCount(); r++) {
				vector<pair<bool, string>> row;
				for (idx_t c = 0; c < res->ColumnCount(); c++) {
					auto val = col_data.GetValue(c, r);
					if (val.IsNull()) {
						row.emplace_back(true, "");
					} else {
						row.emplace_back(false, val.ToString());
					}
				}
				rows.push_back(std::move(row));
			}
			SendResultSet(client, seq_id, cols, rows);
		} else {
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(1, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
		}
	}

	void HandleClient(MysqlSocket client) {
		client.SetCancelFlag(&running);
		try {
			// HandshakeV10
			uint32_t caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::CONNECT_WITH_DB |
			                MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS | MysqlCap::SECURE_CONNECTION |
			                MysqlCap::PLUGIN_AUTH;
			vector<uint8_t> g;
			MysqlWireCodec::WriteUInt8(g, 0x0A);
			MysqlWireCodec::WriteNulString(g, "8.0.36-MockTxMySQL");
			MysqlWireCodec::WriteUInt32LE(g, 1);
			MysqlWireCodec::WriteBytes(g, "12345678", 8);
			MysqlWireCodec::WriteUInt8(g, 0);
			MysqlWireCodec::WriteUInt16LE(g, static_cast<uint16_t>(caps & 0xFFFF));
			MysqlWireCodec::WriteUInt8(g, 45);
			MysqlWireCodec::WriteUInt16LE(g, MysqlServerStatus::AUTOCOMMIT);
			MysqlWireCodec::WriteUInt16LE(g, static_cast<uint16_t>((caps >> 16) & 0xFFFF));
			MysqlWireCodec::WriteUInt8(g, 21);
			for (idx_t i = 0; i < 10; i++) {
				g.push_back(0);
			}
			MysqlWireCodec::WriteBytes(g, "abcdefghijkl", 12);
			MysqlWireCodec::WriteUInt8(g, 0);
			MysqlWireCodec::WriteNulString(g, "mysql_native_password");

			uint8_t seq = 0;
			client.SendMysqlPacket(g, seq);

			vector<uint8_t> resp;
			uint8_t cli_seq = 0;
			if (!client.TryRecvMysqlPacket(resp, cli_seq)) {
				return;
			}
			seq = static_cast<uint8_t>(cli_seq + 1);
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq);

			Connection session_con(backing_db);
			while (running.load()) {
				vector<uint8_t> pkt;
				uint8_t cmd_seq = 0;
				if (!client.TryRecvMysqlPacket(pkt, cmd_seq) || pkt.empty()) {
					break;
				}
				uint8_t resp_seq = static_cast<uint8_t>(cmd_seq + 1);
				if (pkt[0] == MysqlCmd::QUIT) {
					break;
				}
				if (pkt[0] == MysqlCmd::QUERY) {
					string sql(reinterpret_cast<const char *>(pkt.data() + 1), pkt.size() - 1);
					HandleQuery(client, session_con, resp_seq, sql);
				}
			}
		} catch (...) {
		}
	}

	void ServeLoop() {
		while (running.load()) {
			auto sock = TcpSocket::Accept(listen_fd, running, 50);
			if (!sock.IsValid()) {
				break;
			}
			HandleClient(MysqlSocket(std::move(sock)));
		}
	}

private:
	DuckDB backing_db;
	mutex db_lock;
	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> query_count;
	atomic<idx_t> ddl_query_count;
	atomic<idx_t> select_for_update_count;
	atomic<bool> saw_start_transaction;
	atomic<bool> saw_session_init;
	thread server_thread;
};

} // namespace
} // namespace duckdb

using namespace duckdb;

TEST_CASE("MySQL 8.0 M3: Fast DIFF, 3-Way MERGE, MySQL EXPORT PATCH, and Pre-flight OCC PUSH (non-TX DDL safe)",
          "[mysql_diff_merge_push]") {
	TransactionalMockMysqlServer mock_mysql;
	uint16_t port = mock_mysql.Start();
	string conn_str = StringUtil::Format("mysql://root@127.0.0.1:%u/shop", port);

	string db_path = TestCreatePath("test_mysql_diff_merge_push.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection con(db);

		// 1. Mount upstream MySQL 8.0 database and commit baseline on main.
		REQUIRE_NO_FAIL(*con.Query("MOUNT '" + conn_str + "';"));
		REQUIRE(mock_mysql.SawSessionInit());
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'mounted mysql baseline';"));

		// 2. Branch exp_a: update id=1, delete id=2, insert id=4 (with backslash!), add column tag.
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH exp_a;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH exp_a;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 80.50 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 2;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO products VALUES (4, 'desk\\oak', 300.00);"));
		REQUIRE_NO_FAIL(*con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'exp_a mysql edits';"));

		// 3. Fast Delta DIFF: ZERO queries to upstream MySQL!
		mock_mysql.ResetCounters();
		auto diff_res = con.Query("SELECT table_name, diff_type, pk_key, from_row, to_row FROM DIFF('main', 'exp_a', "
		                          "'products') ORDER BY pk_key;");
		REQUIRE_NO_FAIL(*diff_res);
		REQUIRE(mock_mysql.GetQueryCount() == 0);
		REQUIRE(diff_res->RowCount() == 3);
		REQUIRE(CHECK_COLUMN(diff_res, 1, {"MODIFIED", "DELETED", "ADDED"}));
		REQUIRE(CHECK_COLUMN(diff_res, 2, {"[\"1\"]", "[\"2\"]", "[\"4\"]"}));

		// 4. EXPORT PATCH for MySQL: DDL emitted BEFORE START TRANSACTION, backtick identifiers, NO IF NOT EXISTS!
		mock_mysql.ResetCounters();
		auto patch_res = con.Query("EXPORT PATCH FROM main TO exp_a TABLE products;");
		REQUIRE_NO_FAIL(*patch_res);
		REQUIRE(mock_mysql.GetQueryCount() == 0);

		auto &patch_col = patch_res->Collection();
		REQUIRE(patch_res->RowCount() >= 6);
		// Statement 1 MUST be DDL before START TRANSACTION (because MySQL DDL triggers implicit commit!)
		REQUIRE(patch_col.GetValue(2, 0).ToString() == "DDL");
		string ddl_sql = patch_col.GetValue(3, 0).ToString();
		REQUIRE(ddl_sql == "ALTER TABLE `shop`.`products` ADD COLUMN `tag` VARCHAR(255) DEFAULT 'sale';");
		REQUIRE(!StringUtil::Contains(ddl_sql, "IF NOT EXISTS"));

		// Statement 2 MUST be START TRANSACTION;
		REQUIRE(patch_col.GetValue(2, 1).ToString() == "TX");
		REQUIRE(patch_col.GetValue(3, 1).ToString() == "START TRANSACTION;");

		string all_patch_sql;
		for (idx_t r = 0; r < patch_res->RowCount(); r++) {
			all_patch_sql += patch_col.GetValue(3, r).ToString() + "\n";
		}
		REQUIRE(StringUtil::Contains(all_patch_sql, "UPDATE `shop`.`products` SET"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "`id` = 1 AND `name` = 'book' AND `price` = 100.50"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "DELETE FROM `shop`.`products` WHERE `id` = 2"));
		REQUIRE(StringUtil::Contains(all_patch_sql, "'desk\\\\oak'")); // MySQL backslash escaping!
		REQUIRE(StringUtil::Contains(all_patch_sql, "COMMIT;"));

		// 5. Clean 3-Way MERGE into main
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH main;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 55.25 WHERE id = 3;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'main update lamp';"));

		auto clean_merge = con.Query("MERGE BRANCH exp_a;");
		REQUIRE_NO_FAIL(*clean_merge);
		REQUIRE(CHECK_COLUMN(clean_merge, 5, {0}));
		REQUIRE(CHECK_COLUMN(clean_merge, 6, {"MERGED"}));

		// 6. CRITICAL MySQL Non-Transactional DDL Pre-flight OCC Conflict Test:
		// Concurrently modify upstream id=1 BEFORE pushing main (which has BOTH ADD COLUMN tag + DML).
		mock_mysql.ExecUpstream("UPDATE \"shop\".\"products\" SET price = 999.99 WHERE id = 1;");
		mock_mysql.ResetCounters();

		auto push_conflict = con.Query("PUSH BRANCH main TO '" + conn_str + "';");
		REQUIRE(push_conflict->HasError());
		REQUIRE(StringUtil::Contains(push_conflict->GetError(), "OCC conflict"));

		// PROVE Pre-flight OCC aborted BEFORE running any non-transactional ALTER TABLE DDL!
		REQUIRE(mock_mysql.GetDdlQueryCount() == 0);
		auto mysql_after_abort = mock_mysql.QueryUpstream("SELECT id, price FROM \"shop\".\"products\" ORDER BY id;");
		REQUIRE_NO_FAIL(*mysql_after_abort);
		REQUIRE(CHECK_COLUMN(mysql_after_abort, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(mysql_after_abort, 1,
		                     {Value::DECIMAL(99999, 12, 2), Value::DECIMAL(1025, 12, 2), Value::DECIMAL(5000, 12, 2)}));

		// 7. Happy-path PUSH BRANCH to MySQL 8.0:
		// Restore id=1 back to 100.50 so Pre-flight OCC + FOR UPDATE secondary OCC both pass!
		mock_mysql.ExecUpstream("UPDATE \"shop\".\"products\" SET price = 100.50 WHERE id = 1;");
		mock_mysql.ResetCounters();

		auto push_ok = con.Query("PUSH BRANCH main TO '" + conn_str + "';");
		REQUIRE_NO_FAIL(*push_ok);
		REQUIRE(CHECK_COLUMN(push_ok, 0, {"products"}));
		REQUIRE(CHECK_COLUMN(push_ok, 1, {1})); // 1 inserted (id=4)
		REQUIRE(CHECK_COLUMN(push_ok, 2, {2})); // 2 updated (id=1, id=3)
		REQUIRE(CHECK_COLUMN(push_ok, 3, {1})); // 1 deleted (id=2)
		REQUIRE(CHECK_COLUMN(push_ok, 4, {1})); // 1 DDL (ADD COLUMN tag)
		REQUIRE(CHECK_COLUMN(push_ok, 5, {"PUSHED"}));

		REQUIRE(mock_mysql.GetDdlQueryCount() == 1);
		REQUIRE(mock_mysql.SawStartTransaction());
		REQUIRE(mock_mysql.GetSelectForUpdateCount() == 4);

		// Verify upstream MySQL now contains all pushed changes + new column!
		auto final_res =
		    mock_mysql.QueryUpstream("SELECT id, name, price, tag FROM \"shop\".\"products\" ORDER BY id;");
		REQUIRE_NO_FAIL(*final_res);
		REQUIRE(CHECK_COLUMN(final_res, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(final_res, 1, {"book", "lamp", "desk\\oak"}));
		REQUIRE(CHECK_COLUMN(final_res, 2,
		                     {Value::DECIMAL(8050, 12, 2), Value::DECIMAL(5525, 12, 2), Value::DECIMAL(30000, 12, 2)}));
		REQUIRE(CHECK_COLUMN(final_res, 3, {"sale", "sale", "sale"}));
	}

	mock_mysql.Stop();
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}
