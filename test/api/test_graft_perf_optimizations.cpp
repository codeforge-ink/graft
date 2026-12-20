#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/iceberg/avro_ocf.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/branch/upstream/upstream_pool.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/windows_undefs.hpp"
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

namespace duckdb {
namespace {

string MakePerfIcebergDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

void WritePerfTextFile(const string &path, const string &content) {
	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
	string buf = content;
	if (!buf.empty()) {
		fs->Write(*handle, &buf[0], static_cast<int64_t>(buf.size()), 0);
	}
	handle->Sync();
}

//! Multi-table, DuckDB-backed mock PostgreSQL Wire v3 server with fault injection for pooling & MoR tests.
class PerfMockPgServer {
public:
	explicit PerfMockPgServer(string expected_password_p = "secret")
	    : backing_db(nullptr), expected_password(std::move(expected_password_p)), listen_fd(-1), port(0),
	      running(false), connect_count(0), query_count(0), drop_after_next_data_query(false), fail_next_insert(false) {
		Connection con(backing_db);
		REQUIRE_NO_FAIL(*con.Query("CREATE SCHEMA \"public\";"));
		REQUIRE_NO_FAIL(
		    *con.Query("CREATE TABLE \"public\".\"products\" (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"public\".\"products\" VALUES (1, 'book', 100.0), (2, 'pen', 10.0), "
		                           "(3, 'lamp', 50.0);"));

		REQUIRE_NO_FAIL(
		    *con.Query("CREATE TABLE \"public\".\"str_items\" (sku VARCHAR PRIMARY KEY, price DOUBLE, qty INTEGER);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"public\".\"str_items\" VALUES ('desk\\oak', 300.0, 2), "
		                           "('pen''1', 15.0, 5), ('item\"a', 40.0, 1);"));

		REQUIRE_NO_FAIL(*con.Query("CREATE TABLE \"public\".\"tenant_items\" (tenant_id INTEGER, item_id INTEGER, "
		                           "label VARCHAR, price DOUBLE, PRIMARY KEY (tenant_id, item_id));"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"public\".\"tenant_items\" VALUES (1, 10, 't1_a', 20.0), "
		                           "(1, 20, 't1_b', 60.0), (2, 10, 't2_a', 80.0);"));
	}

	~PerfMockPgServer() {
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
		for (auto &t : client_threads) {
			if (t.joinable()) {
				t.join();
			}
		}
		client_threads.clear();
	}

	void SetDropAfterNextDataQuery(bool v) {
		drop_after_next_data_query.store(v);
	}
	void SetFailNextInsert(bool v) {
		fail_next_insert.store(v);
	}
	idx_t GetConnectCount() const {
		return connect_count.load();
	}
	idx_t GetQueryCount() const {
		return query_count.load();
	}
	string GetLastDatabase() const {
		lock_guard<mutex> guard(meta_lock);
		return last_database;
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

	static void SendReadyForQuery(PgSocket &client, char status = 'I') {
		vector<uint8_t> payload {static_cast<uint8_t>(status)};
		client.SendPgMessage('Z', payload);
	}

	static string ParseStartupDatabase(const vector<uint8_t> &payload) {
		idx_t pos = 4; // skip protocol version
		while (pos < payload.size() && payload[pos] != 0) {
			auto k = PgWireCodec::ReadCString(payload, pos);
			auto v = PgWireCodec::ReadCString(payload, pos);
			if (k == "database") {
				return v;
			}
		}
		return "";
	}

	bool HandleQuery(PgSocket &client, Connection &session_con, const string &sql) {
		query_count++;
		auto trimmed = sql;
		StringUtil::Trim(trimmed);
		auto upper = StringUtil::Upper(trimmed);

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
			SendDataRow(client,
			            {{false, "str_items"}, {false, "sku"}, {false, to_string(PgOid::VARCHAR)}, {false, "f"}});
			SendDataRow(client,
			            {{false, "str_items"}, {false, "price"}, {false, to_string(PgOid::FLOAT8)}, {false, "t"}});
			SendDataRow(client, {{false, "str_items"}, {false, "qty"}, {false, to_string(PgOid::INT4)}, {false, "t"}});
			SendDataRow(client,
			            {{false, "tenant_items"}, {false, "tenant_id"}, {false, to_string(PgOid::INT4)}, {false, "f"}});
			SendDataRow(client,
			            {{false, "tenant_items"}, {false, "item_id"}, {false, to_string(PgOid::INT4)}, {false, "f"}});
			SendDataRow(client,
			            {{false, "tenant_items"}, {false, "label"}, {false, to_string(PgOid::VARCHAR)}, {false, "t"}});
			SendDataRow(client,
			            {{false, "tenant_items"}, {false, "price"}, {false, to_string(PgOid::FLOAT8)}, {false, "t"}});
			SendCommandComplete(client, "SELECT 10");
			SendReadyForQuery(client);
			return true;
		}

		if (StringUtil::Contains(sql, "pg_catalog.pg_index") && StringUtil::Contains(sql, "indisprimary")) {
			SendRowDescription(client, {{"relname", PgOid::TEXT}, {"attname", PgOid::TEXT}});
			SendDataRow(client, {{false, "products"}, {false, "id"}});
			SendDataRow(client, {{false, "str_items"}, {false, "sku"}});
			SendDataRow(client, {{false, "tenant_items"}, {false, "tenant_id"}});
			SendDataRow(client, {{false, "tenant_items"}, {false, "item_id"}});
			SendCommandComplete(client, "SELECT 4");
			SendReadyForQuery(client);
			return true;
		}

		if (StringUtil::StartsWith(upper, "INSERT") && fail_next_insert.exchange(false)) {
			SendErrorResponse(client, "simulated mid-transaction insert error");
			SendReadyForQuery(client, 'E');
			return true;
		}

		bool is_data_select = StringUtil::StartsWith(upper, "SELECT") && StringUtil::Contains(sql, "\"public\".\"");
		if (is_data_select && drop_after_next_data_query.exchange(false)) {
			// Simulate abrupt server-side disconnect right as client sends/awaits next data query.
			return false;
		}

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
			return true;
		}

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
		return true;
	}

	void HandleClient(PgSocket client) {
		try {
			uint8_t len_buf[4];
			if (!client.TryRecvExact(len_buf, 4)) {
				return;
			}
			uint32_t startup_len = (uint32_t(len_buf[0]) << 24) | (uint32_t(len_buf[1]) << 16) |
			                       (uint32_t(len_buf[2]) << 8) | uint32_t(len_buf[3]);
			string db_name;
			if (startup_len > 4) {
				vector<uint8_t> startup_payload(startup_len - 4);
				client.RecvExact(startup_payload.data(), startup_payload.size());
				db_name = ParseStartupDatabase(startup_payload);
			}

			vector<uint8_t> auth_cleartext;
			PgWireCodec::WriteInt32(auth_cleartext, 3);
			client.SendPgMessage('R', auth_cleartext);

			auto pw_msg = client.RecvPgMessage();
			if (pw_msg.type != 'p') {
				return;
			}
			idx_t pw_pos = 0;
			string pw = PgWireCodec::ReadCString(pw_msg.payload, pw_pos);
			if (pw != expected_password) {
				SendErrorResponse(client, "password authentication failed");
				return;
			}

			connect_count++;
			{
				lock_guard<mutex> guard(meta_lock);
				last_database = db_name;
			}

			vector<uint8_t> auth_ok;
			PgWireCodec::WriteInt32(auth_ok, 0);
			client.SendPgMessage('R', auth_ok);
			SendReadyForQuery(client);

			Connection session_con(backing_db);
			while (running) {
				auto msg = client.RecvPgMessage();
				if (msg.type == 'X') {
					return;
				}
				if (msg.type == 'Q') {
					idx_t pos = 0;
					auto sql = PgWireCodec::ReadCString(msg.payload, pos);
					if (!HandleQuery(client, session_con, sql)) {
						return;
					}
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
			intptr_t fd = static_cast<intptr_t>(c);
#else
			int c = accept(static_cast<int>(listen_fd), nullptr, nullptr);
			if (c < 0) {
				break;
			}
			intptr_t fd = static_cast<intptr_t>(c);
#endif
			client_threads.emplace_back([this, fd]() { HandleClient(PgSocket(fd)); });
		}
	}

	DuckDB backing_db;
	mutex db_lock;
	mutable mutex meta_lock;
	string expected_password;
	string last_database;
	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> connect_count;
	atomic<idx_t> query_count;
	atomic<bool> drop_after_next_data_query;
	atomic<bool> fail_next_insert;
	std::thread server_thread;
	vector<std::thread> client_threads;
};

//! Multi-table, DuckDB-backed mock MySQL 8.0 Wire v10 server with fault injection for pooling & MoR tests.
class PerfMockMysqlServer {
public:
	explicit PerfMockMysqlServer(string expected_pw_p = "secret")
	    : backing_db(nullptr), expected_password(std::move(expected_pw_p)), listen_fd(TcpSocket::INVALID_FD), port(0),
	      running(false), connect_count(0), query_count(0), drop_after_next_data_query(false) {
		Connection con(backing_db);
		REQUIRE_NO_FAIL(*con.Query("CREATE SCHEMA \"shop\";"));
		REQUIRE_NO_FAIL(
		    *con.Query("CREATE TABLE \"shop\".\"products\" (id INTEGER PRIMARY KEY, name VARCHAR, price DOUBLE);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"shop\".\"products\" VALUES (1, 'book', 100.0), (2, 'pen', 10.0), "
		                           "(3, 'lamp', 50.0);"));

		REQUIRE_NO_FAIL(
		    *con.Query("CREATE TABLE \"shop\".\"str_items\" (sku VARCHAR PRIMARY KEY, price DOUBLE, qty INTEGER);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"shop\".\"str_items\" VALUES ('desk\\oak', 300.0, 2), "
		                           "('pen''1', 15.0, 5), ('item\"a', 40.0, 1);"));

		REQUIRE_NO_FAIL(*con.Query("CREATE TABLE \"shop\".\"tenant_items\" (tenant_id INTEGER, item_id INTEGER, "
		                           "label VARCHAR, price DOUBLE, PRIMARY KEY (tenant_id, item_id));"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO \"shop\".\"tenant_items\" VALUES (1, 10, 't1_a', 20.0), "
		                           "(1, 20, 't1_b', 60.0), (2, 10, 't2_a', 80.0);"));
	}

	~PerfMockMysqlServer() {
		Stop();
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
		TcpSocket::CloseFd(listen_fd);
		if (server_thread.joinable()) {
			server_thread.join();
		}
		for (auto &t : client_threads) {
			if (t.joinable()) {
				t.join();
			}
		}
		client_threads.clear();
	}

	void SetDropAfterNextDataQuery(bool v) {
		drop_after_next_data_query.store(v);
	}
	idx_t GetConnectCount() const {
		return connect_count.load();
	}
	idx_t GetQueryCount() const {
		return query_count.load();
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

	bool HandleQuery(MysqlSocket &client, uint8_t &seq_id, const string &sql) {
		query_count++;
		auto trimmed = sql;
		StringUtil::Trim(trimmed);
		auto upper = StringUtil::Upper(trimmed);

		if (StringUtil::StartsWith(upper, "SET SESSION ")) {
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
			return true;
		}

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
			     {false, "int"},
			     {false, "NO"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "products"},
			     {false, "name"},
			     {false, "varchar"},
			     {false, "varchar(255)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "products"},
			     {false, "price"},
			     {false, "double"},
			     {false, "double"},
			     {false, "YES"},
			     {false, "22"},
			     {true, ""}},
			    {{false, "str_items"},
			     {false, "sku"},
			     {false, "varchar"},
			     {false, "varchar(255)"},
			     {false, "NO"},
			     {true, ""},
			     {true, ""}},
			    {{false, "str_items"},
			     {false, "price"},
			     {false, "double"},
			     {false, "double"},
			     {false, "YES"},
			     {false, "22"},
			     {true, ""}},
			    {{false, "str_items"},
			     {false, "qty"},
			     {false, "int"},
			     {false, "int"},
			     {false, "YES"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "tenant_items"},
			     {false, "tenant_id"},
			     {false, "int"},
			     {false, "int"},
			     {false, "NO"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "tenant_items"},
			     {false, "item_id"},
			     {false, "int"},
			     {false, "int"},
			     {false, "NO"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "tenant_items"},
			     {false, "label"},
			     {false, "varchar"},
			     {false, "varchar(255)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "tenant_items"},
			     {false, "price"},
			     {false, "double"},
			     {false, "double"},
			     {false, "YES"},
			     {false, "22"},
			     {true, ""}},
			};
			SendResultSet(client, seq_id, cols, rows);
			return true;
		}

		if (StringUtil::Contains(sql, "information_schema.KEY_COLUMN_USAGE") && StringUtil::Contains(sql, "PRIMARY")) {
			vector<MysqlColumnDef41> cols = {MakeCol("TABLE_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_NAME", MysqlFieldType::VAR_STRING)};
			vector<vector<pair<bool, string>>> rows = {
			    {{false, "products"}, {false, "id"}},
			    {{false, "str_items"}, {false, "sku"}},
			    {{false, "tenant_items"}, {false, "tenant_id"}},
			    {{false, "tenant_items"}, {false, "item_id"}},
			};
			SendResultSet(client, seq_id, cols, rows);
			return true;
		}

		bool is_data_select = StringUtil::StartsWith(upper, "SELECT") && StringUtil::Contains(sql, "`shop`.");
		if (is_data_select && drop_after_next_data_query.exchange(false)) {
			return false;
		}

		string exec_sql;
		exec_sql.reserve(sql.size());
		bool in_sq = false;
		for (idx_t i = 0; i < sql.size(); i++) {
			char ch = sql[i];
			if (!in_sq) {
				if (ch == '`') {
					exec_sql.push_back('"');
				} else {
					if (ch == '\'') {
						in_sq = true;
					}
					exec_sql.push_back(ch);
				}
			} else {
				if (ch == '\\' && i + 1 < sql.size()) {
					char nxt = sql[i + 1];
					if (nxt == '\\' || nxt == '\'' || nxt == '"') {
						exec_sql.push_back(nxt);
						i++;
						continue;
					}
				}
				if (ch == '\'') {
					if (i + 1 < sql.size() && sql[i + 1] == '\'') {
						exec_sql.append("''");
						i++;
						continue;
					}
					in_sq = false;
				}
				exec_sql.push_back(ch);
			}
		}
		auto upper_exec = StringUtil::Upper(exec_sql);
		if (StringUtil::EndsWith(upper_exec, " FOR UPDATE")) {
			exec_sql = exec_sql.substr(0, exec_sql.size() - 11);
		}
		lock_guard<mutex> guard(db_lock);
		Connection con(backing_db);
		auto res = con.Query(exec_sql);
		if (res->HasError()) {
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1064, "42000", res->GetError()), seq_id);
			return true;
		}
		if (StringUtil::StartsWith(upper, "SELECT")) {
			vector<MysqlColumnDef41> cols;
			auto &names = res->GetNames();
			auto &types = res->GetTypes();
			for (idx_t c = 0; c < res->ColumnCount(); c++) {
				uint8_t ft = MysqlFieldType::VAR_STRING;
				if (types[c].id() == LogicalTypeId::INTEGER || types[c].id() == LogicalTypeId::BIGINT) {
					ft = MysqlFieldType::LONG;
				} else if (types[c].id() == LogicalTypeId::DOUBLE) {
					ft = MysqlFieldType::DOUBLE;
				}
				cols.push_back(MakeCol(names[c].GetIdentifierName(), ft));
			}
			vector<vector<pair<bool, string>>> rows;
			auto &col_data = res->Collection();
			for (idx_t r = 0; r < res->RowCount(); r++) {
				vector<pair<bool, string>> row_vals;
				for (idx_t c = 0; c < res->ColumnCount(); c++) {
					auto val = col_data.GetValue(c, r);
					row_vals.emplace_back(val.IsNull(), val.IsNull() ? "" : val.ToString());
				}
				rows.push_back(std::move(row_vals));
			}
			SendResultSet(client, seq_id, cols, rows);
		} else {
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(1, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
		}
		return true;
	}

	void HandleClient(MysqlSocket client) {
		try {
			vector<uint8_t> scramble = {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '1', '2',
			                            '3', '4', '5', '6', '7', '8', '9', '0', 'X', 'Y'};
			uint32_t caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::CONNECT_WITH_DB |
			                MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS | MysqlCap::SECURE_CONNECTION |
			                MysqlCap::PLUGIN_AUTH | MysqlCap::MULTI_RESULTS;
			vector<uint8_t> greeting;
			MysqlWireCodec::WriteUInt8(greeting, 0x0A);
			MysqlWireCodec::WriteNulString(greeting, "8.0.36-graft-perf");
			MysqlWireCodec::WriteUInt32LE(greeting, 42);
			MysqlWireCodec::WriteBytes(greeting, scramble.data(), 8);
			MysqlWireCodec::WriteUInt8(greeting, 0x00);
			MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>(caps & 0xFFFF));
			MysqlWireCodec::WriteUInt8(greeting, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
			MysqlWireCodec::WriteUInt16LE(greeting, MysqlServerStatus::AUTOCOMMIT);
			MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>((caps >> 16) & 0xFFFF));
			MysqlWireCodec::WriteUInt8(greeting, 21);
			for (idx_t i = 0; i < 10; i++) {
				greeting.push_back(0);
			}
			MysqlWireCodec::WriteBytes(greeting, scramble.data() + 8, 12);
			MysqlWireCodec::WriteUInt8(greeting, 0x00);
			MysqlWireCodec::WriteNulString(greeting, "caching_sha2_password");

			uint8_t seq_id = 0;
			client.SendMysqlPacket(greeting, seq_id);

			vector<uint8_t> resp;
			uint8_t resp_seq = 0;
			if (!client.TryRecvMysqlPacket(resp, resp_seq) || resp.size() < 32) {
				return;
			}
			seq_id = static_cast<uint8_t>(resp_seq + 1);
			idx_t pos = 0;
			uint32_t cli_caps = MysqlWireCodec::ReadUInt32LE(resp, pos);
			pos += 4 + 1 + 23;
			(void)MysqlWireCodec::ReadNulString(resp, pos);
			string auth_bytes;
			if ((cli_caps & MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0) {
				auth_bytes = MysqlWireCodec::ReadLenEncString(resp, pos);
			} else {
				uint8_t alen = MysqlWireCodec::ReadUInt8(resp, pos);
				auth_bytes = MysqlWireCodec::ReadBytesAsString(resp, pos, alen);
			}
			vector<uint8_t> cli_auth(auth_bytes.begin(), auth_bytes.end());
			auto expected_token = MysqlAuthCrypto::ComputeCachingSha2Response(expected_password, scramble);
			if (cli_auth != expected_token) {
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1045, "28000", "Access denied"), seq_id);
				return;
			}
			client.SendMysqlPacket({0x01, 0x03}, seq_id);
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
			connect_count++;

			while (running.load()) {
				uint8_t cmd_seq = 0;
				vector<uint8_t> pkt;
				if (!client.TryRecvMysqlPacket(pkt, cmd_seq) || pkt.empty()) {
					return;
				}
				seq_id = static_cast<uint8_t>(cmd_seq + 1);
				uint8_t cmd = pkt[0];
				if (cmd == 0x01) { // COM_QUIT
					return;
				}
				if (cmd == 0x03) { // COM_QUERY
					string sql(reinterpret_cast<const char *>(pkt.data() + 1), pkt.size() - 1);
					if (!HandleQuery(client, seq_id, sql)) {
						return;
					}
				} else {
					client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1047, "08S01", "Unsupported command"),
					                       seq_id);
				}
			}
		} catch (...) {
		}
	}

	void ServeLoop() {
		while (running.load()) {
			auto cli = TcpSocket::Accept(listen_fd);
			if (!cli.IsValid()) {
				break;
			}
			auto sp = make_shared_ptr<TcpSocket>(std::move(cli));
			client_threads.emplace_back([this, sp]() { HandleClient(MysqlSocket(std::move(*sp))); });
		}
	}

	DuckDB backing_db;
	mutex db_lock;
	string expected_password;
	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> connect_count;
	atomic<idx_t> query_count;
	atomic<bool> drop_after_next_data_query;
	thread server_thread;
	vector<thread> client_threads;
};

IcebergSchema MakePerfIcebergSchema(bool include_id_pk = true) {
	IcebergSchema s;
	s.schema_id = 0;
	int32_t next_id = 1;
	s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, next_id, true));
	s.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, next_id, false));
	s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, next_id, false));
	s.fields.push_back(IcebergField::FromDuckType("note", LogicalType::VARCHAR, next_id, false));
	if (include_id_pk) {
		s.identifier_field_ids = {1};
	}
	return s;
}

IcebergLoadedTable BuildMultiFileIcebergTable(const string &tbl_dir, idx_t num_files, idx_t rows_per_file) {
	auto schema = MakePerfIcebergSchema(true);
	auto make_rows = [&](idx_t start_id, idx_t count) {
		vector<unordered_map<string, Value>> rows;
		rows.reserve(count);
		for (idx_t i = 0; i < count; i++) {
			int32_t id = static_cast<int32_t>(start_id + i);
			rows.push_back({{"id", Value::INTEGER(id)},
			                {"name", Value("item_" + to_string(id))},
			                {"price", Value::DOUBLE(id * 10.0)},
			                {"note", (id % 2 == 0) ? Value("even") : Value(LogicalType::VARCHAR)}});
		}
		return rows;
	};

	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema, make_rows(1, rows_per_file));
	IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));
	int64_t snap_id = created.metadata.current_snapshot_id;
	for (idx_t f = 1; f < num_files; f++) {
		IcebergCommitRequest req;
		req.namespace_name = "default";
		req.table_name = IcebergPathUtil::BaseName(tbl_dir);
		req.table_location = created.table_location;
		req.base_snapshot_id = snap_id;
		req.base_schema_id = 0;
		req.pk_columns = {"id"};
		req.orig_upstream_columns = {"id", "name", "price", "note"};
		for (auto &r : make_rows(f * 100 + 1, rows_per_file)) {
			IcebergCommitRowChange ch;
			ch.kind = IcebergCommitRowChange::Kind::INSERT;
			ch.new_row_vals = r;
			ch.pk_key = PgOverlayHelpers::ComputePkKey(req.pk_columns, r);
			req.row_changes.push_back(std::move(ch));
		}
		auto res = client.CommitChanges(req);
		snap_id = res.new_snapshot_id;
	}
	return client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir));
}

} // namespace

//===--------------------------------------------------------------------===//
// 1. PG & MySQL Connection Pooling
//===--------------------------------------------------------------------===//
TEST_CASE("Graft Perf: PG and MySQL connection pooling, broken socket recovery, dirty TX discard, and isolation",
          "[graft_perf]") {
	SECTION("PostgreSQL pool reuse, broken socket recovery, dirty TX discard, and credential/db isolation") {
		PerfMockPgServer mock("secret");
		uint16_t port = mock.Start();
		const string base_uri = "postgres://postgres:secret@127.0.0.1:" + to_string(port) + "/demo?schema=public";

		{
			string store_path = TestCreatePath("perf_pg_pool.graft");
			DeleteDatabase(store_path);
			DuckDB db(store_path);
			Connection con(db);
			UpstreamConnectionPool::ResetForTests(*con.context);

			REQUIRE_NO_FAIL(con.Query("MOUNT '" + base_uri + "';"));
			auto stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.total_connects == 1);

			for (int i = 0; i < 5; i++) {
				auto r = con.Query("SELECT count(*), sum(price) FROM products;");
				REQUIRE_NO_FAIL(*r);
				REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
				REQUIRE(r->Collection().GetValue(1, 0).GetValue<double>() == Approx(160.0));
			}
			stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.total_connects == 1);
			REQUIRE(stats.pool_hits >= 5);
			REQUIRE(mock.GetConnectCount() == 1);

			// Server-side broken/closed socket recovery on read-only query
			mock.SetDropAfterNextDataQuery(true);
			auto r_recover = con.Query("SELECT id, name FROM products ORDER BY id;");
			REQUIRE_NO_FAIL(*r_recover);
			REQUIRE(r_recover->RowCount() == 3);
			REQUIRE(mock.GetConnectCount() == 2);
			stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.total_connects == 2);

			// Dirty transaction discard via direct lease
			{
				auto lease = UpstreamConnectionPool::Acquire(*con.context, base_uri);
				lease.MarkDirty();
			}
			stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.dirty_discards >= 1);
			REQUIRE(stats.idle_connections == 0);

			// Dirty transaction discard via failed PUSH BRANCH mid-transaction
			REQUIRE_NO_FAIL(con.Query("CREATE BRANCH exp_fail;"));
			REQUIRE_NO_FAIL(con.Query("USE BRANCH exp_fail;"));
			REQUIRE_NO_FAIL(con.Query("INSERT INTO products VALUES (99, 'fail_row', 999.0);"));
			REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'insert to fail';"));
			mock.SetFailNextInsert(true);
			auto push_err = con.Query("PUSH BRANCH exp_fail;");
			REQUIRE(push_err->HasError());
			auto after_fail_stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(after_fail_stats.dirty_discards >= 2);

			// Following read-only query still succeeds on a clean connection
			REQUIRE_NO_FAIL(con.Query("USE BRANCH main;"));
			auto r_after = con.Query("SELECT count(*) FROM products;");
			REQUIRE_NO_FAIL(*r_after);
			REQUIRE(r_after->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);

			// Pool isolation by credentials & database
			UpstreamConnectionPool::ResetForTests(*con.context);
			{
				auto l1 = UpstreamConnectionPool::Acquire(
				    *con.context, "postgres://postgres:secret@127.0.0.1:" + to_string(port) + "/db_alpha");
				REQUIRE(!l1.WasReused());
			}
			REQUIRE(UpstreamConnectionPool::GetStats(*con.context).total_connects == 1);

			// Different database must NOT reuse db_alpha's pooled connection
			{
				auto l2 = UpstreamConnectionPool::Acquire(
				    *con.context, "postgres://postgres:secret@127.0.0.1:" + to_string(port) + "/db_beta");
				REQUIRE(!l2.WasReused());
				REQUIRE(mock.GetLastDatabase() == "db_beta");
			}
			REQUIRE(UpstreamConnectionPool::GetStats(*con.context).total_connects == 2);

			// Different password must NOT reuse wrong-credential pooled entry (and fails auth on mock)
			REQUIRE_THROWS(UpstreamConnectionPool::Acquire(
			    *con.context, "postgres://postgres:wrong_pw@127.0.0.1:" + to_string(port) + "/db_alpha"));
		}
		mock.Stop();
	}

	SECTION("MySQL pool reuse and broken socket recovery") {
		PerfMockMysqlServer mock("secret");
		uint16_t port = mock.Start();
		const string base_uri = "mysql://root:secret@127.0.0.1:" + to_string(port) + "/shop";

		{
			string store_path = TestCreatePath("perf_mysql_pool.graft");
			DeleteDatabase(store_path);
			DuckDB db(store_path);
			Connection con(db);
			UpstreamConnectionPool::ResetForTests(*con.context);

			REQUIRE_NO_FAIL(con.Query("MOUNT '" + base_uri + "';"));
			auto stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.total_connects == 1);

			for (int i = 0; i < 5; i++) {
				auto r = con.Query("SELECT count(*), sum(price) FROM products;");
				REQUIRE_NO_FAIL(*r);
				REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
				REQUIRE(r->Collection().GetValue(1, 0).GetValue<double>() == Approx(160.0));
			}
			stats = UpstreamConnectionPool::GetStats(*con.context);
			REQUIRE(stats.total_connects == 1);
			REQUIRE(stats.pool_hits >= 5);
			REQUIRE(mock.GetConnectCount() == 1);

			// Server-side broken/closed socket recovery on read-only query
			mock.SetDropAfterNextDataQuery(true);
			auto r_recover = con.Query("SELECT id, name FROM products ORDER BY id;");
			REQUIRE_NO_FAIL(*r_recover);
			REQUIRE(r_recover->RowCount() == 3);
			REQUIRE(mock.GetConnectCount() == 2);
		}
		mock.Stop();
	}
}

//===--------------------------------------------------------------------===//
// 2. Iceberg Metadata, Manifest, Parquet Schema Caching
//===--------------------------------------------------------------------===//
TEST_CASE("Graft Perf: Iceberg metadata, manifest list, manifest, and parquet schema caching + invalidation",
          "[graft_perf]") {
	string tbl_dir = MakePerfIcebergDir("perf_iceberg_meta_cache");
	BuildMultiFileIcebergTable(tbl_dir, 3, 5);

	string store_path = TestCreatePath("perf_iceberg_meta_cache.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);
	IcebergScanEngine::ResetCacheStats();

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

	// Filtered queries bypass full-snapshot cache so metadata/manifest/parquet-schema caches are exercised directly.
	auto r1 = con.Query("SELECT id, name FROM products WHERE id = 102;");
	REQUIRE_NO_FAIL(*r1);
	REQUIRE(r1->RowCount() == 1);

	auto r2 = con.Query("SELECT id, name FROM products WHERE id = 103;");
	REQUIRE_NO_FAIL(*r2);
	REQUIRE(r2->RowCount() == 1);

	auto r3 = con.Query("SELECT id, name FROM products WHERE id = 104;");
	REQUIRE_NO_FAIL(*r3);
	REQUIRE(r3->RowCount() == 1);

	auto cs = IcebergScanEngine::GetCacheStats();
	REQUIRE(cs.metadata_hits >= 1);
	REQUIRE(cs.manifest_list_hits >= 1);
	REQUIRE(cs.manifest_hits >= 1);
	REQUIRE(cs.parquet_schema_hits >= 1);

	// Commit a new snapshot to the Iceberg table and verify LoadTable invalidates/bypasses stale metadata.
	IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));
	auto before = client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir), "", "", con.context.get());
	auto prev_snap_id = before.metadata.current_snapshot_id;

	IcebergCommitRequest req;
	req.namespace_name = "default";
	req.table_name = IcebergPathUtil::BaseName(tbl_dir);
	req.table_location = before.table_location;
	req.base_snapshot_id = prev_snap_id;
	req.base_schema_id = 0;
	req.pk_columns = {"id"};
	req.orig_upstream_columns = {"id", "name", "price", "note"};
	{
		IcebergCommitRowChange ch;
		ch.kind = IcebergCommitRowChange::Kind::INSERT;
		ch.new_row_vals = {{"id", Value::INTEGER(999)},
		                   {"name", Value("new_snap_item")},
		                   {"price", Value::DOUBLE(999.0)},
		                   {"note", Value("fresh")}};
		ch.pk_key = PgOverlayHelpers::ComputePkKey(req.pk_columns, ch.new_row_vals);
		req.row_changes.push_back(std::move(ch));
	}
	auto commit_res = client.CommitChanges(req);
	REQUIRE(commit_res.new_snapshot_id != prev_snap_id);

	// Loading via latest metadata path must observe the new snapshot.
	auto after = client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir), "", "", con.context.get());
	REQUIRE(after.metadata.current_snapshot_id == commit_res.new_snapshot_id);

	// Also verify in-place overwrite of a pinned metadata file invalidates by size/mtime.
	string pinned_path = IcebergPathUtil::UriToLocalPath(after.metadata_location);
	auto mutated_meta = after.metadata;
	mutated_meta.properties["graft-in-place-test"] = "updated";
	{
		auto fs = FileSystem::CreateLocal();
		auto fh =
		    fs->OpenFile(pinned_path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
		string json_str = IcebergMetadataCodec::WriteMetadataJson(mutated_meta);
		fs->Write(*fh, &json_str[0], static_cast<int64_t>(json_str.size()), 0);
		fh->Sync();
	}
	auto reloaded =
	    client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir), after.metadata_location, "", con.context.get());
	REQUIRE(reloaded.metadata.properties.at("graft-in-place-test") == "updated");
}

//===--------------------------------------------------------------------===//
// 3. Merged read_parquet([...]) Snapshot Scans
//===--------------------------------------------------------------------===//
TEST_CASE("Graft Perf: Merged read_parquet([...]) multi-file, schema-evolved, and Pos/Eq delete scans",
          "[graft_perf]") {
	SECTION("Homogeneous 4-file Iceberg snapshot scans in a single merged read_parquet batch") {
		string tbl_dir = MakePerfIcebergDir("perf_iceberg_merged_4files");
		BuildMultiFileIcebergTable(tbl_dir, 4, 3);

		string store_path = TestCreatePath("perf_iceberg_merged_4files.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();

		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));
		auto res = con.Query("SELECT id, name, price FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*res);
		REQUIRE(res->RowCount() == 12);
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(res->Collection().GetValue(0, 11).GetValue<int32_t>() == 303);

		auto cs = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs.merged_parquet_batches == 1);
	}

	SECTION("Schema-evolved multi-file snapshot with INT->BIGINT widening and Position/Equality deletes") {
		string tbl_dir = MakePerfIcebergDir("perf_iceberg_evo_merged");
		IcebergSchema s0;
		s0.schema_id = 0;
		int32_t fid = 1;
		s0.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
		s0.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, fid, false));
		s0.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, fid, false));
		s0.identifier_field_ids = {1};

		vector<unordered_map<string, Value>> rows0 = {
		    {{"id", Value::INTEGER(1)}, {"name", Value("old_1")}, {"price", Value::DOUBLE(10.0)}},
		    {{"id", Value::INTEGER(2)}, {"name", Value("old_2")}, {"price", Value::DOUBLE(20.0)}},
		    {{"id", Value::INTEGER(3)}, {"name", Value("old_3")}, {"price", Value::DOUBLE(30.0)}},
		};
		auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, s0, rows0);

		// Evolve schema: widen id INT -> BIGINT and add column tag VARCHAR
		string meta_dir = IcebergPathUtil::JoinPath(tbl_dir, "metadata");
		string data_dir = IcebergPathUtil::JoinPath(tbl_dir, "data");
		auto meta = created.metadata;
		IcebergSchema s1 = s0;
		s1.schema_id = 1;
		s1.fields[0].iceberg_type = "long";
		s1.fields[0].duck_type = LogicalType::BIGINT;
		int32_t next_fid = meta.last_column_id + 1;
		s1.fields.push_back(IcebergField::FromDuckType("tag", LogicalType::VARCHAR, next_fid, false));
		meta.last_column_id = next_fid - 1;
		meta.current_schema_id = 1;
		meta.schemas.push_back(s1);
		meta.snapshots[0].schema_id = 1;
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "v2.metadata.json"),
		                  IcebergMetadataCodec::WriteMetadataJson(meta));
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "2");

		IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));

		// Append File 2 using evolved schema (BIGINT id + tag)
		IcebergCommitRequest req_ins;
		req_ins.namespace_name = "default";
		req_ins.table_name = IcebergPathUtil::BaseName(tbl_dir);
		req_ins.table_location = created.table_location;
		req_ins.base_snapshot_id = meta.current_snapshot_id;
		req_ins.base_schema_id = 1;
		req_ins.pk_columns = {"id"};
		req_ins.orig_upstream_columns = {"id", "name", "price", "tag"};
		for (int64_t id : {4, 5}) {
			IcebergCommitRowChange ch;
			ch.kind = IcebergCommitRowChange::Kind::INSERT;
			ch.new_row_vals = {{"id", Value::BIGINT(id)},
			                   {"name", Value("new_" + to_string(id))},
			                   {"price", Value::DOUBLE(id * 10.0)},
			                   {"tag", Value("evo")}};
			ch.pk_key = PgOverlayHelpers::ComputePkKey(req_ins.pk_columns, ch.new_row_vals);
			req_ins.row_changes.push_back(std::move(ch));
		}
		auto snap2 = client.CommitChanges(req_ins);

		// Position Delete id=2 (from old File 1) via CommitChanges
		IcebergCommitRequest req_del;
		req_del.namespace_name = "default";
		req_del.table_name = IcebergPathUtil::BaseName(tbl_dir);
		req_del.table_location = created.table_location;
		req_del.base_snapshot_id = snap2.new_snapshot_id;
		req_del.base_schema_id = 1;
		req_del.pk_columns = {"id"};
		req_del.orig_upstream_columns = {"id", "name", "price", "tag"};
		{
			IcebergCommitRowChange ch;
			ch.kind = IcebergCommitRowChange::Kind::DELETE_ROW;
			ch.orig_base_vals = {{"id", Value::BIGINT(2)},
			                     {"name", Value("old_2")},
			                     {"price", Value::DOUBLE(20.0)},
			                     {"tag", Value(LogicalType::VARCHAR)}};
			ch.pk_key = PgOverlayHelpers::ComputePkKey(req_del.pk_columns, ch.orig_base_vals);
			req_del.row_changes.push_back(std::move(ch));
		}
		auto snap3 = client.CommitChanges(req_del);
		REQUIRE(snap3.delete_files_written == 1);

		// Equality Delete id=4 (from evolved File 2)
		auto loaded3 = client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir));
		auto meta3 = loaded3.metadata;
		string eq_del_local = IcebergPathUtil::JoinPath(data_dir, "eq-del-id4.parquet");
		{
			DuckDB scratch(nullptr);
			Connection pq(scratch);
			REQUIRE_NO_FAIL(pq.Query("COPY (SELECT 4::BIGINT AS id) TO '" +
			                         StringUtil::Replace(eq_del_local, "'", "''") +
			                         "' (FORMAT PARQUET, FIELD_IDS {'id': 1});"));
		}
		auto fs = FileSystem::CreateLocal();
		auto fh = fs->OpenFile(eq_del_local, FileOpenFlags::FILE_FLAGS_READ);
		int64_t eq_size = fs->GetFileSize(*fh);

		int64_t seq4 = meta3.last_sequence_number + 1;
		int64_t snap4_id = snap3.new_snapshot_id + 100;
		IcebergManifestEntry eq_me;
		eq_me.status = IcebergManifestStatus::ADDED;
		eq_me.snapshot_id = snap4_id;
		eq_me.sequence_number = seq4;
		eq_me.file_sequence_number = seq4;
		eq_me.data_file.content = IcebergDataFileContent::EQUALITY_DELETES;
		eq_me.data_file.file_path = IcebergPathUtil::LocalPathToFileUri(eq_del_local);
		eq_me.data_file.file_format = "PARQUET";
		eq_me.data_file.record_count = 1;
		eq_me.data_file.file_size_in_bytes = eq_size;
		eq_me.data_file.equality_ids = {1};

		string eq_manifest_local = IcebergPathUtil::JoinPath(meta_dir, "eq-del-m4.avro");
		int64_t eq_mlen = IcebergManifestCodec::WriteManifestFile(eq_manifest_local, meta3, s1, snap4_id,
		                                                          IcebergManifestContent::DELETES, {eq_me});
		auto prev_ml = IcebergManifestCodec::ReadManifestList(IcebergPathUtil::ResolveToLocalPath(
		    meta3.location, meta3.FindSnapshot(snap3.new_snapshot_id)->manifest_list));
		IcebergManifestListEntry eq_mle;
		eq_mle.manifest_path = IcebergPathUtil::LocalPathToFileUri(eq_manifest_local);
		eq_mle.manifest_length = eq_mlen;
		eq_mle.content = IcebergManifestContent::DELETES;
		eq_mle.sequence_number = seq4;
		eq_mle.min_sequence_number = seq4;
		eq_mle.added_snapshot_id = snap4_id;
		eq_mle.added_files_count = 1;
		eq_mle.added_rows_count = 1;
		prev_ml.push_back(eq_mle);

		string ml4_local = IcebergPathUtil::JoinPath(meta_dir, "snap-seq4.avro");
		IcebergManifestCodec::WriteManifestList(ml4_local, prev_ml, snap4_id, snap3.new_snapshot_id, seq4);

		IcebergSnapshot s4;
		s4.snapshot_id = snap4_id;
		s4.parent_snapshot_id = snap3.new_snapshot_id;
		s4.sequence_number = seq4;
		s4.timestamp_ms = meta3.last_updated_ms + 1000;
		s4.manifest_list = IcebergPathUtil::LocalPathToFileUri(ml4_local);
		s4.schema_id = 1;
		meta3.last_sequence_number = seq4;
		meta3.current_snapshot_id = snap4_id;
		meta3.snapshots.push_back(s4);
		meta3.refs["main"] = {snap4_id, "branch", -1, -1, -1};
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "v5.metadata.json"),
		                  IcebergMetadataCodec::WriteMetadataJson(meta3));
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "5");

		string store_path = TestCreatePath("perf_iceberg_evo_merged.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();

		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));
		auto res = con.Query("SELECT id, name, price, tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*res);
		// Surviving rows: 1 (old), 3 (old), 5 (new)
		REQUIRE(res->RowCount() == 3);
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
		REQUIRE(res->Collection().GetValue(3, 0).IsNull());
		REQUIRE(res->Collection().GetValue(0, 1).GetValue<int64_t>() == 3);
		REQUIRE(res->Collection().GetValue(3, 1).IsNull());
		REQUIRE(res->Collection().GetValue(0, 2).GetValue<int64_t>() == 5);
		REQUIRE(res->Collection().GetValue(3, 2).GetValue<string>() == "evo");
		REQUIRE(IcebergScanEngine::GetCacheStats().merged_parquet_batches == 2);
	}

	SECTION("Position Delete with relative file_path against absolute manifest data file URI (merged & cached)") {
		string tbl_dir = MakePerfIcebergDir("perf_iceberg_rel_pos_del");
		auto loaded = BuildMultiFileIcebergTable(tbl_dir, 2, 3); // File 1: 1..3, File 2: 101..103 (file:/// URIs)
		auto meta = loaded.metadata;
		auto &schema = meta.schemas[0];
		int64_t prev_snap = meta.current_snapshot_id;

		string prev_ml_local =
		    IcebergPathUtil::ResolveToLocalPath(meta.location, meta.FindSnapshot(prev_snap)->manifest_list);
		auto ml_entries = IcebergManifestCodec::ReadManifestList(prev_ml_local);
		REQUIRE(!ml_entries.empty());
		string first_data_manifest = IcebergPathUtil::ResolveToLocalPath(meta.location, ml_entries[0].manifest_path);
		auto data_entries = IcebergManifestCodec::ReadManifestFile(first_data_manifest, ml_entries[0]);
		REQUIRE(!data_entries.empty());
		string abs_data_uri = data_entries[0].data_file.file_path;
		REQUIRE(StringUtil::StartsWith(abs_data_uri, "file://"));
		string rel_data_path = "data/" + IcebergPathUtil::BaseName(abs_data_uri);

		// Position Delete Parquet file uses relative file_path ("data/<file>.parquet") deleting pos=1 (id=2).
		string meta_dir = IcebergPathUtil::JoinPath(tbl_dir, "metadata");
		string data_dir = IcebergPathUtil::JoinPath(tbl_dir, "data");
		string pos_del_local = IcebergPathUtil::JoinPath(data_dir, "rel-pos-del.parquet");
		{
			DuckDB scratch(nullptr);
			Connection pq(scratch);
			REQUIRE_NO_FAIL(pq.Query("COPY (SELECT '" + StringUtil::Replace(rel_data_path, "'", "''") +
			                         "'::VARCHAR AS file_path, 1::BIGINT AS pos) TO '" +
			                         StringUtil::Replace(pos_del_local, "'", "''") +
			                         "' (FORMAT PARQUET, FIELD_IDS {'file_path': 2147483546, 'pos': 2147483545});"));
		}
		auto fs = FileSystem::CreateLocal();
		auto fh = fs->OpenFile(pos_del_local, FileOpenFlags::FILE_FLAGS_READ);
		int64_t pd_size = fs->GetFileSize(*fh);

		int64_t seq_next = meta.last_sequence_number + 1;
		int64_t snap_next = prev_snap + 100;
		IcebergManifestEntry pd_me;
		pd_me.status = IcebergManifestStatus::ADDED;
		pd_me.snapshot_id = snap_next;
		pd_me.sequence_number = seq_next;
		pd_me.file_sequence_number = seq_next;
		pd_me.data_file.content = IcebergDataFileContent::POSITION_DELETES;
		pd_me.data_file.file_path = IcebergPathUtil::LocalPathToFileUri(pos_del_local);
		pd_me.data_file.file_format = "PARQUET";
		pd_me.data_file.record_count = 1;
		pd_me.data_file.file_size_in_bytes = pd_size;

		string pd_manifest_local = IcebergPathUtil::JoinPath(meta_dir, "rel-pos-del-m.avro");
		int64_t pd_mlen = IcebergManifestCodec::WriteManifestFile(pd_manifest_local, meta, schema, snap_next,
		                                                          IcebergManifestContent::DELETES, {pd_me});
		IcebergManifestListEntry pd_mle;
		pd_mle.manifest_path = IcebergPathUtil::LocalPathToFileUri(pd_manifest_local);
		pd_mle.manifest_length = pd_mlen;
		pd_mle.content = IcebergManifestContent::DELETES;
		pd_mle.sequence_number = seq_next;
		pd_mle.min_sequence_number = seq_next;
		pd_mle.added_snapshot_id = snap_next;
		pd_mle.added_files_count = 1;
		pd_mle.added_rows_count = 1;
		ml_entries.push_back(pd_mle);

		string ml_next_local = IcebergPathUtil::JoinPath(meta_dir, "snap-rel-pos-del.avro");
		IcebergManifestCodec::WriteManifestList(ml_next_local, ml_entries, snap_next, prev_snap, seq_next);

		IcebergSnapshot s_next;
		s_next.snapshot_id = snap_next;
		s_next.parent_snapshot_id = prev_snap;
		s_next.sequence_number = seq_next;
		s_next.timestamp_ms = meta.last_updated_ms + 1000;
		s_next.manifest_list = IcebergPathUtil::LocalPathToFileUri(ml_next_local);
		s_next.schema_id = 0;
		meta.last_sequence_number = seq_next;
		meta.current_snapshot_id = snap_next;
		meta.snapshots.push_back(s_next);
		meta.refs["main"] = {snap_next, "branch", -1, -1, -1};
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "v3.metadata.json"),
		                  IcebergMetadataCodec::WriteMetadataJson(meta));
		WritePerfTextFile(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "3");

		string store_path = TestCreatePath("perf_iceberg_rel_pos_del.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();
		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

		// Cold merged multi-file scan must exclude id=2 -> surviving: 1, 3, 101, 102, 103
		auto cold_res = con.Query("SELECT id FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*cold_res);
		REQUIRE(cold_res->RowCount() == 5);
		REQUIRE(cold_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(cold_res->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);
		REQUIRE(cold_res->Collection().GetValue(0, 2).GetValue<int32_t>() == 101);
		auto st_cold = IcebergScanEngine::GetCacheStats();
		REQUIRE(st_cold.merged_parquet_batches == 1);
		REQUIRE(st_cold.snapshot_data_misses == 1);

		// Warm cached snapshot scan must also exclude id=2
		auto warm_res = con.Query("SELECT count(*), sum(id) FROM products;");
		REQUIRE_NO_FAIL(*warm_res);
		REQUIRE(warm_res->Collection().GetValue(0, 0).GetValue<int64_t>() == 5);
		REQUIRE(warm_res->Collection().GetValue(1, 0).GetValue<int64_t>() == 310);
		REQUIRE(IcebergScanEngine::GetCacheStats().snapshot_data_hits >= 1);
	}
}

//===--------------------------------------------------------------------===//
// 4. Pre-Compiled Vectorized Filter Evaluation
//===--------------------------------------------------------------------===//
TEST_CASE("Graft Perf: Pre-compiled vectorized filters across base, delta, and ALTER TABLE ADD COLUMN",
          "[graft_perf]") {
	string tbl_dir = MakePerfIcebergDir("perf_vectorized_filters");
	auto schema = MakePerfIcebergSchema(true);
	vector<unordered_map<string, Value>> rows = {
	    {{"id", Value::INTEGER(1)}, {"name", Value("alpha")}, {"price", Value::DOUBLE(10.0)}, {"note", Value("a")}},
	    {{"id", Value::INTEGER(2)},
	     {"name", Value("beta")},
	     {"price", Value::DOUBLE(25.0)},
	     {"note", Value(LogicalType::VARCHAR)}},
	    {{"id", Value::INTEGER(3)}, {"name", Value("gamma")}, {"price", Value::DOUBLE(50.0)}, {"note", Value("c")}},
	    {{"id", Value::INTEGER(4)},
	     {"name", Value("delta")},
	     {"price", Value::DOUBLE(100.0)},
	     {"note", Value(LogicalType::VARCHAR)}},
	};
	IcebergCatalogClient::CreateLocalTable(tbl_dir, schema, rows);

	string store_path = TestCreatePath("perf_vectorized_filters.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH fexp;"));
	REQUIRE_NO_FAIL(con.Query("USE BRANCH fexp;"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'std';"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE products ADD COLUMN opt VARCHAR;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE products SET price = 75.0, tag = 'vip' WHERE id = 2;"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM products WHERE id = 3;"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO products VALUES (5, 'epsilon', 120.0, NULL, 'vip', 'promo');"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'filter setup';"));

	// Single-column =, <, >, IN, IS NULL, IS NOT NULL, AND/OR
	auto q_eq = con.Query("SELECT id FROM products WHERE name = 'beta' ORDER BY id;");
	REQUIRE_NO_FAIL(*q_eq);
	REQUIRE(q_eq->RowCount() == 1);
	REQUIRE(q_eq->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);

	auto q_range = con.Query("SELECT id FROM products WHERE price > 20.0 AND price < 110.0 ORDER BY id;");
	REQUIRE_NO_FAIL(*q_range);
	REQUIRE(q_range->RowCount() == 2);
	REQUIRE(q_range->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);
	REQUIRE(q_range->Collection().GetValue(0, 1).GetValue<int32_t>() == 4);

	auto q_in = con.Query("SELECT id FROM products WHERE id IN (1, 3, 5) ORDER BY id;");
	REQUIRE_NO_FAIL(*q_in);
	REQUIRE(q_in->RowCount() == 2);
	REQUIRE(q_in->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(q_in->Collection().GetValue(0, 1).GetValue<int32_t>() == 5);

	auto q_null = con.Query("SELECT id FROM products WHERE note IS NULL ORDER BY id;");
	REQUIRE_NO_FAIL(*q_null);
	REQUIRE(q_null->RowCount() == 3); // ids 2 (updated), 4 (base), 5 (inserted)

	auto q_notnull = con.Query("SELECT id FROM products WHERE note IS NOT NULL ORDER BY id;");
	REQUIRE_NO_FAIL(*q_notnull);
	REQUIRE(q_notnull->RowCount() == 1);
	REQUIRE(q_notnull->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);

	auto q_or = con.Query("SELECT id FROM products WHERE id = 1 OR price >= 100.0 ORDER BY id;");
	REQUIRE_NO_FAIL(*q_or);
	REQUIRE(q_or->RowCount() == 3); // 1, 4, 5

	// Multi-column + locally-added ALTER TABLE columns (both defaulted and NULL)
	auto q_local_eq = con.Query("SELECT id FROM products WHERE tag = 'vip' ORDER BY id;");
	REQUIRE_NO_FAIL(*q_local_eq);
	REQUIRE(q_local_eq->RowCount() == 2); // 2, 5

	auto q_local_std = con.Query("SELECT id FROM products WHERE tag = 'std' AND opt IS NULL ORDER BY id;");
	REQUIRE_NO_FAIL(*q_local_std);
	REQUIRE(q_local_std->RowCount() == 2); // 1, 4

	auto q_local_multi =
	    con.Query("SELECT id FROM products WHERE (tag = 'vip' AND opt IS NOT NULL) OR price = 10.0 ORDER BY id;");
	REQUIRE_NO_FAIL(*q_local_multi);
	REQUIRE(q_local_multi->RowCount() == 2); // 1, 5
}

//===--------------------------------------------------------------------===//
// 5. Vectorized MoR Across PG, MySQL, and Iceberg
//===--------------------------------------------------------------------===//
static void VerifyVectorizedMorSuite(Connection &con) {
	// 5A. Empty-delta zero-copy passthrough + projection WITHOUT selecting PK
	auto sum_empty = con.Query("SELECT sum(price), count(*) FROM products;");
	REQUIRE_NO_FAIL(*sum_empty);
	REQUIRE(sum_empty->Collection().GetValue(0, 0).GetValue<double>() == Approx(160.0));
	REQUIRE(sum_empty->Collection().GetValue(1, 0).GetValue<int64_t>() == 3);

	auto sum_str_empty = con.Query("SELECT sum(price) FROM str_items;");
	REQUIRE_NO_FAIL(*sum_str_empty);
	REQUIRE(sum_str_empty->Collection().GetValue(0, 0).GetValue<double>() == Approx(355.0));

	auto sum_comp_empty = con.Query("SELECT sum(price) FROM tenant_items;");
	REQUIRE_NO_FAIL(*sum_comp_empty);
	REQUIRE(sum_comp_empty->Collection().GetValue(0, 0).GetValue<double>() == Approx(160.0));

	// 5B. Non-empty delta with INSERT, UPDATE, DELETE, ALTER TABLE ADD COLUMN DEFAULT + DML need_row_id
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH mor_exp;"));
	REQUIRE_NO_FAIL(con.Query("USE BRANCH mor_exp;"));

	// Integer PK table (products): UPDATE & DELETE omitting PK in WHERE (need_row_id == true)
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'base_tag';"));
	REQUIRE_NO_FAIL(con.Query("UPDATE products SET price = 125.0 WHERE price > 80.0;"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM products WHERE name = 'pen';"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO products VALUES (4, 'desk', 300.0, 'new_tag');"));

	// VARCHAR PK with backslashes & quotes (str_items)
	REQUIRE_NO_FAIL(con.Query("UPDATE str_items SET price = 350.0 WHERE sku = 'desk\\oak';"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM str_items WHERE sku = 'pen''1';"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO str_items VALUES ('chair\"x\\y', 90.0, 4);"));

	// Composite PK (tenant_id, item_id)
	REQUIRE_NO_FAIL(con.Query("UPDATE tenant_items SET price = 25.0 WHERE tenant_id = 1 AND item_id = 10;"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM tenant_items WHERE tenant_id = 2 AND item_id = 10;"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO tenant_items VALUES (2, 30, 't2_c', 110.0);"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'mor mutations';"));

	// Verify active branch (mor_exp) MoR results
	auto p_res = con.Query("SELECT id, price, tag FROM products ORDER BY id;");
	REQUIRE_NO_FAIL(*p_res);
	REQUIRE(p_res->RowCount() == 3);
	REQUIRE(p_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(p_res->Collection().GetValue(1, 0).GetValue<double>() == Approx(125.0));
	REQUIRE(p_res->Collection().GetValue(2, 0).GetValue<string>() == "base_tag");
	REQUIRE(p_res->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);
	REQUIRE(p_res->Collection().GetValue(2, 1).GetValue<string>() == "base_tag");
	REQUIRE(p_res->Collection().GetValue(0, 2).GetValue<int32_t>() == 4);
	REQUIRE(p_res->Collection().GetValue(2, 2).GetValue<string>() == "new_tag");

	auto s_res = con.Query("SELECT sku, price FROM str_items ORDER BY sku;");
	REQUIRE_NO_FAIL(*s_res);
	REQUIRE(s_res->RowCount() == 3);
	REQUIRE(s_res->Collection().GetValue(0, 0).GetValue<string>() == "chair\"x\\y");
	REQUIRE(s_res->Collection().GetValue(0, 1).GetValue<string>() == "desk\\oak");
	REQUIRE(s_res->Collection().GetValue(1, 1).GetValue<double>() == Approx(350.0));
	REQUIRE(s_res->Collection().GetValue(0, 2).GetValue<string>() == "item\"a");

	auto t_res = con.Query("SELECT tenant_id, item_id, price FROM tenant_items ORDER BY tenant_id, item_id;");
	REQUIRE_NO_FAIL(*t_res);
	REQUIRE(t_res->RowCount() == 3);
	REQUIRE(t_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(t_res->Collection().GetValue(1, 0).GetValue<int32_t>() == 10);
	REQUIRE(t_res->Collection().GetValue(2, 0).GetValue<double>() == Approx(25.0));
	REQUIRE(t_res->Collection().GetValue(0, 2).GetValue<int32_t>() == 2);
	REQUIRE(t_res->Collection().GetValue(1, 2).GetValue<int32_t>() == 30);

	// Verify cross-branch AT (BRANCH => 'main') vs AT (BRANCH => 'mor_exp')
	auto cmp_res = con.Query("SELECT a.id, a.price, b.price FROM products a AT (BRANCH => 'main') "
	                         "JOIN products b AT (BRANCH => 'mor_exp') ON a.id = b.id WHERE a.price <> b.price;");
	REQUIRE_NO_FAIL(*cmp_res);
	REQUIRE(cmp_res->RowCount() == 1);
	REQUIRE(cmp_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);

	auto diff_str = con.Query("SELECT count(*) FROM DIFF('main', 'mor_exp', 'str_items');");
	REQUIRE_NO_FAIL(*diff_str);
	REQUIRE(diff_str->Collection().GetValue(0, 0).GetValue<int64_t>() == 3);
}

TEST_CASE("Graft Perf: Vectorized MoR across PG, MySQL, and Iceberg (empty-delta, INT/VARCHAR/composite PKs, DML)",
          "[graft_perf]") {
	SECTION("PostgreSQL Mock Vectorized MoR") {
		PerfMockPgServer mock("secret");
		uint16_t port = mock.Start();
		{
			string store_path = TestCreatePath("perf_mor_pg.graft");
			DeleteDatabase(store_path);
			DuckDB db(store_path);
			Connection con(db);
			REQUIRE_NO_FAIL(
			    con.Query("MOUNT 'postgres://postgres:secret@127.0.0.1:" + to_string(port) + "/demo?schema=public';"));
			VerifyVectorizedMorSuite(con);
		}
		mock.Stop();
	}

	SECTION("MySQL Mock Vectorized MoR") {
		PerfMockMysqlServer mock("secret");
		uint16_t port = mock.Start();
		{
			string store_path = TestCreatePath("perf_mor_mysql.graft");
			DeleteDatabase(store_path);
			DuckDB db(store_path);
			Connection con(db);
			REQUIRE_NO_FAIL(con.Query("MOUNT 'mysql://root:secret@127.0.0.1:" + to_string(port) + "/shop';"));
			VerifyVectorizedMorSuite(con);
		}
		mock.Stop();
	}

	SECTION("Iceberg Vectorized MoR") {
		string wh_dir = MakePerfIcebergDir("perf_mor_iceberg_wh");
		auto CreateWhTable = [&](const string &name, const IcebergSchema &s,
		                         const vector<unordered_map<string, Value>> &rows) {
			string tdir = IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(wh_dir, "shop"), name);
			IcebergCatalogClient::CreateLocalTable(tdir, s, rows);
		};

		// 1. products (INT PK)
		{
			IcebergSchema s;
			int32_t fid = 1;
			s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
			s.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, fid, false));
			s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, fid, false));
			s.identifier_field_ids = {1};
			CreateWhTable("products", s,
			              {{{"id", Value::INTEGER(1)}, {"name", Value("book")}, {"price", Value::DOUBLE(100.0)}},
			               {{"id", Value::INTEGER(2)}, {"name", Value("pen")}, {"price", Value::DOUBLE(10.0)}},
			               {{"id", Value::INTEGER(3)}, {"name", Value("lamp")}, {"price", Value::DOUBLE(50.0)}}});
		}
		// 2. str_items (VARCHAR PK)
		{
			IcebergSchema s;
			int32_t fid = 1;
			s.fields.push_back(IcebergField::FromDuckType("sku", LogicalType::VARCHAR, fid, true));
			s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, fid, false));
			s.fields.push_back(IcebergField::FromDuckType("qty", LogicalType::INTEGER, fid, false));
			s.identifier_field_ids = {1};
			CreateWhTable("str_items", s,
			              {{{"sku", Value("desk\\oak")}, {"price", Value::DOUBLE(300.0)}, {"qty", Value::INTEGER(2)}},
			               {{"sku", Value("pen'1")}, {"price", Value::DOUBLE(15.0)}, {"qty", Value::INTEGER(5)}},
			               {{"sku", Value("item\"a")}, {"price", Value::DOUBLE(40.0)}, {"qty", Value::INTEGER(1)}}});
		}
		// 3. tenant_items (Composite PK)
		{
			IcebergSchema s;
			int32_t fid = 1;
			s.fields.push_back(IcebergField::FromDuckType("tenant_id", LogicalType::INTEGER, fid, true));
			s.fields.push_back(IcebergField::FromDuckType("item_id", LogicalType::INTEGER, fid, true));
			s.fields.push_back(IcebergField::FromDuckType("label", LogicalType::VARCHAR, fid, false));
			s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, fid, false));
			s.identifier_field_ids = {1, 2};
			CreateWhTable("tenant_items", s,
			              {{{"tenant_id", Value::INTEGER(1)},
			                {"item_id", Value::INTEGER(10)},
			                {"label", Value("t1_a")},
			                {"price", Value::DOUBLE(20.0)}},
			               {{"tenant_id", Value::INTEGER(1)},
			                {"item_id", Value::INTEGER(20)},
			                {"label", Value("t1_b")},
			                {"price", Value::DOUBLE(60.0)}},
			               {{"tenant_id", Value::INTEGER(2)},
			                {"item_id", Value::INTEGER(10)},
			                {"label", Value("t2_a")},
			                {"price", Value::DOUBLE(80.0)}}});
		}

		string store_path = TestCreatePath("perf_mor_iceberg.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + wh_dir + "' SCHEMA 'shop';"));
		VerifyVectorizedMorSuite(con);
	}
}

//===--------------------------------------------------------------------===//
// 6. Immutable Iceberg Snapshot ColumnDataCollection Caching
//===--------------------------------------------------------------------===//
TEST_CASE("Graft Perf: Immutable Iceberg snapshot ColumnDataCollection caching, pruning guard, and budget guard",
          "[graft_perf]") {
	string tbl_dir = MakePerfIcebergDir("perf_snap_cache");
	BuildMultiFileIcebergTable(tbl_dir, 3, 5); // 15 rows across 3 files: 1..5, 101..105, 201..205

	SECTION("Cold unfiltered populates cache; subsequent varied projections/filters hit cache with 0 Parquet reads") {
		string store_path = TestCreatePath("perf_snap_cache_hit.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();

		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

		// Cold unfiltered scan populates snapshot cache
		auto r1 = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*r1);
		REQUIRE(r1->Collection().GetValue(0, 0).GetValue<int64_t>() == 15);
		auto cs1 = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs1.snapshot_data_misses == 1);
		REQUIRE(cs1.snapshot_data_hits == 0);
		idx_t batches_after_cold = cs1.merged_parquet_batches;
		REQUIRE(batches_after_cold == 1);

		// Subsequent queries with different projections and filters hit snapshot cache with 0 extra Parquet reads
		auto r2 = con.Query("SELECT name FROM products WHERE price > 1000.0 ORDER BY id;");
		REQUIRE_NO_FAIL(*r2);
		REQUIRE(r2->RowCount() == 10);

		auto r3 = con.Query("SELECT id, note FROM products WHERE id = 103;");
		REQUIRE_NO_FAIL(*r3);
		REQUIRE(r3->RowCount() == 1);
		REQUIRE(r3->Collection().GetValue(0, 0).GetValue<int32_t>() == 103);

		auto cs2 = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs2.snapshot_data_hits >= 2);
		REQUIRE(cs2.merged_parquet_batches == batches_after_cold);
	}

	SECTION("Filtered cold scan preserves manifest pruning and does NOT populate full-snapshot cache") {
		string store_path = TestCreatePath("perf_snap_cache_filter.graft");
		DeleteDatabase(store_path);
		DuckDB db(store_path);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();

		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

		auto r_filt = con.Query("SELECT id, name FROM products WHERE id = 103;");
		REQUIRE_NO_FAIL(*r_filt);
		REQUIRE(r_filt->RowCount() == 1);

		auto scan_stats = con.Query(
		    "SELECT total_data_files, pruned_data_files, scanned_data_files FROM graft_iceberg_scan_stats();");
		REQUIRE_NO_FAIL(*scan_stats);
		REQUIRE(scan_stats->Collection().GetValue(0, 0).GetValue<uint64_t>() == 3);
		REQUIRE(scan_stats->Collection().GetValue(1, 0).GetValue<uint64_t>() == 2);
		REQUIRE(scan_stats->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1);

		auto cs_mid = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs_mid.snapshot_data_hits == 0);

		// Unfiltered scan afterward must still be a snapshot_data_miss (and see all 15 rows, not partial!)
		auto r_full = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*r_full);
		REQUIRE(r_full->Collection().GetValue(0, 0).GetValue<int64_t>() == 15);
		auto cs_after = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs_after.snapshot_data_misses >= 1);
	}

	SECTION("Oversized snapshot exceeding memory budget skips caching gracefully without error") {
		string big_dir = MakePerfIcebergDir("perf_snap_big");
		IcebergSchema bs;
		int32_t bfid = 1;
		bs.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, bfid, true));
		bs.fields.push_back(IcebergField::FromDuckType("payload", LogicalType::VARCHAR, bfid, false));
		bs.identifier_field_ids = {1};
		IcebergCatalogClient::CreateLocalTable(big_dir, bs, {});

		{
			string seed_store = TestCreatePath("perf_snap_big_seed.graft");
			DeleteDatabase(seed_store);
			DuckDB seed_db(seed_store);
			Connection seed_con(seed_db);
			REQUIRE_NO_FAIL(seed_con.Query("MOUNT 'iceberg://" + big_dir + "?table=big';"));
			REQUIRE_NO_FAIL(seed_con.Query("CREATE BRANCH seed;"));
			REQUIRE_NO_FAIL(seed_con.Query("USE BRANCH seed;"));
			REQUIRE_NO_FAIL(
			    seed_con.Query("INSERT INTO big SELECT i::INTEGER, repeat('x', 200) FROM range(1, 20001) t(i);"));
			REQUIRE_NO_FAIL(seed_con.Query("COMMIT BRANCH 'seed 20k';"));
			REQUIRE_NO_FAIL(seed_con.Query("PUSH BRANCH seed;"));
		}

		string store_path = TestCreatePath("perf_snap_cache_oversize.graft");
		DeleteDatabase(store_path);
		DBConfig config;
		// max_snapshot_bytes = 8MB / 4 = 2MB, while 20k x 200B rows > 4MB in ColumnDataCollection.
		config.options.maximum_memory = 8ULL * 1024ULL * 1024ULL;
		DuckDB db(store_path, &config);
		Connection con(db);
		IcebergScanEngine::ResetCacheStats();

		REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + big_dir + "?table=big';"));

		auto r1 = con.Query("SELECT count(*) FROM big;");
		REQUIRE_NO_FAIL(*r1);
		REQUIRE(r1->Collection().GetValue(0, 0).GetValue<int64_t>() == 20000);

		auto r2 = con.Query("SELECT count(*), sum(id) FROM big;");
		REQUIRE_NO_FAIL(*r2);
		REQUIRE(r2->Collection().GetValue(0, 0).GetValue<int64_t>() == 20000);

		auto cs = IcebergScanEngine::GetCacheStats();
		REQUIRE(cs.snapshot_data_hits == 0);
		REQUIRE(cs.snapshot_data_misses == 2);
	}
}

} // namespace duckdb
