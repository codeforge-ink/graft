#include "duckdb/branch/server/pg_wire_server.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include <chrono>
#include <cstring>
#include <iostream>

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

static constexpr uint32_t PG_SSL_REQUEST_CODE = 80877103;
static constexpr uint32_t PG_CANCEL_REQUEST_CODE = 80877102;

struct ParsedPreparedStmt {
	string name;
	string sql;
	vector<uint32_t> param_oids;
};

struct BoundPortal {
	string name;
	string stmt_name;
	vector<string> params;
	vector<bool> param_is_null;
	bool described = false;
	bool had_error = false;
	bool has_rows = false;
	string resolved_sql;
	unique_ptr<QueryResult> cached_result;
};

static void SendParameterStatus(PgSocket &client, const string &key, const string &val) {
	vector<uint8_t> payload;
	PgWireCodec::WriteCString(payload, key);
	PgWireCodec::WriteCString(payload, val);
	client.SendPgMessage('S', payload);
}

static void SendReadyForQuery(PgSocket &client, char tx_status = 'I') {
	vector<uint8_t> payload {static_cast<uint8_t>(tx_status)};
	client.SendPgMessage('Z', payload);
}

static void SendErrorResponse(PgSocket &client, const string &message, const string &sqlstate = "42000") {
	vector<uint8_t> payload;
	payload.push_back('S');
	PgWireCodec::WriteCString(payload, "ERROR");
	payload.push_back('C');
	PgWireCodec::WriteCString(payload, sqlstate);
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

static void SendRowDescription(PgSocket &client, const vector<Identifier> &names, const vector<LogicalType> &types) {
	vector<uint8_t> payload;
	PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(names.size()));
	for (idx_t c = 0; c < names.size(); c++) {
		PgWireCodec::WriteCString(payload, names[c].GetIdentifierName());
		PgWireCodec::WriteInt32(payload, 0);
		PgWireCodec::WriteInt16(payload, 0);
		PgWireCodec::WriteInt32(payload, static_cast<int32_t>(PgWireCodec::DuckTypeToPgOid(types[c])));
		PgWireCodec::WriteInt16(payload, -1);
		PgWireCodec::WriteInt32(payload, -1);
		PgWireCodec::WriteInt16(payload, 0); // text format
	}
	client.SendPgMessage('T', payload);
}

static void SendDataRows(PgSocket &client, QueryResult &res) {
	idx_t row_count = res.RowCount();
	idx_t col_count = res.ColumnCount();
	auto &col_data = res.Collection();
	for (idx_t r = 0; r < row_count; r++) {
		vector<uint8_t> payload;
		PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(col_count));
		for (idx_t c = 0; c < col_count; c++) {
			auto val = col_data.GetValue(c, r);
			if (val.IsNull()) {
				PgWireCodec::WriteInt32(payload, -1);
			} else {
				string s;
				if (val.type().id() == LogicalTypeId::BOOLEAN) {
					s = BooleanValue::Get(val) ? "t" : "f";
				} else {
					s = val.ToString();
				}
				PgWireCodec::WriteInt32(payload, NumericCast<int32_t>(s.size()));
				PgWireCodec::WriteBytes(payload, s.data(), s.size());
			}
		}
		client.SendPgMessage('D', payload);
	}
}

static string InferCommandTag(const string &sql, idx_t row_count) {
	auto trimmed = sql;
	StringUtil::Trim(trimmed);
	auto upper = StringUtil::Upper(trimmed);
	if (StringUtil::StartsWith(upper, "INSERT")) {
		return "INSERT 0 " + to_string(row_count);
	}
	if (StringUtil::StartsWith(upper, "UPDATE")) {
		return "UPDATE " + to_string(row_count);
	}
	if (StringUtil::StartsWith(upper, "DELETE")) {
		return "DELETE " + to_string(row_count);
	}
	if (StringUtil::StartsWith(upper, "BEGIN") || StringUtil::StartsWith(upper, "START TRANSACTION")) {
		return "BEGIN";
	}
	if (StringUtil::StartsWith(upper, "COMMIT")) {
		return "COMMIT";
	}
	if (StringUtil::StartsWith(upper, "ROLLBACK")) {
		return "ROLLBACK";
	}
	if (StringUtil::StartsWith(upper, "SET")) {
		return "SET";
	}
	return "SELECT " + to_string(row_count);
}

static string SubstituteDollarParams(const string &sql, const vector<string> &params, const vector<bool> &is_null,
                                     const vector<uint32_t> &param_oids) {
	if (params.empty()) {
		return sql;
	}
	auto is_numeric_oid = [](uint32_t oid) {
		return oid == PgOid::INT2 || oid == PgOid::INT4 || oid == PgOid::INT8 || oid == PgOid::FLOAT4 ||
		       oid == PgOid::FLOAT8 || oid == PgOid::NUMERIC || oid == PgOid::OID;
	};
	string out;
	out.reserve(sql.size() + 32);
	bool in_single_quote = false;
	for (idx_t i = 0; i < sql.size(); i++) {
		char ch = sql[i];
		if (ch == '\'') {
			in_single_quote = !in_single_quote;
			out.push_back(ch);
			continue;
		}
		if (!in_single_quote && ch == '$' && i + 1 < sql.size() && sql[i + 1] >= '1' && sql[i + 1] <= '9') {
			idx_t j = i + 1;
			idx_t idx_val = 0;
			while (j < sql.size() && sql[j] >= '0' && sql[j] <= '9') {
				idx_val = idx_val * 10 + static_cast<idx_t>(sql[j] - '0');
				j++;
			}
			if (idx_val >= 1 && idx_val <= params.size()) {
				idx_t pidx = idx_val - 1;
				if (is_null[pidx]) {
					out += "NULL";
				} else if (pidx < param_oids.size() && is_numeric_oid(param_oids[pidx])) {
					out += params[pidx];
				} else if (pidx < param_oids.size() && param_oids[pidx] == PgOid::BOOL) {
					auto lower = StringUtil::Lower(params[pidx]);
					out += (lower == "t" || lower == "true" || lower == "1") ? "TRUE" : "FALSE";
				} else {
					out += "'" + StringUtil::Replace(params[pidx], "'", "''") + "'";
				}
				i = j - 1;
				continue;
			}
		}
		out.push_back(ch);
	}
	return out;
}

static string ExtractBranchFromOptions(const string &options) {
	// Parse PG startup options like "-c branch=exp_1" or "-c search_path=public -c branch=exp_1"
	auto tokens = StringUtil::Split(options, ' ');
	for (idx_t i = 0; i < tokens.size(); i++) {
		auto t = tokens[i];
		StringUtil::Trim(t);
		if (StringUtil::StartsWith(t, "branch=")) {
			return t.substr(7);
		}
		if (t == "-c" && i + 1 < tokens.size()) {
			auto next = tokens[i + 1];
			StringUtil::Trim(next);
			if (StringUtil::StartsWith(next, "branch=")) {
				return next.substr(7);
			}
		}
	}
	return "";
}

static void SendSingleStringRow(PgSocket &client, const string &col_name, const string &val, bool send_row_desc) {
	if (send_row_desc) {
		vector<Identifier> names {Identifier(col_name)};
		vector<LogicalType> types {LogicalType::VARCHAR};
		SendRowDescription(client, names, types);
	}
	vector<uint8_t> row;
	PgWireCodec::WriteInt16(row, 1);
	PgWireCodec::WriteInt32(row, NumericCast<int32_t>(val.size()));
	PgWireCodec::WriteBytes(row, val.data(), val.size());
	client.SendPgMessage('D', row);
	SendCommandComplete(client, "SELECT 1");
}

static bool TryHandleClientCompatQuery(PgSocket &client, const string &sql, bool send_row_desc) {
	auto trimmed = sql;
	StringUtil::Trim(trimmed);
	while (!trimmed.empty() && trimmed.back() == ';') {
		trimmed.pop_back();
		StringUtil::Trim(trimmed);
	}
	if (trimmed.empty()) {
		client.SendPgMessage('I', {});
		return true;
	}
	auto upper = StringUtil::Upper(trimmed);

	// Ignore harmless PG client session SET / DISCARD / DEALLOCATE commands.
	if (upper == "DISCARD ALL" || upper == "DEALLOCATE ALL" ||
	    (StringUtil::StartsWith(upper, "SET ") &&
	     (StringUtil::Contains(upper, "EXTRA_FLOAT_DIGITS") || StringUtil::Contains(upper, "APPLICATION_NAME") ||
	      StringUtil::Contains(upper, "CLIENT_ENCODING") || StringUtil::Contains(upper, "DATESTYLE") ||
	      StringUtil::Contains(upper, "TIME ZONE") || StringUtil::Contains(upper, "TIMEZONE") ||
	      StringUtil::Contains(upper, "SEARCH_PATH") || StringUtil::Contains(upper, "STATEMENT_TIMEOUT") ||
	      StringUtil::Contains(upper, "CLIENT_MIN_MESSAGES") ||
	      StringUtil::Contains(upper, "STANDARD_CONFORMING_STRINGS")))) {
		SendCommandComplete(client, StringUtil::StartsWith(upper, "SET ") ? "SET" : upper);
		return true;
	}

	if (upper == "SELECT VERSION()") {
		SendSingleStringRow(client, "version", "PostgreSQL 16.0 (Graft 0.1 on DuckDB 2.0)", send_row_desc);
		return true;
	}
	if (upper == "SHOW TRANSACTION ISOLATION LEVEL" || upper == "SHOW TRANSACTION_ISOLATION") {
		SendSingleStringRow(client, "transaction_isolation", "read committed", send_row_desc);
		return true;
	}
	if (upper == "SHOW SERVER_VERSION_NUM") {
		SendSingleStringRow(client, "server_version_num", "160000", send_row_desc);
		return true;
	}
	if (upper == "SHOW SERVER_VERSION") {
		SendSingleStringRow(client, "server_version", "16.0 (Graft 0.1)", send_row_desc);
		return true;
	}
	if (upper == "SHOW STANDARD_CONFORMING_STRINGS") {
		SendSingleStringRow(client, "standard_conforming_strings", "on", send_row_desc);
		return true;
	}
	if (upper == "SHOW SEARCH_PATH") {
		SendSingleStringRow(client, "search_path", "\"$user\", public", send_row_desc);
		return true;
	}

	return false;
}

static string MaybeRewritePsqlCatalogQuery(const string &sql) {
	// Support psql '\dt' relation listing against Graft's tables.
	if (StringUtil::Contains(sql, "pg_catalog.pg_class") && StringUtil::Contains(sql, "pg_catalog.pg_namespace") &&
	    StringUtil::Contains(sql, "relkind") && StringUtil::Contains(sql, "'r'")) {
		return "SELECT 'public' AS \"Schema\", table_name AS \"Name\", 'table' AS \"Type\", 'postgres' AS \"Owner\" "
		       "FROM duckdb_tables() WHERE schema_name = 'main' ORDER BY table_name;";
	}
	return sql;
}

static string GetCurrentActiveBranchName(Connection &con) {
	try {
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = db_mgr.GetDefaultDatabase();
		auto attached = db_mgr.GetDatabase(db_name);
		if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
			auto &sf = attached->GetStorageManager().Cast<SingleFileStorageManager>();
			if (sf.IsBranched()) {
				return sf.GetBranchManager().GetActiveBranch();
			}
		}
	} catch (...) {
	}
	return "main";
}

} // namespace

GraftPgWireServer::GraftPgWireServer(DuckDB &db_p, GraftServerConfig config_p) : db(db_p), config(std::move(config_p)) {
}

GraftPgWireServer::~GraftPgWireServer() {
	Stop();
}

uint16_t GraftPgWireServer::Start() {
	PgSocket::EnsureNetworkInitialized();
#ifdef _WIN32
	SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
	if (s == INVALID_SOCKET) {
		throw IOException("Graft server failed to create listening socket");
	}
	int opt = 1;
	setsockopt(s, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char *>(&opt), sizeof(opt));

	sockaddr_in addr {};
	addr.sin_family = AF_INET;
	addr.sin_port = htons(config.listen_port);
	if (config.listen_host.empty() || config.listen_host == "0.0.0.0") {
		addr.sin_addr.s_addr = htonl(INADDR_ANY);
	} else if (inet_pton(AF_INET, config.listen_host.c_str(), &addr.sin_addr) != 1) {
		closesocket(s);
		throw InvalidInputException("Invalid listen address: %s", config.listen_host);
	}
	if (bind(s, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
		closesocket(s);
		throw IOException("Graft server failed to bind %s:%u", config.listen_host, config.listen_port);
	}
	int addr_len = sizeof(addr);
	getsockname(s, reinterpret_cast<sockaddr *>(&addr), &addr_len);
	if (listen(s, 64) != 0) {
		closesocket(s);
		throw IOException("Graft server failed to listen on %s:%u", config.listen_host, config.listen_port);
	}
	listen_fd = static_cast<intptr_t>(s);
#else
	int s = socket(AF_INET, SOCK_STREAM, 0);
	if (s < 0) {
		throw IOException("Graft server failed to create listening socket");
	}
	int opt = 1;
	setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

	sockaddr_in addr {};
	addr.sin_family = AF_INET;
	addr.sin_port = htons(config.listen_port);
	if (config.listen_host.empty() || config.listen_host == "0.0.0.0") {
		addr.sin_addr.s_addr = htonl(INADDR_ANY);
	} else if (inet_pton(AF_INET, config.listen_host.c_str(), &addr.sin_addr) != 1) {
		close(s);
		throw InvalidInputException("Invalid listen address: %s", config.listen_host);
	}
	if (bind(s, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
		close(s);
		throw IOException("Graft server failed to bind %s:%u", config.listen_host, config.listen_port);
	}
	socklen_t addr_len = sizeof(addr);
	getsockname(s, reinterpret_cast<sockaddr *>(&addr), &addr_len);
	if (listen(s, 64) != 0) {
		close(s);
		throw IOException("Graft server failed to listen on %s:%u", config.listen_host, config.listen_port);
	}
	listen_fd = static_cast<intptr_t>(s);
#endif

	bound_port = ntohs(addr.sin_port);
	running.store(true);
	accept_thread = std::thread([this]() { AcceptLoop(); });
	return bound_port;
}

void GraftPgWireServer::Stop() {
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
	if (accept_thread.joinable()) {
		accept_thread.join();
	}
	vector<std::thread> to_join;
	{
		lock_guard<mutex> guard(workers_lock);
		to_join.swap(worker_threads);
	}
	for (auto &t : to_join) {
		if (t.joinable()) {
			t.join();
		}
	}
}

void GraftPgWireServer::WaitUntilStopped() {
	while (running.load()) {
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
}

void GraftPgWireServer::AcceptLoop() {
	while (running.load()) {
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
		uint32_t sid = next_session_id++;
		auto shared_sock = make_shared_ptr<PgSocket>(std::move(sock));
		lock_guard<mutex> guard(workers_lock);
		worker_threads.emplace_back([this, shared_sock, sid]() { HandleClient(std::move(*shared_sock), sid); });
	}
}

void GraftPgWireServer::HandleClient(PgSocket client, uint32_t session_id) {
	try {
		// 1. Startup handshake (handle optional SSLRequest before StartupMessage).
		string requested_branch = config.default_branch;
		while (true) {
			uint8_t header_buf[8];
			if (!client.TryRecvExact(header_buf, 8)) {
				return;
			}
			uint32_t msg_len = (uint32_t(header_buf[0]) << 24) | (uint32_t(header_buf[1]) << 16) |
			                   (uint32_t(header_buf[2]) << 8) | uint32_t(header_buf[3]);
			uint32_t proto_code = (uint32_t(header_buf[4]) << 24) | (uint32_t(header_buf[5]) << 16) |
			                      (uint32_t(header_buf[6]) << 8) | uint32_t(header_buf[7]);

			if (proto_code == PG_SSL_REQUEST_CODE) {
				uint8_t no_ssl = 'N';
				client.SendAll(&no_ssl, 1);
				continue;
			}
			if (proto_code == PG_CANCEL_REQUEST_CODE) {
				if (msg_len > 8) {
					vector<uint8_t> skip(msg_len - 8);
					client.RecvExact(skip.data(), skip.size());
				}
				return;
			}
			if (msg_len < 8 || msg_len > 65536) {
				return;
			}
			vector<uint8_t> body(msg_len - 8);
			if (!body.empty()) {
				client.RecvExact(body.data(), body.size());
			}
			// Parse key\0value\0... startup parameters.
			idx_t pos = 0;
			while (pos < body.size() && body[pos] != 0) {
				string k = PgWireCodec::ReadCString(body, pos);
				if (pos >= body.size()) {
					break;
				}
				string v = PgWireCodec::ReadCString(body, pos);
				if (k == "options") {
					auto b = ExtractBranchFromOptions(v);
					if (!b.empty()) {
						requested_branch = b;
					}
				}
			}
			break;
		}

		// Send AuthenticationOk + standard PostgreSQL ParameterStatus + BackendKeyData + ReadyForQuery.
		vector<uint8_t> auth_ok;
		PgWireCodec::WriteInt32(auth_ok, 0);
		client.SendPgMessage('R', auth_ok);

		SendParameterStatus(client, "server_version", "16.0 (Graft 0.1)");
		SendParameterStatus(client, "server_encoding", "UTF8");
		SendParameterStatus(client, "client_encoding", "UTF8");
		SendParameterStatus(client, "DateStyle", "ISO, MDY");
		SendParameterStatus(client, "TimeZone", "UTC");
		SendParameterStatus(client, "standard_conforming_strings", "on");
		SendParameterStatus(client, "integer_datetimes", "on");

		vector<uint8_t> key_data;
		PgWireCodec::WriteInt32(key_data, static_cast<int32_t>(session_id));
		PgWireCodec::WriteInt32(key_data, 0x47524146);
		client.SendPgMessage('K', key_data);

		Connection con(db);
		string session_branch = requested_branch;
		{
			lock_guard<mutex> guard(exec_lock);
			string cur_branch = GetCurrentActiveBranchName(con);
			if (!session_branch.empty()) {
				if (cur_branch != session_branch) {
					auto sw = con.Query("USE BRANCH " + PgWireCodec::QuotePgIdent(session_branch) + ";");
					if (sw->HasError()) {
						SendErrorResponse(client, "Failed to select startup branch '" + session_branch +
						                              "': " + sw->GetError());
						return;
					}
				}
			} else {
				session_branch = cur_branch;
			}
		}

		SendReadyForQuery(client, 'I');

		unordered_map<string, ParsedPreparedStmt> prepared_stmts;
		unordered_map<string, BoundPortal> portals;

		auto is_row_producing_result = [](const string &sql, QueryResult &qr) -> bool {
			auto trimmed = sql;
			StringUtil::Trim(trimmed);
			auto upper = StringUtil::Upper(trimmed);
			bool is_tx_or_ddl = StringUtil::StartsWith(upper, "BEGIN") || StringUtil::StartsWith(upper, "COMMIT;") ||
			                    upper == "COMMIT" || StringUtil::StartsWith(upper, "ROLLBACK") ||
			                    StringUtil::StartsWith(upper, "CREATE TABLE") ||
			                    StringUtil::StartsWith(upper, "ALTER TABLE") ||
			                    StringUtil::StartsWith(upper, "DROP TABLE");
			return !is_tx_or_ddl && qr.ColumnCount() > 0 && !StringUtil::StartsWith(upper, "INSERT") &&
			       !StringUtil::StartsWith(upper, "UPDATE") && !StringUtil::StartsWith(upper, "DELETE");
		};

		auto run_query_for_session = [&](const string &raw_sql) -> unique_ptr<QueryResult> {
			lock_guard<mutex> guard(exec_lock);
			if (con.context->transaction.IsAutoCommit()) {
				string cur_branch = GetCurrentActiveBranchName(con);
				if (!session_branch.empty() && cur_branch != session_branch) {
					auto sw = con.Query("USE BRANCH " + PgWireCodec::QuotePgIdent(session_branch) + ";");
					if (sw->HasError()) {
						return sw;
					}
				}
			}
			string effective_sql = MaybeRewritePsqlCatalogQuery(raw_sql);
			if (config.verbose) {
				std::cout << "[graft session=" << session_id << " branch=" << session_branch << "] " << effective_sql
				          << std::endl;
			}
			auto res = con.Query(effective_sql);
			if (!res->HasError()) {
				session_branch = GetCurrentActiveBranchName(con);
			}
			return res;
		};

		auto emit_query_result = [&](const string &raw_sql, QueryResult &res, bool emit_row_desc) -> bool {
			for (QueryResult *cur = &res; cur != nullptr; cur = cur->next.get()) {
				if (cur->HasError()) {
					SendErrorResponse(client, cur->GetError());
					return false;
				}
				if (is_row_producing_result(raw_sql, *cur)) {
					if (emit_row_desc) {
						SendRowDescription(client, cur->GetNames(), cur->GetTypes());
					}
					SendDataRows(client, *cur);
					SendCommandComplete(client, InferCommandTag(raw_sql, cur->RowCount()));
				} else {
					auto trimmed = raw_sql;
					StringUtil::Trim(trimmed);
					auto upper = StringUtil::Upper(trimmed);
					idx_t affected = 0;
					if ((StringUtil::StartsWith(upper, "INSERT") || StringUtil::StartsWith(upper, "UPDATE") ||
					     StringUtil::StartsWith(upper, "DELETE")) &&
					    cur->RowCount() > 0 && cur->ColumnCount() > 0) {
						auto v = cur->Collection().GetValue(0, 0);
						if (!v.IsNull()) {
							affected = NumericCast<idx_t>(v.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
						}
					}
					SendCommandComplete(client, InferCommandTag(raw_sql, affected));
				}
			}
			return true;
		};

		auto execute_sql_for_session = [&](const string &raw_sql, bool emit_row_desc) -> bool {
			if (TryHandleClientCompatQuery(client, raw_sql, emit_row_desc)) {
				return true;
			}
			auto res = run_query_for_session(raw_sql);
			return emit_query_result(raw_sql, *res, emit_row_desc);
		};

		// 2. Main protocol message loop (Simple Query + Extended Query).
		while (running.load()) {
			PgMessage msg;
			try {
				msg = client.RecvPgMessage();
			} catch (...) {
				break;
			}

			if (msg.type == 'X') {
				break;
			}
			if (msg.type == 'Q') {
				idx_t pos = 0;
				string sql = PgWireCodec::ReadCString(msg.payload, pos);
				execute_sql_for_session(sql, true);
				char tx_state = con.context->transaction.IsAutoCommit() ? 'I' : 'T';
				SendReadyForQuery(client, tx_state);
			} else if (msg.type == 'P') {
				// Parse: stmt_name\0 query\0 int16 num_params + int32 oids...
				idx_t pos = 0;
				ParsedPreparedStmt ps;
				ps.name = PgWireCodec::ReadCString(msg.payload, pos);
				ps.sql = PgWireCodec::ReadCString(msg.payload, pos);
				int16_t nparams = PgWireCodec::ReadInt16(msg.payload, pos);
				for (int16_t i = 0; i < nparams; i++) {
					ps.param_oids.push_back(static_cast<uint32_t>(PgWireCodec::ReadInt32(msg.payload, pos)));
				}
				prepared_stmts[ps.name] = std::move(ps);
				client.SendPgMessage('1', {}); // ParseComplete
			} else if (msg.type == 'B') {
				// Bind: portal\0 stmt\0 int16 fmt_count ... int16 param_count ... int16 res_fmt_count ...
				idx_t pos = 0;
				BoundPortal bp;
				bp.name = PgWireCodec::ReadCString(msg.payload, pos);
				bp.stmt_name = PgWireCodec::ReadCString(msg.payload, pos);
				auto sit = prepared_stmts.find(bp.stmt_name);

				int16_t pfmt_cnt = PgWireCodec::ReadInt16(msg.payload, pos);
				vector<int16_t> pfmts;
				pfmts.reserve(static_cast<idx_t>(MaxValue<int16_t>(0, pfmt_cnt)));
				for (int16_t i = 0; i < pfmt_cnt; i++) {
					pfmts.push_back(PgWireCodec::ReadInt16(msg.payload, pos));
				}

				int16_t pval_cnt = PgWireCodec::ReadInt16(msg.payload, pos);
				for (int16_t i = 0; i < pval_cnt; i++) {
					int32_t plen = PgWireCodec::ReadInt32(msg.payload, pos);
					if (plen < 0) {
						bp.params.emplace_back("");
						bp.param_is_null.push_back(true);
						continue;
					}
					bool is_binary = false;
					if (pfmts.size() == 1) {
						is_binary = (pfmts[0] == 1);
					} else if (static_cast<idx_t>(i) < pfmts.size()) {
						is_binary = (pfmts[static_cast<idx_t>(i)] == 1);
					}
					uint32_t oid = 0;
					if (sit != prepared_stmts.end() && static_cast<idx_t>(i) < sit->second.param_oids.size()) {
						oid = sit->second.param_oids[static_cast<idx_t>(i)];
					}
					string raw = PgWireCodec::ReadBytesAsString(msg.payload, pos, static_cast<idx_t>(plen));
					if (is_binary) {
						const auto *b = reinterpret_cast<const uint8_t *>(raw.data());
						if (oid == PgOid::BOOL && plen == 1) {
							bp.params.push_back(b[0] ? "true" : "false");
						} else if (plen == 2 && (oid == PgOid::INT2 || oid == 0)) {
							int16_t v = static_cast<int16_t>((uint16_t(b[0]) << 8) | uint16_t(b[1]));
							bp.params.push_back(to_string(v));
						} else if (plen == 4 && oid == PgOid::FLOAT4) {
							uint32_t u = (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) |
							             uint32_t(b[3]);
							float fv = 0.0f;
							memcpy(&fv, &u, sizeof(fv));
							bp.params.push_back(Value::FLOAT(fv).ToString());
						} else if (plen == 4 && (oid == PgOid::INT4 || oid == PgOid::OID || oid == 0)) {
							uint32_t u = (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) |
							             uint32_t(b[3]);
							bp.params.push_back(to_string(static_cast<int32_t>(u)));
						} else if (plen == 8 && oid == PgOid::FLOAT8) {
							uint64_t u = (uint64_t(b[0]) << 56) | (uint64_t(b[1]) << 48) | (uint64_t(b[2]) << 40) |
							             (uint64_t(b[3]) << 32) | (uint64_t(b[4]) << 24) | (uint64_t(b[5]) << 16) |
							             (uint64_t(b[6]) << 8) | uint64_t(b[7]);
							double dv = 0.0;
							memcpy(&dv, &u, sizeof(dv));
							bp.params.push_back(Value::DOUBLE(dv).ToString());
						} else if (plen == 8 && (oid == PgOid::INT8 || oid == 0)) {
							uint64_t u = (uint64_t(b[0]) << 56) | (uint64_t(b[1]) << 48) | (uint64_t(b[2]) << 40) |
							             (uint64_t(b[3]) << 32) | (uint64_t(b[4]) << 24) | (uint64_t(b[5]) << 16) |
							             (uint64_t(b[6]) << 8) | uint64_t(b[7]);
							bp.params.push_back(to_string(static_cast<int64_t>(u)));
						} else {
							bp.params.push_back(std::move(raw));
						}
					} else {
						bp.params.push_back(std::move(raw));
					}
					bp.param_is_null.push_back(false);
				}
				portals[bp.name] = std::move(bp);
				client.SendPgMessage('2', {}); // BindComplete
			} else if (msg.type == 'D') {
				// Describe ('S' statement or 'P' portal)
				idx_t pos = 0;
				char kind = static_cast<char>(msg.payload[pos++]);
				string name = PgWireCodec::ReadCString(msg.payload, pos);
				if (kind == 'S') {
					vector<uint8_t> pd;
					auto it = prepared_stmts.find(name);
					if (it != prepared_stmts.end()) {
						PgWireCodec::WriteInt16(pd, NumericCast<int16_t>(it->second.param_oids.size()));
						for (auto oid : it->second.param_oids) {
							PgWireCodec::WriteInt32(pd, static_cast<int32_t>(oid));
						}
					} else {
						PgWireCodec::WriteInt16(pd, 0);
					}
					client.SendPgMessage('t', pd); // ParameterDescription
					client.SendPgMessage('n', {}); // NoData
				} else {
					// Portal Describe: evaluate now and emit true RowDescription so psycopg/libpq know columns before
					// Execute.
					auto pit = portals.find(name);
					if (pit == portals.end()) {
						SendErrorResponse(client, "Unknown portal '" + name + "'");
					} else {
						auto &bp = pit->second;
						auto sit = prepared_stmts.find(bp.stmt_name);
						if (sit == prepared_stmts.end()) {
							SendErrorResponse(client, "Unknown prepared statement '" + bp.stmt_name + "'");
						} else {
							bp.resolved_sql = SubstituteDollarParams(sit->second.sql, bp.params, bp.param_is_null,
							                                         sit->second.param_oids);
							bp.described = true;
							auto trimmed = bp.resolved_sql;
							StringUtil::Trim(trimmed);
							auto upper = StringUtil::Upper(trimmed);
							if (upper == "SELECT VERSION()" || upper == "SELECT VERSION();") {
								SendRowDescription(client, {Identifier("version")}, {LogicalType::VARCHAR});
								bp.has_rows = true;
							} else {
								bp.cached_result = run_query_for_session(bp.resolved_sql);
								if (bp.cached_result->HasError()) {
									bp.had_error = true;
									SendErrorResponse(client, bp.cached_result->GetError());
								} else if (is_row_producing_result(bp.resolved_sql, *bp.cached_result)) {
									bp.has_rows = true;
									SendRowDescription(client, bp.cached_result->GetNames(),
									                   bp.cached_result->GetTypes());
								} else {
									bp.has_rows = false;
									client.SendPgMessage('n', {});
								}
							}
						}
					}
				}
			} else if (msg.type == 'E') {
				// Execute: portal\0 int32 max_rows
				idx_t pos = 0;
				string portal_name = PgWireCodec::ReadCString(msg.payload, pos);
				auto pit = portals.find(portal_name);
				if (pit == portals.end()) {
					SendErrorResponse(client, "Unknown portal '" + portal_name + "'");
				} else {
					auto &bp = pit->second;
					if (bp.described) {
						if (!bp.had_error) {
							if (bp.cached_result) {
								emit_query_result(bp.resolved_sql, *bp.cached_result, false);
							} else {
								TryHandleClientCompatQuery(client, bp.resolved_sql, false);
							}
						}
					} else {
						auto sit = prepared_stmts.find(bp.stmt_name);
						if (sit == prepared_stmts.end()) {
							SendErrorResponse(client, "Unknown prepared statement '" + bp.stmt_name + "'");
						} else {
							string resolved = SubstituteDollarParams(sit->second.sql, bp.params, bp.param_is_null,
							                                         sit->second.param_oids);
							execute_sql_for_session(resolved, false);
						}
					}
				}
			} else if (msg.type == 'C') {
				idx_t pos = 0;
				char kind = static_cast<char>(msg.payload[pos++]);
				string name = PgWireCodec::ReadCString(msg.payload, pos);
				if (kind == 'S') {
					prepared_stmts.erase(name);
				} else {
					portals.erase(name);
				}
				client.SendPgMessage('3', {}); // CloseComplete
			} else if (msg.type == 'S') {
				char tx_state = con.context->transaction.IsAutoCommit() ? 'I' : 'T';
				SendReadyForQuery(client, tx_state);
			}
		}
	} catch (...) {
		// Client disconnected or network error.
	}
}

} // namespace duckdb
