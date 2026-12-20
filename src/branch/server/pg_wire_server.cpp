#include "duckdb/branch/server/pg_wire_server.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/sql_statement.hpp"

#include <array>
#include <cstring>

namespace duckdb {

namespace {

static constexpr uint32_t PG_SSL_REQUEST_CODE = 80877103;
static constexpr uint32_t PG_CANCEL_REQUEST_CODE = 80877102;

enum class PgStmtKind : uint8_t { EMPTY, COMPAT_SET, COMPAT_SINGLE_ROW, PREPARED };

struct ParsedPreparedStmt {
	string name;
	string raw_sql;
	string effective_sql;
	PgStmtKind kind = PgStmtKind::PREPARED;
	string compat_tag;
	string compat_col_name;
	string compat_val;
	vector<uint32_t> param_oids;
	unique_ptr<PreparedStatement> duck_stmt;
};

struct BoundParamFrame {
	bool is_null = false;
	bool is_binary = false;
	string raw_bytes;
};

struct BoundPortal {
	string name;
	string stmt_name;
	vector<BoundParamFrame> params;
	vector<int16_t> result_formats;
	bool executed = false;
	unique_ptr<QueryResult> cached_result;
	idx_t chunk_idx = 0;
	idx_t row_in_chunk = 0;
	idx_t total_rows_sent = 0;
};

static bool ConstantTimeEquals(const string &a, const string &b) {
	uint8_t diff = static_cast<uint8_t>(a.size() != b.size());
	idx_t max_len = MaxValue<idx_t>(a.size(), b.size());
	for (idx_t i = 0; i < max_len; i++) {
		uint8_t ca = (i < a.size()) ? static_cast<uint8_t>(a[i]) : 0;
		uint8_t cb = (i < b.size()) ? static_cast<uint8_t>(b[i]) : 0;
		diff |= static_cast<uint8_t>(ca ^ cb);
	}
	return diff == 0;
}

static const char *MapDuckErrorToPgSqlState(ExceptionType type) {
	switch (type) {
	case ExceptionType::CONSTRAINT:
		return "23505";
	case ExceptionType::CATALOG:
		return "42P01";
	case ExceptionType::PARSER:
	case ExceptionType::SYNTAX:
		return "42601";
	case ExceptionType::TRANSACTION:
		return "40001";
	case ExceptionType::BINDER:
		return "42703";
	case ExceptionType::INVALID_INPUT:
		return "22P02";
	case ExceptionType::PERMISSION:
		return "42501";
	default:
		return "42000";
	}
}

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

static void SendSingleDataRow(PgSocket &client, DataChunk &chunk, idx_t r, idx_t col_count, vector<uint8_t> &payload) {
	payload.clear();
	PgWireCodec::WriteInt16(payload, NumericCast<int16_t>(col_count));
	for (idx_t c = 0; c < col_count; c++) {
		auto val = chunk.GetValue(c, r);
		if (val.IsNull()) {
			PgWireCodec::WriteInt32(payload, -1);
		} else if (val.type().id() == LogicalTypeId::BOOLEAN) {
			const char *bool_str = BooleanValue::Get(val) ? "t" : "f";
			PgWireCodec::WriteInt32(payload, 1);
			PgWireCodec::WriteBytes(payload, bool_str, 1);
		} else {
			string s = val.ToString();
			PgWireCodec::WriteInt32(payload, NumericCast<int32_t>(s.size()));
			PgWireCodec::WriteBytes(payload, s.data(), s.size());
		}
	}
	client.SendPgMessage('D', payload);
}

static void SendDataRows(PgSocket &client, QueryResult &res) {
	idx_t col_count = res.ColumnCount();
	auto &col_data = res.Collection();
	vector<uint8_t> payload;
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			SendSingleDataRow(client, chunk, r, col_count, payload);
		}
	}
}

static string InferCommandTag(const QueryResult &qr, const string &sql, idx_t row_count) {
	switch (qr.GetStatementType()) {
	case StatementType::INSERT_STATEMENT:
		return "INSERT 0 " + to_string(row_count);
	case StatementType::UPDATE_STATEMENT:
		return "UPDATE " + to_string(row_count);
	case StatementType::DELETE_STATEMENT:
		return "DELETE " + to_string(row_count);
	case StatementType::SET_STATEMENT:
	case StatementType::VARIABLE_SET_STATEMENT:
		return "SET";
	case StatementType::SELECT_STATEMENT:
		return "SELECT " + to_string(row_count);
	default:
		break;
	}
	auto trimmed = sql;
	StringUtil::Trim(trimmed);
	auto upper = StringUtil::Upper(trimmed);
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

static string ExtractBranchFromOptions(const string &options) {
	// Parse PG startup options like "-c branch=exp_1" or "-c search_path=public -c branch=exp_1".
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

struct CompatClassification {
	PgStmtKind kind = PgStmtKind::PREPARED;
	string tag;
	string col_name;
	string val;
};

static CompatClassification ClassifyClientCompatQuery(const string &sql) {
	CompatClassification res;
	auto trimmed = sql;
	StringUtil::Trim(trimmed);
	while (!trimmed.empty() && trimmed.back() == ';') {
		trimmed.pop_back();
		StringUtil::Trim(trimmed);
	}
	if (trimmed.empty()) {
		res.kind = PgStmtKind::EMPTY;
		return res;
	}
	auto upper = StringUtil::Upper(trimmed);

	if (upper == "DISCARD ALL" || upper == "DEALLOCATE ALL" ||
	    (StringUtil::StartsWith(upper, "SET ") &&
	     (StringUtil::Contains(upper, "EXTRA_FLOAT_DIGITS") || StringUtil::Contains(upper, "APPLICATION_NAME") ||
	      StringUtil::Contains(upper, "CLIENT_ENCODING") || StringUtil::Contains(upper, "DATESTYLE") ||
	      StringUtil::Contains(upper, "TIME ZONE") || StringUtil::Contains(upper, "TIMEZONE") ||
	      StringUtil::Contains(upper, "SEARCH_PATH") || StringUtil::Contains(upper, "STATEMENT_TIMEOUT") ||
	      StringUtil::Contains(upper, "CLIENT_MIN_MESSAGES") ||
	      StringUtil::Contains(upper, "STANDARD_CONFORMING_STRINGS")))) {
		res.kind = PgStmtKind::COMPAT_SET;
		res.tag = StringUtil::StartsWith(upper, "SET ") ? "SET" : upper;
		return res;
	}

	if (upper == "SELECT VERSION()") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "version";
		res.val = "PostgreSQL 16.0 (Graft 0.1 on DuckDB 2.0)";
		return res;
	}
	if (upper == "SHOW TRANSACTION ISOLATION LEVEL" || upper == "SHOW TRANSACTION_ISOLATION") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "transaction_isolation";
		res.val = "read committed";
		return res;
	}
	if (upper == "SHOW SERVER_VERSION_NUM") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "server_version_num";
		res.val = "160000";
		return res;
	}
	if (upper == "SHOW SERVER_VERSION") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "server_version";
		res.val = "16.0 (Graft 0.1)";
		return res;
	}
	if (upper == "SHOW STANDARD_CONFORMING_STRINGS") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "standard_conforming_strings";
		res.val = "on";
		return res;
	}
	if (upper == "SHOW SEARCH_PATH") {
		res.kind = PgStmtKind::COMPAT_SINGLE_ROW;
		res.col_name = "search_path";
		res.val = "\"$user\", public";
		return res;
	}

	res.kind = PgStmtKind::PREPARED;
	return res;
}

static bool TryHandleClientCompatQuery(PgSocket &client, const string &sql, bool send_row_desc) {
	auto cls = ClassifyClientCompatQuery(sql);
	if (cls.kind == PgStmtKind::EMPTY) {
		client.SendPgMessage('I', {});
		return true;
	}
	if (cls.kind == PgStmtKind::COMPAT_SET) {
		SendCommandComplete(client, cls.tag);
		return true;
	}
	if (cls.kind == PgStmtKind::COMPAT_SINGLE_ROW) {
		SendSingleStringRow(client, cls.col_name, cls.val, send_row_desc);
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

static void SendPreparedRowDescOrNoData(PgSocket &client, GraftSessionState &session, PreparedStatement &stmt,
                                        const string &effective_sql) {
	if (stmt.MetadataAvailable()) {
		if (stmt.GetStatementProperties().return_type == StatementReturnType::QUERY_RESULT && stmt.ColumnCount() > 0) {
			SendRowDescription(client, stmt.GetNames(), stmt.GetTypes());
		} else {
			client.SendPgMessage('n', {}); // NoData
		}
		return;
	}
	if (session.con.context) {
		try {
			Parser parser(*session.con.context);
			parser.ParseQuery(effective_sql);
			if (parser.statements.size() == 1) {
				auto sig = session.con.context->BindStatement(std::move(parser.statements[0]));
				if (!sig.metadata_deferred && sig.properties.return_type == StatementReturnType::QUERY_RESULT &&
				    !sig.names.empty()) {
					vector<Identifier> id_names;
					id_names.reserve(sig.names.size());
					for (auto &n : sig.names) {
						id_names.emplace_back(n);
					}
					SendRowDescription(client, id_names, sig.types);
					return;
				}
			}
		} catch (const std::exception &) {
			// Non-bindable or deferred statement: report NoData without executing SQL.
		}
	}
	client.SendPgMessage('n', {});
}

static string DecodePgByteaText(const string &raw) {
	if (raw.size() >= 2 && raw[0] == '\\' && raw[1] == 'x') {
		if ((raw.size() - 2) % 2 != 0) {
			throw InvalidInputException("Invalid hex BYTEA literal");
		}
		string out;
		out.reserve((raw.size() - 2) / 2);
		auto hex_val = [](char ch) -> uint8_t {
			if (ch >= '0' && ch <= '9') {
				return static_cast<uint8_t>(ch - '0');
			}
			if (ch >= 'a' && ch <= 'f') {
				return static_cast<uint8_t>(10 + (ch - 'a'));
			}
			if (ch >= 'A' && ch <= 'F') {
				return static_cast<uint8_t>(10 + (ch - 'A'));
			}
			throw InvalidInputException("Invalid hex digit in BYTEA literal");
		};
		for (idx_t i = 2; i < raw.size(); i += 2) {
			out.push_back(static_cast<char>((hex_val(raw[i]) << 4) | hex_val(raw[i + 1])));
		}
		return out;
	}
	return raw;
}

static Value DecodeBoundPortalParam(const BoundParamFrame &frame, uint32_t oid, PreparedStatement &stmt, idx_t idx) {
	LogicalType expected_type = LogicalType::UNKNOWN;
	bool has_expected = stmt.TryGetParameterType(Identifier(to_string(idx + 1)), expected_type);
	if (frame.is_null) {
		if (has_expected && expected_type.id() != LogicalTypeId::UNKNOWN && expected_type.id() != LogicalTypeId::ANY) {
			return Value(expected_type);
		}
		return Value(LogicalType::SQLNULL);
	}

	const string &raw = frame.raw_bytes;
	if (frame.is_binary) {
		idx_t plen = raw.size();
		const auto *b = reinterpret_cast<const uint8_t *>(raw.data());
		if (oid == PgOid::BOOL || (oid == 0 && expected_type.id() == LogicalTypeId::BOOLEAN)) {
			if (plen != 1) {
				throw InvalidInputException("Invalid binary BOOLEAN parameter length: %llu", plen);
			}
			return Value::BOOLEAN(b[0] != 0);
		}
		if (oid == PgOid::INT2 || (oid == 0 && expected_type.id() == LogicalTypeId::SMALLINT)) {
			if (plen != 2) {
				throw InvalidInputException("Invalid binary INT2 parameter length: %llu", plen);
			}
			int16_t v = static_cast<int16_t>((uint16_t(b[0]) << 8) | uint16_t(b[1]));
			return Value::SMALLINT(v);
		}
		if (oid == PgOid::FLOAT4 || (oid == 0 && expected_type.id() == LogicalTypeId::FLOAT)) {
			if (plen != 4) {
				throw InvalidInputException("Invalid binary FLOAT4 parameter length: %llu", plen);
			}
			uint32_t u = (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) | uint32_t(b[3]);
			float fv = 0.0f;
			memcpy(&fv, &u, sizeof(fv));
			return Value::FLOAT(fv);
		}
		if (oid == PgOid::INT4 || oid == PgOid::OID || (oid == 0 && expected_type.id() == LogicalTypeId::INTEGER)) {
			if (plen != 4) {
				throw InvalidInputException("Invalid binary INT4 parameter length: %llu", plen);
			}
			uint32_t u = (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) | uint32_t(b[3]);
			return Value::INTEGER(static_cast<int32_t>(u));
		}
		if (oid == PgOid::FLOAT8 || (oid == 0 && expected_type.id() == LogicalTypeId::DOUBLE)) {
			if (plen != 8) {
				throw InvalidInputException("Invalid binary FLOAT8 parameter length: %llu", plen);
			}
			uint64_t u = (uint64_t(b[0]) << 56) | (uint64_t(b[1]) << 48) | (uint64_t(b[2]) << 40) |
			             (uint64_t(b[3]) << 32) | (uint64_t(b[4]) << 24) | (uint64_t(b[5]) << 16) |
			             (uint64_t(b[6]) << 8) | uint64_t(b[7]);
			double dv = 0.0;
			memcpy(&dv, &u, sizeof(dv));
			return Value::DOUBLE(dv);
		}
		if (oid == PgOid::INT8 || (oid == 0 && expected_type.id() == LogicalTypeId::BIGINT)) {
			if (plen != 8) {
				throw InvalidInputException("Invalid binary INT8 parameter length: %llu", plen);
			}
			uint64_t u = (uint64_t(b[0]) << 56) | (uint64_t(b[1]) << 48) | (uint64_t(b[2]) << 40) |
			             (uint64_t(b[3]) << 32) | (uint64_t(b[4]) << 24) | (uint64_t(b[5]) << 16) |
			             (uint64_t(b[6]) << 8) | uint64_t(b[7]);
			return Value::BIGINT(static_cast<int64_t>(u));
		}
		if (oid == PgOid::BYTEA || (oid == 0 && expected_type.id() == LogicalTypeId::BLOB)) {
			return Value::BLOB_RAW(raw);
		}
		if (oid == 0) {
			if (plen == 2) {
				return Value::SMALLINT(static_cast<int16_t>((uint16_t(b[0]) << 8) | uint16_t(b[1])));
			}
			if (plen == 4) {
				uint32_t u = (uint32_t(b[0]) << 24) | (uint32_t(b[1]) << 16) | (uint32_t(b[2]) << 8) | uint32_t(b[3]);
				return Value::INTEGER(static_cast<int32_t>(u));
			}
			if (plen == 8) {
				uint64_t u = (uint64_t(b[0]) << 56) | (uint64_t(b[1]) << 48) | (uint64_t(b[2]) << 40) |
				             (uint64_t(b[3]) << 32) | (uint64_t(b[4]) << 24) | (uint64_t(b[5]) << 16) |
				             (uint64_t(b[6]) << 8) | uint64_t(b[7]);
				return Value::BIGINT(static_cast<int64_t>(u));
			}
		}
		return Value(raw);
	}

	// Text format parameter binding.
	if (oid == PgOid::NUMERIC) {
		if (has_expected && expected_type.id() == LogicalTypeId::DECIMAL) {
			return Value(raw).DefaultCastAs(expected_type);
		}
		// Keep exact decimal text representation rather than lossy DOUBLE conversion.
		return Value(raw);
	}
	if (oid == PgOid::BYTEA) {
		return Value::BLOB_RAW(DecodePgByteaText(raw));
	}
	if (oid != 0) {
		return PgWireCodec::ParsePgTextValue(raw, PgWireCodec::PgOidToDuckType(oid));
	}
	if (has_expected && expected_type.id() != LogicalTypeId::UNKNOWN && expected_type.id() != LogicalTypeId::ANY &&
	    expected_type.id() != LogicalTypeId::VARCHAR) {
		if (expected_type.id() == LogicalTypeId::BLOB) {
			return Value::BLOB_RAW(DecodePgByteaText(raw));
		}
		return PgWireCodec::ParsePgTextValue(raw, expected_type);
	}
	return Value(raw);
}

} // namespace

GraftPgWireServer::GraftPgWireServer(DuckDB &db_p, GraftServerConfig config_p)
    : GraftWireServerBase(db_p, std::move(config_p)) {
}

GraftPgWireServer::~GraftPgWireServer() {
	Stop();
}

void GraftPgWireServer::HandleClient(TcpSocket base_client, uint32_t session_id) {
	PgSocket client(std::move(base_client));
	if (config.max_message_bytes > 0) {
		client.SetMaxMessageBytes(config.max_message_bytes);
	}
	ActiveClientGuard client_guard(*this, session_id, client);
	if (!client_guard.IsActive()) {
		return;
	}

	try {
		// 1. Startup handshake (handle optional SSLRequest before StartupMessage).
		string requested_branch = config.default_branch;
		while (true) {
			std::array<uint8_t, 8> header_buf {};
			if (!client.TryRecvExact(header_buf.data(), header_buf.size())) {
				return;
			}
			uint32_t msg_len = (uint32_t(header_buf[0]) << 24) | (uint32_t(header_buf[1]) << 16) |
			                   (uint32_t(header_buf[2]) << 8) | uint32_t(header_buf[3]);
			uint32_t proto_code = (uint32_t(header_buf[4]) << 24) | (uint32_t(header_buf[5]) << 16) |
			                      (uint32_t(header_buf[6]) << 8) | uint32_t(header_buf[7]);

			if (msg_len < 8 || msg_len > 65536) {
				return;
			}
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
			vector<uint8_t> body(msg_len - 8);
			if (!body.empty()) {
				client.RecvExact(body.data(), body.size());
			}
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

		// Optional cleartext token authentication when auth_token is configured.
		if (!config.auth_token.empty()) {
			vector<uint8_t> auth_cleartext;
			PgWireCodec::WriteInt32(auth_cleartext, 3);
			client.SendPgMessage('R', auth_cleartext);

			auto pw_msg = client.RecvPgMessage();
			if (pw_msg.type != 'p') {
				SendErrorResponse(client, "password authentication failed", "28P01");
				return;
			}
			idx_t pw_pos = 0;
			string pw = PgWireCodec::ReadCString(pw_msg.payload, pw_pos);
			if (!ConstantTimeEquals(pw, config.auth_token)) {
				SendErrorResponse(client, "password authentication failed", "28P01");
				return;
			}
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

		GraftSessionState session(db, session_id);
		string init_err = runner.InitSession(session, requested_branch);
		if (!init_err.empty()) {
			SendErrorResponse(client, init_err);
			return;
		}

		SendReadyForQuery(client, 'I');

		unordered_map<string, ParsedPreparedStmt> prepared_stmts;
		unordered_map<string, BoundPortal> portals;

		auto run_query_for_session = [&](const string &raw_sql) -> unique_ptr<QueryResult> {
			string effective_sql = MaybeRewritePsqlCatalogQuery(raw_sql);
			return runner.ExecuteQuery(session, effective_sql, config.verbose);
		};

		auto emit_query_result = [&](const string &raw_sql, QueryResult &res, bool emit_row_desc) -> bool {
			for (optional_ptr<QueryResult> cur = &res; cur; cur = cur->next.get()) {
				if (cur->HasError()) {
					SendErrorResponse(client, cur->GetError(), MapDuckErrorToPgSqlState(cur->GetErrorType()));
					return false;
				}
				if (GraftSessionRunner::IsRowProducingResult(*cur)) {
					if (emit_row_desc) {
						SendRowDescription(client, cur->GetNames(), cur->GetTypes());
					}
					SendDataRows(client, *cur);
					SendCommandComplete(client, InferCommandTag(*cur, raw_sql, cur->RowCount()));
				} else {
					idx_t affected = GraftSessionRunner::ExtractAffectedRows(*cur);
					SendCommandComplete(client, InferCommandTag(*cur, raw_sql, affected));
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
			} catch (const IOException &) {
				break;
			}

			if (msg.type == 'X') {
				break;
			}

			try {
				if (msg.type == 'Q') {
					idx_t pos = 0;
					string sql = PgWireCodec::ReadCString(msg.payload, pos);
					execute_sql_for_session(sql, true);
					char tx_state = GraftSessionRunner::IsAutoCommit(session) ? 'I' : 'T';
					SendReadyForQuery(client, tx_state);
				} else if (msg.type == 'P') {
					idx_t pos = 0;
					ParsedPreparedStmt ps;
					ps.name = PgWireCodec::ReadCString(msg.payload, pos);
					ps.raw_sql = PgWireCodec::ReadCString(msg.payload, pos);
					int16_t nparams = PgWireCodec::ReadInt16(msg.payload, pos);
					if (nparams < 0) {
						SendErrorResponse(client, "Invalid parameter count in Parse message", "08P01");
						continue;
					}
					for (int16_t i = 0; i < nparams; i++) {
						ps.param_oids.push_back(static_cast<uint32_t>(PgWireCodec::ReadInt32(msg.payload, pos)));
					}

					auto cls = ClassifyClientCompatQuery(ps.raw_sql);
					ps.kind = cls.kind;
					ps.compat_tag = std::move(cls.tag);
					ps.compat_col_name = std::move(cls.col_name);
					ps.compat_val = std::move(cls.val);

					if (ps.kind == PgStmtKind::PREPARED) {
						ps.effective_sql = MaybeRewritePsqlCatalogQuery(ps.raw_sql);
						ps.duck_stmt = runner.Prepare(session, ps.effective_sql);
						if (!ps.duck_stmt || ps.duck_stmt->HasError()) {
							if (ps.duck_stmt && ps.duck_stmt->HasError()) {
								SendErrorResponse(client, ps.duck_stmt->GetError(),
								                  MapDuckErrorToPgSqlState(ps.duck_stmt->GetErrorObject().Type()));
							} else {
								SendErrorResponse(client, "Failed to prepare statement");
							}
							continue;
						}
					}

					prepared_stmts[ps.name] = std::move(ps);
					client.SendPgMessage('1', {}); // ParseComplete
				} else if (msg.type == 'B') {
					idx_t pos = 0;
					BoundPortal bp;
					bp.name = PgWireCodec::ReadCString(msg.payload, pos);
					bp.stmt_name = PgWireCodec::ReadCString(msg.payload, pos);
					if (prepared_stmts.find(bp.stmt_name) == prepared_stmts.end()) {
						SendErrorResponse(client, "Unknown prepared statement '" + bp.stmt_name + "'", "26000");
						continue;
					}

					int16_t pfmt_cnt = PgWireCodec::ReadInt16(msg.payload, pos);
					if (pfmt_cnt < 0) {
						SendErrorResponse(client, "Invalid parameter format count in Bind message", "08P01");
						continue;
					}
					vector<int16_t> pfmts;
					pfmts.reserve(static_cast<idx_t>(pfmt_cnt));
					for (int16_t i = 0; i < pfmt_cnt; i++) {
						pfmts.push_back(PgWireCodec::ReadInt16(msg.payload, pos));
					}

					int16_t pval_cnt = PgWireCodec::ReadInt16(msg.payload, pos);
					if (pval_cnt < 0) {
						SendErrorResponse(client, "Invalid parameter value count in Bind message", "08P01");
						continue;
					}
					bp.params.reserve(static_cast<idx_t>(pval_cnt));
					for (int16_t i = 0; i < pval_cnt; i++) {
						int32_t plen = PgWireCodec::ReadInt32(msg.payload, pos);
						BoundParamFrame frame;
						if (plen < 0) {
							frame.is_null = true;
							bp.params.push_back(std::move(frame));
							continue;
						}
						if (pfmts.size() == 1) {
							frame.is_binary = (pfmts[0] == 1);
						} else if (static_cast<idx_t>(i) < pfmts.size()) {
							frame.is_binary = (pfmts[static_cast<idx_t>(i)] == 1);
						}
						frame.raw_bytes = PgWireCodec::ReadBytesAsString(msg.payload, pos, static_cast<idx_t>(plen));
						bp.params.push_back(std::move(frame));
					}

					if (pos + 2 <= msg.payload.size()) {
						int16_t rfmt_cnt = PgWireCodec::ReadInt16(msg.payload, pos);
						if (rfmt_cnt < 0) {
							SendErrorResponse(client, "Invalid result format count in Bind message", "08P01");
							continue;
						}
						bp.result_formats.reserve(static_cast<idx_t>(rfmt_cnt));
						for (int16_t i = 0; i < rfmt_cnt; i++) {
							bp.result_formats.push_back(PgWireCodec::ReadInt16(msg.payload, pos));
						}
					}

					portals[bp.name] = std::move(bp);
					client.SendPgMessage('2', {}); // BindComplete
				} else if (msg.type == 'D') {
					idx_t pos = 0;
					if (msg.payload.empty()) {
						SendErrorResponse(client, "Malformed Describe message", "08P01");
						continue;
					}
					char kind = static_cast<char>(msg.payload[pos++]);
					string name = PgWireCodec::ReadCString(msg.payload, pos);
					if (kind == 'S') {
						auto sit = prepared_stmts.find(name);
						if (sit == prepared_stmts.end()) {
							SendErrorResponse(client, "Unknown prepared statement '" + name + "'", "26000");
							continue;
						}
						auto &ps = sit->second;
						vector<uint8_t> pd;
						if (ps.kind != PgStmtKind::PREPARED || !ps.duck_stmt) {
							PgWireCodec::WriteInt16(pd, 0);
						} else {
							idx_t nparams = MaxValue<idx_t>(ps.param_oids.size(), ps.duck_stmt->GetParameterCount());
							PgWireCodec::WriteInt16(pd, NumericCast<int16_t>(nparams));
							for (idx_t i = 0; i < nparams; i++) {
								uint32_t oid = (i < ps.param_oids.size()) ? ps.param_oids[i] : 0;
								if (oid == 0) {
									LogicalType ptype;
									if (ps.duck_stmt->TryGetParameterType(Identifier(to_string(i + 1)), ptype) &&
									    ptype.id() != LogicalTypeId::UNKNOWN && ptype.id() != LogicalTypeId::ANY) {
										oid = PgWireCodec::DuckTypeToPgOid(ptype);
									}
								}
								PgWireCodec::WriteInt32(pd, static_cast<int32_t>(oid));
							}
						}
						client.SendPgMessage('t', pd); // ParameterDescription
						if (ps.kind == PgStmtKind::EMPTY || ps.kind == PgStmtKind::COMPAT_SET) {
							client.SendPgMessage('n', {});
						} else if (ps.kind == PgStmtKind::COMPAT_SINGLE_ROW) {
							SendRowDescription(client, {Identifier(ps.compat_col_name)}, {LogicalType::VARCHAR});
						} else {
							SendPreparedRowDescOrNoData(client, session, *ps.duck_stmt, ps.effective_sql);
						}
					} else if (kind == 'P') {
						auto pit = portals.find(name);
						if (pit == portals.end()) {
							SendErrorResponse(client, "Unknown portal '" + name + "'", "34000");
							continue;
						}
						auto &bp = pit->second;
						auto sit = prepared_stmts.find(bp.stmt_name);
						if (sit == prepared_stmts.end()) {
							SendErrorResponse(client, "Unknown prepared statement '" + bp.stmt_name + "'", "26000");
							continue;
						}
						auto &ps = sit->second;
						if (ps.kind == PgStmtKind::EMPTY || ps.kind == PgStmtKind::COMPAT_SET) {
							client.SendPgMessage('n', {});
						} else if (ps.kind == PgStmtKind::COMPAT_SINGLE_ROW) {
							SendRowDescription(client, {Identifier(ps.compat_col_name)}, {LogicalType::VARCHAR});
						} else {
							SendPreparedRowDescOrNoData(client, session, *ps.duck_stmt, ps.effective_sql);
						}
					} else {
						SendErrorResponse(client, "Invalid Describe target type", "08P01");
					}
				} else if (msg.type == 'E') {
					idx_t pos = 0;
					string portal_name = PgWireCodec::ReadCString(msg.payload, pos);
					int32_t max_rows = 0;
					if (pos + 4 <= msg.payload.size()) {
						max_rows = PgWireCodec::ReadInt32(msg.payload, pos);
					}
					if (max_rows < 0) {
						SendErrorResponse(client, "Invalid negative max_rows in Execute message", "08P01");
						continue;
					}

					auto pit = portals.find(portal_name);
					if (pit == portals.end()) {
						SendErrorResponse(client, "Unknown portal '" + portal_name + "'", "34000");
						continue;
					}
					auto &bp = pit->second;
					auto sit = prepared_stmts.find(bp.stmt_name);
					if (sit == prepared_stmts.end()) {
						SendErrorResponse(client, "Unknown prepared statement '" + bp.stmt_name + "'", "26000");
						continue;
					}
					auto &ps = sit->second;

					if (ps.kind == PgStmtKind::EMPTY) {
						client.SendPgMessage('I', {}); // EmptyQueryResponse
						continue;
					}
					if (ps.kind == PgStmtKind::COMPAT_SET || ps.kind == PgStmtKind::COMPAT_SINGLE_ROW) {
						if (!bp.executed) {
							TryHandleClientCompatQuery(client, ps.raw_sql, false);
							bp.executed = true;
						} else {
							SendCommandComplete(client, ps.kind == PgStmtKind::COMPAT_SET ? ps.compat_tag : "SELECT 0");
						}
						continue;
					}

					if (!bp.executed) {
						vector<Value> param_values;
						param_values.reserve(bp.params.size());
						for (idx_t i = 0; i < bp.params.size(); i++) {
							uint32_t oid = (i < ps.param_oids.size()) ? ps.param_oids[i] : 0;
							param_values.push_back(DecodeBoundPortalParam(bp.params[i], oid, *ps.duck_stmt, i));
						}
						bp.cached_result = runner.ExecutePrepared(session, *ps.duck_stmt, param_values, config.verbose);
						bp.executed = true;
						bp.chunk_idx = 0;
						bp.row_in_chunk = 0;
						bp.total_rows_sent = 0;
					}

					if (!bp.cached_result) {
						SendErrorResponse(client, "Prepared execution produced no result");
						continue;
					}
					if (bp.cached_result->HasError()) {
						SendErrorResponse(client, bp.cached_result->GetError(),
						                  MapDuckErrorToPgSqlState(bp.cached_result->GetErrorType()));
						continue;
					}

					if (GraftSessionRunner::IsRowProducingResult(*bp.cached_result)) {
						auto &col_data = bp.cached_result->Collection();
						idx_t total_chunks = col_data.ChunkCount();
						idx_t sent_this_exec = 0;
						DataChunk chunk;
						col_data.InitializeScanChunk(chunk);
						vector<uint8_t> payload;
						while (bp.chunk_idx < total_chunks) {
							chunk.Reset();
							col_data.FetchChunk(bp.chunk_idx, chunk);
							idx_t csize = chunk.size();
							while (bp.row_in_chunk < csize) {
								if (max_rows > 0 && sent_this_exec >= static_cast<idx_t>(max_rows)) {
									break;
								}
								SendSingleDataRow(client, chunk, bp.row_in_chunk, bp.cached_result->ColumnCount(),
								                  payload);
								bp.row_in_chunk++;
								sent_this_exec++;
								bp.total_rows_sent++;
							}
							if (bp.row_in_chunk >= csize) {
								bp.chunk_idx++;
								bp.row_in_chunk = 0;
							}
							if (max_rows > 0 && sent_this_exec >= static_cast<idx_t>(max_rows)) {
								break;
							}
						}
						while (bp.chunk_idx < total_chunks) {
							chunk.Reset();
							col_data.FetchChunk(bp.chunk_idx, chunk);
							if (chunk.size() > 0) {
								break;
							}
							bp.chunk_idx++;
							bp.row_in_chunk = 0;
						}
						if (max_rows > 0 && bp.chunk_idx < total_chunks) {
							client.SendPgMessage('s', {}); // PortalSuspended
						} else {
							SendCommandComplete(client,
							                    InferCommandTag(*bp.cached_result, ps.raw_sql, bp.total_rows_sent));
						}
					} else {
						idx_t affected = GraftSessionRunner::ExtractAffectedRows(*bp.cached_result);
						SendCommandComplete(client, InferCommandTag(*bp.cached_result, ps.raw_sql, affected));
					}
				} else if (msg.type == 'C') {
					idx_t pos = 0;
					if (msg.payload.empty()) {
						SendErrorResponse(client, "Malformed Close message");
						continue;
					}
					char kind = static_cast<char>(msg.payload[pos++]);
					string name = PgWireCodec::ReadCString(msg.payload, pos);
					if (kind == 'S') {
						prepared_stmts.erase(name);
					} else {
						portals.erase(name);
					}
					client.SendPgMessage('3', {}); // CloseComplete
				} else if (msg.type == 'S') {
					char tx_state = GraftSessionRunner::IsAutoCommit(session) ? 'I' : 'T';
					SendReadyForQuery(client, tx_state);
				}
			} catch (const IOException &) {
				throw;
			} catch (const Exception &ex) {
				ErrorData err(ex);
				SendErrorResponse(client, err.Message(), MapDuckErrorToPgSqlState(err.Type()));
				if (msg.type == 'Q') {
					char tx_state = GraftSessionRunner::IsAutoCommit(session) ? 'I' : 'T';
					SendReadyForQuery(client, tx_state);
				}
			} catch (const std::exception &ex) {
				SendErrorResponse(client, ex.what(), "XX000");
				if (msg.type == 'Q') {
					char tx_state = GraftSessionRunner::IsAutoCommit(session) ? 'I' : 'T';
					SendReadyForQuery(client, tx_state);
				}
			}
		}
	} catch (const IOException &) {
		// Client disconnected or network error.
	} catch (const std::exception &) {
		// Unexpected fatal session error; close connection cleanly.
	}
}

} // namespace duckdb
