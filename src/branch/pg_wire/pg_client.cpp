#include "duckdb/branch/pg_wire/pg_client.hpp"

#include "duckdb/common/crypto/md5.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "mbedtls/base64.h"
#include "mbedtls_wrapper.hpp"

#include <cstring>

namespace duckdb {

static constexpr int32_t PG_PROTOCOL_V3 = 196608; // (3 << 16) | 0

namespace {

string BytesToHexLower(const uint8_t *data, idx_t len) {
	static const char HEX[] = "0123456789abcdef";
	string out;
	out.reserve(len * 2);
	for (idx_t i = 0; i < len; i++) {
		out.push_back(HEX[(data[i] >> 4) & 0xF]);
		out.push_back(HEX[data[i] & 0xF]);
	}
	return out;
}

string Md5Hex(const string &input) {
	MD5Context ctx;
	ctx.Add(input);
	return ctx.FinishHex();
}

string Base64Encode(const uint8_t *data, idx_t len) {
	size_t out_len = 0;
	mbedtls_base64_encode(nullptr, 0, &out_len, data, len);
	string out(out_len, '\0');
	if (mbedtls_base64_encode(reinterpret_cast<unsigned char *>(&out[0]), out.size(), &out_len, data, len) != 0) {
		throw InternalException("Failed to base64-encode SCRAM payload");
	}
	out.resize(out_len);
	return out;
}

vector<uint8_t> Base64Decode(const string &b64) {
	size_t out_len = 0;
	mbedtls_base64_decode(nullptr, 0, &out_len, reinterpret_cast<const unsigned char *>(b64.data()), b64.size());
	vector<uint8_t> out(out_len);
	if (mbedtls_base64_decode(out.data(), out.size(), &out_len, reinterpret_cast<const unsigned char *>(b64.data()),
	                          b64.size()) != 0) {
		throw IOException("Failed to base64-decode SCRAM server payload");
	}
	out.resize(out_len);
	return out;
}

void HmacSha256Raw(const uint8_t *key, idx_t key_len, const uint8_t *msg, idx_t msg_len, uint8_t out[32]) {
	duckdb_mbedtls::MbedTlsWrapper::Hmac256(reinterpret_cast<const char *>(key), key_len,
	                                        reinterpret_cast<const char *>(msg), msg_len,
	                                        reinterpret_cast<char *>(out));
}

void Sha256Raw(const uint8_t *in, idx_t len, uint8_t out[32]) {
	duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(reinterpret_cast<const char *>(in), len,
	                                                  reinterpret_cast<char *>(out));
}

void Pbkdf2HmacSha256(const string &password, const vector<uint8_t> &salt, uint32_t iterations, uint8_t out[32]) {
	vector<uint8_t> salt_block = salt;
	salt_block.push_back(0);
	salt_block.push_back(0);
	salt_block.push_back(0);
	salt_block.push_back(1);

	uint8_t u[32];
	HmacSha256Raw(reinterpret_cast<const uint8_t *>(password.data()), password.size(), salt_block.data(),
	              salt_block.size(), u);
	memcpy(out, u, 32);

	for (uint32_t i = 1; i < iterations; i++) {
		uint8_t next[32];
		HmacSha256Raw(reinterpret_cast<const uint8_t *>(password.data()), password.size(), u, 32, next);
		memcpy(u, next, 32);
		for (idx_t j = 0; j < 32; j++) {
			out[j] ^= u[j];
		}
	}
}

} // namespace

PgClient::PgClient(PgConnectionParams params_p) : params(std::move(params_p)) {
}

PgClient::~PgClient() {
	Close();
}

bool PgClient::IsConnected() const {
	return connected && sock.IsValid();
}

bool PgClient::IsSocketHealthy() const {
	return IsConnected() && tx_status == 'I' && !sock.IsIdleReadableOrClosed();
}

void PgClient::Close() {
	if (connected && sock.IsValid()) {
		try {
			vector<uint8_t> empty;
			sock.SendPgMessage('X', empty);
		} catch (...) {
		}
	}
	sock.Close();
	connected = false;
	tx_status = 'I';
}

string PgClient::FormatErrorResponse(const vector<uint8_t> &payload) {
	string severity;
	string code;
	string message;
	idx_t pos = 0;
	while (pos < payload.size()) {
		char field_type = static_cast<char>(payload[pos++]);
		if (field_type == 0) {
			break;
		}
		auto val = PgWireCodec::ReadCString(payload, pos);
		if (field_type == 'S') {
			severity = val;
		} else if (field_type == 'C') {
			code = val;
		} else if (field_type == 'M') {
			message = val;
		}
	}
	if (!code.empty()) {
		return StringUtil::Format("PostgreSQL %s [%s]: %s", severity.empty() ? "ERROR" : severity, code, message);
	}
	return StringUtil::Format("PostgreSQL %s: %s", severity.empty() ? "ERROR" : severity, message);
}

void PgClient::Connect() {
	Close();
	try {
		sock = PgSocket::Connect(params.host, params.port);
		PerformHandshake();
		connected = true;
	} catch (...) {
		Close();
		throw;
	}
}

void PgClient::HandleMD5Auth(const uint8_t salt[4]) {
	string inner = Md5Hex(params.password + params.user);
	string salt_str(reinterpret_cast<const char *>(salt), 4);
	string digest = "md5" + Md5Hex(inner + salt_str);

	vector<uint8_t> payload;
	PgWireCodec::WriteCString(payload, digest);
	sock.SendPgMessage('p', payload);
}

void PgClient::HandleScramSha256Auth() {
	uint8_t nonce_bytes[18];
	RandomEngine rng;
	rng.RandomData(nonce_bytes, sizeof(nonce_bytes));
	string client_nonce = Base64Encode(nonce_bytes, sizeof(nonce_bytes));

	string client_first_bare = "n=,r=" + client_nonce;
	string client_first_msg = "n,," + client_first_bare;

	// Send SASLInitialResponse ('p')
	vector<uint8_t> init_payload;
	PgWireCodec::WriteCString(init_payload, "SCRAM-SHA-256");
	PgWireCodec::WriteInt32(init_payload, NumericCast<int32_t>(client_first_msg.size()));
	PgWireCodec::WriteBytes(init_payload, client_first_msg.data(), client_first_msg.size());
	sock.SendPgMessage('p', init_payload);

	// Expect AuthenticationSASLContinue (type 'R', auth_code 11)
	auto resp = sock.RecvPgMessage();
	if (resp.type == 'E') {
		throw IOException(FormatErrorResponse(resp.payload));
	}
	idx_t pos = 0;
	auto auth_code = PgWireCodec::ReadInt32(resp.payload, pos);
	if (resp.type != 'R' || auth_code != 11) {
		throw IOException("Unexpected PostgreSQL SCRAM challenge response (type=%c, code=%d)", resp.type, auth_code);
	}
	string server_first(reinterpret_cast<const char *>(resp.payload.data() + pos), resp.payload.size() - pos);

	string server_nonce;
	string salt_b64;
	uint32_t iterations = 4096;
	for (auto &part : StringUtil::Split(server_first, ',')) {
		if (StringUtil::StartsWith(part, "r=")) {
			server_nonce = part.substr(2);
		} else if (StringUtil::StartsWith(part, "s=")) {
			salt_b64 = part.substr(2);
		} else if (StringUtil::StartsWith(part, "i=")) {
			iterations = NumericCast<uint32_t>(std::stoul(part.substr(2)));
		}
	}
	if (!StringUtil::StartsWith(server_nonce, client_nonce) || salt_b64.empty()) {
		throw IOException("Invalid PostgreSQL SCRAM server-first-message");
	}

	auto salt = Base64Decode(salt_b64);
	uint8_t salted_pw[32];
	Pbkdf2HmacSha256(params.password, salt, iterations, salted_pw);

	const char *client_key_label = "Client Key";
	uint8_t client_key[32];
	HmacSha256Raw(salted_pw, 32, reinterpret_cast<const uint8_t *>(client_key_label), 10, client_key);

	uint8_t stored_key[32];
	Sha256Raw(client_key, 32, stored_key);

	string client_final_without_proof = "c=biws,r=" + server_nonce;
	string auth_message = client_first_bare + "," + server_first + "," + client_final_without_proof;

	uint8_t client_sig[32];
	HmacSha256Raw(stored_key, 32, reinterpret_cast<const uint8_t *>(auth_message.data()), auth_message.size(),
	              client_sig);

	uint8_t client_proof[32];
	for (idx_t i = 0; i < 32; i++) {
		client_proof[i] = client_key[i] ^ client_sig[i];
	}
	string client_final = client_final_without_proof + ",p=" + Base64Encode(client_proof, 32);

	vector<uint8_t> final_payload;
	PgWireCodec::WriteBytes(final_payload, client_final.data(), client_final.size());
	sock.SendPgMessage('p', final_payload);
}

void PgClient::PerformHandshake() {
	vector<uint8_t> startup;
	PgWireCodec::WriteInt32(startup, PG_PROTOCOL_V3);
	PgWireCodec::WriteCString(startup, "user");
	PgWireCodec::WriteCString(startup, params.user);
	PgWireCodec::WriteCString(startup, "database");
	PgWireCodec::WriteCString(startup, params.database);
	PgWireCodec::WriteCString(startup, "client_encoding");
	PgWireCodec::WriteCString(startup, "UTF8");
	startup.push_back(0);
	sock.SendStartupPacket(startup);

	while (true) {
		auto msg = sock.RecvPgMessage();
		if (msg.type == 'E') {
			throw IOException(FormatErrorResponse(msg.payload));
		}
		if (msg.type == 'R') {
			idx_t pos = 0;
			auto auth_type = PgWireCodec::ReadInt32(msg.payload, pos);
			if (auth_type == 0) {
				// AuthenticationOk
				continue;
			} else if (auth_type == 3) {
				// CleartextPassword
				vector<uint8_t> pw;
				PgWireCodec::WriteCString(pw, params.password);
				sock.SendPgMessage('p', pw);
			} else if (auth_type == 5) {
				// MD5Password (4-byte salt)
				if (pos + 4 > msg.payload.size()) {
					throw IOException("Truncated MD5 salt from PostgreSQL server");
				}
				HandleMD5Auth(msg.payload.data() + pos);
			} else if (auth_type == 10) {
				// AuthenticationSASL
				HandleScramSha256Auth();
			} else if (auth_type == 12) {
				// AuthenticationSASLFinal - wait for AuthenticationOk + ReadyForQuery
				continue;
			} else {
				throw IOException("Unsupported PostgreSQL authentication method: %d", auth_type);
			}
		} else if (msg.type == 'Z') {
			// ReadyForQuery
			if (!msg.payload.empty()) {
				tx_status = static_cast<char>(msg.payload[0]);
			}
			return;
		}
		// Ignore 'S' (ParameterStatus), 'K' (BackendKeyData), 'N' (NoticeResponse)
	}
}

PgQueryResult PgClient::Query(const string &sql) {
	if (!IsConnected()) {
		Connect();
	}
	vector<uint8_t> payload;
	PgWireCodec::WriteCString(payload, sql);

	struct QueryInFlightGuard {
		PgClient &client;
		bool active = false;
		explicit QueryInFlightGuard(PgClient &client_p) : client(client_p) {
		}
		~QueryInFlightGuard() {
			if (active) {
				client.Close();
			}
		}
		void Arm() {
			active = true;
		}
		void Disarm() {
			active = false;
		}
	};
	QueryInFlightGuard in_flight(*this);
	in_flight.Arm();
	sock.SendPgMessage('Q', payload);

	PgQueryResult result;
	string error_msg;

	while (true) {
		auto msg = sock.RecvPgMessage();
		if (msg.type == 'T') {
			// RowDescription
			idx_t pos = 0;
			auto field_count = PgWireCodec::ReadInt16(msg.payload, pos);
			result.columns.clear();
			result.columns.reserve(NumericCast<idx_t>(field_count));
			for (int16_t i = 0; i < field_count; i++) {
				PgColumnDesc col;
				col.name = PgWireCodec::ReadCString(msg.payload, pos);
				(void)PgWireCodec::ReadInt32(msg.payload, pos); // table_oid
				(void)PgWireCodec::ReadInt16(msg.payload, pos); // attr_num
				col.type_oid = static_cast<uint32_t>(PgWireCodec::ReadInt32(msg.payload, pos));
				(void)PgWireCodec::ReadInt16(msg.payload, pos); // type_len
				(void)PgWireCodec::ReadInt32(msg.payload, pos); // type_mod
				(void)PgWireCodec::ReadInt16(msg.payload, pos); // format_code
				col.duck_type = PgWireCodec::PgOidToDuckType(col.type_oid);
				result.columns.push_back(std::move(col));
			}
		} else if (msg.type == 'D') {
			// DataRow
			idx_t pos = 0;
			auto col_count = PgWireCodec::ReadInt16(msg.payload, pos);
			PgRow row;
			row.is_null.resize(NumericCast<idx_t>(col_count), false);
			row.values.resize(NumericCast<idx_t>(col_count));
			for (int16_t i = 0; i < col_count; i++) {
				auto len = PgWireCodec::ReadInt32(msg.payload, pos);
				if (len < 0) {
					row.is_null[NumericCast<idx_t>(i)] = true;
				} else {
					row.values[NumericCast<idx_t>(i)] =
					    PgWireCodec::ReadBytesAsString(msg.payload, pos, NumericCast<idx_t>(len));
				}
			}
			result.rows.push_back(std::move(row));
		} else if (msg.type == 'C') {
			idx_t pos = 0;
			result.command_tag = PgWireCodec::ReadCString(msg.payload, pos);
		} else if (msg.type == 'E') {
			error_msg = FormatErrorResponse(msg.payload);
		} else if (msg.type == 'Z') {
			if (!msg.payload.empty()) {
				tx_status = static_cast<char>(msg.payload[0]);
			}
			in_flight.Disarm();
			if (!error_msg.empty()) {
				throw IOException(error_msg);
			}
			return result;
		}
	}
}

vector<PgTableMeta> PgClient::IntrospectSchema(const string &pg_schema) {
	auto escaped_schema = StringUtil::Replace(pg_schema, "'", "''");

	// Fetch columns of all ordinary/partitioned tables in schema.
	string col_sql =
	    StringUtil::Format("SELECT c.relname, a.attname, a.atttypid::int, NOT a.attnotnull "
	                       "FROM pg_catalog.pg_class c "
	                       "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
	                       "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
	                       "WHERE n.nspname = '%s' AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped "
	                       "ORDER BY c.relname, a.attnum",
	                       escaped_schema);
	auto col_res = Query(col_sql);

	unordered_map<string, idx_t> table_index;
	vector<PgTableMeta> tables;
	for (auto &row : col_res.rows) {
		if (row.values.size() < 4) {
			continue;
		}
		const auto &tname = row.values[0];
		auto it = table_index.find(tname);
		if (it == table_index.end()) {
			table_index[tname] = tables.size();
			PgTableMeta meta;
			meta.schema_name = pg_schema;
			meta.table_name = tname;
			tables.push_back(std::move(meta));
			it = table_index.find(tname);
		}
		PgTableColumnMeta col;
		col.name = row.values[1];
		col.type_oid = static_cast<uint32_t>(std::stoul(row.values[2]));
		col.duck_type = PgWireCodec::PgOidToDuckType(col.type_oid);
		col.nullable = (row.values[3] == "t" || row.values[3] == "true" || row.values[3] == "1");
		tables[it->second].columns.push_back(std::move(col));
	}

	// Fetch PRIMARY KEY columns in key order for each table.
	string pk_sql =
	    StringUtil::Format("SELECT c.relname, a.attname "
	                       "FROM pg_catalog.pg_index i "
	                       "JOIN pg_catalog.pg_class c ON c.oid = i.indrelid "
	                       "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
	                       "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
	                       "WHERE n.nspname = '%s' AND i.indisprimary "
	                       "ORDER BY c.relname, array_position(i.indkey, a.attnum)",
	                       escaped_schema);
	auto pk_res = Query(pk_sql);
	for (auto &row : pk_res.rows) {
		if (row.values.size() < 2) {
			continue;
		}
		auto it = table_index.find(row.values[0]);
		if (it != table_index.end()) {
			tables[it->second].primary_key_columns.push_back(row.values[1]);
		}
	}

	return tables;
}

PgQueryResult PgClient::FetchTableRows(const string &pg_schema, const string &pg_table, const vector<string> &columns,
                                       const string &where_sql) {
	string col_list;
	if (columns.empty()) {
		col_list = "*";
	} else {
		for (idx_t i = 0; i < columns.size(); i++) {
			if (i > 0) {
				col_list += ", ";
			}
			col_list += PgWireCodec::QuotePgIdent(columns[i]);
		}
	}
	string sql = StringUtil::Format("SELECT %s FROM %s.%s", col_list, PgWireCodec::QuotePgIdent(pg_schema),
	                                PgWireCodec::QuotePgIdent(pg_table));
	if (!where_sql.empty()) {
		sql += " WHERE " + where_sql;
	}
	return Query(sql);
}

} // namespace duckdb
