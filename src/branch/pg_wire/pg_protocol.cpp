#include "duckdb/branch/pg_wire/pg_protocol.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <cmath>
#include <cstring>

namespace duckdb {

PgSocket PgSocket::Connect(const string &host, uint16_t port) {
	return PgSocket(TcpSocket::Connect(host, port));
}

void PgSocket::SendStartupPacket(const vector<uint8_t> &payload) {
	vector<uint8_t> frame;
	frame.reserve(4 + payload.size());
	PgWireCodec::WriteInt32(frame, NumericCast<int32_t>(4 + payload.size()));
	PgWireCodec::WriteBytes(frame, payload.data(), payload.size());
	SendAll(frame.data(), frame.size());
}

void PgSocket::SendPgMessage(char type, const vector<uint8_t> &payload) {
	vector<uint8_t> frame;
	frame.reserve(5 + payload.size());
	frame.push_back(static_cast<uint8_t>(type));
	PgWireCodec::WriteInt32(frame, NumericCast<int32_t>(4 + payload.size()));
	if (!payload.empty()) {
		PgWireCodec::WriteBytes(frame, payload.data(), payload.size());
	}
	SendAll(frame.data(), frame.size());
}

void PgSocket::SetMaxMessageBytes(idx_t bytes) {
	if (bytes == 0 || bytes > MAX_ALLOWED_MESSAGE_BYTES) {
		throw InvalidInputException("PostgreSQL wire max_message_bytes must be between 1 and %llu bytes",
		                            MAX_ALLOWED_MESSAGE_BYTES);
	}
	max_message_bytes = bytes;
}

PgMessage PgSocket::RecvPgMessage() {
	uint8_t header[5];
	RecvExact(header, 5);
	PgMessage msg;
	msg.type = static_cast<char>(header[0]);
	uint32_t len =
	    (uint32_t(header[1]) << 24) | (uint32_t(header[2]) << 16) | (uint32_t(header[3]) << 8) | uint32_t(header[4]);
	if (len < 4) {
		throw IOException("Invalid PostgreSQL wire message length: %u", len);
	}
	idx_t payload_len = len - 4;
	if (payload_len > max_message_bytes) {
		throw IOException("PostgreSQL wire message exceeds maximum allowed size (%llu > %llu bytes)", payload_len,
		                  max_message_bytes);
	}
	msg.payload.resize(payload_len);
	if (payload_len > 0) {
		RecvExact(msg.payload.data(), payload_len);
	}
	return msg;
}

//===--------------------------------------------------------------------===//
// Connection string parser
//===--------------------------------------------------------------------===//
static string UrlDecode(const string &in) {
	string out;
	out.reserve(in.size());
	for (idx_t i = 0; i < in.size(); i++) {
		if (in[i] == '%' && i + 2 < in.size()) {
			auto hex = in.substr(i + 1, 2);
			char *end = nullptr;
			auto val = strtol(hex.c_str(), &end, 16);
			if (end && *end == '\0') {
				out.push_back(static_cast<char>(val));
				i += 2;
				continue;
			}
		}
		out.push_back(in[i]);
	}
	return out;
}

static bool IsSecretPgParam(const string &lower_key) {
	return lower_key == "password" || lower_key == "token" || lower_key == "passfile" ||
	       StringUtil::StartsWith(lower_key, "oauth2_");
}

PgConnectionParams PgConnectionParams::Parse(const string &conn_str) {
	PgConnectionParams params;
	auto trimmed = conn_str;
	StringUtil::Trim(trimmed);
	if (trimmed.empty()) {
		throw InvalidInputException("PostgreSQL connection string cannot be empty");
	}

	if (StringUtil::StartsWith(trimmed, "postgres://") || StringUtil::StartsWith(trimmed, "postgresql://")) {
		auto scheme_end = trimmed.find("://");
		string rest = trimmed.substr(scheme_end + 3);

		// Separate query string (?schema=...)
		string query_part;
		auto qpos = rest.find('?');
		if (qpos != string::npos) {
			query_part = rest.substr(qpos + 1);
			rest = rest.substr(0, qpos);
		}

		// Separate path (/dbname)
		auto slash_pos = rest.find('/');
		if (slash_pos != string::npos) {
			auto db_part = rest.substr(slash_pos + 1);
			if (!db_part.empty()) {
				params.database = UrlDecode(db_part);
			}
			rest = rest.substr(0, slash_pos);
		}

		// Separate userinfo (user:pass@)
		auto at_pos = rest.rfind('@');
		if (at_pos != string::npos) {
			auto userinfo = rest.substr(0, at_pos);
			rest = rest.substr(at_pos + 1);
			auto colon_pos = userinfo.find(':');
			if (colon_pos != string::npos) {
				params.user = UrlDecode(userinfo.substr(0, colon_pos));
				params.password = UrlDecode(userinfo.substr(colon_pos + 1));
			} else {
				params.user = UrlDecode(userinfo);
			}
		}

		// Host & port
		if (!rest.empty()) {
			if (rest.front() == '[') {
				auto close_pos = rest.find(']');
				if (close_pos == string::npos) {
					throw InvalidInputException("Invalid IPv6 host in PostgreSQL connection string");
				}
				params.host = rest.substr(1, close_pos - 1);
				if (close_pos + 1 < rest.size()) {
					if (rest[close_pos + 1] != ':') {
						throw InvalidInputException("Invalid host/port in PostgreSQL connection string");
					}
					params.port = SafeParseUint16(rest.substr(close_pos + 2), "port");
				}
			} else {
				auto colon_pos = rest.rfind(':');
				if (colon_pos != string::npos) {
					params.host = rest.substr(0, colon_pos);
					params.port = SafeParseUint16(rest.substr(colon_pos + 1), "port");
				} else {
					params.host = rest;
				}
			}
		}

		// Parse query params
		if (!query_part.empty()) {
			for (auto &pair : StringUtil::Split(query_part, '&')) {
				auto eq = pair.find('=');
				if (eq == string::npos) {
					continue;
				}
				auto k = StringUtil::Lower(pair.substr(0, eq));
				auto v = UrlDecode(pair.substr(eq + 1));
				if (k == "schema" && !v.empty()) {
					params.schema = v;
				} else if (k == "sslmode" && !v.empty()) {
					params.sslmode = v;
				} else if (k == "password") {
					if (params.password.empty()) {
						params.password = v;
					}
				} else if (!IsSecretPgParam(k) && !v.empty()) {
					params.extra_params.emplace_back(k, v);
				}
			}
		}
		return params;
	}

	// Key-value libpq style: "host=127.0.0.1 port=5432 dbname=app user=pg password=secret"
	for (auto &tok : StringUtil::Split(trimmed, ' ')) {
		if (tok.empty()) {
			continue;
		}
		auto eq = tok.find('=');
		if (eq == string::npos) {
			continue;
		}
		auto k = StringUtil::Lower(tok.substr(0, eq));
		auto v = tok.substr(eq + 1);
		if (v.size() >= 2 && ((v.front() == '\'' && v.back() == '\'') || (v.front() == '"' && v.back() == '"'))) {
			v = v.substr(1, v.size() - 2);
		}
		if (k == "host" || k == "hostaddr") {
			params.host = v;
		} else if (k == "port") {
			params.port = SafeParseUint16(v, "port");
		} else if (k == "user") {
			params.user = v;
		} else if (k == "password") {
			params.password = v;
		} else if (k == "dbname" || k == "database") {
			params.database = v;
		} else if (k == "schema") {
			params.schema = v;
		} else if (k == "sslmode" && !v.empty()) {
			params.sslmode = v;
		} else if (!IsSecretPgParam(k) && !v.empty()) {
			params.extra_params.emplace_back(k, v);
		}
	}
	return params;
}

string PgConnectionParams::ToRedactedString() const {
	string out = StringUtil::Format("postgres://%s@%s:%u/%s?schema=%s", user, host, port, database, schema);
	if (!sslmode.empty()) {
		out += "&sslmode=" + sslmode;
	}
	for (auto &kv : extra_params) {
		out += "&" + kv.first + "=" + kv.second;
	}
	return out;
}

//===--------------------------------------------------------------------===//
// Big-endian wire codec & type conversions
//===--------------------------------------------------------------------===//
void PgWireCodec::WriteInt16(vector<uint8_t> &buf, int16_t val) {
	auto u = static_cast<uint16_t>(val);
	buf.push_back(static_cast<uint8_t>((u >> 8) & 0xFF));
	buf.push_back(static_cast<uint8_t>(u & 0xFF));
}

void PgWireCodec::WriteInt32(vector<uint8_t> &buf, int32_t val) {
	auto u = static_cast<uint32_t>(val);
	buf.push_back(static_cast<uint8_t>((u >> 24) & 0xFF));
	buf.push_back(static_cast<uint8_t>((u >> 16) & 0xFF));
	buf.push_back(static_cast<uint8_t>((u >> 8) & 0xFF));
	buf.push_back(static_cast<uint8_t>(u & 0xFF));
}

void PgWireCodec::WriteCString(vector<uint8_t> &buf, const string &str) {
	buf.insert(buf.end(), str.begin(), str.end());
	buf.push_back(0);
}

void PgWireCodec::WriteBytes(vector<uint8_t> &buf, const void *data, idx_t len) {
	const auto *p = static_cast<const uint8_t *>(data);
	buf.insert(buf.end(), p, p + len);
}

int16_t PgWireCodec::ReadInt16(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos + 2 > buf.size()) {
		throw IOException("Truncated PG wire message while reading int16");
	}
	uint16_t u = (uint16_t(buf[pos]) << 8) | uint16_t(buf[pos + 1]);
	pos += 2;
	return static_cast<int16_t>(u);
}

int32_t PgWireCodec::ReadInt32(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos + 4 > buf.size()) {
		throw IOException("Truncated PG wire message while reading int32");
	}
	uint32_t u = (uint32_t(buf[pos]) << 24) | (uint32_t(buf[pos + 1]) << 16) | (uint32_t(buf[pos + 2]) << 8) |
	             uint32_t(buf[pos + 3]);
	pos += 4;
	return static_cast<int32_t>(u);
}

string PgWireCodec::ReadCString(const vector<uint8_t> &buf, idx_t &pos) {
	idx_t start = pos;
	while (pos < buf.size() && buf[pos] != 0) {
		pos++;
	}
	if (pos >= buf.size()) {
		throw IOException("Unterminated C-string in PG wire message");
	}
	string res(reinterpret_cast<const char *>(buf.data() + start), pos - start);
	pos++; // skip null terminator
	return res;
}

string PgWireCodec::ReadBytesAsString(const vector<uint8_t> &buf, idx_t &pos, idx_t len) {
	if (pos + len > buf.size()) {
		throw IOException("Truncated PG wire message while reading %llu bytes", len);
	}
	string res(reinterpret_cast<const char *>(buf.data() + pos), len);
	pos += len;
	return res;
}

LogicalType PgWireCodec::PgOidToDuckType(uint32_t oid) {
	switch (oid) {
	case PgOid::BOOL:
		return LogicalType::BOOLEAN;
	case PgOid::INT2:
		return LogicalType::SMALLINT;
	case PgOid::INT4:
	case PgOid::OID:
		return LogicalType::INTEGER;
	case PgOid::INT8:
		return LogicalType::BIGINT;
	case PgOid::FLOAT4:
		return LogicalType::FLOAT;
	case PgOid::FLOAT8:
		return LogicalType::DOUBLE;
	case PgOid::NUMERIC:
		return LogicalType::VARCHAR;
	case PgOid::DATE:
		return LogicalType::DATE;
	case PgOid::TIMESTAMP:
		return LogicalType::TIMESTAMP;
	case PgOid::TIMESTAMPTZ:
		return LogicalType::TIMESTAMP_TZ;
	case PgOid::UUID:
		return LogicalType::UUID;
	case PgOid::BYTEA:
		return LogicalType::BLOB;
	default:
		return LogicalType::VARCHAR;
	}
}

uint32_t PgWireCodec::DuckTypeToPgOid(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return PgOid::BOOL;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
		return PgOid::INT2;
	case LogicalTypeId::INTEGER:
		return PgOid::INT4;
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UBIGINT:
		return PgOid::INT8;
	case LogicalTypeId::FLOAT:
		return PgOid::FLOAT4;
	case LogicalTypeId::DOUBLE:
		return PgOid::FLOAT8;
	case LogicalTypeId::DECIMAL:
		return PgOid::NUMERIC;
	case LogicalTypeId::DATE:
		return PgOid::DATE;
	case LogicalTypeId::TIMESTAMP:
		return PgOid::TIMESTAMP;
	case LogicalTypeId::TIMESTAMP_TZ:
		return PgOid::TIMESTAMPTZ;
	case LogicalTypeId::UUID:
		return PgOid::UUID;
	case LogicalTypeId::BLOB:
		return PgOid::BYTEA;
	default:
		return PgOid::TEXT;
	}
}

Value PgWireCodec::ParsePgTextValue(const string &text, const LogicalType &target_type) {
	switch (target_type.id()) {
	case LogicalTypeId::BOOLEAN: {
		auto lower = StringUtil::Lower(text);
		StringUtil::Trim(lower);
		if (lower == "t" || lower == "true" || lower == "1" || lower == "y" || lower == "yes" || lower == "on") {
			return Value::BOOLEAN(true);
		}
		if (lower == "f" || lower == "false" || lower == "0" || lower == "n" || lower == "no" || lower == "off") {
			return Value::BOOLEAN(false);
		}
		throw InvalidInputException("Invalid BOOLEAN value \"%s\"", text);
	}
	case LogicalTypeId::SMALLINT: {
		int32_t v = SafeParseInt32(text, "SMALLINT");
		if (v < NumericLimits<int16_t>::Minimum() || v > NumericLimits<int16_t>::Maximum()) {
			throw InvalidInputException("Value \"%s\" out of range for SMALLINT", text);
		}
		return Value::SMALLINT(static_cast<int16_t>(v));
	}
	case LogicalTypeId::INTEGER:
		return Value::INTEGER(SafeParseInt32(text, "INTEGER"));
	case LogicalTypeId::BIGINT:
		return Value::BIGINT(SafeParseInt64(text, "BIGINT"));
	case LogicalTypeId::FLOAT: {
		double d = SafeParseDouble(text, "FLOAT");
		float f = static_cast<float>(d);
		if (std::isfinite(d) && !std::isfinite(f)) {
			throw InvalidInputException("Value \"%s\" out of range for FLOAT", text);
		}
		return Value::FLOAT(f);
	}
	case LogicalTypeId::DOUBLE:
		return Value::DOUBLE(SafeParseDouble(text, "DOUBLE"));
	case LogicalTypeId::VARCHAR:
		return Value(text);
	default:
		return Value(text).DefaultCastAs(target_type);
	}
}

string PgWireCodec::FormatPgLiteral(const Value &val) {
	if (val.IsNull()) {
		return "NULL";
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		return BooleanValue::Get(val) ? "TRUE" : "FALSE";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
		return val.ToString();
	default: {
		auto str = val.ToString();
		auto escaped = StringUtil::Replace(str, "'", "''");
		return "'" + escaped + "'";
	}
	}
}

string PgWireCodec::DuckTypeToPgSqlType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "BOOLEAN";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
		return "SMALLINT";
	case LogicalTypeId::INTEGER:
		return "INTEGER";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return "BIGINT";
	case LogicalTypeId::FLOAT:
		return "REAL";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE PRECISION";
	case LogicalTypeId::DECIMAL:
		return StringUtil::Format("NUMERIC(%u,%u)", DecimalType::GetWidth(type), DecimalType::GetScale(type));
	case LogicalTypeId::DATE:
		return "DATE";
	case LogicalTypeId::TIME:
		return "TIME";
	case LogicalTypeId::TIMESTAMP:
		return "TIMESTAMP";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "TIMESTAMPTZ";
	case LogicalTypeId::UUID:
		return "UUID";
	case LogicalTypeId::BLOB:
		return "BYTEA";
	default:
		return "TEXT";
	}
}

string PgWireCodec::QuotePgIdent(const string &ident) {
	return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
}

} // namespace duckdb
