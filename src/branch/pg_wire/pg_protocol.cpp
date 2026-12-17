#include "duckdb/branch/pg_wire/pg_protocol.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <cstring>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace duckdb {

static constexpr intptr_t INVALID_PG_FD = -1;

void PgSocket::EnsureNetworkInitialized() {
#ifdef _WIN32
	static bool initialized = []() {
		WSADATA wsa_data;
		int rc = WSAStartup(MAKEWORD(2, 2), &wsa_data);
		if (rc != 0) {
			throw IOException("WSAStartup failed with error code %d", rc);
		}
		return true;
	}();
	(void)initialized;
#endif
}

PgSocket::PgSocket() : fd(INVALID_PG_FD) {
}

PgSocket::PgSocket(intptr_t native_fd) : fd(native_fd) {
}

PgSocket::PgSocket(PgSocket &&other) noexcept : fd(other.fd) {
	other.fd = INVALID_PG_FD;
}

PgSocket &PgSocket::operator=(PgSocket &&other) noexcept {
	if (this != &other) {
		Close();
		fd = other.fd;
		other.fd = INVALID_PG_FD;
	}
	return *this;
}

PgSocket::~PgSocket() {
	Close();
}

bool PgSocket::IsValid() const {
	return fd != INVALID_PG_FD;
}

void PgSocket::Close() {
	if (fd != INVALID_PG_FD) {
#ifdef _WIN32
		closesocket(static_cast<SOCKET>(fd));
#else
		close(static_cast<int>(fd));
#endif
		fd = INVALID_PG_FD;
	}
}

PgSocket PgSocket::Connect(const string &host, uint16_t port) {
	EnsureNetworkInitialized();

	struct addrinfo hints {};
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_protocol = IPPROTO_TCP;

	auto port_str = to_string(port);
	struct addrinfo *res = nullptr;
	int rc = getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res);
	if (rc != 0 || !res) {
		throw IOException("Failed to resolve PostgreSQL host \"%s:%u\"", host, port);
	}

	intptr_t connected_fd = INVALID_PG_FD;
	for (auto *p = res; p != nullptr; p = p->ai_next) {
#ifdef _WIN32
		SOCKET s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
		if (s == INVALID_SOCKET) {
			continue;
		}
		int nodelay = 1;
		setsockopt(s, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char *>(&nodelay), sizeof(nodelay));
		if (connect(s, p->ai_addr, static_cast<int>(p->ai_addrlen)) == 0) {
			connected_fd = static_cast<intptr_t>(s);
			break;
		}
		closesocket(s);
#else
		int s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
		if (s < 0) {
			continue;
		}
		int nodelay = 1;
		setsockopt(s, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
		if (connect(s, p->ai_addr, p->ai_addrlen) == 0) {
			connected_fd = static_cast<intptr_t>(s);
			break;
		}
		close(s);
#endif
	}
	freeaddrinfo(res);

	if (connected_fd == INVALID_PG_FD) {
		throw IOException("Failed to connect to PostgreSQL server at %s:%u", host, port);
	}
	return PgSocket(connected_fd);
}

void PgSocket::SendAll(const void *data, idx_t len) {
	const auto *ptr = static_cast<const char *>(data);
	idx_t sent = 0;
	while (sent < len) {
		auto chunk = static_cast<int>(MinValue<idx_t>(len - sent, 1 << 20));
#ifdef _WIN32
		int n = send(static_cast<SOCKET>(fd), ptr + sent, chunk, 0);
#else
		ssize_t n = send(static_cast<int>(fd), ptr + sent, static_cast<size_t>(chunk), 0);
#endif
		if (n <= 0) {
			throw IOException("PostgreSQL socket send failed (connection closed)");
		}
		sent += static_cast<idx_t>(n);
	}
}

bool PgSocket::TryRecvExact(void *data, idx_t len) {
	auto *ptr = static_cast<char *>(data);
	idx_t received = 0;
	while (received < len) {
		auto chunk = static_cast<int>(MinValue<idx_t>(len - received, 1 << 20));
#ifdef _WIN32
		int n = recv(static_cast<SOCKET>(fd), ptr + received, chunk, 0);
#else
		ssize_t n = recv(static_cast<int>(fd), ptr + received, static_cast<size_t>(chunk), 0);
#endif
		if (n <= 0) {
			return false;
		}
		received += static_cast<idx_t>(n);
	}
	return true;
}

void PgSocket::RecvExact(void *data, idx_t len) {
	if (!TryRecvExact(data, len)) {
		throw IOException("PostgreSQL socket recv failed (unexpected EOF)");
	}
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
			auto colon_pos = rest.rfind(':');
			if (colon_pos != string::npos) {
				params.host = rest.substr(0, colon_pos);
				params.port = NumericCast<uint16_t>(std::stoul(rest.substr(colon_pos + 1)));
			} else {
				params.host = rest;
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
			params.port = NumericCast<uint16_t>(std::stoul(v));
		} else if (k == "user") {
			params.user = v;
		} else if (k == "password") {
			params.password = v;
		} else if (k == "dbname" || k == "database") {
			params.database = v;
		} else if (k == "schema") {
			params.schema = v;
		}
	}
	return params;
}

string PgConnectionParams::ToRedactedString() const {
	return StringUtil::Format("postgres://%s@%s:%u/%s?schema=%s", user, host, port, database, schema);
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
	case PgOid::NUMERIC:
		return LogicalType::DOUBLE;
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
	case LogicalTypeId::DECIMAL:
		return PgOid::FLOAT8;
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
		return Value::BOOLEAN(lower == "t" || lower == "true" || lower == "1");
	}
	case LogicalTypeId::SMALLINT:
		return Value::SMALLINT(NumericCast<int16_t>(std::stoi(text)));
	case LogicalTypeId::INTEGER:
		return Value::INTEGER(std::stoi(text));
	case LogicalTypeId::BIGINT:
		return Value::BIGINT(std::stoll(text));
	case LogicalTypeId::FLOAT:
		return Value::FLOAT(std::stof(text));
	case LogicalTypeId::DOUBLE:
		return Value::DOUBLE(std::stod(text));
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
