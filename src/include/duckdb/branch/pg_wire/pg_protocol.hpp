//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/pg_wire/pg_protocol.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! Well-known PostgreSQL type OIDs.
struct PgOid {
	static constexpr uint32_t BOOL = 16;
	static constexpr uint32_t BYTEA = 17;
	static constexpr uint32_t INT8 = 20;
	static constexpr uint32_t INT2 = 21;
	static constexpr uint32_t INT4 = 23;
	static constexpr uint32_t TEXT = 25;
	static constexpr uint32_t OID = 26;
	static constexpr uint32_t JSON = 114;
	static constexpr uint32_t FLOAT4 = 700;
	static constexpr uint32_t FLOAT8 = 701;
	static constexpr uint32_t BPCHAR = 1042;
	static constexpr uint32_t VARCHAR = 1043;
	static constexpr uint32_t DATE = 1082;
	static constexpr uint32_t TIME = 1083;
	static constexpr uint32_t TIMESTAMP = 1114;
	static constexpr uint32_t TIMESTAMPTZ = 1184;
	static constexpr uint32_t NUMERIC = 1700;
	static constexpr uint32_t UUID = 2950;
	static constexpr uint32_t JSONB = 3802;
};

struct PgConnectionParams {
	string host = "127.0.0.1";
	uint16_t port = 5432;
	string user = "postgres";
	string password;
	string database = "postgres";
	string schema = "public";
	string sslmode;
	vector<pair<string, string>> extra_params;

	//! Parses either URI ("postgres://user:pass@host:port/db?schema=...") or libpq key=value syntax.
	static PgConnectionParams Parse(const string &conn_str);
	string ToRedactedString() const;
};

struct PgMessage {
	char type = 0;
	vector<uint8_t> payload;
};

//! Cross-platform RAII TCP socket for PG Wire v3 client & server.
class PgSocket : public TcpSocket {
public:
	static constexpr idx_t DEFAULT_MAX_MESSAGE_BYTES = 64ULL * 1024ULL * 1024ULL;
	static constexpr idx_t MAX_ALLOWED_MESSAGE_BYTES = 256ULL * 1024ULL * 1024ULL;

	PgSocket() = default;
	explicit PgSocket(intptr_t native_fd) : TcpSocket(native_fd) {
	}
	explicit PgSocket(TcpSocket &&base) noexcept : TcpSocket(std::move(base)) {
	}
	PgSocket(const PgSocket &) = delete;
	PgSocket &operator=(const PgSocket &) = delete;
	PgSocket(PgSocket &&other) noexcept = default;
	PgSocket &operator=(PgSocket &&other) noexcept = default;
	~PgSocket() override = default;

	static PgSocket Connect(const string &host, uint16_t port);

	void SetMaxMessageBytes(idx_t bytes);
	idx_t GetMaxMessageBytes() const {
		return max_message_bytes;
	}

	//! Sends a standard PG v3 message (1-byte type + 4-byte length + payload).
	void SendPgMessage(char type, const vector<uint8_t> &payload);
	//! Sends a startup packet (no type byte: 4-byte length + payload).
	void SendStartupPacket(const vector<uint8_t> &payload);
	//! Receives a standard PG v3 backend/frontend message.
	PgMessage RecvPgMessage();

private:
	idx_t max_message_bytes = DEFAULT_MAX_MESSAGE_BYTES;
};

//! Big-endian wire helpers shared by PG client & PG Wire server.
struct PgWireCodec {
	static void WriteInt16(vector<uint8_t> &buf, int16_t val);
	static void WriteInt32(vector<uint8_t> &buf, int32_t val);
	static void WriteCString(vector<uint8_t> &buf, const string &str);
	static void WriteBytes(vector<uint8_t> &buf, const void *data, idx_t len);

	static int16_t ReadInt16(const vector<uint8_t> &buf, idx_t &pos);
	static int32_t ReadInt32(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadCString(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadBytesAsString(const vector<uint8_t> &buf, idx_t &pos, idx_t len);

	static LogicalType PgOidToDuckType(uint32_t oid);
	static uint32_t DuckTypeToPgOid(const LogicalType &type);
	static string DuckTypeToPgSqlType(const LogicalType &type);
	static Value ParsePgTextValue(const string &text, const LogicalType &target_type);
	static string FormatPgLiteral(const Value &val);
	static string QuotePgIdent(const string &ident);
};

} // namespace duckdb
