//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/mysql_wire/mysql_protocol.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! MySQL Client/Server Protocol v10 capability flags.
struct MysqlCap {
	static constexpr uint32_t LONG_PASSWORD = 0x00000001;
	static constexpr uint32_t FOUND_ROWS = 0x00000002;
	static constexpr uint32_t LONG_FLAG = 0x00000004;
	static constexpr uint32_t CONNECT_WITH_DB = 0x00000008;
	static constexpr uint32_t PROTOCOL_41 = 0x00000200;
	static constexpr uint32_t SSL = 0x00000800;
	static constexpr uint32_t TRANSACTIONS = 0x00002000;
	static constexpr uint32_t SECURE_CONNECTION = 0x00008000;
	static constexpr uint32_t MULTI_STATEMENTS = 0x00010000;
	static constexpr uint32_t MULTI_RESULTS = 0x00020000;
	static constexpr uint32_t PS_MULTI_RESULTS = 0x00040000;
	static constexpr uint32_t PLUGIN_AUTH = 0x00080000;
	static constexpr uint32_t CONNECT_ATTRS = 0x00100000;
	static constexpr uint32_t PLUGIN_AUTH_LENENC_CLIENT_DATA = 0x00200000;
	static constexpr uint32_t DEPRECATE_EOF = 0x01000000;
};

//! MySQL Command Packet IDs.
struct MysqlCmd {
	static constexpr uint8_t QUIT = 0x01;
	static constexpr uint8_t INIT_DB = 0x02;
	static constexpr uint8_t QUERY = 0x03;
	static constexpr uint8_t FIELD_LIST = 0x04;
	static constexpr uint8_t PING = 0x0E;
	static constexpr uint8_t STMT_PREPARE = 0x16;
	static constexpr uint8_t STMT_EXECUTE = 0x17;
	static constexpr uint8_t STMT_SEND_LONG_DATA = 0x18;
	static constexpr uint8_t STMT_CLOSE = 0x19;
	static constexpr uint8_t STMT_RESET = 0x1A;
	static constexpr uint8_t SET_OPTION = 0x1B;
	static constexpr uint8_t RESET_CONNECTION = 0x1F;
};

//! MySQL Wire Field Types (enum_field_types).
struct MysqlFieldType {
	static constexpr uint8_t DECIMAL = 0x00;
	static constexpr uint8_t TINY = 0x01;
	static constexpr uint8_t SHORT = 0x02;
	static constexpr uint8_t LONG = 0x03;
	static constexpr uint8_t FLOAT = 0x04;
	static constexpr uint8_t DOUBLE = 0x05;
	static constexpr uint8_t NULL_TYPE = 0x06;
	static constexpr uint8_t TIMESTAMP = 0x07;
	static constexpr uint8_t LONGLONG = 0x08;
	static constexpr uint8_t INT24 = 0x09;
	static constexpr uint8_t DATE = 0x0A;
	static constexpr uint8_t TIME = 0x0B;
	static constexpr uint8_t DATETIME = 0x0C;
	static constexpr uint8_t YEAR = 0x0D;
	static constexpr uint8_t NEWDATE = 0x0E;
	static constexpr uint8_t VARCHAR = 0x0F;
	static constexpr uint8_t BIT = 0x10;
	static constexpr uint8_t TIMESTAMP2 = 0x11;
	static constexpr uint8_t DATETIME2 = 0x12;
	static constexpr uint8_t TIME2 = 0x13;
	static constexpr uint8_t JSON = 0xF5;
	static constexpr uint8_t NEWDECIMAL = 0xF6;
	static constexpr uint8_t ENUM = 0xF7;
	static constexpr uint8_t SET = 0xF8;
	static constexpr uint8_t TINY_BLOB = 0xF9;
	static constexpr uint8_t MEDIUM_BLOB = 0xFA;
	static constexpr uint8_t LONG_BLOB = 0xFB;
	static constexpr uint8_t BLOB = 0xFC;
	static constexpr uint8_t VAR_STRING = 0xFD;
	static constexpr uint8_t STRING = 0xFE;
	static constexpr uint8_t GEOMETRY = 0xFF;
};

struct MysqlColumnFlag {
	static constexpr uint16_t NOT_NULL = 0x0001;
	static constexpr uint16_t PRI_KEY = 0x0002;
	static constexpr uint16_t UNIQUE_KEY = 0x0004;
	static constexpr uint16_t BLOB = 0x0010;
	static constexpr uint16_t UNSIGNED = 0x0020;
	static constexpr uint16_t BINARY = 0x0080;
	static constexpr uint16_t NUM = 0x8000;
};

struct MysqlServerStatus {
	static constexpr uint16_t IN_TRANS = 0x0001;
	static constexpr uint16_t AUTOCOMMIT = 0x0002;
	static constexpr uint16_t MORE_RESULTS_EXISTS = 0x0008;
};

struct MysqlCharset {
	static constexpr uint16_t UTF8MB4_GENERAL_CI = 45;
	static constexpr uint16_t BINARY = 63;
	static constexpr uint16_t UTF8MB4_0900_AI_CI = 255;
};

struct MysqlColumnDef41 {
	string catalog = "def";
	string schema;
	string table;
	string org_table;
	string name;
	string org_name;
	uint16_t charset = MysqlCharset::UTF8MB4_GENERAL_CI;
	uint32_t column_length = 255;
	uint8_t field_type = MysqlFieldType::VAR_STRING;
	uint16_t flags = 0;
	uint8_t decimals = 0;
};

//! MySQL Wire v10 framed packet socket (3-byte LE length + 1-byte sequence_id + 16MB multi-packet support).
class MysqlSocket : public TcpSocket {
public:
	static constexpr idx_t MAX_PACKET_PAYLOAD = 0xFFFFFF;
	static constexpr idx_t MAX_REASSEMBLED_PACKET_BYTES = idx_t(1) << 30;

	MysqlSocket() = default;
	explicit MysqlSocket(intptr_t native_fd) : TcpSocket(native_fd) {
	}
	explicit MysqlSocket(TcpSocket &&base) noexcept : TcpSocket(std::move(base)) {
	}
	MysqlSocket(const MysqlSocket &) = delete;
	MysqlSocket &operator=(const MysqlSocket &) = delete;
	MysqlSocket(MysqlSocket &&other) noexcept = default;
	MysqlSocket &operator=(MysqlSocket &&other) noexcept = default;
	~MysqlSocket() override = default;

	static MysqlSocket Connect(const string &host, uint16_t port);

	//! Sends a MySQL packet payload (automatically splits payloads >= 16MB-1), advancing seq_id.
	void SendMysqlPacket(const vector<uint8_t> &payload, uint8_t &seq_id);
	//! Receives a complete MySQL packet payload (reassembling multi-packet frames). Returns false on clean EOF.
	bool TryRecvMysqlPacket(vector<uint8_t> &out_payload, uint8_t &out_seq_id);
	//! Receives a complete MySQL packet payload, throwing IOException on EOF.
	vector<uint8_t> RecvMysqlPacket(uint8_t &out_seq_id);
};

//! Little-endian MySQL Wire v10 codec, packet builders, and type/SQL helpers shared by Client & Server.
struct MysqlWireCodec {
	static void WriteUInt8(vector<uint8_t> &buf, uint8_t val);
	static void WriteUInt16LE(vector<uint8_t> &buf, uint16_t val);
	static void WriteUInt24LE(vector<uint8_t> &buf, uint32_t val);
	static void WriteUInt32LE(vector<uint8_t> &buf, uint32_t val);
	static void WriteUInt64LE(vector<uint8_t> &buf, uint64_t val);
	static void WriteNulString(vector<uint8_t> &buf, const string &str);
	static void WriteBytes(vector<uint8_t> &buf, const void *data, idx_t len);
	static void WriteLenEncInt(vector<uint8_t> &buf, uint64_t val);
	static void WriteLenEncString(vector<uint8_t> &buf, const string &str);

	static uint8_t ReadUInt8(const vector<uint8_t> &buf, idx_t &pos);
	static uint16_t ReadUInt16LE(const vector<uint8_t> &buf, idx_t &pos);
	static uint32_t ReadUInt24LE(const vector<uint8_t> &buf, idx_t &pos);
	static uint32_t ReadUInt32LE(const vector<uint8_t> &buf, idx_t &pos);
	static uint64_t ReadUInt64LE(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadNulString(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadEofString(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadBytesAsString(const vector<uint8_t> &buf, idx_t &pos, idx_t len);
	static uint64_t ReadLenEncInt(const vector<uint8_t> &buf, idx_t &pos);
	static string ReadLenEncString(const vector<uint8_t> &buf, idx_t &pos);

	static MysqlColumnDef41 ParseColumnDef41(const vector<uint8_t> &payload);
	static vector<uint8_t> BuildColumnDef41(const MysqlColumnDef41 &def);
	static vector<uint8_t> BuildOkPacket(uint64_t affected_rows, uint64_t last_insert_id, uint16_t status_flags,
	                                     uint16_t warnings, bool eof_header = false);
	static vector<uint8_t> BuildEofPacket(uint16_t warnings, uint16_t status_flags);
	static vector<uint8_t> BuildErrPacket(uint16_t error_code, const string &sqlstate, const string &message);
	static string ParseErrPacket(const vector<uint8_t> &payload);
	static bool IsEofPacket(const vector<uint8_t> &payload);

	static LogicalType MysqlFieldToDuckType(uint8_t field_type, uint16_t flags, uint16_t charset, uint32_t col_len,
	                                        uint8_t decimals);
	static LogicalType MysqlInfoSchemaToDuckType(const string &data_type, const string &column_type, int64_t precision,
	                                             int64_t scale);
	static void DuckTypeToMysqlField(const LogicalType &type, MysqlColumnDef41 &out_def);
	static string DuckTypeToMysqlSqlType(const LogicalType &type);
	static string QuoteMysqlIdent(const string &ident);
	static string EscapeMysqlString(const string &str);
	static string FormatMysqlLiteral(const Value &val);
	static Value ParseMysqlWireValue(const string &raw, const LogicalType &target_type,
	                                 optional_ptr<const UpstreamColumnDesc> col_desc = nullptr);
};

//! Cryptographic helpers for MySQL 8.0 authentication (zero external dependencies via DuckDB's bundled mbedTLS).
struct MysqlAuthCrypto {
	//! mysql_native_password: SHA1(pw) XOR SHA1(scramble || SHA1(SHA1(pw))).
	static vector<uint8_t> ComputeNativePasswordResponse(const string &password, const vector<uint8_t> &scramble);

	//! caching_sha2_password fast auth: SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) || scramble).
	static vector<uint8_t> ComputeCachingSha2Response(const string &password, const vector<uint8_t> &scramble);

	//! caching_sha2_password / sha256_password full auth: RSAES-OAEP-SHA1 encrypt((password + '\0') XOR scramble).
	static vector<uint8_t> EncryptPasswordRsaOaepSha1(const string &password, const vector<uint8_t> &scramble,
	                                                  const string &pem_public_key);
};

//! Returns the singleton MySQL 8.0 UpstreamDialect instance.
const UpstreamDialect &GetMysqlUpstreamDialect();

} // namespace duckdb
