#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "mbedtls/pk.h"
#include "mbedtls/platform_util.h"
#include "mbedtls/rsa.h"
#include "mbedtls/sha1.h"
#include "mbedtls_wrapper.hpp"

#include <cmath>
#include <cstring>
#include <random>

namespace duckdb {

namespace {

void MysqlSha1Raw(const uint8_t *in, idx_t len, uint8_t out[20]) {
	if (mbedtls_sha1(in, static_cast<size_t>(len), out) != 0) {
		throw InternalException("MySQL SHA-1 computation failed");
	}
}

void MysqlSha256Raw(const uint8_t *in, idx_t len, uint8_t out[32]) {
	duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(reinterpret_cast<const char *>(in), static_cast<size_t>(len),
	                                                  reinterpret_cast<char *>(out));
}

vector<uint8_t> Mgf1Sha1(const uint8_t *seed, idx_t seed_len, idx_t mask_len) {
	vector<uint8_t> out;
	out.reserve(mask_len + 20);
	vector<uint8_t> buf(seed_len + 4);
	memcpy(buf.data(), seed, seed_len);

	uint32_t counter = 0;
	while (out.size() < mask_len) {
		buf[seed_len + 0] = static_cast<uint8_t>((counter >> 24) & 0xFF);
		buf[seed_len + 1] = static_cast<uint8_t>((counter >> 16) & 0xFF);
		buf[seed_len + 2] = static_cast<uint8_t>((counter >> 8) & 0xFF);
		buf[seed_len + 3] = static_cast<uint8_t>(counter & 0xFF);

		uint8_t digest[20];
		MysqlSha1Raw(buf.data(), buf.size(), digest);
		out.insert(out.end(), digest, digest + 20);
		counter++;
	}
	out.resize(mask_len);
	return out;
}

struct MbedTlsPkGuard {
	mbedtls_pk_context pk;
	MbedTlsPkGuard() {
		mbedtls_pk_init(&pk);
	}
	~MbedTlsPkGuard() {
		mbedtls_pk_free(&pk);
	}
	MbedTlsPkGuard(const MbedTlsPkGuard &) = delete;
	MbedTlsPkGuard &operator=(const MbedTlsPkGuard &) = delete;
};

struct VectorZeroizer {
	vector<uint8_t> &buf;
	explicit VectorZeroizer(vector<uint8_t> &buf_p) : buf(buf_p) {
	}
	~VectorZeroizer() {
		if (!buf.empty()) {
			mbedtls_platform_zeroize(buf.data(), static_cast<size_t>(buf.size()));
		}
	}
};

template <idx_t N>
struct ArrayZeroizer {
	uint8_t (&buf)[N];
	explicit ArrayZeroizer(uint8_t (&buf_p)[N]) : buf(buf_p) {
	}
	~ArrayZeroizer() {
		mbedtls_platform_zeroize(buf, static_cast<size_t>(N));
	}
};

bool IsSpatialMysqlType(const string &nt) {
	return nt == "geometry" || nt == "point" || nt == "linestring" || nt == "polygon" || nt == "multipoint" ||
	       nt == "multilinestring" || nt == "multipolygon" || nt == "geometrycollection" || nt == "geomcollection";
}

bool IsPlainMysqlStringType(const string &nt) {
	return nt == "char" || nt == "varchar" || nt == "tinytext" || nt == "text" || nt == "mediumtext" ||
	       nt == "longtext" || nt == "enum";
}

bool IsMysqlZeroDate(const string &raw) {
	// Match YYYY-MM-DD (optionally followed by space/'T' and time) where year, month, or day is 0.
	if (raw.size() < 10 || raw[4] != '-' || raw[7] != '-') {
		return false;
	}
	if (raw.size() > 10 && raw[10] != ' ' && raw[10] != 'T' && raw[10] != 't') {
		return false;
	}
	auto parse_digits = [&](idx_t start, idx_t len, int32_t &out) -> bool {
		int32_t val = 0;
		for (idx_t i = 0; i < len; i++) {
			char ch = raw[start + i];
			if (ch < '0' || ch > '9') {
				return false;
			}
			val = val * 10 + (ch - '0');
		}
		out = val;
		return true;
	};
	int32_t year = 0;
	int32_t month = 0;
	int32_t day = 0;
	if (!parse_digits(0, 4, year) || !parse_digits(5, 2, month) || !parse_digits(8, 2, day)) {
		return false;
	}
	return year == 0 || month == 0 || day == 0;
}

class MysqlDialect final : public UpstreamDialect {
public:
	UpstreamEngineType EngineType() const override {
		return UpstreamEngineType::MYSQL;
	}
	string EngineName() const override {
		return "MySQL";
	}
	string QuoteIdent(const string &ident) const override {
		return MysqlWireCodec::QuoteMysqlIdent(ident);
	}
	string QualifyTable(const string &schema, const string &table) const override {
		if (schema.empty()) {
			return QuoteIdent(table);
		}
		return QuoteIdent(schema) + "." + QuoteIdent(table);
	}
	string FormatLiteral(const Value &val) const override {
		return MysqlWireCodec::FormatMysqlLiteral(val);
	}
	string DuckTypeToSqlType(const LogicalType &type) const override {
		return MysqlWireCodec::DuckTypeToMysqlSqlType(type);
	}
	Value ParseWireValue(const string &raw, const LogicalType &target_type,
	                     optional_ptr<const UpstreamColumnDesc> col_desc) const override {
		return MysqlWireCodec::ParseMysqlWireValue(raw, target_type, col_desc);
	}
	string BuildAddColumnDdl(const string &schema, const string &table, const ColumnDefinition &col,
	                         bool if_not_exists) const override {
		// MySQL 8.0 does not support ADD COLUMN IF NOT EXISTS; idempotency is checked via ColumnExists() on PUSH.
		(void)if_not_exists;
		auto default_sql = FormatColumnDefault(col);
		string sql_type = DuckTypeToSqlType(col.Type());
		if (!default_sql.empty() && sql_type == "TEXT") {
			// Scalar DEFAULT literals on TEXT are rejected by MySQL < 8.0.13 / TiDB; use VARCHAR(255) when defaulted.
			sql_type = "VARCHAR(255)";
		}
		return StringUtil::Format("ALTER TABLE %s ADD COLUMN %s %s%s", QualifyTable(schema, table),
		                          QuoteIdent(col.Name().GetIdentifierName()), sql_type, default_sql);
	}
	bool CanPushFilterOp(const LogicalType &col_type, const string &native_type,
	                     ExpressionType expr_type) const override {
		switch (col_type.id()) {
		case LogicalTypeId::BLOB:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::INTERVAL:
		case LogicalTypeId::TIME:
			return false;
		default:
			break;
		}

		auto nt = StringUtil::Lower(native_type);
		if (nt == "json" || nt == "year" || nt == "bit" || nt == "set" || nt == "float" || nt == "time" ||
		    IsSpatialMysqlType(nt)) {
			return false;
		}
		if ((nt == "decimal" || nt == "numeric") && col_type.id() != LogicalTypeId::DECIMAL) {
			return false;
		}

		if (col_type.id() == LogicalTypeId::VARCHAR) {
			if (!IsPlainMysqlStringType(nt)) {
				return false;
			}
			// CI and PAD SPACE collations only widen = / IN; local re-filtering keeps exact DuckDB matches.
			return expr_type == ExpressionType::COMPARE_EQUAL || expr_type == ExpressionType::COMPARE_IN ||
			       expr_type == ExpressionType::OPERATOR_IS_NULL || expr_type == ExpressionType::OPERATOR_IS_NOT_NULL;
		}

		if (col_type.id() == LogicalTypeId::DATE || col_type.id() == LogicalTypeId::TIMESTAMP ||
		    col_type.id() == LogicalTypeId::TIMESTAMP_SEC || col_type.id() == LogicalTypeId::TIMESTAMP_MS ||
		    col_type.id() == LogicalTypeId::TIMESTAMP_NS || col_type.id() == LogicalTypeId::TIMESTAMP_TZ ||
		    col_type.id() == LogicalTypeId::TIMESTAMP_TZ_NS || nt == "date" || nt == "datetime" || nt == "timestamp") {
			// MySQL zero/partial-zero dates decode as NULL locally, so IS [NOT] NULL cannot be pushed safely.
			if (expr_type == ExpressionType::OPERATOR_IS_NULL || expr_type == ExpressionType::OPERATOR_IS_NOT_NULL) {
				return false;
			}
		}
		return true;
	}
	string BeginTransactionSql() const override {
		return "START TRANSACTION";
	}
	bool SupportsTransactionalDdl() const override {
		return false;
	}
	string SelectForUpdateSuffix() const override {
		return " FOR UPDATE";
	}
};

} // namespace

const UpstreamDialect &GetMysqlUpstreamDialect() {
	static const MysqlDialect instance;
	return instance;
}

//===--------------------------------------------------------------------===//
// MysqlSocket (framed packets with 16MB multi-packet support)
//===--------------------------------------------------------------------===//
MysqlSocket MysqlSocket::Connect(const string &host, uint16_t port) {
	return MysqlSocket(TcpSocket::Connect(host, port));
}

void MysqlSocket::SendMysqlPacket(const vector<uint8_t> &payload, uint8_t &seq_id) {
	if (payload.size() < MAX_PACKET_PAYLOAD) {
		idx_t len = payload.size();
		vector<uint8_t> frame(4 + len);
		frame[0] = static_cast<uint8_t>(len & 0xFF);
		frame[1] = static_cast<uint8_t>((len >> 8) & 0xFF);
		frame[2] = static_cast<uint8_t>((len >> 16) & 0xFF);
		frame[3] = seq_id++;
		if (len > 0) {
			memcpy(frame.data() + 4, payload.data(), len);
		}
		SendAll(frame.data(), frame.size());
		return;
	}

	idx_t offset = 0;
	do {
		idx_t chunk_len = MinValue<idx_t>(payload.size() - offset, MAX_PACKET_PAYLOAD);
		uint8_t header[4];
		header[0] = static_cast<uint8_t>(chunk_len & 0xFF);
		header[1] = static_cast<uint8_t>((chunk_len >> 8) & 0xFF);
		header[2] = static_cast<uint8_t>((chunk_len >> 16) & 0xFF);
		header[3] = seq_id++;
		SendAll(header, 4);
		if (chunk_len > 0) {
			SendAll(payload.data() + offset, chunk_len);
		}
		offset += chunk_len;
		if (chunk_len < MAX_PACKET_PAYLOAD) {
			break;
		}
	} while (true);
}

bool MysqlSocket::TryRecvMysqlPacket(vector<uint8_t> &out_payload, uint8_t &out_seq_id) {
	static constexpr idx_t MAX_MYSQL_PACKET_BYTES = 64ULL * 1024ULL * 1024ULL;
	idx_t max_allowed = MinValue<idx_t>(MAX_REASSEMBLED_PACKET_BYTES, MAX_MYSQL_PACKET_BYTES);
	out_payload.clear();
	bool first = true;
	while (true) {
		uint8_t header[4];
		if (!TryRecvExact(header, 4)) {
			if (first) {
				return false;
			}
			throw IOException("Truncated MySQL multi-packet frame");
		}
		first = false;
		idx_t chunk_len = static_cast<idx_t>(header[0]) | (static_cast<idx_t>(header[1]) << 8) |
		                  (static_cast<idx_t>(header[2]) << 16);
		out_seq_id = header[3];
		if (chunk_len > 0) {
			idx_t old_size = out_payload.size();
			if (old_size > max_allowed || chunk_len > max_allowed - old_size) {
				throw IOException("MySQL reassembled packet exceeds maximum size (%llu bytes)", max_allowed);
			}
			out_payload.resize(old_size + chunk_len);
			RecvExact(out_payload.data() + old_size, chunk_len);
		}
		if (chunk_len < MAX_PACKET_PAYLOAD) {
			return true;
		}
	}
}

vector<uint8_t> MysqlSocket::RecvMysqlPacket(uint8_t &out_seq_id) {
	vector<uint8_t> payload;
	if (!TryRecvMysqlPacket(payload, out_seq_id)) {
		throw IOException("MySQL socket recv failed (unexpected EOF)");
	}
	return payload;
}

//===--------------------------------------------------------------------===//
// Little-Endian & Length-Encoded Wire Codec
//===--------------------------------------------------------------------===//
void MysqlWireCodec::WriteUInt8(vector<uint8_t> &buf, uint8_t val) {
	buf.push_back(val);
}

void MysqlWireCodec::WriteUInt16LE(vector<uint8_t> &buf, uint16_t val) {
	buf.push_back(static_cast<uint8_t>(val & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
}

void MysqlWireCodec::WriteUInt24LE(vector<uint8_t> &buf, uint32_t val) {
	buf.push_back(static_cast<uint8_t>(val & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 16) & 0xFF));
}

void MysqlWireCodec::WriteUInt32LE(vector<uint8_t> &buf, uint32_t val) {
	buf.push_back(static_cast<uint8_t>(val & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 16) & 0xFF));
	buf.push_back(static_cast<uint8_t>((val >> 24) & 0xFF));
}

void MysqlWireCodec::WriteUInt64LE(vector<uint8_t> &buf, uint64_t val) {
	for (idx_t i = 0; i < 8; i++) {
		buf.push_back(static_cast<uint8_t>((val >> (i * 8)) & 0xFF));
	}
}

void MysqlWireCodec::WriteNulString(vector<uint8_t> &buf, const string &str) {
	buf.insert(buf.end(), str.begin(), str.end());
	buf.push_back(0);
}

void MysqlWireCodec::WriteBytes(vector<uint8_t> &buf, const void *data, idx_t len) {
	const auto *p = static_cast<const uint8_t *>(data);
	buf.insert(buf.end(), p, p + len);
}

void MysqlWireCodec::WriteLenEncInt(vector<uint8_t> &buf, uint64_t val) {
	if (val < 251) {
		buf.push_back(static_cast<uint8_t>(val));
	} else if (val < (1ULL << 16)) {
		buf.push_back(0xFC);
		WriteUInt16LE(buf, static_cast<uint16_t>(val));
	} else if (val < (1ULL << 24)) {
		buf.push_back(0xFD);
		WriteUInt24LE(buf, static_cast<uint32_t>(val));
	} else {
		buf.push_back(0xFE);
		WriteUInt64LE(buf, val);
	}
}

void MysqlWireCodec::WriteLenEncString(vector<uint8_t> &buf, const string &str) {
	WriteLenEncInt(buf, str.size());
	if (!str.empty()) {
		WriteBytes(buf, str.data(), str.size());
	}
}

uint8_t MysqlWireCodec::ReadUInt8(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos >= buf.size()) {
		throw IOException("Truncated MySQL wire message while reading uint8");
	}
	return buf[pos++];
}

uint16_t MysqlWireCodec::ReadUInt16LE(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos > buf.size() || 2 > buf.size() - pos) {
		throw IOException("Truncated MySQL wire message while reading uint16");
	}
	uint16_t v = static_cast<uint16_t>(buf[pos]) | (static_cast<uint16_t>(buf[pos + 1]) << 8);
	pos += 2;
	return v;
}

uint32_t MysqlWireCodec::ReadUInt24LE(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos > buf.size() || 3 > buf.size() - pos) {
		throw IOException("Truncated MySQL wire message while reading uint24");
	}
	uint32_t v = static_cast<uint32_t>(buf[pos]) | (static_cast<uint32_t>(buf[pos + 1]) << 8) |
	             (static_cast<uint32_t>(buf[pos + 2]) << 16);
	pos += 3;
	return v;
}

uint32_t MysqlWireCodec::ReadUInt32LE(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos > buf.size() || 4 > buf.size() - pos) {
		throw IOException("Truncated MySQL wire message while reading uint32");
	}
	uint32_t v = static_cast<uint32_t>(buf[pos]) | (static_cast<uint32_t>(buf[pos + 1]) << 8) |
	             (static_cast<uint32_t>(buf[pos + 2]) << 16) | (static_cast<uint32_t>(buf[pos + 3]) << 24);
	pos += 4;
	return v;
}

uint64_t MysqlWireCodec::ReadUInt64LE(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos > buf.size() || 8 > buf.size() - pos) {
		throw IOException("Truncated MySQL wire message while reading uint64");
	}
	uint64_t v = 0;
	for (idx_t i = 0; i < 8; i++) {
		v |= static_cast<uint64_t>(buf[pos + i]) << (i * 8);
	}
	pos += 8;
	return v;
}

string MysqlWireCodec::ReadNulString(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos >= buf.size()) {
		return "";
	}
	idx_t start = pos;
	while (pos < buf.size() && buf[pos] != 0) {
		pos++;
	}
	string out(reinterpret_cast<const char *>(buf.data() + start), pos - start);
	if (pos < buf.size()) {
		pos++; // consume NUL terminator
	}
	return out;
}

string MysqlWireCodec::ReadEofString(const vector<uint8_t> &buf, idx_t &pos) {
	if (pos >= buf.size()) {
		return "";
	}
	string out(reinterpret_cast<const char *>(buf.data() + pos), buf.size() - pos);
	pos = buf.size();
	return out;
}

string MysqlWireCodec::ReadBytesAsString(const vector<uint8_t> &buf, idx_t &pos, idx_t len) {
	if (pos > buf.size() || len > buf.size() - pos) {
		throw IOException("Truncated MySQL wire message while reading %llu bytes", len);
	}
	string out(reinterpret_cast<const char *>(buf.data() + pos), len);
	pos += len;
	return out;
}

uint64_t MysqlWireCodec::ReadLenEncInt(const vector<uint8_t> &buf, idx_t &pos) {
	uint8_t first = ReadUInt8(buf, pos);
	if (first < 0xFB) {
		return first;
	}
	if (first == 0xFC) {
		return ReadUInt16LE(buf, pos);
	}
	if (first == 0xFD) {
		return ReadUInt24LE(buf, pos);
	}
	if (first == 0xFE) {
		return ReadUInt64LE(buf, pos);
	}
	if (first == 0xFB) {
		throw IOException("Unexpected NULL marker 0xFB while reading MySQL lenenc integer");
	}
	throw IOException("Invalid prefix byte 0x%02x while reading MySQL lenenc integer", first);
}

string MysqlWireCodec::ReadLenEncString(const vector<uint8_t> &buf, idx_t &pos) {
	uint64_t len = ReadLenEncInt(buf, pos);
	if (pos > buf.size() || len > static_cast<uint64_t>(buf.size() - pos)) {
		throw IOException("Truncated MySQL wire message while reading lenenc string (%llu bytes)", len);
	}
	return ReadBytesAsString(buf, pos, static_cast<idx_t>(len));
}

//===--------------------------------------------------------------------===//
// Packet Builders & Parsers
//===--------------------------------------------------------------------===//
MysqlColumnDef41 MysqlWireCodec::ParseColumnDef41(const vector<uint8_t> &payload) {
	idx_t pos = 0;
	MysqlColumnDef41 def;
	def.catalog = ReadLenEncString(payload, pos);
	def.schema = ReadLenEncString(payload, pos);
	def.table = ReadLenEncString(payload, pos);
	def.org_table = ReadLenEncString(payload, pos);
	def.name = ReadLenEncString(payload, pos);
	def.org_name = ReadLenEncString(payload, pos);
	uint64_t fixed_len = ReadLenEncInt(payload, pos);
	if (fixed_len != 0x0C) {
		throw IOException("Invalid MySQL ColumnDefinition41 fixed-length fields marker: 0x%02llx (expected 0x0c)",
		                  fixed_len);
	}
	def.charset = ReadUInt16LE(payload, pos);
	def.column_length = ReadUInt32LE(payload, pos);
	def.field_type = ReadUInt8(payload, pos);
	def.flags = ReadUInt16LE(payload, pos);
	def.decimals = ReadUInt8(payload, pos);
	// 2-byte filler may follow
	return def;
}

vector<uint8_t> MysqlWireCodec::BuildColumnDef41(const MysqlColumnDef41 &def) {
	vector<uint8_t> out;
	out.reserve(def.catalog.size() + def.schema.size() + def.table.size() + def.org_table.size() + def.name.size() +
	            def.org_name.size() + 32);
	WriteLenEncString(out, def.catalog);
	WriteLenEncString(out, def.schema);
	WriteLenEncString(out, def.table);
	WriteLenEncString(out, def.org_table);
	WriteLenEncString(out, def.name);
	WriteLenEncString(out, def.org_name);
	WriteLenEncInt(out, 0x0C);
	WriteUInt16LE(out, def.charset);
	WriteUInt32LE(out, def.column_length);
	WriteUInt8(out, def.field_type);
	WriteUInt16LE(out, def.flags);
	WriteUInt8(out, def.decimals);
	WriteUInt16LE(out, 0); // filler
	return out;
}

vector<uint8_t> MysqlWireCodec::BuildOkPacket(uint64_t affected_rows, uint64_t last_insert_id, uint16_t status_flags,
                                              uint16_t warnings, bool eof_header) {
	vector<uint8_t> out;
	out.reserve(24);
	WriteUInt8(out, eof_header ? 0xFE : 0x00);
	WriteLenEncInt(out, affected_rows);
	WriteLenEncInt(out, last_insert_id);
	WriteUInt16LE(out, status_flags);
	WriteUInt16LE(out, warnings);
	return out;
}

vector<uint8_t> MysqlWireCodec::BuildEofPacket(uint16_t warnings, uint16_t status_flags) {
	vector<uint8_t> out;
	out.reserve(5);
	WriteUInt8(out, 0xFE);
	WriteUInt16LE(out, warnings);
	WriteUInt16LE(out, status_flags);
	return out;
}

vector<uint8_t> MysqlWireCodec::BuildErrPacket(uint16_t error_code, const string &sqlstate, const string &message) {
	vector<uint8_t> out;
	out.reserve(9 + message.size());
	WriteUInt8(out, 0xFF);
	WriteUInt16LE(out, error_code);
	WriteUInt8(out, '#');
	string state = sqlstate.size() == 5 ? sqlstate : "HY000";
	WriteBytes(out, state.data(), 5);
	WriteBytes(out, message.data(), message.size());
	return out;
}

string MysqlWireCodec::ParseErrPacket(const vector<uint8_t> &payload) {
	if (payload.size() < 3) {
		return "MySQL ERROR: truncated error packet";
	}
	idx_t pos = 1; // skip 0xFF
	uint16_t code = ReadUInt16LE(payload, pos);
	string sqlstate = "HY000";
	if (pos <= payload.size() && payload.size() - pos >= 6 && payload[pos] == '#') {
		pos++;
		sqlstate = ReadBytesAsString(payload, pos, 5);
	}
	string msg = ReadEofString(payload, pos);
	return StringUtil::Format("MySQL ERROR %u (%s): %s", code, sqlstate, msg);
}

bool MysqlWireCodec::IsEofPacket(const vector<uint8_t> &payload) {
	return !payload.empty() && payload[0] == 0xFE && payload.size() < 9;
}

//===--------------------------------------------------------------------===//
// Type Mapping & SQL Formatting
//===--------------------------------------------------------------------===//
LogicalType MysqlWireCodec::MysqlFieldToDuckType(uint8_t field_type, uint16_t flags, uint16_t charset, uint32_t col_len,
                                                 uint8_t decimals) {
	bool is_unsigned = (flags & MysqlColumnFlag::UNSIGNED) != 0;
	switch (field_type) {
	case MysqlFieldType::TINY:
		return is_unsigned ? LogicalType::UTINYINT : LogicalType::TINYINT;
	case MysqlFieldType::SHORT:
		return is_unsigned ? LogicalType::USMALLINT : LogicalType::SMALLINT;
	case MysqlFieldType::YEAR:
		return LogicalType::SMALLINT;
	case MysqlFieldType::INT24:
	case MysqlFieldType::LONG:
		return is_unsigned ? LogicalType::UINTEGER : LogicalType::INTEGER;
	case MysqlFieldType::LONGLONG:
		return is_unsigned ? LogicalType::UBIGINT : LogicalType::BIGINT;
	case MysqlFieldType::FLOAT:
		return LogicalType::FLOAT;
	case MysqlFieldType::DOUBLE:
		return LogicalType::DOUBLE;
	case MysqlFieldType::DECIMAL:
	case MysqlFieldType::NEWDECIMAL: {
		// MySQL wire column_length includes optional sign and decimal point.
		idx_t width = col_len;
		if (decimals > 0 && width > 1) {
			width--; // decimal point
		}
		if (!is_unsigned && width > 1) {
			width--; // sign
		}
		if (width >= 1 && width <= 38 && decimals <= width) {
			return LogicalType::DECIMAL(static_cast<uint8_t>(width), decimals);
		}
		return LogicalType::VARCHAR;
	}
	case MysqlFieldType::BIT:
		return col_len <= 1 ? LogicalType::BOOLEAN : LogicalType::UBIGINT;
	case MysqlFieldType::DATE:
	case MysqlFieldType::NEWDATE:
		return LogicalType::DATE;
	case MysqlFieldType::TIME:
	case MysqlFieldType::TIME2:
		return LogicalType::INTERVAL;
	case MysqlFieldType::DATETIME:
	case MysqlFieldType::DATETIME2:
	case MysqlFieldType::TIMESTAMP:
	case MysqlFieldType::TIMESTAMP2:
		return LogicalType::TIMESTAMP;
	case MysqlFieldType::GEOMETRY:
		return LogicalType::BLOB;
	case MysqlFieldType::TINY_BLOB:
	case MysqlFieldType::MEDIUM_BLOB:
	case MysqlFieldType::LONG_BLOB:
	case MysqlFieldType::BLOB:
	case MysqlFieldType::VAR_STRING:
	case MysqlFieldType::STRING:
	case MysqlFieldType::VARCHAR:
		if (charset == MysqlCharset::BINARY) {
			return LogicalType::BLOB;
		}
		return LogicalType::VARCHAR;
	default:
		return LogicalType::VARCHAR;
	}
}

LogicalType MysqlWireCodec::MysqlInfoSchemaToDuckType(const string &data_type, const string &column_type,
                                                      int64_t precision, int64_t scale) {
	auto dt = StringUtil::Lower(data_type);
	auto ct = StringUtil::Lower(column_type);
	bool is_unsigned = StringUtil::Contains(ct, "unsigned");

	if (dt == "tinyint") {
		return is_unsigned ? LogicalType::UTINYINT : LogicalType::TINYINT;
	}
	if (dt == "smallint") {
		return is_unsigned ? LogicalType::USMALLINT : LogicalType::SMALLINT;
	}
	if (dt == "year") {
		return LogicalType::SMALLINT;
	}
	if (dt == "mediumint" || dt == "int" || dt == "integer") {
		return is_unsigned ? LogicalType::UINTEGER : LogicalType::INTEGER;
	}
	if (dt == "bigint") {
		return is_unsigned ? LogicalType::UBIGINT : LogicalType::BIGINT;
	}
	if (dt == "float") {
		return LogicalType::FLOAT;
	}
	if (dt == "double" || dt == "real") {
		return LogicalType::DOUBLE;
	}
	if (dt == "decimal" || dt == "numeric") {
		if (precision >= 1 && precision <= 38 && scale >= 0 && scale <= precision) {
			return LogicalType::DECIMAL(static_cast<uint8_t>(precision), static_cast<uint8_t>(scale));
		}
		return LogicalType::VARCHAR;
	}
	if (dt == "bit") {
		return (precision <= 1) ? LogicalType::BOOLEAN : LogicalType::UBIGINT;
	}
	if (dt == "date") {
		return LogicalType::DATE;
	}
	if (dt == "time") {
		return LogicalType::INTERVAL;
	}
	if (dt == "datetime" || dt == "timestamp") {
		return LogicalType::TIMESTAMP;
	}
	if (dt == "binary" || dt == "varbinary" || dt == "tinyblob" || dt == "blob" || dt == "mediumblob" ||
	    dt == "longblob" || IsSpatialMysqlType(dt)) {
		return LogicalType::BLOB;
	}
	return LogicalType::VARCHAR;
}

void MysqlWireCodec::DuckTypeToMysqlField(const LogicalType &type, MysqlColumnDef41 &out_def) {
	out_def.charset = MysqlCharset::UTF8MB4_GENERAL_CI;
	out_def.flags = 0;
	out_def.decimals = 0;
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		out_def.field_type = MysqlFieldType::TINY;
		out_def.column_length = 1;
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::TINYINT:
		out_def.field_type = MysqlFieldType::TINY;
		out_def.column_length = 4;
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::UTINYINT:
		out_def.field_type = MysqlFieldType::TINY;
		out_def.column_length = 3;
		out_def.flags = MysqlColumnFlag::NUM | MysqlColumnFlag::UNSIGNED;
		break;
	case LogicalTypeId::SMALLINT:
		out_def.field_type = MysqlFieldType::SHORT;
		out_def.column_length = 6;
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::USMALLINT:
		out_def.field_type = MysqlFieldType::SHORT;
		out_def.column_length = 5;
		out_def.flags = MysqlColumnFlag::NUM | MysqlColumnFlag::UNSIGNED;
		break;
	case LogicalTypeId::INTEGER:
		out_def.field_type = MysqlFieldType::LONG;
		out_def.column_length = 11;
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::UINTEGER:
		out_def.field_type = MysqlFieldType::LONG;
		out_def.column_length = 10;
		out_def.flags = MysqlColumnFlag::NUM | MysqlColumnFlag::UNSIGNED;
		break;
	case LogicalTypeId::BIGINT:
		out_def.field_type = MysqlFieldType::LONGLONG;
		out_def.column_length = 20;
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::UBIGINT:
		out_def.field_type = MysqlFieldType::LONGLONG;
		out_def.column_length = 20;
		out_def.flags = MysqlColumnFlag::NUM | MysqlColumnFlag::UNSIGNED;
		break;
	case LogicalTypeId::FLOAT:
		out_def.field_type = MysqlFieldType::FLOAT;
		out_def.column_length = 12;
		out_def.flags = MysqlColumnFlag::NUM;
		out_def.decimals = 31;
		break;
	case LogicalTypeId::DOUBLE:
		out_def.field_type = MysqlFieldType::DOUBLE;
		out_def.column_length = 22;
		out_def.flags = MysqlColumnFlag::NUM;
		out_def.decimals = 31;
		break;
	case LogicalTypeId::DECIMAL:
		out_def.field_type = MysqlFieldType::NEWDECIMAL;
		out_def.column_length = static_cast<uint32_t>(DecimalType::GetWidth(type) + 2);
		out_def.decimals = DecimalType::GetScale(type);
		out_def.flags = MysqlColumnFlag::NUM;
		break;
	case LogicalTypeId::DATE:
		out_def.field_type = MysqlFieldType::DATE;
		out_def.column_length = 10;
		break;
	case LogicalTypeId::TIME:
		out_def.field_type = MysqlFieldType::TIME;
		out_def.column_length = 10;
		break;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		out_def.field_type = MysqlFieldType::DATETIME;
		out_def.column_length = 26;
		out_def.decimals = 6;
		break;
	case LogicalTypeId::BLOB:
		out_def.field_type = MysqlFieldType::BLOB;
		out_def.charset = MysqlCharset::BINARY;
		out_def.column_length = 65535;
		out_def.flags = MysqlColumnFlag::BLOB | MysqlColumnFlag::BINARY;
		break;
	default:
		out_def.field_type = MysqlFieldType::VAR_STRING;
		out_def.column_length = 1024;
		break;
	}
}

string MysqlWireCodec::DuckTypeToMysqlSqlType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "TINYINT(1)";
	case LogicalTypeId::TINYINT:
		return "TINYINT";
	case LogicalTypeId::UTINYINT:
		return "TINYINT UNSIGNED";
	case LogicalTypeId::SMALLINT:
		return "SMALLINT";
	case LogicalTypeId::USMALLINT:
		return "SMALLINT UNSIGNED";
	case LogicalTypeId::INTEGER:
		return "INT";
	case LogicalTypeId::UINTEGER:
		return "INT UNSIGNED";
	case LogicalTypeId::BIGINT:
		return "BIGINT";
	case LogicalTypeId::UBIGINT:
		return "BIGINT UNSIGNED";
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		return "DECIMAL(39,0)";
	case LogicalTypeId::FLOAT:
		return "FLOAT";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE";
	case LogicalTypeId::DECIMAL:
		return StringUtil::Format("DECIMAL(%u,%u)", DecimalType::GetWidth(type), DecimalType::GetScale(type));
	case LogicalTypeId::DATE:
		return "DATE";
	case LogicalTypeId::TIME:
	case LogicalTypeId::INTERVAL:
		return "TIME(6)";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "DATETIME(6)";
	case LogicalTypeId::UUID:
		return "CHAR(36)";
	case LogicalTypeId::BLOB:
		return "LONGBLOB";
	default:
		return "TEXT";
	}
}

string MysqlWireCodec::QuoteMysqlIdent(const string &ident) {
	return "`" + StringUtil::Replace(ident, "`", "``") + "`";
}

string MysqlWireCodec::EscapeMysqlString(const string &str) {
	string out;
	out.reserve(str.size() + 8);
	for (char ch : str) {
		switch (ch) {
		case '\\':
			out += "\\\\";
			break;
		case '\'':
			out += "''";
			break;
		case '\0':
			out += "\\0";
			break;
		case '\n':
			out += "\\n";
			break;
		case '\r':
			out += "\\r";
			break;
		default:
			out.push_back(ch);
			break;
		}
	}
	return out;
}

string MysqlWireCodec::FormatMysqlLiteral(const Value &val) {
	if (val.IsNull()) {
		return "NULL";
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		return BooleanValue::Get(val) ? "TRUE" : "FALSE";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DECIMAL:
		return val.ToString();
	case LogicalTypeId::FLOAT: {
		if (!std::isfinite(FloatValue::Get(val))) {
			throw NotImplementedException("Non-finite FLOAT value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return val.ToString();
	}
	case LogicalTypeId::DOUBLE: {
		if (!std::isfinite(DoubleValue::Get(val))) {
			throw NotImplementedException("Non-finite DOUBLE value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return val.ToString();
	}
	case LogicalTypeId::DATE: {
		auto d = DateValue::Get(val);
		if (!d.IsFinite()) {
			throw NotImplementedException("Infinite DATE value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return "'" + Date::ToString(d) + "'";
	}
	case LogicalTypeId::TIMESTAMP: {
		auto ts = TimestampValue::Get(val);
		if (!ts.IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return "'" + Timestamp::ToString(ts) + "'";
	}
	case LogicalTypeId::TIMESTAMP_SEC: {
		if (!TimestampSValue::Get(val).IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return "'" + Timestamp::ToString(TimestampValue::Get(val.DefaultCastAs(LogicalType::TIMESTAMP))) + "'";
	}
	case LogicalTypeId::TIMESTAMP_MS: {
		if (!TimestampMSValue::Get(val).IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return "'" + Timestamp::ToString(TimestampValue::Get(val.DefaultCastAs(LogicalType::TIMESTAMP))) + "'";
	}
	case LogicalTypeId::TIMESTAMP_NS: {
		if (!TimestampNSValue::Get(val).IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		return "'" + Timestamp::ToString(TimestampValue::Get(val.DefaultCastAs(LogicalType::TIMESTAMP))) + "'";
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		auto ts_tz = TimestampTZValue::Get(val);
		if (!ts_tz.IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP_TZ value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		// DuckDB TIMESTAMP_TZ stores UTC microseconds directly; emit naive UTC for session time_zone='+00:00'.
		return "'" + Timestamp::ToString(timestamp_t(ts_tz.value)) + "'";
	}
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		if (!TimestampTZNSValue::Get(val).IsFinite()) {
			throw NotImplementedException("Infinite TIMESTAMP_TZ value (%s) cannot be formatted as a MySQL literal",
			                              val.ToString());
		}
		auto ts_tz = TimestampTZValue::Get(val.DefaultCastAs(LogicalType::TIMESTAMP_TZ));
		return "'" + Timestamp::ToString(timestamp_t(ts_tz.value)) + "'";
	}
	case LogicalTypeId::INTERVAL: {
		auto iv = IntervalValue::Get(val);
		constexpr int64_t MAX_MYSQL_TIME_MICROS = (838LL * 3600LL + 59LL * 60LL + 59LL) * Interval::MICROS_PER_SEC;
		if (iv.months != 0 || iv.days != 0) {
			throw NotImplementedException(
			    "DuckDB INTERVAL with non-zero months or days cannot be formatted as a MySQL TIME literal");
		}
		if (iv.micros < -MAX_MYSQL_TIME_MICROS || iv.micros > MAX_MYSQL_TIME_MICROS) {
			throw NotImplementedException("DuckDB INTERVAL is out of MySQL TIME range (-838:59:59 to 838:59:59)");
		}
		bool neg = iv.micros < 0;
		uint64_t abs_us = static_cast<uint64_t>(neg ? -iv.micros : iv.micros);
		uint64_t total_sec = abs_us / static_cast<uint64_t>(Interval::MICROS_PER_SEC);
		uint64_t frac_us = abs_us % static_cast<uint64_t>(Interval::MICROS_PER_SEC);
		uint64_t hours = total_sec / 3600ULL;
		uint64_t minutes = (total_sec % 3600ULL) / 60ULL;
		uint64_t seconds = total_sec % 60ULL;
		string formatted = StringUtil::Format("%s%02llu:%02llu:%02llu", neg ? "-" : "", hours, minutes, seconds);
		if (frac_us > 0) {
			string frac = StringUtil::Format("%06llu", frac_us);
			while (!frac.empty() && frac.back() == '0') {
				frac.pop_back();
			}
			formatted += "." + frac;
		}
		return "'" + formatted + "'";
	}
	case LogicalTypeId::BLOB: {
		const auto &raw = StringValue::Get(val);
		return "X'" + OverlayValueCodec::BytesToHexLower(reinterpret_cast<const uint8_t *>(raw.data()), raw.size()) +
		       "'";
	}
	default:
		return "'" + EscapeMysqlString(val.ToString()) + "'";
	}
}

Value MysqlWireCodec::ParseMysqlWireValue(const string &raw, const LogicalType &target_type,
                                          optional_ptr<const UpstreamColumnDesc> col_desc) {
	if (target_type.id() == LogicalTypeId::BLOB) {
		// MySQL text protocol transmits BLOB/VARBINARY/GEOMETRY as raw binary bytes.
		return Value::BLOB_RAW(raw);
	}
	if (col_desc && col_desc->native_type == MysqlFieldType::BIT) {
		// MySQL BIT(n) values are transmitted as big-endian bitfield bytes.
		uint64_t bits = 0;
		for (unsigned char b : raw) {
			bits = (bits << 8) | b;
		}
		if (target_type.id() == LogicalTypeId::BOOLEAN) {
			return Value::BOOLEAN(bits != 0);
		}
		return Value::UBIGINT(bits).DefaultCastAs(target_type);
	}
	if ((target_type.id() == LogicalTypeId::DATE || target_type.id() == LogicalTypeId::TIMESTAMP ||
	     target_type.id() == LogicalTypeId::TIMESTAMP_TZ) &&
	    IsMysqlZeroDate(raw)) {
		return Value(target_type);
	}
	return OverlayValueCodec::ParseCanonicalTextValue(raw, target_type);
}

//===--------------------------------------------------------------------===//
// MySQL 8.0 Auth Crypto (mysql_native_password + caching_sha2_password + RSA-OAEP-SHA1)
//===--------------------------------------------------------------------===//
vector<uint8_t> MysqlAuthCrypto::ComputeNativePasswordResponse(const string &password,
                                                               const vector<uint8_t> &scramble) {
	if (password.empty()) {
		return {};
	}
	uint8_t stage1[20];
	ArrayZeroizer<20> zero_stage1(stage1);
	MysqlSha1Raw(reinterpret_cast<const uint8_t *>(password.data()), password.size(), stage1);

	uint8_t stage2[20];
	ArrayZeroizer<20> zero_stage2(stage2);
	MysqlSha1Raw(stage1, 20, stage2);

	vector<uint8_t> combined;
	VectorZeroizer zero_combined(combined);
	combined.reserve(scramble.size() + 20);
	combined.insert(combined.end(), scramble.begin(), scramble.end());
	combined.insert(combined.end(), stage2, stage2 + 20);

	uint8_t digest[20];
	ArrayZeroizer<20> zero_digest(digest);
	MysqlSha1Raw(combined.data(), combined.size(), digest);

	vector<uint8_t> out(20);
	for (idx_t i = 0; i < 20; i++) {
		out[i] = stage1[i] ^ digest[i];
	}
	return out;
}

vector<uint8_t> MysqlAuthCrypto::ComputeCachingSha2Response(const string &password, const vector<uint8_t> &scramble) {
	if (password.empty()) {
		return {};
	}
	uint8_t stage1[32];
	ArrayZeroizer<32> zero_stage1(stage1);
	MysqlSha256Raw(reinterpret_cast<const uint8_t *>(password.data()), password.size(), stage1);

	uint8_t stage2[32];
	ArrayZeroizer<32> zero_stage2(stage2);
	MysqlSha256Raw(stage1, 32, stage2);

	// caching_sha2_password order: SHA256(SHA256(SHA256(pw)) || scramble)
	vector<uint8_t> combined;
	VectorZeroizer zero_combined(combined);
	combined.reserve(32 + scramble.size());
	combined.insert(combined.end(), stage2, stage2 + 32);
	combined.insert(combined.end(), scramble.begin(), scramble.end());

	uint8_t digest[32];
	ArrayZeroizer<32> zero_digest(digest);
	MysqlSha256Raw(combined.data(), combined.size(), digest);

	vector<uint8_t> out(32);
	for (idx_t i = 0; i < 32; i++) {
		out[i] = stage1[i] ^ digest[i];
	}
	return out;
}

vector<uint8_t> MysqlAuthCrypto::EncryptPasswordRsaOaepSha1(const string &password, const vector<uint8_t> &scramble,
                                                            const string &pem_public_key) {
	if (scramble.empty()) {
		throw IOException("Cannot perform MySQL RSA password encryption without server scramble");
	}
	// Plaintext is (password + '\0') XORed cyclically with the 20-byte scramble.
	vector<uint8_t> plain(password.size() + 1);
	VectorZeroizer zero_plain(plain);
	for (idx_t i = 0; i < password.size(); i++) {
		plain[i] = static_cast<uint8_t>(password[i]) ^ scramble[i % scramble.size()];
	}
	plain[password.size()] = static_cast<uint8_t>(0x00) ^ scramble[password.size() % scramble.size()];

	MbedTlsPkGuard pk_guard;
	// Real MySQL 8.0 servers may include a trailing NUL byte in the PEM packet; normalize to exactly one NUL.
	string pem_copy = pem_public_key;
	while (!pem_copy.empty() && pem_copy.back() == '\0') {
		pem_copy.pop_back();
	}
	auto rc = mbedtls_pk_parse_public_key(&pk_guard.pk, reinterpret_cast<const unsigned char *>(pem_copy.c_str()),
	                                      pem_copy.size() + 1);
	if (rc != 0 || !mbedtls_pk_can_do(&pk_guard.pk, MBEDTLS_PK_RSA)) {
		throw IOException("Failed to parse MySQL server RSA public key (mbedTLS err=%d)", rc);
	}

	auto rsa = mbedtls_pk_rsa(pk_guard.pk);
	idx_t k = mbedtls_rsa_get_len(rsa);
	constexpr idx_t h_len = 20; // SHA-1
	if (k < 2 * h_len + 2 || plain.size() > k - 2 * h_len - 2) {
		throw IOException("Password too long for MySQL RSA-OAEP public key (key_len=%llu, plain_len=%llu)", k,
		                  plain.size());
	}

	// RFC 8017 Section 7.1.1 EME-OAEP-ENCODE with SHA-1 and MGF1-SHA1 (empty label).
	uint8_t l_hash[h_len];
	MysqlSha1Raw(reinterpret_cast<const uint8_t *>(""), 0, l_hash);

	idx_t db_len = k - h_len - 1;
	vector<uint8_t> db(db_len, 0);
	VectorZeroizer zero_db(db);
	memcpy(db.data(), l_hash, h_len);
	db[db_len - plain.size() - 1] = 0x01;
	memcpy(db.data() + (db_len - plain.size()), plain.data(), plain.size());

	uint8_t seed[h_len];
	ArrayZeroizer<h_len> zero_seed(seed);
	std::random_device rd;
	for (idx_t i = 0; i < h_len; i += 4) {
		uint32_t word = static_cast<uint32_t>(rd());
		idx_t copy_len = MinValue<idx_t>(4, h_len - i);
		memcpy(seed + i, &word, copy_len);
	}

	auto db_mask = Mgf1Sha1(seed, h_len, db_len);
	VectorZeroizer zero_db_mask(db_mask);
	vector<uint8_t> masked_db(db_len);
	VectorZeroizer zero_masked_db(masked_db);
	for (idx_t i = 0; i < db_len; i++) {
		masked_db[i] = db[i] ^ db_mask[i];
	}

	auto seed_mask = Mgf1Sha1(masked_db.data(), db_len, h_len);
	VectorZeroizer zero_seed_mask(seed_mask);
	uint8_t masked_seed[h_len];
	ArrayZeroizer<h_len> zero_masked_seed(masked_seed);
	for (idx_t i = 0; i < h_len; i++) {
		masked_seed[i] = seed[i] ^ seed_mask[i];
	}

	vector<uint8_t> em(k, 0);
	VectorZeroizer zero_em(em);
	em[0] = 0x00;
	memcpy(em.data() + 1, masked_seed, h_len);
	memcpy(em.data() + 1 + h_len, masked_db.data(), db_len);

	vector<uint8_t> cipher(k, 0);
	rc = mbedtls_rsa_public(rsa, em.data(), cipher.data());
	if (rc != 0) {
		throw IOException("MySQL RSA-OAEP public key encryption failed (mbedTLS err=%d)", rc);
	}
	return cipher;
}

} // namespace duckdb
