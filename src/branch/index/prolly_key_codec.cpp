#include "duckdb/branch/index/prolly_key_codec.hpp"

#include "duckdb/common/radix.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>

namespace duckdb {

namespace {

static constexpr uint8_t KEY_TAG_VALUE = 0x01;
static constexpr uint8_t KEY_TAG_NULL = 0xFF;

static inline void AppendBigEndianU64(uint64_t v, string &out) {
	char buf[8];
	for (int i = 0; i < 8; i++) {
		buf[i] = static_cast<char>((v >> (56 - i * 8)) & 0xFF);
	}
	out.append(buf, 8);
}

static inline void AppendBigEndianU32(uint32_t v, string &out) {
	char buf[4];
	buf[0] = static_cast<char>((v >> 24) & 0xFF);
	buf[1] = static_cast<char>((v >> 16) & 0xFF);
	buf[2] = static_cast<char>((v >> 8) & 0xFF);
	buf[3] = static_cast<char>(v & 0xFF);
	out.append(buf, 4);
}

static inline void AppendBigEndianU16(uint16_t v, string &out) {
	char buf[2];
	buf[0] = static_cast<char>((v >> 8) & 0xFF);
	buf[1] = static_cast<char>(v & 0xFF);
	out.append(buf, 2);
}

//! Order-preserving escaped byte string: 0x00 -> 0x00 0xFF, terminated by 0x00 0x00.
//! Preserves exact unsigned lexicographical order even when concatenated in composite keys.
static void AppendEscapedBytes(const char *data, idx_t len, string &out) {
	out.reserve(out.size() + len + 4);
	for (idx_t i = 0; i < len; i++) {
		uint8_t b = static_cast<uint8_t>(data[i]);
		if (b == 0x00) {
			out.push_back(static_cast<char>(0x00));
			out.push_back(static_cast<char>(0xFF));
		} else {
			out.push_back(static_cast<char>(b));
		}
	}
	out.push_back(static_cast<char>(0x00));
	out.push_back(static_cast<char>(0x00));
}

static void AppendEncodedDouble(double d, string &out) {
	if (std::isnan(d)) {
		// Sort NaN after +inf deterministically.
		AppendBigEndianU64(0xFFFFFFFFFFFFFFFFULL, out);
		return;
	}
	if (d == 0.0) {
		d = 0.0; // Normalize -0.0 to +0.0.
	}
	uint64_t bits = 0;
	memcpy(&bits, &d, sizeof(bits));
	if (bits & (1ULL << 63)) {
		bits = ~bits;
	} else {
		bits ^= (1ULL << 63);
	}
	AppendBigEndianU64(bits, out);
}

static void AppendEncodedFloat(float f, string &out) {
	if (std::isnan(f)) {
		AppendBigEndianU32(0xFFFFFFFFU, out);
		return;
	}
	if (f == 0.0f) {
		f = 0.0f;
	}
	uint32_t bits = 0;
	memcpy(&bits, &f, sizeof(bits));
	if (bits & (1U << 31)) {
		bits = ~bits;
	} else {
		bits ^= (1U << 31);
	}
	AppendBigEndianU32(bits, out);
}

static void HashCanonicalValue(const Value &val, ProllyHasher &hasher) {
	const auto &t = val.type();
	hasher.UpdateU8(static_cast<uint8_t>(t.id()));
	switch (t.id()) {
	case LogicalTypeId::BOOLEAN:
		hasher.UpdateU8(BooleanValue::Get(val) ? 1 : 0);
		break;
	case LogicalTypeId::TINYINT:
		hasher.UpdateU64(static_cast<uint64_t>(static_cast<int64_t>(TinyIntValue::Get(val))));
		break;
	case LogicalTypeId::SMALLINT:
		hasher.UpdateU64(static_cast<uint64_t>(static_cast<int64_t>(SmallIntValue::Get(val))));
		break;
	case LogicalTypeId::INTEGER:
		hasher.UpdateU64(static_cast<uint64_t>(static_cast<int64_t>(IntegerValue::Get(val))));
		break;
	case LogicalTypeId::BIGINT:
		hasher.UpdateU64(static_cast<uint64_t>(BigIntValue::Get(val)));
		break;
	case LogicalTypeId::UTINYINT:
		hasher.UpdateU64(UTinyIntValue::Get(val));
		break;
	case LogicalTypeId::USMALLINT:
		hasher.UpdateU64(USmallIntValue::Get(val));
		break;
	case LogicalTypeId::UINTEGER:
		hasher.UpdateU64(UIntegerValue::Get(val));
		break;
	case LogicalTypeId::UBIGINT:
		hasher.UpdateU64(UBigIntValue::Get(val));
		break;
	case LogicalTypeId::HUGEINT: {
		auto h = HugeIntValue::Get(val);
		hasher.UpdateU64(static_cast<uint64_t>(h.upper));
		hasher.UpdateU64(h.lower);
		break;
	}
	case LogicalTypeId::UHUGEINT: {
		auto h = UhugeIntValue::Get(val);
		hasher.UpdateU64(h.upper);
		hasher.UpdateU64(h.lower);
		break;
	}
	case LogicalTypeId::FLOAT: {
		float f = FloatValue::Get(val);
		if (f == 0.0f) {
			f = 0.0f;
		}
		uint32_t bits = std::isnan(f) ? 0x7FC00000U : 0;
		if (!std::isnan(f)) {
			memcpy(&bits, &f, sizeof(bits));
		}
		hasher.UpdateU32(bits);
		break;
	}
	case LogicalTypeId::DOUBLE: {
		double d = DoubleValue::Get(val);
		if (d == 0.0) {
			d = 0.0;
		}
		uint64_t bits = std::isnan(d) ? 0x7FF8000000000000ULL : 0;
		if (!std::isnan(d)) {
			memcpy(&bits, &d, sizeof(bits));
		}
		hasher.UpdateU64(bits);
		break;
	}
	case LogicalTypeId::DATE:
		hasher.UpdateU32(static_cast<uint32_t>(DateValue::Get(val).days));
		break;
	case LogicalTypeId::TIME:
		hasher.UpdateU64(static_cast<uint64_t>(TimeValue::Get(val).value));
		break;
	case LogicalTypeId::TIMESTAMP:
		hasher.UpdateU64(static_cast<uint64_t>(TimestampValue::Get(val).value));
		break;
	case LogicalTypeId::TIMESTAMP_TZ:
		hasher.UpdateU64(static_cast<uint64_t>(TimestampTZValue::Get(val).value));
		break;
	case LogicalTypeId::TIMESTAMP_SEC:
		hasher.UpdateU64(static_cast<uint64_t>(TimestampSValue::Get(val).value));
		break;
	case LogicalTypeId::TIMESTAMP_MS:
		hasher.UpdateU64(static_cast<uint64_t>(TimestampMSValue::Get(val).value));
		break;
	case LogicalTypeId::TIMESTAMP_NS:
		hasher.UpdateU64(static_cast<uint64_t>(TimestampNSValue::Get(val).value));
		break;
	case LogicalTypeId::UUID: {
		auto u = HugeIntValue::Get(val);
		hasher.UpdateU64(static_cast<uint64_t>(u.upper));
		hasher.UpdateU64(u.lower);
		break;
	}
	case LogicalTypeId::INTERVAL: {
		auto iv = IntervalValue::Get(val);
		hasher.UpdateU32(static_cast<uint32_t>(iv.months));
		hasher.UpdateU32(static_cast<uint32_t>(iv.days));
		hasher.UpdateU64(static_cast<uint64_t>(iv.micros));
		break;
	}
	case LogicalTypeId::DECIMAL: {
		uint8_t width = DecimalType::GetWidth(t);
		uint8_t scale = DecimalType::GetScale(t);
		hasher.UpdateU8(width);
		hasher.UpdateU8(scale);
		auto h = IntegralValue::Get(val);
		hasher.UpdateU64(static_cast<uint64_t>(h.upper));
		hasher.UpdateU64(h.lower);
		break;
	}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB: {
		const auto &s = StringValue::Get(val);
		hasher.UpdateBytes(s);
		break;
	}
	default: {
		// Fallback for LIST, STRUCT, MAP, ENUM, BIT, etc.
		auto s = val.ToString();
		hasher.UpdateBytes(s);
		break;
	}
	}
}

} // namespace

void ProllyKeyCodec::AppendEncodedValue(const Value &val, string &out) {
	if (val.IsNull()) {
		out.push_back(static_cast<char>(KEY_TAG_NULL));
		return;
	}
	out.push_back(static_cast<char>(KEY_TAG_VALUE));

	const auto &t = val.type();
	switch (t.id()) {
	case LogicalTypeId::BOOLEAN:
		out.push_back(BooleanValue::Get(val) ? 1 : 0);
		break;
	case LogicalTypeId::TINYINT: {
		uint8_t u = static_cast<uint8_t>(TinyIntValue::Get(val)) ^ 0x80U;
		out.push_back(static_cast<char>(u));
		break;
	}
	case LogicalTypeId::SMALLINT: {
		uint16_t u = static_cast<uint16_t>(SmallIntValue::Get(val)) ^ 0x8000U;
		AppendBigEndianU16(u, out);
		break;
	}
	case LogicalTypeId::INTEGER: {
		uint32_t u = static_cast<uint32_t>(IntegerValue::Get(val)) ^ 0x80000000U;
		AppendBigEndianU32(u, out);
		break;
	}
	case LogicalTypeId::BIGINT: {
		uint64_t u = static_cast<uint64_t>(BigIntValue::Get(val)) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::UTINYINT:
		out.push_back(static_cast<char>(UTinyIntValue::Get(val)));
		break;
	case LogicalTypeId::USMALLINT:
		AppendBigEndianU16(USmallIntValue::Get(val), out);
		break;
	case LogicalTypeId::UINTEGER:
		AppendBigEndianU32(UIntegerValue::Get(val), out);
		break;
	case LogicalTypeId::UBIGINT:
		AppendBigEndianU64(UBigIntValue::Get(val), out);
		break;
	case LogicalTypeId::HUGEINT: {
		auto h = HugeIntValue::Get(val);
		uint64_t hi = static_cast<uint64_t>(h.upper) ^ (1ULL << 63);
		AppendBigEndianU64(hi, out);
		AppendBigEndianU64(h.lower, out);
		break;
	}
	case LogicalTypeId::UHUGEINT: {
		auto h = UhugeIntValue::Get(val);
		AppendBigEndianU64(h.upper, out);
		AppendBigEndianU64(h.lower, out);
		break;
	}
	case LogicalTypeId::FLOAT:
		AppendEncodedFloat(FloatValue::Get(val), out);
		break;
	case LogicalTypeId::DOUBLE:
		AppendEncodedDouble(DoubleValue::Get(val), out);
		break;
	case LogicalTypeId::DATE: {
		uint32_t u = static_cast<uint32_t>(DateValue::Get(val).days) ^ 0x80000000U;
		AppendBigEndianU32(u, out);
		break;
	}
	case LogicalTypeId::TIME: {
		uint64_t u = static_cast<uint64_t>(TimeValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::TIMESTAMP: {
		uint64_t u = static_cast<uint64_t>(TimestampValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		uint64_t u = static_cast<uint64_t>(TimestampTZValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::TIMESTAMP_SEC: {
		uint64_t u = static_cast<uint64_t>(TimestampSValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::TIMESTAMP_MS: {
		uint64_t u = static_cast<uint64_t>(TimestampMSValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::TIMESTAMP_NS: {
		uint64_t u = static_cast<uint64_t>(TimestampNSValue::Get(val).value) ^ (1ULL << 63);
		AppendBigEndianU64(u, out);
		break;
	}
	case LogicalTypeId::UUID: {
		auto u = HugeIntValue::Get(val);
		uint64_t hi = static_cast<uint64_t>(u.upper) ^ (1ULL << 63);
		AppendBigEndianU64(hi, out);
		AppendBigEndianU64(u.lower, out);
		break;
	}
	case LogicalTypeId::DECIMAL: {
		auto h = IntegralValue::Get(val);
		uint64_t hi = static_cast<uint64_t>(h.upper) ^ (1ULL << 63);
		AppendBigEndianU64(hi, out);
		AppendBigEndianU64(h.lower, out);
		break;
	}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB: {
		const auto &s = StringValue::Get(val);
		AppendEscapedBytes(s.data(), s.size(), out);
		break;
	}
	default: {
		auto s = val.ToString();
		AppendEscapedBytes(s.data(), s.size(), out);
		break;
	}
	}
}

string ProllyKeyCodec::EncodeKey(const vector<Value> &key_values) {
	string out;
	out.reserve(key_values.size() * 12);
	for (const auto &v : key_values) {
		AppendEncodedValue(v, out);
	}
	return out;
}

string ProllyKeyCodec::EncodeKeyFromChunk(DataChunk &key_chunk, idx_t row_idx) {
	string out;
	idx_t ncols = key_chunk.ColumnCount();
	out.reserve(ncols * 12);
	for (idx_t c = 0; c < ncols; c++) {
		AppendEncodedValue(key_chunk.GetValue(c, row_idx), out);
	}
	return out;
}

string ProllyKeyCodec::EncodeSingleValue(const Value &val) {
	string out;
	AppendEncodedValue(val, out);
	return out;
}

void ProllyKeyCodec::BuildCanonicalColumnOrder(const ColumnList &columns, vector<string> &out_names,
                                               vector<idx_t> &out_physical_indices) {
	vector<pair<string, idx_t>> pairs;
	idx_t phys_count = columns.PhysicalColumnCount();
	pairs.reserve(phys_count);
	for (idx_t c = 0; c < phys_count; c++) {
		auto &col = columns.GetColumn(PhysicalIndex(c));
		pairs.emplace_back(StringUtil::Lower(col.Name().GetIdentifierName()), c);
	}
	std::sort(pairs.begin(), pairs.end(),
	          [](const pair<string, idx_t> &a, const pair<string, idx_t> &b) { return a.first < b.first; });
	out_names.clear();
	out_physical_indices.clear();
	out_names.reserve(pairs.size());
	out_physical_indices.reserve(pairs.size());
	for (auto &p : pairs) {
		out_names.push_back(std::move(p.first));
		out_physical_indices.push_back(p.second);
	}
}

ProllyHash ProllyKeyCodec::ComputeRowHashFromChunk(DataChunk &full_chunk, idx_t row_idx,
                                                   const vector<string> &sorted_col_names,
                                                   const vector<idx_t> &sorted_col_chunk_indices) {
	ProllyHasher hasher(0x524F574841534831ULL, 0x475241465450524CULL);
	for (idx_t i = 0; i < sorted_col_names.size(); i++) {
		auto val = full_chunk.GetValue(sorted_col_chunk_indices[i], row_idx);
		if (val.IsNull()) {
			continue;
		}
		hasher.UpdateBytes(sorted_col_names[i]);
		HashCanonicalValue(val, hasher);
	}
	return hasher.Finalize();
}

ProllyHash ProllyKeyCodec::ComputeRowHashFromValues(const vector<string> &sorted_col_names,
                                                    const vector<Value> &sorted_values) {
	ProllyHasher hasher(0x524F574841534831ULL, 0x475241465450524CULL);
	for (idx_t i = 0; i < sorted_col_names.size(); i++) {
		if (sorted_values[i].IsNull()) {
			continue;
		}
		hasher.UpdateBytes(sorted_col_names[i]);
		HashCanonicalValue(sorted_values[i], hasher);
	}
	return hasher.Finalize();
}

uint64_t ProllyKeyCodec::ComputeSchemaFingerprint(const ColumnList &columns) {
	vector<string> names;
	vector<idx_t> phys_indices;
	BuildCanonicalColumnOrder(columns, names, phys_indices);
	ProllyHasher hasher(0x534348454D414650ULL, 0x475241465450524CULL);
	for (idx_t i = 0; i < names.size(); i++) {
		auto &col = columns.GetColumn(PhysicalIndex(phys_indices[i]));
		hasher.UpdateBytes(names[i]);
		hasher.UpdateBytes(col.Type().ToString());
		if (col.HasDefaultValue()) {
			hasher.UpdateU8(1);
			hasher.UpdateBytes(col.DefaultValue().ToString());
		} else {
			hasher.UpdateU8(0);
		}
	}
	return hasher.Finalize().lo;
}

} // namespace duckdb
