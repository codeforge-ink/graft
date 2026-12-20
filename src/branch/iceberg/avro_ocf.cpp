#include "duckdb/branch/iceberg/avro_ocf.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "miniz.hpp"
#include "yyjson.hpp"
#include "zstd.h"

#include <cstring>
#include <limits>

namespace duckdb {

using namespace duckdb_yyjson;

namespace {

static constexpr uint8_t AVRO_OCF_MAGIC[4] = {'O', 'b', 'j', 0x01};
static constexpr idx_t AVRO_SYNC_SIZE = 16;
static constexpr idx_t MAX_AVRO_BLOCK_BYTES = 256ULL * 1024ULL * 1024ULL;

//===--------------------------------------------------------------------===//
// Binary Reader & Writer for Avro Primitive Encodings
//===--------------------------------------------------------------------===//
class AvroBinaryReader {
public:
	AvroBinaryReader(const uint8_t *data_p, idx_t size_p) : data(data_p), size(size_p), pos(0) {
	}

	idx_t Remaining() const {
		return size - pos;
	}

	bool Eof() const {
		return pos >= size;
	}

	uint8_t ReadByte() {
		if (pos >= size) {
			throw IOException("Unexpected EOF while reading Avro binary stream");
		}
		return data[pos++];
	}

	void ReadBytes(void *dst, idx_t len) {
		if (len > Remaining()) {
			throw IOException("Unexpected EOF while reading %llu bytes from Avro stream", len);
		}
		if (len > 0) {
			memcpy(dst, data + pos, len);
			pos += len;
		}
	}

	string ReadRawString(idx_t len) {
		if (len > Remaining()) {
			throw IOException("Unexpected EOF while reading %llu-byte Avro payload", len);
		}
		string out(reinterpret_cast<const char *>(data + pos), len);
		pos += len;
		return out;
	}

	uint64_t ReadVarUint64() {
		uint64_t result = 0;
		uint32_t shift = 0;
		for (idx_t i = 0; i < 10; i++) {
			uint8_t b = ReadByte();
			if (i == 9 && (b & 0xFE) != 0) {
				throw IOException("Malformed Avro varint overflow");
			}
			result |= static_cast<uint64_t>(b & 0x7F) << shift;
			if ((b & 0x80) == 0) {
				return result;
			}
			shift += 7;
		}
		throw IOException("Malformed Avro varint exceeded 10 bytes");
	}

	int64_t ReadZigzagLong() {
		uint64_t u = ReadVarUint64();
		return static_cast<int64_t>((u >> 1) ^ (~(u & 1ULL) + 1ULL));
	}

	int32_t ReadZigzagInt() {
		int64_t v = ReadZigzagLong();
		if (v < NumericLimits<int32_t>::Minimum() || v > NumericLimits<int32_t>::Maximum()) {
			throw IOException("Avro int value %lld out of 32-bit range", v);
		}
		return static_cast<int32_t>(v);
	}

	bool ReadBool() {
		return ReadByte() != 0;
	}

	float ReadFloat() {
		uint32_t bits = 0;
		ReadBytes(&bits, 4);
		float v = 0.0f;
		memcpy(&v, &bits, 4);
		return v;
	}

	double ReadDouble() {
		uint64_t bits = 0;
		ReadBytes(&bits, 8);
		double v = 0.0;
		memcpy(&v, &bits, 8);
		return v;
	}

	string ReadSizedBytes() {
		int64_t len = ReadZigzagLong();
		if (len < 0 || static_cast<uint64_t>(len) > MAX_AVRO_BLOCK_BYTES) {
			throw IOException("Invalid Avro bytes/string length: %lld", len);
		}
		return ReadRawString(static_cast<idx_t>(len));
	}

private:
	const uint8_t *data;
	idx_t size;
	idx_t pos;
};

class AvroBinaryWriter {
public:
	void WriteByte(uint8_t b) {
		buf.push_back(static_cast<char>(b));
	}

	void WriteRaw(const void *src, idx_t len) {
		if (len == 0) {
			return;
		}
		auto old_size = buf.size();
		buf.resize(old_size + len);
		memcpy(&buf[old_size], src, len);
	}

	void WriteVarUint64(uint64_t u) {
		while ((u & ~0x7FULL) != 0) {
			WriteByte(static_cast<uint8_t>((u & 0x7F) | 0x80));
			u >>= 7;
		}
		WriteByte(static_cast<uint8_t>(u & 0x7F));
	}

	void WriteZigzagLong(int64_t v) {
		uint64_t mask = (v < 0) ? ~uint64_t(0) : uint64_t(0);
		uint64_t u = (static_cast<uint64_t>(v) << 1) ^ mask;
		WriteVarUint64(u);
	}

	void WriteZigzagInt(int32_t v) {
		WriteZigzagLong(static_cast<int64_t>(v));
	}

	void WriteBool(bool v) {
		WriteByte(v ? 1 : 0);
	}

	void WriteFloat(float v) {
		uint32_t bits = 0;
		memcpy(&bits, &v, 4);
		WriteRaw(&bits, 4);
	}

	void WriteDouble(double v) {
		uint64_t bits = 0;
		memcpy(&bits, &v, 8);
		WriteRaw(&bits, 8);
	}

	void WriteSizedBytes(const string &s) {
		WriteZigzagLong(static_cast<int64_t>(s.size()));
		WriteRaw(s.data(), s.size());
	}

	string TakeBuffer() {
		return std::move(buf);
	}

private:
	string buf;
};

//===--------------------------------------------------------------------===//
// Compression Codecs (deflate, snappy, zstandard)
//===--------------------------------------------------------------------===//
string DecompressDeflate(const string &compressed) {
	if (compressed.empty()) {
		return string();
	}
	duckdb_miniz::mz_stream stream;
	memset(&stream, 0, sizeof(stream));
	int ret = duckdb_miniz::mz_inflateInit2(&stream, -MZ_DEFAULT_WINDOW_BITS);
	if (ret != duckdb_miniz::MZ_OK) {
		throw IOException("Failed to initialize Avro deflate decoder: %s", duckdb_miniz::mz_error(ret));
	}

	struct InflateGuard {
		duckdb_miniz::mz_stream *s;
		~InflateGuard() {
			duckdb_miniz::mz_inflateEnd(s);
		}
	} guard {&stream};

	stream.next_in = reinterpret_cast<const unsigned char *>(compressed.data());
	stream.avail_in = static_cast<unsigned int>(compressed.size());

	string out;
	out.resize(MaxValue<idx_t>(compressed.size() * 4, 4096));
	idx_t total_out = 0;

	while (true) {
		if (total_out == out.size()) {
			if (out.size() >= MAX_AVRO_BLOCK_BYTES) {
				throw IOException("Avro deflate block exceeds maximum allowed size");
			}
			out.resize(MinValue<idx_t>(out.size() * 2, MAX_AVRO_BLOCK_BYTES));
		}
		stream.next_out = reinterpret_cast<unsigned char *>(&out[total_out]);
		stream.avail_out = static_cast<unsigned int>(out.size() - total_out);

		ret = duckdb_miniz::mz_inflate(&stream, duckdb_miniz::MZ_NO_FLUSH);
		total_out = stream.total_out;
		if (ret == duckdb_miniz::MZ_STREAM_END) {
			break;
		}
		if (ret == duckdb_miniz::MZ_OK || ret == duckdb_miniz::MZ_BUF_ERROR) {
			if (stream.avail_out > 0 && stream.avail_in == 0) {
				break;
			}
			continue;
		}
		throw IOException("Failed to decompress Avro deflate block: %s", duckdb_miniz::mz_error(ret));
	}

	out.resize(total_out);
	return out;
}

string CompressDeflate(const string &raw) {
	if (raw.empty()) {
		return string();
	}
	duckdb_miniz::mz_stream stream;
	memset(&stream, 0, sizeof(stream));
	int ret = duckdb_miniz::mz_deflateInit2(&stream, duckdb_miniz::MZ_DEFAULT_LEVEL, MZ_DEFLATED,
	                                        -MZ_DEFAULT_WINDOW_BITS, 1, 0);
	if (ret != duckdb_miniz::MZ_OK) {
		throw IOException("Failed to initialize Avro deflate encoder: %s", duckdb_miniz::mz_error(ret));
	}

	struct DeflateGuard {
		duckdb_miniz::mz_stream *s;
		~DeflateGuard() {
			duckdb_miniz::mz_deflateEnd(s);
		}
	} guard {&stream};

	auto bound = duckdb_miniz::mz_compressBound(static_cast<duckdb_miniz::mz_ulong>(raw.size())) + 64;
	string out(bound, '\0');
	stream.next_in = reinterpret_cast<const unsigned char *>(raw.data());
	stream.avail_in = static_cast<unsigned int>(raw.size());
	stream.next_out = reinterpret_cast<unsigned char *>(&out[0]);
	stream.avail_out = static_cast<unsigned int>(out.size());

	ret = duckdb_miniz::mz_deflate(&stream, duckdb_miniz::MZ_FINISH);
	if (ret != duckdb_miniz::MZ_STREAM_END) {
		throw IOException("Failed to compress Avro deflate block: %s", duckdb_miniz::mz_error(ret));
	}
	out.resize(stream.total_out);
	return out;
}

string DecompressZstd(const string &compressed) {
	if (compressed.empty()) {
		return string();
	}
	unsigned long long content_size = duckdb_zstd::ZSTD_getFrameContentSize(compressed.data(), compressed.size());
	if (content_size != ZSTD_CONTENTSIZE_ERROR && content_size != ZSTD_CONTENTSIZE_UNKNOWN) {
		if (content_size > MAX_AVRO_BLOCK_BYTES) {
			throw IOException("Avro zstandard block exceeds maximum allowed size");
		}
		string out(static_cast<idx_t>(content_size), '\0');
		size_t res = duckdb_zstd::ZSTD_decompress(&out[0], out.size(), compressed.data(), compressed.size());
		if (duckdb_zstd::ZSTD_isError(res)) {
			throw IOException("Failed to decompress Avro zstandard block: %s", duckdb_zstd::ZSTD_getErrorName(res));
		}
		out.resize(res);
		return out;
	}

	// Streaming decompression fallback for frames without a declared content size.
	auto *dstream = duckdb_zstd::ZSTD_createDStream();
	if (!dstream) {
		throw IOException("Failed to allocate ZSTD decompression stream");
	}
	struct DStreamGuard {
		duckdb_zstd::ZSTD_DStream *s;
		~DStreamGuard() {
			duckdb_zstd::ZSTD_freeDStream(s);
		}
	} guard {dstream};

	duckdb_zstd::ZSTD_inBuffer in_buf = {compressed.data(), compressed.size(), 0};
	string out;
	string chunk(duckdb_zstd::ZSTD_DStreamOutSize(), '\0');
	while (in_buf.pos < in_buf.size) {
		duckdb_zstd::ZSTD_outBuffer out_buf = {&chunk[0], chunk.size(), 0};
		size_t ret = duckdb_zstd::ZSTD_decompressStream(dstream, &out_buf, &in_buf);
		if (duckdb_zstd::ZSTD_isError(ret)) {
			throw IOException("Failed to stream-decompress Avro zstandard block: %s",
			                  duckdb_zstd::ZSTD_getErrorName(ret));
		}
		if (out.size() + out_buf.pos > MAX_AVRO_BLOCK_BYTES) {
			throw IOException("Avro zstandard block exceeds maximum allowed size");
		}
		out.append(chunk.data(), out_buf.pos);
	}
	return out;
}

string CompressZstd(const string &raw) {
	if (raw.empty()) {
		return string();
	}
	size_t bound = duckdb_zstd::ZSTD_compressBound(raw.size());
	string out(bound, '\0');
	size_t res = duckdb_zstd::ZSTD_compress(&out[0], out.size(), raw.data(), raw.size(), 3);
	if (duckdb_zstd::ZSTD_isError(res)) {
		throw IOException("Failed to compress Avro zstandard block: %s", duckdb_zstd::ZSTD_getErrorName(res));
	}
	out.resize(res);
	return out;
}

//! Decodes an Avro snappy block: raw Snappy payload followed by 4-byte big-endian IEEE CRC32.
string DecompressAvroSnappy(const string &compressed) {
	if (compressed.size() < 4) {
		throw IOException("Truncated Avro snappy block (missing 4-byte CRC32 trailer)");
	}
	const uint8_t *src = reinterpret_cast<const uint8_t *>(compressed.data());
	idx_t src_len = compressed.size() - 4;
	uint32_t expected_crc = (static_cast<uint32_t>(src[src_len]) << 24) |
	                        (static_cast<uint32_t>(src[src_len + 1]) << 16) |
	                        (static_cast<uint32_t>(src[src_len + 2]) << 8) | static_cast<uint32_t>(src[src_len + 3]);

	// Read Snappy uncompressed length varint.
	idx_t pos = 0;
	uint64_t uncompressed_len = 0;
	uint32_t shift = 0;
	while (true) {
		if (pos >= src_len || shift > 35) {
			throw IOException("Corrupt Snappy uncompressed length varint in Avro block");
		}
		uint8_t b = src[pos++];
		uncompressed_len |= static_cast<uint64_t>(b & 0x7F) << shift;
		if ((b & 0x80) == 0) {
			break;
		}
		shift += 7;
	}
	if (uncompressed_len > MAX_AVRO_BLOCK_BYTES) {
		throw IOException("Avro snappy block exceeds maximum allowed size");
	}

	string out;
	out.reserve(static_cast<idx_t>(uncompressed_len));

	auto copy_backref = [&](uint32_t offset, uint32_t length) {
		if (offset == 0 || offset > out.size()) {
			throw IOException("Corrupt Snappy back-reference offset %u (output size %llu)", offset, out.size());
		}
		if (out.size() + length > uncompressed_len) {
			throw IOException("Corrupt Snappy stream exceeded declared uncompressed length");
		}
		for (uint32_t i = 0; i < length; i++) {
			char c = out[out.size() - offset];
			out.push_back(c);
		}
	};

	while (pos < src_len) {
		uint8_t tag = src[pos++];
		uint8_t tag_type = tag & 0x03;
		if (tag_type == 0) {
			// Literal
			uint32_t len_code = tag >> 2;
			uint32_t lit_len = 0;
			if (len_code < 60) {
				lit_len = len_code + 1;
			} else {
				uint32_t extra_bytes = len_code - 59;
				if (pos + extra_bytes > src_len) {
					throw IOException("Truncated Snappy literal length");
				}
				for (uint32_t i = 0; i < extra_bytes; i++) {
					lit_len |= static_cast<uint32_t>(src[pos++]) << (8 * i);
				}
				lit_len += 1;
			}
			if (pos + lit_len > src_len || out.size() + lit_len > uncompressed_len) {
				throw IOException("Truncated Snappy literal payload");
			}
			out.append(reinterpret_cast<const char *>(src + pos), lit_len);
			pos += lit_len;
		} else if (tag_type == 1) {
			if (pos >= src_len) {
				throw IOException("Truncated Snappy 1-byte copy offset");
			}
			uint32_t length = ((tag >> 2) & 0x07) + 4;
			uint32_t offset = (static_cast<uint32_t>(tag & 0xE0) << 3) | static_cast<uint32_t>(src[pos++]);
			copy_backref(offset, length);
		} else if (tag_type == 2) {
			if (pos + 2 > src_len) {
				throw IOException("Truncated Snappy 2-byte copy offset");
			}
			uint32_t length = (tag >> 2) + 1;
			uint32_t offset = static_cast<uint32_t>(src[pos]) | (static_cast<uint32_t>(src[pos + 1]) << 8);
			pos += 2;
			copy_backref(offset, length);
		} else {
			if (pos + 4 > src_len) {
				throw IOException("Truncated Snappy 4-byte copy offset");
			}
			uint32_t length = (tag >> 2) + 1;
			uint32_t offset = static_cast<uint32_t>(src[pos]) | (static_cast<uint32_t>(src[pos + 1]) << 8) |
			                  (static_cast<uint32_t>(src[pos + 2]) << 16) | (static_cast<uint32_t>(src[pos + 3]) << 24);
			pos += 4;
			copy_backref(offset, length);
		}
	}

	if (out.size() != uncompressed_len) {
		throw IOException("Snappy decoded size mismatch: got %llu, expected %llu", out.size(), uncompressed_len);
	}
	auto actual_crc = static_cast<uint32_t>(
	    duckdb_miniz::mz_crc32(MZ_CRC32_INIT, reinterpret_cast<const unsigned char *>(out.data()), out.size()));
	if (actual_crc != expected_crc) {
		throw IOException("Avro snappy block CRC32 mismatch");
	}
	return out;
}

//===--------------------------------------------------------------------===//
// Avro JSON Schema Parser
//===--------------------------------------------------------------------===//
bool TryParsePrimitiveTypeName(const string &name, AvroTypeKind &out_kind) {
	if (name == "null") {
		out_kind = AvroTypeKind::NULL_TYPE;
		return true;
	}
	if (name == "boolean") {
		out_kind = AvroTypeKind::BOOLEAN;
		return true;
	}
	if (name == "int") {
		out_kind = AvroTypeKind::INT;
		return true;
	}
	if (name == "long") {
		out_kind = AvroTypeKind::LONG;
		return true;
	}
	if (name == "float") {
		out_kind = AvroTypeKind::FLOAT;
		return true;
	}
	if (name == "double") {
		out_kind = AvroTypeKind::DOUBLE;
		return true;
	}
	if (name == "bytes") {
		out_kind = AvroTypeKind::BYTES;
		return true;
	}
	if (name == "string") {
		out_kind = AvroTypeKind::STRING;
		return true;
	}
	return false;
}

string QualifyAvroName(const string &name, const string &enclosing_ns) {
	if (name.find('.') != string::npos || enclosing_ns.empty()) {
		return name;
	}
	return enclosing_ns + "." + name;
}

shared_ptr<AvroSchema> ParseAvroSchemaNode(yyjson_val *node, const string &enclosing_ns,
                                           unordered_map<string, shared_ptr<AvroSchema>> &named_types) {
	if (!node) {
		throw IOException("Null Avro schema node");
	}
	if (yyjson_is_str(node)) {
		string tname(yyjson_get_str(node), yyjson_get_len(node));
		AvroTypeKind prim;
		if (TryParsePrimitiveTypeName(tname, prim)) {
			auto s = make_shared_ptr<AvroSchema>();
			s->kind = prim;
			return s;
		}
		auto full = QualifyAvroName(tname, enclosing_ns);
		auto it = named_types.find(full);
		if (it != named_types.end()) {
			return it->second;
		}
		it = named_types.find(tname);
		if (it != named_types.end()) {
			return it->second;
		}
		throw IOException("Unresolved Avro named type reference: \"%s\"", tname);
	}
	if (yyjson_is_arr(node)) {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::UNION;
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *elem = nullptr;
		yyjson_arr_foreach(node, idx, max, elem) {
			s->branches.push_back(ParseAvroSchemaNode(elem, enclosing_ns, named_types));
		}
		return s;
	}
	if (!yyjson_is_obj(node)) {
		throw IOException("Invalid Avro schema JSON node type");
	}

	yyjson_val *type_val = yyjson_obj_get(node, "type");
	if (!type_val) {
		throw IOException("Avro schema object missing \"type\" field");
	}
	if (!yyjson_is_str(type_val)) {
		return ParseAvroSchemaNode(type_val, enclosing_ns, named_types);
	}

	string type_name(yyjson_get_str(type_val), yyjson_get_len(type_val));
	string logical_type;
	yyjson_val *lt_val = yyjson_obj_get(node, "logicalType");
	if (lt_val && yyjson_is_str(lt_val)) {
		logical_type.assign(yyjson_get_str(lt_val), yyjson_get_len(lt_val));
	}

	AvroTypeKind prim;
	if (TryParsePrimitiveTypeName(type_name, prim)) {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = prim;
		s->logical_type = std::move(logical_type);
		return s;
	}

	auto register_named = [&](const shared_ptr<AvroSchema> &s, const string &raw_name, const string &ns) {
		if (raw_name.empty()) {
			return;
		}
		string full = QualifyAvroName(raw_name, ns);
		s->name = full;
		named_types[full] = s;
		named_types[raw_name] = s;
	};

	if (type_name == "record") {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::RECORD;
		s->logical_type = std::move(logical_type);

		string rec_name;
		yyjson_val *name_val = yyjson_obj_get(node, "name");
		if (name_val && yyjson_is_str(name_val)) {
			rec_name.assign(yyjson_get_str(name_val), yyjson_get_len(name_val));
		}
		string next_ns = enclosing_ns;
		yyjson_val *ns_val = yyjson_obj_get(node, "namespace");
		if (ns_val && yyjson_is_str(ns_val)) {
			next_ns.assign(yyjson_get_str(ns_val), yyjson_get_len(ns_val));
		} else if (rec_name.find('.') != string::npos) {
			next_ns = rec_name.substr(0, rec_name.rfind('.'));
		}
		register_named(s, rec_name, next_ns);

		yyjson_val *fields_val = yyjson_obj_get(node, "fields");
		if (fields_val && yyjson_is_arr(fields_val)) {
			idx_t idx = 0;
			idx_t max = 0;
			yyjson_val *fval = nullptr;
			yyjson_arr_foreach(fields_val, idx, max, fval) {
				if (!yyjson_is_obj(fval)) {
					continue;
				}
				AvroRecordField f;
				yyjson_val *fn = yyjson_obj_get(fval, "name");
				if (fn && yyjson_is_str(fn)) {
					f.name.assign(yyjson_get_str(fn), yyjson_get_len(fn));
				}
				yyjson_val *fid = yyjson_obj_get(fval, "field-id");
				if (fid && yyjson_is_int(fid)) {
					f.field_id = static_cast<int32_t>(yyjson_get_sint(fid));
				}
				f.schema = ParseAvroSchemaNode(yyjson_obj_get(fval, "type"), next_ns, named_types);
				s->fields.push_back(std::move(f));
			}
		}
		return s;
	}

	if (type_name == "enum") {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::ENUM;
		yyjson_val *name_val = yyjson_obj_get(node, "name");
		string ename = (name_val && yyjson_is_str(name_val))
		                   ? string(yyjson_get_str(name_val), yyjson_get_len(name_val))
		                   : string();
		string ns = enclosing_ns;
		yyjson_val *ns_val = yyjson_obj_get(node, "namespace");
		if (ns_val && yyjson_is_str(ns_val)) {
			ns.assign(yyjson_get_str(ns_val), yyjson_get_len(ns_val));
		}
		register_named(s, ename, ns);

		yyjson_val *syms = yyjson_obj_get(node, "symbols");
		if (syms && yyjson_is_arr(syms)) {
			idx_t idx = 0;
			idx_t max = 0;
			yyjson_val *sym = nullptr;
			yyjson_arr_foreach(syms, idx, max, sym) {
				if (yyjson_is_str(sym)) {
					s->symbols.emplace_back(yyjson_get_str(sym), yyjson_get_len(sym));
				}
			}
		}
		return s;
	}

	if (type_name == "array") {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::ARRAY;
		s->logical_type = std::move(logical_type);
		s->element_schema = ParseAvroSchemaNode(yyjson_obj_get(node, "items"), enclosing_ns, named_types);
		return s;
	}

	if (type_name == "map") {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::MAP;
		s->logical_type = std::move(logical_type);
		s->element_schema = ParseAvroSchemaNode(yyjson_obj_get(node, "values"), enclosing_ns, named_types);
		return s;
	}

	if (type_name == "fixed") {
		auto s = make_shared_ptr<AvroSchema>();
		s->kind = AvroTypeKind::FIXED;
		s->logical_type = std::move(logical_type);
		yyjson_val *sz = yyjson_obj_get(node, "size");
		if (!sz || !yyjson_is_int(sz) || yyjson_get_sint(sz) < 0) {
			throw IOException("Avro fixed schema missing valid \"size\"");
		}
		s->fixed_size = static_cast<idx_t>(yyjson_get_sint(sz));
		yyjson_val *name_val = yyjson_obj_get(node, "name");
		string fname = (name_val && yyjson_is_str(name_val))
		                   ? string(yyjson_get_str(name_val), yyjson_get_len(name_val))
		                   : string();
		string ns = enclosing_ns;
		yyjson_val *ns_val = yyjson_obj_get(node, "namespace");
		if (ns_val && yyjson_is_str(ns_val)) {
			ns.assign(yyjson_get_str(ns_val), yyjson_get_len(ns_val));
		}
		register_named(s, fname, ns);
		return s;
	}

	// Could be a named reference inside {"type": "MyNamedType"}
	auto full = QualifyAvroName(type_name, enclosing_ns);
	auto it = named_types.find(full);
	if (it != named_types.end()) {
		return it->second;
	}
	it = named_types.find(type_name);
	if (it != named_types.end()) {
		return it->second;
	}
	throw IOException("Unsupported Avro schema type: \"%s\"", type_name);
}

//===--------------------------------------------------------------------===//
// Recursive Value Decoder & Encoder
//===--------------------------------------------------------------------===//
AvroValue DecodeValue(AvroBinaryReader &reader, const AvroSchema &schema) {
	switch (schema.kind) {
	case AvroTypeKind::NULL_TYPE:
		return AvroValue::MakeNull();
	case AvroTypeKind::BOOLEAN:
		return AvroValue::MakeBool(reader.ReadBool());
	case AvroTypeKind::INT:
		return AvroValue::MakeInt(reader.ReadZigzagInt());
	case AvroTypeKind::LONG:
		return AvroValue::MakeLong(reader.ReadZigzagLong());
	case AvroTypeKind::FLOAT:
		return AvroValue::MakeFloat(reader.ReadFloat());
	case AvroTypeKind::DOUBLE:
		return AvroValue::MakeDouble(reader.ReadDouble());
	case AvroTypeKind::BYTES:
		return AvroValue::MakeBytes(reader.ReadSizedBytes());
	case AvroTypeKind::STRING:
		return AvroValue::MakeString(reader.ReadSizedBytes());
	case AvroTypeKind::FIXED:
		return AvroValue::MakeFixed(reader.ReadRawString(schema.fixed_size));
	case AvroTypeKind::ENUM: {
		int32_t sym_idx = reader.ReadZigzagInt();
		if (sym_idx < 0 || static_cast<idx_t>(sym_idx) >= schema.symbols.size()) {
			throw IOException("Avro enum symbol index %d out of bounds", sym_idx);
		}
		AvroValue v;
		v.kind = AvroTypeKind::ENUM;
		v.int_val = sym_idx;
		v.str_val = schema.symbols[static_cast<idx_t>(sym_idx)];
		return v;
	}
	case AvroTypeKind::RECORD: {
		AvroValue v;
		v.kind = AvroTypeKind::RECORD;
		v.fields.reserve(schema.fields.size());
		for (auto &field : schema.fields) {
			v.fields.emplace_back(field.name, DecodeValue(reader, *field.schema));
		}
		return v;
	}
	case AvroTypeKind::ARRAY: {
		AvroValue v;
		v.kind = AvroTypeKind::ARRAY;
		while (true) {
			int64_t count = reader.ReadZigzagLong();
			if (count == 0) {
				break;
			}
			if (count < 0) {
				if (count == NumericLimits<int64_t>::Minimum()) {
					throw IOException("Corrupt Avro array block count");
				}
				count = -count;
				int64_t block_bytes = reader.ReadZigzagLong();
				if (block_bytes < 0 || static_cast<uint64_t>(block_bytes) > reader.Remaining()) {
					throw IOException("Corrupt Avro array block byte size");
				}
			}
			if (static_cast<uint64_t>(count) > MAX_AVRO_BLOCK_BYTES ||
			    static_cast<uint64_t>(count) > reader.Remaining() + 1) {
				if (reader.Eof() || static_cast<uint64_t>(count) > MAX_AVRO_BLOCK_BYTES) {
					throw IOException("Corrupt Avro array element count %lld", count);
				}
			}
			for (int64_t i = 0; i < count; i++) {
				v.array_val.push_back(DecodeValue(reader, *schema.element_schema));
			}
		}
		return v;
	}
	case AvroTypeKind::MAP: {
		AvroValue v;
		v.kind = AvroTypeKind::MAP;
		while (true) {
			int64_t count = reader.ReadZigzagLong();
			if (count == 0) {
				break;
			}
			if (count < 0) {
				if (count == NumericLimits<int64_t>::Minimum()) {
					throw IOException("Corrupt Avro map block count");
				}
				count = -count;
				int64_t block_bytes = reader.ReadZigzagLong();
				if (block_bytes < 0 || static_cast<uint64_t>(block_bytes) > reader.Remaining()) {
					throw IOException("Corrupt Avro map block byte size");
				}
			}
			if (static_cast<uint64_t>(count) > reader.Remaining()) {
				throw IOException("Corrupt Avro map entry count %lld exceeds remaining buffer", count);
			}
			for (int64_t i = 0; i < count; i++) {
				string key = reader.ReadSizedBytes();
				auto val = DecodeValue(reader, *schema.element_schema);
				v.fields.emplace_back(std::move(key), std::move(val));
			}
		}
		return v;
	}
	case AvroTypeKind::UNION: {
		int64_t branch_idx = reader.ReadZigzagLong();
		if (branch_idx < 0 || static_cast<idx_t>(branch_idx) >= schema.branches.size()) {
			throw IOException("Avro union branch index %lld out of bounds", branch_idx);
		}
		return DecodeValue(reader, *schema.branches[static_cast<idx_t>(branch_idx)]);
	}
	default:
		throw IOException("Unsupported Avro schema kind %d", static_cast<int32_t>(schema.kind));
	}
}

idx_t MinEncodedRecordBytes(const AvroSchema &schema, idx_t depth = 0) {
	if (depth > 64) {
		return 0;
	}
	switch (schema.kind) {
	case AvroTypeKind::NULL_TYPE:
		return 0;
	case AvroTypeKind::BOOLEAN:
	case AvroTypeKind::INT:
	case AvroTypeKind::LONG:
	case AvroTypeKind::BYTES:
	case AvroTypeKind::STRING:
	case AvroTypeKind::ENUM:
	case AvroTypeKind::ARRAY:
	case AvroTypeKind::MAP:
		return 1;
	case AvroTypeKind::FLOAT:
		return 4;
	case AvroTypeKind::DOUBLE:
		return 8;
	case AvroTypeKind::FIXED:
		return schema.fixed_size;
	case AvroTypeKind::UNION:
		return schema.branches.empty() ? 0 : 1;
	case AvroTypeKind::RECORD: {
		idx_t total = 0;
		for (auto &f : schema.fields) {
			if (f.schema) {
				total += MinEncodedRecordBytes(*f.schema, depth + 1);
			}
		}
		return total;
	}
	default:
		return 0;
	}
}

bool MatchesBranchKind(const AvroValue &val, const AvroSchema &branch) {
	if (val.kind == branch.kind) {
		return true;
	}
	// Allow INT <-> LONG and BYTES <-> FIXED convenience when constructing values programmatically.
	if ((val.kind == AvroTypeKind::INT || val.kind == AvroTypeKind::LONG) &&
	    (branch.kind == AvroTypeKind::INT || branch.kind == AvroTypeKind::LONG)) {
		return true;
	}
	if ((val.kind == AvroTypeKind::BYTES || val.kind == AvroTypeKind::FIXED) &&
	    (branch.kind == AvroTypeKind::BYTES || branch.kind == AvroTypeKind::FIXED)) {
		return true;
	}
	return false;
}

void EncodeValue(AvroBinaryWriter &writer, const AvroSchema &schema, const AvroValue &val) {
	switch (schema.kind) {
	case AvroTypeKind::NULL_TYPE:
		return;
	case AvroTypeKind::BOOLEAN:
		writer.WriteBool(val.bool_val);
		return;
	case AvroTypeKind::INT:
		writer.WriteZigzagInt(static_cast<int32_t>(val.int_val));
		return;
	case AvroTypeKind::LONG:
		writer.WriteZigzagLong(val.int_val);
		return;
	case AvroTypeKind::FLOAT:
		writer.WriteFloat(static_cast<float>(val.float_val));
		return;
	case AvroTypeKind::DOUBLE:
		writer.WriteDouble(val.float_val);
		return;
	case AvroTypeKind::BYTES:
	case AvroTypeKind::STRING:
		writer.WriteSizedBytes(val.str_val);
		return;
	case AvroTypeKind::FIXED:
		if (val.str_val.size() != schema.fixed_size) {
			throw InvalidInputException("Avro fixed field \"%s\" expects %llu bytes, got %llu", schema.name,
			                            schema.fixed_size, val.str_val.size());
		}
		writer.WriteRaw(val.str_val.data(), schema.fixed_size);
		return;
	case AvroTypeKind::ENUM:
		writer.WriteZigzagInt(static_cast<int32_t>(val.int_val));
		return;
	case AvroTypeKind::RECORD: {
		for (auto &field : schema.fields) {
			auto fv = val.FindField(field.name);
			if (fv) {
				EncodeValue(writer, *field.schema, *fv);
			} else if (field.schema->kind == AvroTypeKind::UNION) {
				EncodeValue(writer, *field.schema, AvroValue::MakeNull());
			} else {
				throw InvalidInputException("Missing required Avro record field \"%s\"", field.name);
			}
		}
		return;
	}
	case AvroTypeKind::ARRAY: {
		if (!val.array_val.empty()) {
			writer.WriteZigzagLong(static_cast<int64_t>(val.array_val.size()));
			for (auto &elem : val.array_val) {
				EncodeValue(writer, *schema.element_schema, elem);
			}
		}
		writer.WriteZigzagLong(0);
		return;
	}
	case AvroTypeKind::MAP: {
		if (!val.fields.empty()) {
			writer.WriteZigzagLong(static_cast<int64_t>(val.fields.size()));
			for (auto &kv : val.fields) {
				writer.WriteSizedBytes(kv.first);
				EncodeValue(writer, *schema.element_schema, kv.second);
			}
		}
		writer.WriteZigzagLong(0);
		return;
	}
	case AvroTypeKind::UNION: {
		for (idx_t i = 0; i < schema.branches.size(); i++) {
			if (MatchesBranchKind(val, *schema.branches[i])) {
				writer.WriteZigzagLong(static_cast<int64_t>(i));
				EncodeValue(writer, *schema.branches[i], val);
				return;
			}
		}
		throw InvalidInputException("Avro value kind %d does not match any union branch",
		                            static_cast<int32_t>(val.kind));
	}
	default:
		throw InvalidInputException("Unsupported Avro schema kind %d for encoding", static_cast<int32_t>(schema.kind));
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// AvroSchema & AvroValue Helpers
//===--------------------------------------------------------------------===//
shared_ptr<AvroSchema> AvroSchema::ParseJson(const string &schema_json) {
	yyjson_doc *doc = yyjson_read(schema_json.data(), schema_json.size(), 0);
	if (!doc) {
		throw IOException("Failed to parse Avro schema JSON");
	}
	struct DocGuard {
		yyjson_doc *d;
		~DocGuard() {
			yyjson_doc_free(d);
		}
	} guard {doc};

	unordered_map<string, shared_ptr<AvroSchema>> named_types;
	return ParseAvroSchemaNode(yyjson_doc_get_root(doc), "", named_types);
}

AvroValue AvroValue::MakeNull() {
	AvroValue v;
	v.kind = AvroTypeKind::NULL_TYPE;
	return v;
}

AvroValue AvroValue::MakeBool(bool b) {
	AvroValue v;
	v.kind = AvroTypeKind::BOOLEAN;
	v.bool_val = b;
	return v;
}

AvroValue AvroValue::MakeInt(int32_t x) {
	AvroValue v;
	v.kind = AvroTypeKind::INT;
	v.int_val = x;
	return v;
}

AvroValue AvroValue::MakeLong(int64_t x) {
	AvroValue v;
	v.kind = AvroTypeKind::LONG;
	v.int_val = x;
	return v;
}

AvroValue AvroValue::MakeFloat(float x) {
	AvroValue v;
	v.kind = AvroTypeKind::FLOAT;
	v.float_val = x;
	return v;
}

AvroValue AvroValue::MakeDouble(double x) {
	AvroValue v;
	v.kind = AvroTypeKind::DOUBLE;
	v.float_val = x;
	return v;
}

AvroValue AvroValue::MakeBytes(string s) {
	AvroValue v;
	v.kind = AvroTypeKind::BYTES;
	v.str_val = std::move(s);
	return v;
}

AvroValue AvroValue::MakeString(string s) {
	AvroValue v;
	v.kind = AvroTypeKind::STRING;
	v.str_val = std::move(s);
	return v;
}

AvroValue AvroValue::MakeFixed(string s) {
	AvroValue v;
	v.kind = AvroTypeKind::FIXED;
	v.str_val = std::move(s);
	return v;
}

AvroValue AvroValue::MakeArray(vector<AvroValue> items) {
	AvroValue v;
	v.kind = AvroTypeKind::ARRAY;
	v.array_val = std::move(items);
	return v;
}

AvroValue AvroValue::MakeMap(vector<pair<string, AvroValue>> entries) {
	AvroValue v;
	v.kind = AvroTypeKind::MAP;
	v.fields = std::move(entries);
	return v;
}

AvroValue AvroValue::MakeRecord(vector<pair<string, AvroValue>> field_vals) {
	AvroValue v;
	v.kind = AvroTypeKind::RECORD;
	v.fields = std::move(field_vals);
	return v;
}

optional_ptr<const AvroValue> AvroValue::FindField(const string &field_name) const {
	for (auto &kv : fields) {
		if (kv.first == field_name) {
			return &kv.second;
		}
	}
	return nullptr;
}

bool AvroValue::TryGetInt(const string &field_name, int64_t &out) const {
	auto fv = FindField(field_name);
	if (!fv || fv->IsNull()) {
		return false;
	}
	if (fv->kind == AvroTypeKind::INT || fv->kind == AvroTypeKind::LONG || fv->kind == AvroTypeKind::ENUM) {
		out = fv->int_val;
		return true;
	}
	return false;
}

bool AvroValue::TryGetString(const string &field_name, string &out) const {
	auto fv = FindField(field_name);
	if (!fv || fv->IsNull()) {
		return false;
	}
	if (fv->kind == AvroTypeKind::STRING || fv->kind == AvroTypeKind::ENUM) {
		out = fv->str_val;
		return true;
	}
	return false;
}

bool AvroValue::TryGetBytes(const string &field_name, string &out) const {
	auto fv = FindField(field_name);
	if (!fv || fv->IsNull()) {
		return false;
	}
	if (fv->kind == AvroTypeKind::BYTES || fv->kind == AvroTypeKind::FIXED || fv->kind == AvroTypeKind::STRING) {
		out = fv->str_val;
		return true;
	}
	return false;
}

bool AvroValue::TryGetBool(const string &field_name, bool &out) const {
	auto fv = FindField(field_name);
	if (!fv || fv->IsNull() || fv->kind != AvroTypeKind::BOOLEAN) {
		return false;
	}
	out = fv->bool_val;
	return true;
}

//===--------------------------------------------------------------------===//
// AvroOcfCodec
//===--------------------------------------------------------------------===//
AvroOcfFile AvroOcfCodec::ReadBuffer(const string &buffer) {
	if (buffer.size() < 4 + AVRO_SYNC_SIZE) {
		throw IOException("Avro OCF file too short (%llu bytes)", buffer.size());
	}
	AvroBinaryReader reader(reinterpret_cast<const uint8_t *>(buffer.data()), buffer.size());

	uint8_t magic[4];
	reader.ReadBytes(magic, 4);
	if (memcmp(magic, AVRO_OCF_MAGIC, 4) != 0) {
		throw IOException("Invalid Avro OCF magic header (expected Obj\\x01)");
	}

	AvroOcfFile result;
	// Header metadata is an Avro map<bytes>.
	while (true) {
		int64_t count = reader.ReadZigzagLong();
		if (count == 0) {
			break;
		}
		if (count < 0) {
			if (count == NumericLimits<int64_t>::Minimum()) {
				throw IOException("Corrupt Avro OCF metadata block count");
			}
			count = -count;
			int64_t block_size = reader.ReadZigzagLong();
			if (block_size < 0 || static_cast<uint64_t>(block_size) > reader.Remaining()) {
				throw IOException("Corrupt Avro OCF metadata block byte size");
			}
		}
		if (static_cast<uint64_t>(count) > reader.Remaining() / 2) {
			throw IOException("Corrupt Avro OCF metadata entry count %lld exceeds remaining buffer", count);
		}
		for (int64_t i = 0; i < count; i++) {
			string key = reader.ReadSizedBytes();
			string val = reader.ReadSizedBytes();
			result.metadata[std::move(key)] = std::move(val);
		}
	}

	auto schema_it = result.metadata.find("avro.schema");
	if (schema_it == result.metadata.end() || schema_it->second.empty()) {
		throw IOException("Avro OCF header missing \"avro.schema\" metadata");
	}
	result.schema_json = schema_it->second;
	result.schema = AvroSchema::ParseJson(result.schema_json);
	idx_t min_rec_bytes = MinEncodedRecordBytes(*result.schema);

	auto codec_it = result.metadata.find("avro.codec");
	if (codec_it != result.metadata.end() && !codec_it->second.empty()) {
		result.codec = codec_it->second;
	} else {
		result.codec = "null";
	}

	uint8_t header_sync[AVRO_SYNC_SIZE];
	reader.ReadBytes(header_sync, AVRO_SYNC_SIZE);

	while (!reader.Eof()) {
		int64_t obj_count = reader.ReadZigzagLong();
		int64_t block_bytes = reader.ReadZigzagLong();
		if (obj_count < 0 || block_bytes < 0 || static_cast<uint64_t>(block_bytes) > MAX_AVRO_BLOCK_BYTES ||
		    static_cast<uint64_t>(block_bytes) > reader.Remaining()) {
			throw IOException("Corrupt Avro OCF block header (objects=%lld, bytes=%lld)", obj_count, block_bytes);
		}
		string compressed = reader.ReadRawString(static_cast<idx_t>(block_bytes));

		uint8_t block_sync[AVRO_SYNC_SIZE];
		reader.ReadBytes(block_sync, AVRO_SYNC_SIZE);
		if (memcmp(header_sync, block_sync, AVRO_SYNC_SIZE) != 0) {
			throw IOException("Avro OCF block sync marker mismatch");
		}

		string raw_block;
		if (result.codec == "null") {
			raw_block = std::move(compressed);
		} else if (result.codec == "deflate") {
			raw_block = DecompressDeflate(compressed);
		} else if (result.codec == "zstandard") {
			raw_block = DecompressZstd(compressed);
		} else if (result.codec == "snappy") {
			raw_block = DecompressAvroSnappy(compressed);
		} else {
			throw NotImplementedException("Unsupported Avro OCF codec: \"%s\"", result.codec);
		}

		AvroBinaryReader block_reader(reinterpret_cast<const uint8_t *>(raw_block.data()), raw_block.size());
		if (min_rec_bytes > 0) {
			if (static_cast<uint64_t>(obj_count) > block_reader.Remaining() / min_rec_bytes) {
				throw IOException(
				    "Corrupt Avro OCF block: object count %lld exceeds decoded block capacity (%llu bytes)", obj_count,
				    block_reader.Remaining());
			}
		} else if (static_cast<uint64_t>(obj_count) > MAX_AVRO_BLOCK_BYTES) {
			throw IOException("Corrupt Avro OCF block: object count %lld exceeds maximum allowed limit", obj_count);
		}
		for (int64_t i = 0; i < obj_count; i++) {
			if (min_rec_bytes > 0 && block_reader.Remaining() < min_rec_bytes) {
				throw IOException("Truncated Avro OCF block at record %lld of %lld", i, obj_count);
			}
			result.records.push_back(DecodeValue(block_reader, *result.schema));
		}
	}

	return result;
}

AvroOcfFile AvroOcfCodec::ReadFile(const string &path, optional_ptr<ClientContext> context) {
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = [&]() -> FileSystem & {
		if (context) {
			return FileSystem::GetFileSystem(*context);
		}
		fallback_local = FileSystem::CreateLocal();
		return *fallback_local;
	}();
	auto handle = fs.OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t file_size = fs.GetFileSize(*handle);
	if (file_size < 0) {
		throw IOException("Failed to determine size of Avro file \"%s\"", path);
	}
	string buf(static_cast<idx_t>(file_size), '\0');
	if (file_size > 0) {
		fs.Read(*handle, &buf[0], file_size, 0);
	}
	return ReadBuffer(buf);
}

string AvroOcfCodec::WriteBuffer(const string &schema_json, const vector<AvroValue> &records,
                                 const unordered_map<string, string> &extra_metadata, const string &codec) {
	auto schema = AvroSchema::ParseJson(schema_json);

	if (codec != "null" && codec != "deflate" && codec != "zstandard") {
		throw InvalidInputException("Unsupported Avro OCF write codec: \"%s\"", codec);
	}

	AvroBinaryWriter writer;
	writer.WriteRaw(AVRO_OCF_MAGIC, 4);

	unordered_map<string, string> meta = extra_metadata;
	meta["avro.schema"] = schema_json;
	meta["avro.codec"] = codec;

	writer.WriteZigzagLong(static_cast<int64_t>(meta.size()));
	for (auto &kv : meta) {
		writer.WriteSizedBytes(kv.first);
		writer.WriteSizedBytes(kv.second);
	}
	writer.WriteZigzagLong(0);

	uint8_t sync[AVRO_SYNC_SIZE];
	RandomEngine rng;
	rng.RandomData(sync, AVRO_SYNC_SIZE);
	writer.WriteRaw(sync, AVRO_SYNC_SIZE);

	if (!records.empty()) {
		AvroBinaryWriter block_writer;
		for (auto &rec : records) {
			EncodeValue(block_writer, *schema, rec);
		}
		string raw_block = block_writer.TakeBuffer();
		string payload;
		if (codec == "null") {
			payload = std::move(raw_block);
		} else if (codec == "deflate") {
			payload = CompressDeflate(raw_block);
		} else {
			payload = CompressZstd(raw_block);
		}

		writer.WriteZigzagLong(static_cast<int64_t>(records.size()));
		writer.WriteZigzagLong(static_cast<int64_t>(payload.size()));
		writer.WriteRaw(payload.data(), payload.size());
		writer.WriteRaw(sync, AVRO_SYNC_SIZE);
	}

	return writer.TakeBuffer();
}

void AvroOcfCodec::WriteFile(const string &path, const string &schema_json, const vector<AvroValue> &records,
                             const unordered_map<string, string> &extra_metadata, const string &codec,
                             optional_ptr<ClientContext> context) {
	string bytes = WriteBuffer(schema_json, records, extra_metadata, codec);
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = [&]() -> FileSystem & {
		if (context) {
			return FileSystem::GetFileSystem(*context);
		}
		fallback_local = FileSystem::CreateLocal();
		return *fallback_local;
	}();
	RandomEngine rng;
	uint64_t suffix = 0;
	rng.RandomData(reinterpret_cast<uint8_t *>(&suffix), sizeof(suffix));
	string tmp_path = StringUtil::Format("%s.%llx.tmp", path, suffix);
	{
		auto handle =
		    fs.OpenFile(tmp_path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
		idx_t written = 0;
		while (written < bytes.size()) {
			int64_t n = fs.Write(*handle, &bytes[written], static_cast<int64_t>(bytes.size() - written));
			if (n <= 0) {
				throw IOException("Failed to write Avro OCF file \"%s\"", tmp_path);
			}
			written += static_cast<idx_t>(n);
		}
		handle->Sync();
	}
	fs.MoveFile(tmp_path, path);
}

} // namespace duckdb
