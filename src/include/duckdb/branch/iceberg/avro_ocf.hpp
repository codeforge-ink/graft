//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/iceberg/avro_ocf.hpp
//
// Minimal zero-dependency Apache Avro 1.11 Object Container File (OCF)
// reader and writer for Iceberg Manifest Lists and Manifest Files.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;

enum class AvroTypeKind : uint8_t {
	NULL_TYPE = 0,
	BOOLEAN,
	INT,
	LONG,
	FLOAT,
	DOUBLE,
	BYTES,
	STRING,
	RECORD,
	ENUM,
	ARRAY,
	MAP,
	UNION,
	FIXED
};

struct AvroSchema;

struct AvroRecordField {
	string name;
	shared_ptr<AvroSchema> schema;
	int32_t field_id = -1;
};

struct AvroSchema {
	AvroTypeKind kind = AvroTypeKind::NULL_TYPE;
	string name;
	string logical_type;
	idx_t fixed_size = 0;

	// RECORD
	vector<AvroRecordField> fields;
	// ENUM
	vector<string> symbols;
	// ARRAY / MAP
	shared_ptr<AvroSchema> element_schema;
	// UNION
	vector<shared_ptr<AvroSchema>> branches;

	static shared_ptr<AvroSchema> ParseJson(const string &schema_json);
};

struct AvroValue {
	AvroTypeKind kind = AvroTypeKind::NULL_TYPE;
	bool bool_val = false;
	int64_t int_val = 0;
	double float_val = 0.0;
	string str_val;
	vector<AvroValue> array_val;
	vector<pair<string, AvroValue>> fields; // Used by RECORD and MAP

	static AvroValue MakeNull();
	static AvroValue MakeBool(bool v);
	static AvroValue MakeInt(int32_t v);
	static AvroValue MakeLong(int64_t v);
	static AvroValue MakeFloat(float v);
	static AvroValue MakeDouble(double v);
	static AvroValue MakeBytes(string v);
	static AvroValue MakeString(string v);
	static AvroValue MakeFixed(string v);
	static AvroValue MakeArray(vector<AvroValue> items = {});
	static AvroValue MakeMap(vector<pair<string, AvroValue>> entries = {});
	static AvroValue MakeRecord(vector<pair<string, AvroValue>> field_vals = {});

	bool IsNull() const {
		return kind == AvroTypeKind::NULL_TYPE;
	}
	optional_ptr<const AvroValue> FindField(const string &field_name) const;
	bool TryGetInt(const string &field_name, int64_t &out) const;
	bool TryGetString(const string &field_name, string &out) const;
	bool TryGetBytes(const string &field_name, string &out) const;
	bool TryGetBool(const string &field_name, bool &out) const;
};

struct AvroOcfFile {
	string schema_json;
	string codec = "null";
	unordered_map<string, string> metadata;
	shared_ptr<AvroSchema> schema;
	vector<AvroValue> records;
};

struct AvroOcfCodec {
	//! Reads and decodes all records from an Avro Object Container File buffer.
	static AvroOcfFile ReadBuffer(const string &buffer);

	//! Reads and decodes all records from an Avro Object Container File on disk or DuckDB FileSystem.
	static AvroOcfFile ReadFile(const string &path, optional_ptr<ClientContext> context = nullptr);

	//! Encodes records into a complete Avro OCF byte buffer (supported codecs: "null", "deflate", "zstandard").
	static string WriteBuffer(const string &schema_json, const vector<AvroValue> &records,
	                          const unordered_map<string, string> &extra_metadata = {},
	                          const string &codec = "deflate");

	//! Writes an Avro OCF file atomically via DuckDB FileSystem.
	static void WriteFile(const string &path, const string &schema_json, const vector<AvroValue> &records,
	                      const unordered_map<string, string> &extra_metadata = {}, const string &codec = "deflate",
	                      optional_ptr<ClientContext> context = nullptr);
};

} // namespace duckdb
