#include "duckdb/branch/iceberg/iceberg_metadata.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/avro_ocf.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstring>

namespace duckdb {

using namespace duckdb_yyjson;

namespace {

struct IcebergAtomicCacheCounters {
	std::atomic<idx_t> metadata_hits {0};
	std::atomic<idx_t> metadata_misses {0};
	std::atomic<idx_t> manifest_list_hits {0};
	std::atomic<idx_t> manifest_list_misses {0};
	std::atomic<idx_t> manifest_hits {0};
	std::atomic<idx_t> manifest_misses {0};
	std::atomic<idx_t> parquet_schema_hits {0};
	std::atomic<idx_t> parquet_schema_misses {0};
	std::atomic<idx_t> snapshot_data_hits {0};
	std::atomic<idx_t> snapshot_data_misses {0};
	std::atomic<idx_t> merged_parquet_batches {0};
};

IcebergAtomicCacheCounters g_iceberg_cache_counters;

string CanonicalizeIcebergMetaPathKey(const string &path) {
	string s = path;
	StringUtil::Trim(s);
	if (StringUtil::StartsWith(StringUtil::Lower(s), "file://")) {
		s = s.substr(7);
		if (StringUtil::StartsWith(StringUtil::Lower(s), "localhost/")) {
			s = s.substr(9);
		}
	}
	if (s.size() >= 3 && s[0] == '/' && ((s[1] >= 'a' && s[1] <= 'z') || (s[1] >= 'A' && s[1] <= 'Z')) && s[2] == ':') {
		s = s.substr(1);
	}
	for (auto &ch : s) {
		if (ch == '\\') {
			ch = '/';
		}
	}
	while (s.size() > 1 && s.back() == '/') {
		if (s.size() == 3 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':') {
			break;
		}
		s.pop_back();
	}
#ifdef _WIN32
	s = StringUtil::Lower(s);
#endif
	return s;
}

bool TryStatIcebergFile(const string &path, int64_t &out_size, timestamp_t &out_mtime,
                        optional_ptr<ClientContext> context) {
	try {
		unique_ptr<FileSystem> fallback_local;
		FileSystem &fs = [&]() -> FileSystem & {
			if (context) {
				return FileSystem::GetFileSystem(*context);
			}
			fallback_local = FileSystem::CreateLocal();
			return *fallback_local;
		}();
		auto meta = fs.GetStatsIfExists(OpenFileInfo(path));
		if (!meta || meta->file_size < 0) {
			return false;
		}
		out_size = meta->file_size;
		out_mtime = meta->last_modification_time;
		return true;
	} catch (...) {
		return false;
	}
}

class IcebergMetadataCacheEntry final : public ObjectCacheEntry {
public:
	IcebergTableMetadata metadata;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "iceberg_meta";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 4096 + metadata.schemas.size() * 1024 + metadata.snapshots.size() * 256;
	}
};

class IcebergManifestListCacheEntry final : public ObjectCacheEntry {
public:
	vector<IcebergManifestListEntry> entries;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "iceberg_mlist";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 512 + entries.size() * 256;
	}
};

class IcebergManifestFileCacheEntry final : public ObjectCacheEntry {
public:
	vector<IcebergManifestEntry> entries;
	int64_t file_size = -1;
	timestamp_t last_modified = timestamp_t::ninfinity();

	static string ObjectType() {
		return "iceberg_mfile";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return 512 + entries.size() * 512;
	}
};

int32_t MaxFieldIdInField(const IcebergField &f) {
	int32_t m = f.id;
	for (auto &child : f.struct_fields) {
		m = MaxValue<int32_t>(m, MaxFieldIdInField(child));
	}
	if (f.list_element) {
		m = MaxValue<int32_t>(m, f.element_id);
		m = MaxValue<int32_t>(m, MaxFieldIdInField(*f.list_element));
	}
	if (f.map_key) {
		m = MaxValue<int32_t>(m, f.key_id);
		m = MaxValue<int32_t>(m, MaxFieldIdInField(*f.map_key));
	}
	if (f.map_value) {
		m = MaxValue<int32_t>(m, f.value_id);
		m = MaxValue<int32_t>(m, MaxFieldIdInField(*f.map_value));
	}
	return m;
}

string BuildFieldIdExprSql(const IcebergField &f) {
	if (f.iceberg_type == "struct") {
		vector<string> parts;
		parts.push_back(StringUtil::Format("'__duckdb_field_id': %d", f.id));
		for (auto &child : f.struct_fields) {
			parts.push_back(
			    StringUtil::Format("'%s': %s", StringUtil::Replace(child.name, "'", "''"), BuildFieldIdExprSql(child)));
		}
		return "{" + StringUtil::Join(parts, ", ") + "}";
	}
	if (f.iceberg_type == "list" && f.list_element) {
		return StringUtil::Format("{'__duckdb_field_id': %d, 'element': %s}", f.id,
		                          BuildFieldIdExprSql(*f.list_element));
	}
	if (f.iceberg_type == "map" && f.map_key && f.map_value) {
		return StringUtil::Format("{'__duckdb_field_id': %d, 'key': %s, 'value': %s}", f.id,
		                          BuildFieldIdExprSql(*f.map_key), BuildFieldIdExprSql(*f.map_value));
	}
	return to_string(f.id);
}

//===--------------------------------------------------------------------===//
// JSON Helpers (yyjson)
//===--------------------------------------------------------------------===//
string GetJsonString(yyjson_val *obj, const char *key, const string &def = "") {
	yyjson_val *v = yyjson_obj_get(obj, key);
	if (v && yyjson_is_str(v)) {
		return string(yyjson_get_str(v), yyjson_get_len(v));
	}
	return def;
}

int64_t GetJsonInt64(yyjson_val *obj, const char *key, int64_t def = 0) {
	yyjson_val *v = yyjson_obj_get(obj, key);
	if (v && yyjson_is_int(v)) {
		return yyjson_get_sint(v);
	}
	return def;
}

bool GetJsonBool(yyjson_val *obj, const char *key, bool def = false) {
	yyjson_val *v = yyjson_obj_get(obj, key);
	if (v && yyjson_is_bool(v)) {
		return yyjson_get_bool(v);
	}
	return def;
}

IcebergField ParseIcebergFieldJson(yyjson_val *fobj);

void ParseIcebergTypeNode(yyjson_val *type_node, IcebergField &out) {
	if (!type_node) {
		throw IOException("Iceberg schema field \"%s\" missing \"type\"", out.name);
	}
	if (yyjson_is_str(type_node)) {
		out.iceberg_type = StringUtil::Lower(string(yyjson_get_str(type_node), yyjson_get_len(type_node)));
		out.duck_type = IcebergMetadataCodec::IcebergPrimitiveToDuckType(out.iceberg_type);
		return;
	}
	if (!yyjson_is_obj(type_node)) {
		throw IOException("Invalid Iceberg type JSON for field \"%s\"", out.name);
	}
	string kind = StringUtil::Lower(GetJsonString(type_node, "type"));
	if (kind == "struct") {
		out.iceberg_type = "struct";
		child_list_t<LogicalType> children;
		yyjson_val *fields = yyjson_obj_get(type_node, "fields");
		if (fields && yyjson_is_arr(fields)) {
			idx_t idx = 0;
			idx_t max = 0;
			yyjson_val *child = nullptr;
			yyjson_arr_foreach(fields, idx, max, child) {
				auto cf = ParseIcebergFieldJson(child);
				children.emplace_back(cf.name, cf.duck_type);
				out.struct_fields.push_back(std::move(cf));
			}
		}
		out.duck_type = LogicalType::STRUCT(std::move(children));
		return;
	}
	if (kind == "list") {
		out.iceberg_type = "list";
		out.element_id = static_cast<int32_t>(GetJsonInt64(type_node, "element-id", 0));
		out.element_required = GetJsonBool(type_node, "element-required", false);
		auto elem = make_shared_ptr<IcebergField>();
		elem->id = out.element_id;
		elem->name = "element";
		elem->required = out.element_required;
		ParseIcebergTypeNode(yyjson_obj_get(type_node, "element"), *elem);
		out.duck_type = LogicalType::LIST(elem->duck_type);
		out.list_element = std::move(elem);
		return;
	}
	if (kind == "map") {
		out.iceberg_type = "map";
		out.key_id = static_cast<int32_t>(GetJsonInt64(type_node, "key-id", 0));
		out.value_id = static_cast<int32_t>(GetJsonInt64(type_node, "value-id", 0));
		out.value_required = GetJsonBool(type_node, "value-required", false);

		auto key_f = make_shared_ptr<IcebergField>();
		key_f->id = out.key_id;
		key_f->name = "key";
		key_f->required = true;
		ParseIcebergTypeNode(yyjson_obj_get(type_node, "key"), *key_f);

		auto val_f = make_shared_ptr<IcebergField>();
		val_f->id = out.value_id;
		val_f->name = "value";
		val_f->required = out.value_required;
		ParseIcebergTypeNode(yyjson_obj_get(type_node, "value"), *val_f);

		out.duck_type = LogicalType::MAP(key_f->duck_type, val_f->duck_type);
		out.map_key = std::move(key_f);
		out.map_value = std::move(val_f);
		return;
	}
	throw IOException("Unsupported Iceberg complex type \"%s\" for field \"%s\"", kind, out.name);
}

IcebergField ParseIcebergFieldJson(yyjson_val *fobj) {
	if (!fobj || !yyjson_is_obj(fobj)) {
		throw IOException("Invalid Iceberg schema field object");
	}
	IcebergField f;
	f.id = static_cast<int32_t>(GetJsonInt64(fobj, "id", 0));
	f.name = GetJsonString(fobj, "name");
	f.required = GetJsonBool(fobj, "required", false);
	ParseIcebergTypeNode(yyjson_obj_get(fobj, "type"), f);
	return f;
}

IcebergSchema ParseIcebergSchemaObj(yyjson_val *sobj) {
	if (!sobj || !yyjson_is_obj(sobj)) {
		throw IOException("Invalid Iceberg schema JSON object");
	}
	IcebergSchema s;
	s.schema_id = static_cast<int32_t>(GetJsonInt64(sobj, "schema-id", 0));
	yyjson_val *id_fields = yyjson_obj_get(sobj, "identifier-field-ids");
	if (id_fields && yyjson_is_arr(id_fields)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *v = nullptr;
		yyjson_arr_foreach(id_fields, idx, max, v) {
			if (yyjson_is_int(v)) {
				s.identifier_field_ids.push_back(static_cast<int32_t>(yyjson_get_sint(v)));
			}
		}
	}
	yyjson_val *fields = yyjson_obj_get(sobj, "fields");
	if (fields && yyjson_is_arr(fields)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *f = nullptr;
		yyjson_arr_foreach(fields, idx, max, f) {
			s.fields.push_back(ParseIcebergFieldJson(f));
		}
	}
	return s;
}

yyjson_mut_val *SerializeIcebergTypeMut(yyjson_mut_doc *doc, const IcebergField &f);

yyjson_mut_val *SerializeIcebergFieldMut(yyjson_mut_doc *doc, const IcebergField &f) {
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	yyjson_mut_obj_add_sint(doc, obj, "id", f.id);
	yyjson_mut_obj_add_strcpy(doc, obj, "name", f.name.c_str());
	yyjson_mut_obj_add_bool(doc, obj, "required", f.required);
	yyjson_mut_obj_add_val(doc, obj, "type", SerializeIcebergTypeMut(doc, f));
	return obj;
}

yyjson_mut_val *SerializeIcebergTypeMut(yyjson_mut_doc *doc, const IcebergField &f) {
	if (f.iceberg_type == "struct") {
		yyjson_mut_val *obj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, obj, "type", "struct");
		yyjson_mut_val *arr = yyjson_mut_arr(doc);
		for (auto &child : f.struct_fields) {
			yyjson_mut_arr_append(arr, SerializeIcebergFieldMut(doc, child));
		}
		yyjson_mut_obj_add_val(doc, obj, "fields", arr);
		return obj;
	}
	if (f.iceberg_type == "list" && f.list_element) {
		yyjson_mut_val *obj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, obj, "type", "list");
		yyjson_mut_obj_add_sint(doc, obj, "element-id", f.element_id);
		yyjson_mut_obj_add_val(doc, obj, "element", SerializeIcebergTypeMut(doc, *f.list_element));
		yyjson_mut_obj_add_bool(doc, obj, "element-required", f.element_required);
		return obj;
	}
	if (f.iceberg_type == "map" && f.map_key && f.map_value) {
		yyjson_mut_val *obj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_str(doc, obj, "type", "map");
		yyjson_mut_obj_add_sint(doc, obj, "key-id", f.key_id);
		yyjson_mut_obj_add_val(doc, obj, "key", SerializeIcebergTypeMut(doc, *f.map_key));
		yyjson_mut_obj_add_sint(doc, obj, "value-id", f.value_id);
		yyjson_mut_obj_add_val(doc, obj, "value", SerializeIcebergTypeMut(doc, *f.map_value));
		yyjson_mut_obj_add_bool(doc, obj, "value-required", f.value_required);
		return obj;
	}
	return yyjson_mut_strcpy(doc, f.iceberg_type.c_str());
}

yyjson_mut_val *SerializeIcebergSchemaMut(yyjson_mut_doc *doc, const IcebergSchema &schema) {
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	yyjson_mut_obj_add_str(doc, obj, "type", "struct");
	yyjson_mut_obj_add_sint(doc, obj, "schema-id", schema.schema_id);
	if (!schema.identifier_field_ids.empty()) {
		yyjson_mut_val *id_arr = yyjson_mut_arr(doc);
		for (int32_t fid : schema.identifier_field_ids) {
			yyjson_mut_arr_add_sint(doc, id_arr, fid);
		}
		yyjson_mut_obj_add_val(doc, obj, "identifier-field-ids", id_arr);
	}
	yyjson_mut_val *fields = yyjson_mut_arr(doc);
	for (auto &f : schema.fields) {
		yyjson_mut_arr_append(fields, SerializeIcebergFieldMut(doc, f));
	}
	yyjson_mut_obj_add_val(doc, obj, "fields", fields);
	return obj;
}

yyjson_mut_val *SerializeIcebergSnapshotMut(yyjson_mut_doc *doc, const IcebergSnapshot &snap, int32_t format_version) {
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	if (format_version >= 2) {
		yyjson_mut_obj_add_sint(doc, obj, "sequence-number", snap.sequence_number);
	}
	yyjson_mut_obj_add_sint(doc, obj, "snapshot-id", snap.snapshot_id);
	if (snap.parent_snapshot_id >= 0) {
		yyjson_mut_obj_add_sint(doc, obj, "parent-snapshot-id", snap.parent_snapshot_id);
	}
	yyjson_mut_obj_add_sint(doc, obj, "timestamp-ms", snap.timestamp_ms);
	yyjson_mut_val *sum_obj = yyjson_mut_obj(doc);
	for (auto &kv : snap.summary) {
		yyjson_mut_obj_add_strcpy(doc, sum_obj, kv.first.c_str(), kv.second.c_str());
	}
	yyjson_mut_obj_add_val(doc, obj, "summary", sum_obj);
	yyjson_mut_obj_add_strcpy(doc, obj, "manifest-list", snap.manifest_list.c_str());
	yyjson_mut_obj_add_sint(doc, obj, "schema-id", snap.schema_id);
	return obj;
}

string WriteMutDoc(yyjson_mut_doc *doc, bool pretty) {
	yyjson_write_flag flags = pretty ? YYJSON_WRITE_PRETTY_TWO_SPACES : 0;
	char *raw = yyjson_mut_write(doc, flags, nullptr);
	if (!raw) {
		throw IOException("Failed to serialize Iceberg JSON document");
	}
	string out(raw);
	free(raw);
	return out;
}

//===--------------------------------------------------------------------===//
// Avro Map<int, long> / Map<int, bytes> Helpers (Iceberg Array-of-KV)
//===--------------------------------------------------------------------===//
void ParseAvroIntLongMap(const AvroValue &val, unordered_map<int32_t, int64_t> &out) {
	if (val.IsNull() || val.kind != AvroTypeKind::ARRAY) {
		return;
	}
	for (auto &elem : val.array_val) {
		int64_t k = 0;
		int64_t v = 0;
		if (elem.TryGetInt("key", k) && elem.TryGetInt("value", v)) {
			out[static_cast<int32_t>(k)] = v;
		}
	}
}

void ParseAvroIntBytesMap(const AvroValue &val, unordered_map<int32_t, string> &out) {
	if (val.IsNull() || val.kind != AvroTypeKind::ARRAY) {
		return;
	}
	for (auto &elem : val.array_val) {
		int64_t k = 0;
		string v;
		if (elem.TryGetInt("key", k) && elem.TryGetBytes("value", v)) {
			out[static_cast<int32_t>(k)] = std::move(v);
		}
	}
}

AvroValue BuildAvroIntLongMap(const unordered_map<int32_t, int64_t> &m) {
	if (m.empty()) {
		return AvroValue::MakeNull();
	}
	vector<int32_t> keys;
	keys.reserve(m.size());
	for (auto &kv : m) {
		keys.push_back(kv.first);
	}
	std::sort(keys.begin(), keys.end());
	vector<AvroValue> items;
	items.reserve(keys.size());
	for (int32_t k : keys) {
		items.push_back(
		    AvroValue::MakeRecord({{"key", AvroValue::MakeInt(k)}, {"value", AvroValue::MakeLong(m.at(k))}}));
	}
	return AvroValue::MakeArray(std::move(items));
}

AvroValue BuildAvroIntBytesMap(const unordered_map<int32_t, string> &m) {
	if (m.empty()) {
		return AvroValue::MakeNull();
	}
	vector<int32_t> keys;
	keys.reserve(m.size());
	for (auto &kv : m) {
		keys.push_back(kv.first);
	}
	std::sort(keys.begin(), keys.end());
	vector<AvroValue> items;
	items.reserve(keys.size());
	for (int32_t k : keys) {
		items.push_back(
		    AvroValue::MakeRecord({{"key", AvroValue::MakeInt(k)}, {"value", AvroValue::MakeBytes(m.at(k))}}));
	}
	return AvroValue::MakeArray(std::move(items));
}

Value AvroScalarToDuckValue(const AvroValue &av) {
	switch (av.kind) {
	case AvroTypeKind::NULL_TYPE:
		return Value();
	case AvroTypeKind::BOOLEAN:
		return Value::BOOLEAN(av.bool_val);
	case AvroTypeKind::INT:
		return Value::INTEGER(static_cast<int32_t>(av.int_val));
	case AvroTypeKind::LONG:
		return Value::BIGINT(av.int_val);
	case AvroTypeKind::FLOAT:
		return Value::FLOAT(static_cast<float>(av.float_val));
	case AvroTypeKind::DOUBLE:
		return Value::DOUBLE(av.float_val);
	case AvroTypeKind::STRING:
		return Value(av.str_val);
	case AvroTypeKind::BYTES:
	case AvroTypeKind::FIXED:
		return Value::BLOB_RAW(av.str_val);
	default:
		return Value();
	}
}

//===--------------------------------------------------------------------===//
// Iceberg v2 Official Manifest & Manifest List Avro Schemas
//===--------------------------------------------------------------------===//
string BuildV2ManifestListAvroSchema() {
	return R"({
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {"name": "partitions", "type": ["null", {"type": "array", "items": {"type": "record", "name": "r508", "fields": [
      {"name": "contains_null", "type": "boolean", "field-id": 509},
      {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
      {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
      {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
    ]}}], "default": null, "field-id": 507}
  ]
})";
}

string PartitionFieldAvroTypeJson(const IcebergPartitionField &pf, const IcebergSchema &schema) {
	string tr = StringUtil::Lower(pf.transform);
	if (tr == "year" || tr == "month" || tr == "day" || tr == "hour" || StringUtil::StartsWith(tr, "bucket[")) {
		return "\"int\"";
	}
	auto src = schema.FindFieldById(pf.source_id);
	if (!src) {
		return "\"string\"";
	}
	switch (src->duck_type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "\"boolean\"";
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::DATE:
		return "\"int\"";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return "\"long\"";
	case LogicalTypeId::FLOAT:
		return "\"float\"";
	case LogicalTypeId::DOUBLE:
		return "\"double\"";
	case LogicalTypeId::BLOB:
		return "\"bytes\"";
	default:
		return "\"string\"";
	}
}

string BuildV2ManifestEntryAvroSchema(const IcebergPartitionSpec &spec, const IcebergSchema &schema) {
	vector<string> part_fields;
	for (auto &pf : spec.fields) {
		if (StringUtil::Lower(pf.transform) == "void") {
			continue;
		}
		string ptype = PartitionFieldAvroTypeJson(pf, schema);
		part_fields.push_back(StringUtil::Format(R"({"name":"%s","type":["null",%s],"default":null,"field-id":%d})",
		                                         StringUtil::Replace(pf.name, "\"", "\\\""), ptype, pf.field_id));
	}
	string part_fields_json = StringUtil::Join(part_fields, ",");

	return StringUtil::Format(R"({
  "type": "record",
  "name": "manifest_entry",
  "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
    {"name": "data_file", "type": {
      "type": "record",
      "name": "r2",
      "fields": [
        {"name": "content", "type": "int", "field-id": 134},
        {"name": "file_path", "type": "string", "field-id": 100},
        {"name": "file_format", "type": "string", "field-id": 101},
        {"name": "partition", "type": {"type": "record", "name": "r102", "fields": [%s]}, "field-id": 102},
        {"name": "record_count", "type": "long", "field-id": 103},
        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
        {"name": "column_sizes", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k117_v118", "fields": [{"name": "key", "type": "int", "field-id": 117}, {"name": "value", "type": "long", "field-id": 118}]}}], "default": null, "field-id": 108},
        {"name": "value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k119_v120", "fields": [{"name": "key", "type": "int", "field-id": 119}, {"name": "value", "type": "long", "field-id": 120}]}}], "default": null, "field-id": 109},
        {"name": "null_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k121_v122", "fields": [{"name": "key", "type": "int", "field-id": 121}, {"name": "value", "type": "long", "field-id": 122}]}}], "default": null, "field-id": 110},
        {"name": "nan_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k138_v139", "fields": [{"name": "key", "type": "int", "field-id": 138}, {"name": "value", "type": "long", "field-id": 139}]}}], "default": null, "field-id": 137},
        {"name": "lower_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k126_v127", "fields": [{"name": "key", "type": "int", "field-id": 126}, {"name": "value", "type": "bytes", "field-id": 127}]}}], "default": null, "field-id": 125},
        {"name": "upper_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k129_v130", "fields": [{"name": "key", "type": "int", "field-id": 129}, {"name": "value", "type": "bytes", "field-id": 130}]}}], "default": null, "field-id": 128},
        {"name": "equality_ids", "type": ["null", {"type": "array", "items": "int", "element-id": 136}], "default": null, "field-id": 135}
      ]
    }, "field-id": 2}
  ]
})",
	                          part_fields_json);
}

AvroValue DuckValueToPartitionAvro(const Value &val, const IcebergPartitionField &pf, const IcebergSchema &schema) {
	if (val.IsNull()) {
		return AvroValue::MakeNull();
	}
	string tr = StringUtil::Lower(pf.transform);
	if (tr == "year" || tr == "month" || tr == "day" || tr == "hour" || StringUtil::StartsWith(tr, "bucket[")) {
		return AvroValue::MakeInt(val.DefaultCastAs(LogicalType::INTEGER).GetValue<int32_t>());
	}
	auto src = schema.FindFieldById(pf.source_id);
	if (!src) {
		return AvroValue::MakeString(val.ToString());
	}
	switch (src->duck_type.id()) {
	case LogicalTypeId::BOOLEAN:
		return AvroValue::MakeBool(BooleanValue::Get(val.DefaultCastAs(LogicalType::BOOLEAN)));
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::TINYINT:
		return AvroValue::MakeInt(IntegerValue::Get(val.DefaultCastAs(LogicalType::INTEGER)));
	case LogicalTypeId::DATE:
		return AvroValue::MakeInt(DateValue::Get(val.DefaultCastAs(LogicalType::DATE)).days);
	case LogicalTypeId::BIGINT:
		return AvroValue::MakeLong(BigIntValue::Get(val.DefaultCastAs(LogicalType::BIGINT)));
	case LogicalTypeId::TIME:
		return AvroValue::MakeLong(TimeValue::Get(val.DefaultCastAs(LogicalType::TIME)).value);
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return AvroValue::MakeLong(TimestampValue::Get(val.DefaultCastAs(LogicalType::TIMESTAMP)).value);
	case LogicalTypeId::FLOAT:
		return AvroValue::MakeFloat(FloatValue::Get(val.DefaultCastAs(LogicalType::FLOAT)));
	case LogicalTypeId::DOUBLE:
		return AvroValue::MakeDouble(DoubleValue::Get(val.DefaultCastAs(LogicalType::DOUBLE)));
	case LogicalTypeId::BLOB:
		return AvroValue::MakeBytes(StringValue::Get(val.DefaultCastAs(LogicalType::BLOB)));
	default:
		return AvroValue::MakeString(val.ToString());
	}
}

//===--------------------------------------------------------------------===//
// Manifest Pruning Evaluation Helpers
//===--------------------------------------------------------------------===//
bool IsFloatNaN(const Value &v) {
	if (v.IsNull()) {
		return false;
	}
	if (v.type().id() == LogicalTypeId::FLOAT) {
		return std::isnan(FloatValue::Get(v));
	}
	if (v.type().id() == LogicalTypeId::DOUBLE) {
		return std::isnan(DoubleValue::Get(v));
	}
	return false;
}

bool ExprCouldMatchBounds(const Expression &expr, const LogicalType &col_type, const Value &lower, const Value &upper,
                          bool has_bounds, bool has_value_count, int64_t value_count, bool has_null_count,
                          int64_t null_count, bool may_have_nan = false) {
	bool all_null = has_value_count && has_null_count && value_count > 0 && null_count == value_count;
	bool no_nulls = has_null_count && null_count == 0;
	bool float_may_have_nan =
	    may_have_nan && (col_type.id() == LogicalTypeId::FLOAT || col_type.id() == LogicalTypeId::DOUBLE);

	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &cmp = expr.Cast<BoundFunctionExpression>();
		ExpressionType cmp_type;
		auto const_rhs = ExpressionFilter::TryGetColumnConstantComparison(cmp, cmp_type);
		if (!const_rhs) {
			return true;
		}
		Value c = const_rhs->GetValue();
		if (c.IsNull() || all_null) {
			return false;
		}
		if (!has_bounds || IsFloatNaN(c) || IsFloatNaN(lower) || IsFloatNaN(upper)) {
			return true;
		}
		try {
			c = c.DefaultCastAs(col_type);
		} catch (Exception &) {
			return true;
		}
		switch (cmp_type) {
		case ExpressionType::COMPARE_EQUAL:
			return !(c < lower || c > upper);
		case ExpressionType::COMPARE_NOTEQUAL:
			if (float_may_have_nan) {
				return true;
			}
			return !(lower == upper && c == lower);
		case ExpressionType::COMPARE_LESSTHAN:
			return lower < c;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return lower <= c;
		case ExpressionType::COMPARE_GREATERTHAN:
			if (float_may_have_nan) {
				return true;
			}
			return upper > c;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			if (float_may_have_nan) {
				return true;
			}
			return upper >= c;
		default:
			return true;
		}
	}

	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR: {
		auto &bop = expr.Cast<BoundOperatorExpression>();
		auto &children = bop.GetChildren();
		if (bop.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL && children.size() == 1 &&
		    ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
			return !no_nulls;
		}
		if (bop.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL && children.size() == 1 &&
		    ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
			return !all_null;
		}
		if (bop.GetExpressionType() == ExpressionType::COMPARE_IN && children.size() >= 2 &&
		    ExpressionFilter::IsSimpleFilterColumnRef(*children[0])) {
			if (all_null) {
				return false;
			}
			if (!has_bounds || IsFloatNaN(lower) || IsFloatNaN(upper)) {
				return true;
			}
			for (idx_t i = 1; i < children.size(); i++) {
				if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return true;
				}
				Value c = children[i]->Cast<BoundConstantExpression>().GetValue();
				if (c.IsNull()) {
					continue;
				}
				if (IsFloatNaN(c)) {
					return true;
				}
				try {
					c = c.DefaultCastAs(col_type);
				} catch (Exception &) {
					return true;
				}
				if (!(c < lower || c > upper)) {
					return true;
				}
			}
			return false;
		}
		return true;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		bool is_and = (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND);
		if (is_and) {
			for (auto &child : conj.GetChildren()) {
				if (!ExprCouldMatchBounds(*child, col_type, lower, upper, has_bounds, has_value_count, value_count,
				                          has_null_count, null_count, may_have_nan)) {
					return false;
				}
			}
			return true;
		}
		for (auto &child : conj.GetChildren()) {
			if (ExprCouldMatchBounds(*child, col_type, lower, upper, has_bounds, has_value_count, value_count,
			                         has_null_count, null_count, may_have_nan)) {
				return true;
			}
		}
		return false;
	}
	default:
		return true;
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// IcebergField / IcebergSchema / IcebergTableMetadata Methods
//===--------------------------------------------------------------------===//
IcebergField IcebergField::FromDuckType(const string &name, const LogicalType &type, int32_t &next_field_id,
                                        bool required) {
	IcebergField f;
	f.id = next_field_id++;
	f.name = name;
	f.required = required;
	f.duck_type = type;

	if (type.id() == LogicalTypeId::STRUCT) {
		f.iceberg_type = "struct";
		for (auto &child : StructType::GetChildTypes(type)) {
			f.struct_fields.push_back(
			    FromDuckType(child.first.GetIdentifierName(), child.second, next_field_id, false));
		}
		return f;
	}
	if (type.id() == LogicalTypeId::LIST) {
		f.iceberg_type = "list";
		f.element_id = next_field_id;
		f.element_required = false;
		f.list_element =
		    make_shared_ptr<IcebergField>(FromDuckType("element", ListType::GetChildType(type), next_field_id, false));
		return f;
	}
	if (type.id() == LogicalTypeId::MAP) {
		f.iceberg_type = "map";
		f.key_id = next_field_id;
		f.map_key = make_shared_ptr<IcebergField>(FromDuckType("key", MapType::KeyType(type), next_field_id, true));
		f.value_id = next_field_id;
		f.value_required = false;
		f.map_value =
		    make_shared_ptr<IcebergField>(FromDuckType("value", MapType::ValueType(type), next_field_id, false));
		return f;
	}

	f.iceberg_type = IcebergMetadataCodec::DuckTypeToIcebergPrimitive(type);
	return f;
}

optional_ptr<const IcebergField> IcebergSchema::FindFieldById(int32_t field_id) const {
	for (auto &f : fields) {
		if (f.id == field_id) {
			return &f;
		}
	}
	return nullptr;
}

optional_ptr<const IcebergField> IcebergSchema::FindFieldByName(const string &name) const {
	for (auto &f : fields) {
		if (StringUtil::CIEquals(f.name, name)) {
			return &f;
		}
	}
	return nullptr;
}

vector<string> IcebergSchema::GetIdentifierColumnNames() const {
	vector<string> out;
	for (int32_t fid : identifier_field_ids) {
		auto f = FindFieldById(fid);
		if (f) {
			out.push_back(f->name);
		}
	}
	return out;
}

int32_t IcebergSchema::MaxFieldId() const {
	int32_t m = 0;
	for (auto &f : fields) {
		m = MaxValue<int32_t>(m, MaxFieldIdInField(f));
	}
	return m;
}

string IcebergSchema::BuildParquetFieldIdsSql() const {
	vector<string> parts;
	parts.reserve(fields.size());
	for (auto &f : fields) {
		parts.push_back(StringUtil::Format("'%s': %s", StringUtil::Replace(f.name, "'", "''"), BuildFieldIdExprSql(f)));
	}
	return "{" + StringUtil::Join(parts, ", ") + "}";
}

const IcebergSchema &IcebergTableMetadata::GetCurrentSchema() const {
	return GetSchemaById(current_schema_id);
}

const IcebergSchema &IcebergTableMetadata::GetSchemaById(int32_t schema_id) const {
	for (auto &s : schemas) {
		if (s.schema_id == schema_id) {
			return s;
		}
	}
	if (!schemas.empty()) {
		return schemas.back();
	}
	throw IOException("Iceberg table metadata contains no schemas");
}

const IcebergPartitionSpec &IcebergTableMetadata::GetDefaultPartitionSpec() const {
	for (auto &ps : partition_specs) {
		if (ps.spec_id == default_spec_id) {
			return ps;
		}
	}
	static const IcebergPartitionSpec empty_spec;
	return empty_spec;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::FindSnapshot(int64_t snapshot_id) const {
	if (snapshot_id < 0) {
		return nullptr;
	}
	for (auto &snap : snapshots) {
		if (snap.snapshot_id == snapshot_id) {
			return &snap;
		}
	}
	return nullptr;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::ResolveSnapshot(int64_t snapshot_id_override,
                                                                          const string &ref_override) const {
	if (snapshot_id_override >= 0) {
		auto snap = FindSnapshot(snapshot_id_override);
		if (!snap) {
			throw InvalidInputException("Iceberg snapshot %lld not found in table metadata", snapshot_id_override);
		}
		return snap;
	}
	if (!ref_override.empty()) {
		auto it = refs.find(ref_override);
		if (it == refs.end()) {
			if (ref_override == "main" && current_snapshot_id >= 0) {
				return FindSnapshot(current_snapshot_id);
			}
			throw InvalidInputException("Iceberg snapshot ref \"%s\" not found in table metadata", ref_override);
		}
		return FindSnapshot(it->second.snapshot_id);
	}
	return FindSnapshot(current_snapshot_id);
}

//===--------------------------------------------------------------------===//
// IcebergBoundsCodec (Appendix D Single-Value Binary Serialization)
//===--------------------------------------------------------------------===//
Value IcebergBoundsCodec::DecodeValue(const string &raw_bytes, const LogicalType &target_type) {
	if (raw_bytes.empty() && target_type.id() != LogicalTypeId::VARCHAR && target_type.id() != LogicalTypeId::BLOB) {
		return Value();
	}
	const uint8_t *p = reinterpret_cast<const uint8_t *>(raw_bytes.data());
	switch (target_type.id()) {
	case LogicalTypeId::BOOLEAN:
		return Value::BOOLEAN(p[0] != 0);
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER: {
		if (raw_bytes.size() != 4) {
			return Value();
		}
		int32_t v = 0;
		memcpy(&v, p, 4);
		return Value::INTEGER(v).DefaultCastAs(target_type);
	}
	case LogicalTypeId::BIGINT: {
		if (raw_bytes.size() != 8) {
			return Value();
		}
		int64_t v = 0;
		memcpy(&v, p, 8);
		return Value::BIGINT(v);
	}
	case LogicalTypeId::FLOAT: {
		if (raw_bytes.size() != 4) {
			return Value();
		}
		float v = 0.0f;
		memcpy(&v, p, 4);
		return Value::FLOAT(v);
	}
	case LogicalTypeId::DOUBLE: {
		if (raw_bytes.size() != 8) {
			return Value();
		}
		double v = 0.0;
		memcpy(&v, p, 8);
		return Value::DOUBLE(v);
	}
	case LogicalTypeId::DATE: {
		if (raw_bytes.size() != 4) {
			return Value();
		}
		int32_t days = 0;
		memcpy(&days, p, 4);
		return Value::DATE(date_t(days));
	}
	case LogicalTypeId::TIME: {
		if (raw_bytes.size() != 8) {
			return Value();
		}
		int64_t micros = 0;
		memcpy(&micros, p, 8);
		return Value::TIME(dtime_t(micros));
	}
	case LogicalTypeId::TIMESTAMP: {
		if (raw_bytes.size() != 8) {
			return Value();
		}
		int64_t micros = 0;
		memcpy(&micros, p, 8);
		return Value::TIMESTAMP(timestamp_t(micros));
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		if (raw_bytes.size() != 8) {
			return Value();
		}
		int64_t micros = 0;
		memcpy(&micros, p, 8);
		return Value::TIMESTAMPTZ(timestamp_tz_t(micros));
	}
	case LogicalTypeId::VARCHAR:
		return Value(raw_bytes);
	case LogicalTypeId::BLOB:
		return Value::BLOB_RAW(raw_bytes);
	case LogicalTypeId::UUID: {
		if (raw_bytes.size() != 16) {
			return Value();
		}
		return Value::UUID(UUID::FromBlob(p));
	}
	case LogicalTypeId::DECIMAL: {
		if (raw_bytes.empty() || raw_bytes.size() > 16) {
			return Value();
		}
		bool negative = (p[0] & 0x80) != 0;
		uint8_t padded[16];
		memset(padded, negative ? 0xFF : 0x00, 16);
		memcpy(padded + (16 - raw_bytes.size()), p, raw_bytes.size());

		uint64_t hi = 0;
		uint64_t lo = 0;
		for (idx_t i = 0; i < 8; i++) {
			hi = (hi << 8) | padded[i];
		}
		for (idx_t i = 8; i < 16; i++) {
			lo = (lo << 8) | padded[i];
		}
		hugeint_t h(static_cast<int64_t>(hi), lo);
		auto width = DecimalType::GetWidth(target_type);
		auto scale = DecimalType::GetScale(target_type);
		return Value::DECIMAL(h, width, scale);
	}
	default:
		return Value();
	}
}

string IcebergBoundsCodec::EncodeValue(const Value &val, const LogicalType &target_type) {
	if (val.IsNull()) {
		return "";
	}
	Value v = (val.type() == target_type) ? val : val.DefaultCastAs(target_type);
	switch (target_type.id()) {
	case LogicalTypeId::BOOLEAN: {
		char b = BooleanValue::Get(v) ? 1 : 0;
		return string(&b, 1);
	}
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER: {
		int32_t x = IntegerValue::Get(v.DefaultCastAs(LogicalType::INTEGER));
		return string(reinterpret_cast<const char *>(&x), 4);
	}
	case LogicalTypeId::BIGINT: {
		int64_t x = BigIntValue::Get(v);
		return string(reinterpret_cast<const char *>(&x), 8);
	}
	case LogicalTypeId::FLOAT: {
		float x = FloatValue::Get(v);
		if (std::isnan(x)) {
			return "";
		}
		return string(reinterpret_cast<const char *>(&x), 4);
	}
	case LogicalTypeId::DOUBLE: {
		double x = DoubleValue::Get(v);
		if (std::isnan(x)) {
			return "";
		}
		return string(reinterpret_cast<const char *>(&x), 8);
	}
	case LogicalTypeId::DATE: {
		int32_t days = DateValue::Get(v).days;
		return string(reinterpret_cast<const char *>(&days), 4);
	}
	case LogicalTypeId::TIME: {
		int64_t micros = TimeValue::Get(v).value;
		return string(reinterpret_cast<const char *>(&micros), 8);
	}
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ: {
		int64_t micros = TimestampValue::Get(v).value;
		return string(reinterpret_cast<const char *>(&micros), 8);
	}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		return StringValue::Get(v);
	case LogicalTypeId::UUID: {
		uint8_t buf[16];
		UUID::ToBlob(HugeIntValue::Get(v), buf);
		return string(reinterpret_cast<const char *>(buf), 16);
	}
	case LogicalTypeId::DECIMAL: {
		hugeint_t h;
		switch (target_type.InternalType()) {
		case PhysicalType::INT16:
			h = Hugeint::Convert(SmallIntValue::Get(v));
			break;
		case PhysicalType::INT32:
			h = Hugeint::Convert(IntegerValue::Get(v));
			break;
		case PhysicalType::INT64:
			h = Hugeint::Convert(BigIntValue::Get(v));
			break;
		case PhysicalType::INT128:
			h = HugeIntValue::Get(v);
			break;
		default:
			return "";
		}
		uint8_t buf[16];
		uint64_t hi = static_cast<uint64_t>(h.upper);
		uint64_t lo = h.lower;
		for (idx_t i = 0; i < 8; i++) {
			buf[i] = static_cast<uint8_t>((hi >> (56 - i * 8)) & 0xFF);
		}
		for (idx_t i = 0; i < 8; i++) {
			buf[8 + i] = static_cast<uint8_t>((lo >> (56 - i * 8)) & 0xFF);
		}
		// Strip redundant leading sign-extension bytes per Java BigInteger.toByteArray() / Iceberg spec.
		idx_t start = 0;
		while (start < 15) {
			if (buf[start] == 0x00 && (buf[start + 1] & 0x80) == 0) {
				start++;
			} else if (buf[start] == 0xFF && (buf[start + 1] & 0x80) != 0) {
				start++;
			} else {
				break;
			}
		}
		return string(reinterpret_cast<const char *>(buf + start), 16 - start);
	}
	default:
		return "";
	}
}

//===--------------------------------------------------------------------===//
// IcebergMetadataCodec
//===--------------------------------------------------------------------===//
LogicalType IcebergMetadataCodec::IcebergPrimitiveToDuckType(const string &raw_type_name) {
	string t = StringUtil::Lower(raw_type_name);
	StringUtil::Trim(t);
	if (t == "boolean") {
		return LogicalType::BOOLEAN;
	}
	if (t == "int") {
		return LogicalType::INTEGER;
	}
	if (t == "long") {
		return LogicalType::BIGINT;
	}
	if (t == "float") {
		return LogicalType::FLOAT;
	}
	if (t == "double") {
		return LogicalType::DOUBLE;
	}
	if (t == "date") {
		return LogicalType::DATE;
	}
	if (t == "time") {
		return LogicalType::TIME;
	}
	if (t == "timestamp") {
		return LogicalType::TIMESTAMP;
	}
	if (t == "timestamptz") {
		return LogicalType::TIMESTAMP_TZ;
	}
	if (t == "timestamp_ns") {
		return LogicalType::TIMESTAMP_NS;
	}
	if (t == "timestamptz_ns") {
		return LogicalType::TIMESTAMP_TZ;
	}
	if (t == "string") {
		return LogicalType::VARCHAR;
	}
	if (t == "uuid") {
		return LogicalType::UUID;
	}
	if (t == "binary" || StringUtil::StartsWith(t, "fixed[")) {
		return LogicalType::BLOB;
	}
	if (StringUtil::StartsWith(t, "decimal(") && t.back() == ')') {
		string inner = t.substr(8, t.size() - 9);
		auto comma = inner.find(',');
		if (comma != string::npos) {
			string p_str = inner.substr(0, comma);
			string s_str = inner.substr(comma + 1);
			StringUtil::Trim(p_str);
			StringUtil::Trim(s_str);
			uint32_t precision = SafeParseUint32(p_str, "Iceberg decimal precision");
			uint32_t scale = SafeParseUint32(s_str, "Iceberg decimal scale");
			if (precision == 0 || precision > 38 || scale > precision) {
				throw InvalidInputException("Invalid Iceberg decimal(%u, %u)", precision, scale);
			}
			return LogicalType::DECIMAL(static_cast<uint8_t>(precision), static_cast<uint8_t>(scale));
		}
	}
	return LogicalType::VARCHAR;
}

string IcebergMetadataCodec::DuckTypeToIcebergPrimitive(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "boolean";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
		return "int";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UINTEGER:
		return "long";
	case LogicalTypeId::FLOAT:
		return "float";
	case LogicalTypeId::DOUBLE:
		return "double";
	case LogicalTypeId::DECIMAL:
		return StringUtil::Format("decimal(%u, %u)", DecimalType::GetWidth(type), DecimalType::GetScale(type));
	case LogicalTypeId::DATE:
		return "date";
	case LogicalTypeId::TIME:
		return "time";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		return "timestamp";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "timestamptz";
	case LogicalTypeId::UUID:
		return "uuid";
	case LogicalTypeId::BLOB:
		return "binary";
	default:
		return "string";
	}
}

IcebergTableMetadata IcebergMetadataCodec::ParseMetadataJson(const string &json_text) {
	yyjson_doc *doc = yyjson_read(json_text.data(), json_text.size(), 0);
	if (!doc) {
		throw IOException("Failed to parse Iceberg metadata.json");
	}
	struct DocGuard {
		yyjson_doc *d;
		~DocGuard() {
			yyjson_doc_free(d);
		}
	} guard {doc};

	yyjson_val *root = yyjson_doc_get_root(doc);
	if (!root || !yyjson_is_obj(root)) {
		throw IOException("Iceberg metadata.json root must be a JSON object");
	}

	IcebergTableMetadata meta;
	meta.format_version = static_cast<int32_t>(GetJsonInt64(root, "format-version", 1));
	if (meta.format_version < 1 || meta.format_version > 3) {
		throw InvalidInputException("Unsupported Iceberg format-version: %d", meta.format_version);
	}
	meta.table_uuid = GetJsonString(root, "table-uuid");
	meta.location = GetJsonString(root, "location");
	meta.last_sequence_number = GetJsonInt64(root, "last-sequence-number", 0);
	meta.last_updated_ms = GetJsonInt64(root, "last-updated-ms", 0);
	meta.last_column_id = static_cast<int32_t>(GetJsonInt64(root, "last-column-id", 0));
	meta.current_schema_id = static_cast<int32_t>(GetJsonInt64(root, "current-schema-id", 0));

	// Parse schemas array (v2) or fallback to single schema object (v1).
	yyjson_val *schemas_val = yyjson_obj_get(root, "schemas");
	if (schemas_val && yyjson_is_arr(schemas_val)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *sval = nullptr;
		yyjson_arr_foreach(schemas_val, idx, max, sval) {
			meta.schemas.push_back(ParseIcebergSchemaObj(sval));
		}
	} else {
		yyjson_val *single_schema = yyjson_obj_get(root, "schema");
		if (single_schema && yyjson_is_obj(single_schema)) {
			auto s = ParseIcebergSchemaObj(single_schema);
			meta.current_schema_id = s.schema_id;
			meta.schemas.push_back(std::move(s));
		}
	}

	if (meta.last_column_id == 0) {
		for (auto &s : meta.schemas) {
			meta.last_column_id = MaxValue<int32_t>(meta.last_column_id, s.MaxFieldId());
		}
	}

	// Parse partition specs.
	meta.default_spec_id = static_cast<int32_t>(GetJsonInt64(root, "default-spec-id", 0));
	meta.last_partition_id = static_cast<int32_t>(GetJsonInt64(root, "last-partition-id", 999));
	yyjson_val *specs_val = yyjson_obj_get(root, "partition-specs");
	if (specs_val && yyjson_is_arr(specs_val)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *ps_val = nullptr;
		yyjson_arr_foreach(specs_val, idx, max, ps_val) {
			IcebergPartitionSpec ps;
			ps.spec_id = static_cast<int32_t>(GetJsonInt64(ps_val, "spec-id", 0));
			yyjson_val *pfields = yyjson_obj_get(ps_val, "fields");
			if (pfields && yyjson_is_arr(pfields)) {
				idx_t fidx = 0;
				idx_t fmax = 0;
				yyjson_val *pf_val = nullptr;
				yyjson_arr_foreach(pfields, fidx, fmax, pf_val) {
					IcebergPartitionField pf;
					pf.source_id = static_cast<int32_t>(GetJsonInt64(pf_val, "source-id", 0));
					pf.field_id = static_cast<int32_t>(GetJsonInt64(pf_val, "field-id", 1000));
					pf.name = GetJsonString(pf_val, "name");
					pf.transform = GetJsonString(pf_val, "transform", "identity");
					ps.fields.push_back(std::move(pf));
				}
			}
			meta.partition_specs.push_back(std::move(ps));
		}
	} else {
		yyjson_val *legacy_spec = yyjson_obj_get(root, "partition-spec");
		IcebergPartitionSpec ps;
		ps.spec_id = 0;
		if (legacy_spec && yyjson_is_arr(legacy_spec)) {
			idx_t fidx = 0;
			idx_t fmax = 0;
			yyjson_val *pf_val = nullptr;
			yyjson_arr_foreach(legacy_spec, fidx, fmax, pf_val) {
				IcebergPartitionField pf;
				pf.source_id = static_cast<int32_t>(GetJsonInt64(pf_val, "source-id", 0));
				pf.field_id = static_cast<int32_t>(GetJsonInt64(pf_val, "field-id", 1000));
				pf.name = GetJsonString(pf_val, "name");
				pf.transform = GetJsonString(pf_val, "transform", "identity");
				ps.fields.push_back(std::move(pf));
			}
		}
		meta.partition_specs.push_back(std::move(ps));
	}

	// Preserve sort orders raw JSON.
	meta.default_sort_order_id = static_cast<int32_t>(GetJsonInt64(root, "default-sort-order-id", 0));
	yyjson_val *sort_orders = yyjson_obj_get(root, "sort-orders");
	if (sort_orders && yyjson_is_arr(sort_orders)) {
		char *raw = yyjson_val_write(sort_orders, 0, nullptr);
		if (raw) {
			meta.sort_orders_json = raw;
			free(raw);
		}
	}

	// Properties
	yyjson_val *props = yyjson_obj_get(root, "properties");
	if (props && yyjson_is_obj(props)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *k = nullptr;
		yyjson_val *v = nullptr;
		yyjson_obj_foreach(props, idx, max, k, v) {
			if (yyjson_is_str(k) && yyjson_is_str(v)) {
				meta.properties[string(yyjson_get_str(k), yyjson_get_len(k))] =
				    string(yyjson_get_str(v), yyjson_get_len(v));
			}
		}
	}

	// Snapshots
	meta.current_snapshot_id = GetJsonInt64(root, "current-snapshot-id", -1);
	yyjson_val *snaps = yyjson_obj_get(root, "snapshots");
	if (snaps && yyjson_is_arr(snaps)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *sv = nullptr;
		yyjson_arr_foreach(snaps, idx, max, sv) {
			if (!yyjson_is_obj(sv)) {
				continue;
			}
			IcebergSnapshot snap;
			snap.snapshot_id = GetJsonInt64(sv, "snapshot-id", -1);
			snap.parent_snapshot_id = GetJsonInt64(sv, "parent-snapshot-id", -1);
			snap.sequence_number = GetJsonInt64(sv, "sequence-number", 0);
			snap.timestamp_ms = GetJsonInt64(sv, "timestamp-ms", 0);
			snap.manifest_list = GetJsonString(sv, "manifest-list");
			snap.schema_id = static_cast<int32_t>(GetJsonInt64(sv, "schema-id", meta.current_schema_id));
			yyjson_val *sum = yyjson_obj_get(sv, "summary");
			if (sum && yyjson_is_obj(sum)) {
				idx_t sidx = 0;
				idx_t smax = 0;
				yyjson_val *sk = nullptr;
				yyjson_val *svv = nullptr;
				yyjson_obj_foreach(sum, sidx, smax, sk, svv) {
					if (yyjson_is_str(sk) && yyjson_is_str(svv)) {
						snap.summary[string(yyjson_get_str(sk), yyjson_get_len(sk))] =
						    string(yyjson_get_str(svv), yyjson_get_len(svv));
					}
				}
			}
			meta.snapshots.push_back(std::move(snap));
		}
	}

	// Snapshot log & metadata log
	yyjson_val *slog = yyjson_obj_get(root, "snapshot-log");
	if (slog && yyjson_is_arr(slog)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *entry = nullptr;
		yyjson_arr_foreach(slog, idx, max, entry) {
			IcebergSnapshotLogEntry e;
			e.timestamp_ms = GetJsonInt64(entry, "timestamp-ms", 0);
			e.snapshot_id = GetJsonInt64(entry, "snapshot-id", -1);
			meta.snapshot_log.push_back(e);
		}
	}
	yyjson_val *mlog = yyjson_obj_get(root, "metadata-log");
	if (mlog && yyjson_is_arr(mlog)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *entry = nullptr;
		yyjson_arr_foreach(mlog, idx, max, entry) {
			IcebergMetadataLogEntry e;
			e.timestamp_ms = GetJsonInt64(entry, "timestamp-ms", 0);
			e.metadata_file = GetJsonString(entry, "metadata-file");
			meta.metadata_log.push_back(std::move(e));
		}
	}

	// Refs (branches & tags)
	yyjson_val *refs = yyjson_obj_get(root, "refs");
	if (refs && yyjson_is_obj(refs)) {
		idx_t idx = 0;
		idx_t max = 0;
		yyjson_val *rk = nullptr;
		yyjson_val *rv = nullptr;
		yyjson_obj_foreach(refs, idx, max, rk, rv) {
			if (!yyjson_is_str(rk) || !yyjson_is_obj(rv)) {
				continue;
			}
			IcebergSnapshotRef ref;
			ref.snapshot_id = GetJsonInt64(rv, "snapshot-id", -1);
			ref.type = GetJsonString(rv, "type", "branch");
			ref.max_ref_age_ms = GetJsonInt64(rv, "max-ref-age-ms", -1);
			ref.max_snapshot_age_ms = GetJsonInt64(rv, "max-snapshot-age-ms", -1);
			ref.min_snapshots_to_keep = static_cast<int32_t>(GetJsonInt64(rv, "min-snapshots-to-keep", -1));
			meta.refs[string(yyjson_get_str(rk), yyjson_get_len(rk))] = std::move(ref);
		}
	}

	return meta;
}

IcebergTableMetadata IcebergMetadataCodec::ReadMetadataFile(const string &path, optional_ptr<ClientContext> context) {
	int64_t stat_size = -1;
	timestamp_t stat_mtime = timestamp_t::ninfinity();
	bool has_stats = false;
	string cache_key;

	if (context) {
		cache_key = "iceberg_meta|" + CanonicalizeIcebergMetaPathKey(path);
		has_stats = TryStatIcebergFile(path, stat_size, stat_mtime, context);
		if (has_stats) {
			auto cached = ObjectCache::GetObjectCache(*context).Get<IcebergMetadataCacheEntry>(cache_key);
			if (cached && cached->file_size == stat_size && cached->last_modified == stat_mtime) {
				IcebergCacheMetrics::RecordMetadataHit();
				return cached->metadata;
			}
		}
		IcebergCacheMetrics::RecordMetadataMiss();
	}

	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = [&]() -> FileSystem & {
		if (context) {
			return FileSystem::GetFileSystem(*context);
		}
		fallback_local = FileSystem::CreateLocal();
		return *fallback_local;
	}();
	auto handle = fs.OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	int64_t sz = fs.GetFileSize(*handle);
	if (sz < 0) {
		throw IOException("Failed to determine size of Iceberg metadata file \"%s\"", path);
	}
	string content(static_cast<idx_t>(sz), '\0');
	if (sz > 0) {
		fs.Read(*handle, &content[0], sz, 0);
	}
	auto meta = ParseMetadataJson(content);

	if (context && has_stats) {
		auto entry = make_shared_ptr<IcebergMetadataCacheEntry>();
		entry->metadata = meta;
		entry->file_size = stat_size;
		entry->last_modified = stat_mtime;
		ObjectCache::GetObjectCache(*context).Put(cache_key, std::move(entry));
	}
	return meta;
}

string IcebergMetadataCodec::SerializeSchemaJson(const IcebergSchema &schema) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	struct MutGuard {
		yyjson_mut_doc *d;
		~MutGuard() {
			yyjson_mut_doc_free(d);
		}
	} guard {doc};
	yyjson_mut_doc_set_root(doc, SerializeIcebergSchemaMut(doc, schema));
	return WriteMutDoc(doc, false);
}

string IcebergMetadataCodec::SerializePartitionSpecFieldsJson(const IcebergPartitionSpec &spec) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	struct MutGuard {
		yyjson_mut_doc *d;
		~MutGuard() {
			yyjson_mut_doc_free(d);
		}
	} guard {doc};
	yyjson_mut_val *arr = yyjson_mut_arr(doc);
	for (auto &pf : spec.fields) {
		yyjson_mut_val *pobj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, pobj, "source-id", pf.source_id);
		yyjson_mut_obj_add_sint(doc, pobj, "field-id", pf.field_id);
		yyjson_mut_obj_add_strcpy(doc, pobj, "name", pf.name.c_str());
		yyjson_mut_obj_add_strcpy(doc, pobj, "transform", pf.transform.c_str());
		yyjson_mut_arr_append(arr, pobj);
	}
	yyjson_mut_doc_set_root(doc, arr);
	return WriteMutDoc(doc, false);
}

string IcebergMetadataCodec::SerializeSnapshotJson(const IcebergSnapshot &snap, int32_t format_version) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	struct MutGuard {
		yyjson_mut_doc *d;
		~MutGuard() {
			yyjson_mut_doc_free(d);
		}
	} guard {doc};
	yyjson_mut_doc_set_root(doc, SerializeIcebergSnapshotMut(doc, snap, format_version));
	return WriteMutDoc(doc, false);
}

string IcebergMetadataCodec::WriteMetadataJson(const IcebergTableMetadata &meta, bool pretty) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	struct MutGuard {
		yyjson_mut_doc *d;
		~MutGuard() {
			yyjson_mut_doc_free(d);
		}
	} guard {doc};

	yyjson_mut_val *root = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, root);

	yyjson_mut_obj_add_sint(doc, root, "format-version", meta.format_version);
	yyjson_mut_obj_add_strcpy(doc, root, "table-uuid", meta.table_uuid.c_str());
	yyjson_mut_obj_add_strcpy(doc, root, "location", meta.location.c_str());
	if (meta.format_version >= 2) {
		yyjson_mut_obj_add_sint(doc, root, "last-sequence-number", meta.last_sequence_number);
	}
	yyjson_mut_obj_add_sint(doc, root, "last-updated-ms", meta.last_updated_ms);
	yyjson_mut_obj_add_sint(doc, root, "last-column-id", meta.last_column_id);
	yyjson_mut_obj_add_sint(doc, root, "current-schema-id", meta.current_schema_id);

	yyjson_mut_val *schemas_arr = yyjson_mut_arr(doc);
	for (auto &s : meta.schemas) {
		yyjson_mut_arr_append(schemas_arr, SerializeIcebergSchemaMut(doc, s));
	}
	yyjson_mut_obj_add_val(doc, root, "schemas", schemas_arr);

	yyjson_mut_obj_add_sint(doc, root, "default-spec-id", meta.default_spec_id);
	yyjson_mut_val *specs_arr = yyjson_mut_arr(doc);
	if (meta.partition_specs.empty()) {
		yyjson_mut_val *ps_obj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, ps_obj, "spec-id", 0);
		yyjson_mut_obj_add_val(doc, ps_obj, "fields", yyjson_mut_arr(doc));
		yyjson_mut_arr_append(specs_arr, ps_obj);
	} else {
		for (auto &ps : meta.partition_specs) {
			yyjson_mut_val *ps_obj = yyjson_mut_obj(doc);
			yyjson_mut_obj_add_sint(doc, ps_obj, "spec-id", ps.spec_id);
			yyjson_mut_val *farr = yyjson_mut_arr(doc);
			for (auto &pf : ps.fields) {
				yyjson_mut_val *pobj = yyjson_mut_obj(doc);
				yyjson_mut_obj_add_sint(doc, pobj, "source-id", pf.source_id);
				yyjson_mut_obj_add_sint(doc, pobj, "field-id", pf.field_id);
				yyjson_mut_obj_add_strcpy(doc, pobj, "name", pf.name.c_str());
				yyjson_mut_obj_add_strcpy(doc, pobj, "transform", pf.transform.c_str());
				yyjson_mut_arr_append(farr, pobj);
			}
			yyjson_mut_obj_add_val(doc, ps_obj, "fields", farr);
			yyjson_mut_arr_append(specs_arr, ps_obj);
		}
	}
	yyjson_mut_obj_add_val(doc, root, "partition-specs", specs_arr);
	yyjson_mut_obj_add_sint(doc, root, "last-partition-id", meta.last_partition_id);

	yyjson_mut_obj_add_sint(doc, root, "default-sort-order-id", meta.default_sort_order_id);
	yyjson_doc *so_doc = yyjson_read(meta.sort_orders_json.data(), meta.sort_orders_json.size(), 0);
	if (so_doc) {
		yyjson_mut_val *so_copy = yyjson_val_mut_copy(doc, yyjson_doc_get_root(so_doc));
		yyjson_mut_obj_add_val(doc, root, "sort-orders", so_copy);
		yyjson_doc_free(so_doc);
	} else {
		yyjson_mut_val *so_arr = yyjson_mut_arr(doc);
		yyjson_mut_val *so0 = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, so0, "order-id", 0);
		yyjson_mut_obj_add_val(doc, so0, "fields", yyjson_mut_arr(doc));
		yyjson_mut_arr_append(so_arr, so0);
		yyjson_mut_obj_add_val(doc, root, "sort-orders", so_arr);
	}

	yyjson_mut_val *props_obj = yyjson_mut_obj(doc);
	for (auto &kv : meta.properties) {
		yyjson_mut_obj_add_strcpy(doc, props_obj, kv.first.c_str(), kv.second.c_str());
	}
	yyjson_mut_obj_add_val(doc, root, "properties", props_obj);

	if (meta.current_snapshot_id >= 0) {
		yyjson_mut_obj_add_sint(doc, root, "current-snapshot-id", meta.current_snapshot_id);
	} else {
		yyjson_mut_obj_add_sint(doc, root, "current-snapshot-id", -1);
	}

	yyjson_mut_val *refs_obj = yyjson_mut_obj(doc);
	for (auto &kv : meta.refs) {
		yyjson_mut_val *robj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, robj, "snapshot-id", kv.second.snapshot_id);
		yyjson_mut_obj_add_strcpy(doc, robj, "type", kv.second.type.c_str());
		if (kv.second.max_ref_age_ms >= 0) {
			yyjson_mut_obj_add_sint(doc, robj, "max-ref-age-ms", kv.second.max_ref_age_ms);
		}
		if (kv.second.max_snapshot_age_ms >= 0) {
			yyjson_mut_obj_add_sint(doc, robj, "max-snapshot-age-ms", kv.second.max_snapshot_age_ms);
		}
		if (kv.second.min_snapshots_to_keep >= 0) {
			yyjson_mut_obj_add_sint(doc, robj, "min-snapshots-to-keep", kv.second.min_snapshots_to_keep);
		}
		yyjson_mut_obj_add_val(doc, refs_obj, kv.first.c_str(), robj);
	}
	yyjson_mut_obj_add_val(doc, root, "refs", refs_obj);

	yyjson_mut_val *snaps_arr = yyjson_mut_arr(doc);
	for (auto &snap : meta.snapshots) {
		yyjson_mut_arr_append(snaps_arr, SerializeIcebergSnapshotMut(doc, snap, meta.format_version));
	}
	yyjson_mut_obj_add_val(doc, root, "snapshots", snaps_arr);

	yyjson_mut_val *slog_arr = yyjson_mut_arr(doc);
	for (auto &e : meta.snapshot_log) {
		yyjson_mut_val *eobj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, eobj, "timestamp-ms", e.timestamp_ms);
		yyjson_mut_obj_add_sint(doc, eobj, "snapshot-id", e.snapshot_id);
		yyjson_mut_arr_append(slog_arr, eobj);
	}
	yyjson_mut_obj_add_val(doc, root, "snapshot-log", slog_arr);

	yyjson_mut_val *mlog_arr = yyjson_mut_arr(doc);
	for (auto &e : meta.metadata_log) {
		yyjson_mut_val *eobj = yyjson_mut_obj(doc);
		yyjson_mut_obj_add_sint(doc, eobj, "timestamp-ms", e.timestamp_ms);
		yyjson_mut_obj_add_strcpy(doc, eobj, "metadata-file", e.metadata_file.c_str());
		yyjson_mut_arr_append(mlog_arr, eobj);
	}
	yyjson_mut_obj_add_val(doc, root, "metadata-log", mlog_arr);

	return WriteMutDoc(doc, pretty);
}

//===--------------------------------------------------------------------===//
// IcebergManifestCodec (Avro Manifest List & Manifest File Reader/Writer)
//===--------------------------------------------------------------------===//
vector<IcebergManifestListEntry> IcebergManifestCodec::ReadManifestList(const string &path,
                                                                        optional_ptr<ClientContext> context) {
	int64_t stat_size = -1;
	timestamp_t stat_mtime = timestamp_t::ninfinity();
	bool has_stats = false;
	string cache_key;

	if (context) {
		cache_key = "iceberg_mlist|" + CanonicalizeIcebergMetaPathKey(path);
		has_stats = TryStatIcebergFile(path, stat_size, stat_mtime, context);
		if (has_stats) {
			auto cached = ObjectCache::GetObjectCache(*context).Get<IcebergManifestListCacheEntry>(cache_key);
			if (cached && cached->file_size == stat_size && cached->last_modified == stat_mtime) {
				IcebergCacheMetrics::RecordManifestListHit();
				return cached->entries;
			}
		}
		IcebergCacheMetrics::RecordManifestListMiss();
	}

	auto avro = AvroOcfCodec::ReadFile(path, context);
	vector<IcebergManifestListEntry> result;
	result.reserve(avro.records.size());
	for (auto &rec : avro.records) {
		IcebergManifestListEntry e;
		rec.TryGetString("manifest_path", e.manifest_path);
		rec.TryGetInt("manifest_length", e.manifest_length);
		int64_t tmp = 0;
		if (rec.TryGetInt("partition_spec_id", tmp)) {
			e.partition_spec_id = static_cast<int32_t>(tmp);
		}
		if (rec.TryGetInt("content", tmp)) {
			e.content = static_cast<IcebergManifestContent>(tmp);
		}
		rec.TryGetInt("sequence_number", e.sequence_number);
		rec.TryGetInt("min_sequence_number", e.min_sequence_number);
		rec.TryGetInt("added_snapshot_id", e.added_snapshot_id);
		if (rec.TryGetInt("added_files_count", tmp) || rec.TryGetInt("added_data_files_count", tmp)) {
			e.added_files_count = static_cast<int32_t>(tmp);
		}
		if (rec.TryGetInt("existing_files_count", tmp) || rec.TryGetInt("existing_data_files_count", tmp)) {
			e.existing_files_count = static_cast<int32_t>(tmp);
		}
		if (rec.TryGetInt("deleted_files_count", tmp) || rec.TryGetInt("deleted_data_files_count", tmp)) {
			e.deleted_files_count = static_cast<int32_t>(tmp);
		}
		rec.TryGetInt("added_rows_count", e.added_rows_count);
		rec.TryGetInt("existing_rows_count", e.existing_rows_count);
		rec.TryGetInt("deleted_rows_count", e.deleted_rows_count);
		result.push_back(std::move(e));
	}

	if (context && has_stats) {
		auto entry = make_shared_ptr<IcebergManifestListCacheEntry>();
		entry->entries = result;
		entry->file_size = stat_size;
		entry->last_modified = stat_mtime;
		ObjectCache::GetObjectCache(*context).Put(cache_key, std::move(entry));
	}
	return result;
}

vector<IcebergManifestEntry> IcebergManifestCodec::ReadManifestFile(const string &path,
                                                                    const IcebergManifestListEntry &list_entry,
                                                                    optional_ptr<ClientContext> context) {
	int64_t stat_size = -1;
	timestamp_t stat_mtime = timestamp_t::ninfinity();
	bool has_stats = false;
	string cache_key;

	if (context) {
		cache_key = StringUtil::Format("iceberg_mfile|%s|%lld|%lld", CanonicalizeIcebergMetaPathKey(path),
		                               list_entry.added_snapshot_id, list_entry.sequence_number);
		has_stats = TryStatIcebergFile(path, stat_size, stat_mtime, context);
		if (has_stats) {
			auto cached = ObjectCache::GetObjectCache(*context).Get<IcebergManifestFileCacheEntry>(cache_key);
			if (cached && cached->file_size == stat_size && cached->last_modified == stat_mtime) {
				IcebergCacheMetrics::RecordManifestHit();
				return cached->entries;
			}
		}
		IcebergCacheMetrics::RecordManifestMiss();
	}

	auto avro = AvroOcfCodec::ReadFile(path, context);
	vector<IcebergManifestEntry> result;
	result.reserve(avro.records.size());

	for (auto &rec : avro.records) {
		IcebergManifestEntry entry;
		int64_t status_raw = 1;
		rec.TryGetInt("status", status_raw);
		entry.status = static_cast<IcebergManifestStatus>(status_raw);
		if (entry.status == IcebergManifestStatus::DELETED) {
			continue;
		}
		if (!rec.TryGetInt("snapshot_id", entry.snapshot_id)) {
			entry.snapshot_id = list_entry.added_snapshot_id;
		}
		if (!rec.TryGetInt("sequence_number", entry.sequence_number)) {
			// Iceberg v2 spec: inherit sequence number from manifest list entry when null on ADDED entries.
			entry.sequence_number = list_entry.sequence_number;
		}
		if (!rec.TryGetInt("file_sequence_number", entry.file_sequence_number)) {
			entry.file_sequence_number = entry.sequence_number;
		}

		auto df_val = rec.FindField("data_file");
		if (!df_val || df_val->IsNull()) {
			continue;
		}
		IcebergDataFile &df = entry.data_file;
		int64_t content_raw = 0;
		if (df_val->TryGetInt("content", content_raw)) {
			df.content = static_cast<IcebergDataFileContent>(content_raw);
		} else {
			df.content = (list_entry.content == IcebergManifestContent::DELETES)
			                 ? IcebergDataFileContent::POSITION_DELETES
			                 : IcebergDataFileContent::DATA;
		}
		df_val->TryGetString("file_path", df.file_path);
		df_val->TryGetString("file_format", df.file_format);
		df_val->TryGetInt("record_count", df.record_count);
		df_val->TryGetInt("file_size_in_bytes", df.file_size_in_bytes);

		if (auto cs = df_val->FindField("column_sizes")) {
			ParseAvroIntLongMap(*cs, df.column_sizes);
		}
		if (auto vc = df_val->FindField("value_counts")) {
			ParseAvroIntLongMap(*vc, df.value_counts);
		}
		if (auto nc = df_val->FindField("null_value_counts")) {
			ParseAvroIntLongMap(*nc, df.null_value_counts);
		}
		if (auto nan_c = df_val->FindField("nan_value_counts")) {
			ParseAvroIntLongMap(*nan_c, df.nan_value_counts);
		}
		if (auto lb = df_val->FindField("lower_bounds")) {
			ParseAvroIntBytesMap(*lb, df.lower_bounds);
		}
		if (auto ub = df_val->FindField("upper_bounds")) {
			ParseAvroIntBytesMap(*ub, df.upper_bounds);
		}
		if (auto eq = df_val->FindField("equality_ids")) {
			if (!eq->IsNull() && eq->kind == AvroTypeKind::ARRAY) {
				for (auto &idv : eq->array_val) {
					if (idv.kind == AvroTypeKind::INT || idv.kind == AvroTypeKind::LONG) {
						df.equality_ids.push_back(static_cast<int32_t>(idv.int_val));
					}
				}
			}
		}
		if (auto part = df_val->FindField("partition")) {
			if (!part->IsNull() && part->kind == AvroTypeKind::RECORD) {
				for (auto &pkv : part->fields) {
					df.partition_values[pkv.first] = AvroScalarToDuckValue(pkv.second);
				}
			}
		}

		result.push_back(std::move(entry));
	}

	if (context && has_stats) {
		auto entry = make_shared_ptr<IcebergManifestFileCacheEntry>();
		entry->entries = result;
		entry->file_size = stat_size;
		entry->last_modified = stat_mtime;
		ObjectCache::GetObjectCache(*context).Put(cache_key, std::move(entry));
	}
	return result;
}

int64_t IcebergManifestCodec::WriteManifestFile(const string &path, const IcebergTableMetadata &meta,
                                                const IcebergSchema &schema, int64_t snapshot_id,
                                                IcebergManifestContent content,
                                                const vector<IcebergManifestEntry> &entries, const string &codec,
                                                optional_ptr<ClientContext> context) {
	auto &spec = meta.GetDefaultPartitionSpec();
	string avro_schema = BuildV2ManifestEntryAvroSchema(spec, schema);

	unordered_map<string, string> header_meta;
	header_meta["schema"] = IcebergMetadataCodec::SerializeSchemaJson(schema);
	header_meta["schema-id"] = to_string(schema.schema_id);
	header_meta["partition-spec"] = IcebergMetadataCodec::SerializePartitionSpecFieldsJson(spec);
	header_meta["partition-spec-id"] = to_string(spec.spec_id);
	header_meta["format-version"] = "2";
	header_meta["content"] = (content == IcebergManifestContent::DELETES) ? "deletes" : "data";

	vector<AvroValue> records;
	records.reserve(entries.size());
	for (auto &e : entries) {
		vector<pair<string, AvroValue>> part_fields;
		for (auto &pf : spec.fields) {
			if (StringUtil::Lower(pf.transform) == "void") {
				continue;
			}
			auto pit = e.data_file.partition_values.find(pf.name);
			if (pit != e.data_file.partition_values.end()) {
				part_fields.emplace_back(pf.name, DuckValueToPartitionAvro(pit->second, pf, schema));
			} else {
				part_fields.emplace_back(pf.name, AvroValue::MakeNull());
			}
		}

		AvroValue eq_ids_val = AvroValue::MakeNull();
		if (!e.data_file.equality_ids.empty()) {
			vector<AvroValue> eq_arr;
			for (int32_t eid : e.data_file.equality_ids) {
				eq_arr.push_back(AvroValue::MakeInt(eid));
			}
			eq_ids_val = AvroValue::MakeArray(std::move(eq_arr));
		}

		auto df_rec = AvroValue::MakeRecord({
		    {"content", AvroValue::MakeInt(static_cast<int32_t>(e.data_file.content))},
		    {"file_path", AvroValue::MakeString(e.data_file.file_path)},
		    {"file_format", AvroValue::MakeString(e.data_file.file_format)},
		    {"partition", AvroValue::MakeRecord(std::move(part_fields))},
		    {"record_count", AvroValue::MakeLong(e.data_file.record_count)},
		    {"file_size_in_bytes", AvroValue::MakeLong(e.data_file.file_size_in_bytes)},
		    {"column_sizes", BuildAvroIntLongMap(e.data_file.column_sizes)},
		    {"value_counts", BuildAvroIntLongMap(e.data_file.value_counts)},
		    {"null_value_counts", BuildAvroIntLongMap(e.data_file.null_value_counts)},
		    {"nan_value_counts", BuildAvroIntLongMap(e.data_file.nan_value_counts)},
		    {"lower_bounds", BuildAvroIntBytesMap(e.data_file.lower_bounds)},
		    {"upper_bounds", BuildAvroIntBytesMap(e.data_file.upper_bounds)},
		    {"equality_ids", std::move(eq_ids_val)},
		});

		records.push_back(AvroValue::MakeRecord({
		    {"status", AvroValue::MakeInt(static_cast<int32_t>(e.status))},
		    {"snapshot_id", AvroValue::MakeLong(e.snapshot_id >= 0 ? e.snapshot_id : snapshot_id)},
		    {"sequence_number",
		     e.sequence_number >= 0 ? AvroValue::MakeLong(e.sequence_number) : AvroValue::MakeNull()},
		    {"file_sequence_number",
		     e.file_sequence_number >= 0 ? AvroValue::MakeLong(e.file_sequence_number) : AvroValue::MakeNull()},
		    {"data_file", std::move(df_rec)},
		}));
	}

	AvroOcfCodec::WriteFile(path, avro_schema, records, header_meta, codec, context);
	unique_ptr<FileSystem> fallback_local;
	FileSystem &fs = [&]() -> FileSystem & {
		if (context) {
			return FileSystem::GetFileSystem(*context);
		}
		fallback_local = FileSystem::CreateLocal();
		return *fallback_local;
	}();
	auto handle = fs.OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	return fs.GetFileSize(*handle);
}

void IcebergManifestCodec::WriteManifestList(const string &path, const vector<IcebergManifestListEntry> &entries,
                                             int64_t snapshot_id, int64_t parent_snapshot_id, int64_t sequence_number,
                                             const string &codec, optional_ptr<ClientContext> context) {
	string avro_schema = BuildV2ManifestListAvroSchema();
	unordered_map<string, string> header_meta;
	header_meta["snapshot-id"] = to_string(snapshot_id);
	header_meta["parent-snapshot-id"] = parent_snapshot_id >= 0 ? to_string(parent_snapshot_id) : "null";
	header_meta["sequence-number"] = to_string(sequence_number);
	header_meta["format-version"] = "2";

	vector<AvroValue> records;
	records.reserve(entries.size());
	for (auto &e : entries) {
		records.push_back(AvroValue::MakeRecord({
		    {"manifest_path", AvroValue::MakeString(e.manifest_path)},
		    {"manifest_length", AvroValue::MakeLong(e.manifest_length)},
		    {"partition_spec_id", AvroValue::MakeInt(e.partition_spec_id)},
		    {"content", AvroValue::MakeInt(static_cast<int32_t>(e.content))},
		    {"sequence_number", AvroValue::MakeLong(e.sequence_number)},
		    {"min_sequence_number", AvroValue::MakeLong(e.min_sequence_number)},
		    {"added_snapshot_id", AvroValue::MakeLong(e.added_snapshot_id)},
		    {"added_files_count", AvroValue::MakeInt(e.added_files_count)},
		    {"existing_files_count", AvroValue::MakeInt(e.existing_files_count)},
		    {"deleted_files_count", AvroValue::MakeInt(e.deleted_files_count)},
		    {"added_rows_count", AvroValue::MakeLong(e.added_rows_count)},
		    {"existing_rows_count", AvroValue::MakeLong(e.existing_rows_count)},
		    {"deleted_rows_count", AvroValue::MakeLong(e.deleted_rows_count)},
		    {"partitions", AvroValue::MakeNull()},
		}));
	}

	AvroOcfCodec::WriteFile(path, avro_schema, records, header_meta, codec, context);
}

//===--------------------------------------------------------------------===//
// IcebergManifestPruner
//===--------------------------------------------------------------------===//
bool IcebergManifestPruner::ExprCouldMatchBounds(const Expression &expr, const LogicalType &col_type,
                                                 const Value &lower, const Value &upper, bool has_bounds,
                                                 bool has_value_count, int64_t value_count, bool has_null_count,
                                                 int64_t null_count, bool may_have_nan) {
	return duckdb::ExprCouldMatchBounds(expr, col_type, lower, upper, has_bounds, has_value_count, value_count,
	                                    has_null_count, null_count, may_have_nan);
}

bool IcebergManifestPruner::FilterMatchesBounds(const TableFilter &filter, const LogicalType &col_type,
                                                const Value &lower, const Value &upper, bool has_bounds,
                                                bool has_value_count, int64_t value_count, bool has_null_count,
                                                int64_t null_count, bool may_have_nan) {
	const Expression *expr_ptr = nullptr;
	unique_ptr<ExpressionFilter> owned_ef;
	if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
		auto &ef = filter.Cast<ExpressionFilter>();
		expr_ptr = ef.expr.get();
	} else {
		owned_ef = ExpressionFilter::FromTableFilter(filter, col_type);
		expr_ptr = owned_ef ? owned_ef->expr.get() : nullptr;
	}
	if (!expr_ptr) {
		return true;
	}
	return duckdb::ExprCouldMatchBounds(*expr_ptr, col_type, lower, upper, has_bounds, has_value_count, value_count,
	                                    has_null_count, null_count, may_have_nan);
}

bool IcebergManifestPruner::FileMatchesFilters(ClientContext &context, const IcebergDataFile &file,
                                               const IcebergSchema &schema, const ColumnList &table_columns,
                                               const vector<column_t> &column_ids,
                                               optional_ptr<TableFilterSet> filters) {
	if (!filters) {
		return true;
	}
	for (auto &kv : *filters) {
		idx_t proj_idx = kv.GetIndex();
		if (proj_idx >= column_ids.size()) {
			continue;
		}
		auto col_id = column_ids[proj_idx];
		if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id >= table_columns.PhysicalColumnCount()) {
			continue;
		}
		auto &col_def = table_columns.GetColumn(PhysicalIndex(col_id));
		const auto &cname = col_def.Name().GetIdentifierName();
		auto ice_field = schema.FindFieldByName(cname);
		if (!ice_field) {
			continue; // Locally added column via ALTER TABLE; cannot prune upstream file on it.
		}

		int32_t fid = ice_field->id;
		Value lower;
		Value upper;
		bool has_bounds = false;
		auto lbit = file.lower_bounds.find(fid);
		auto ubit = file.upper_bounds.find(fid);
		if (lbit != file.lower_bounds.end() && ubit != file.upper_bounds.end()) {
			lower = IcebergBoundsCodec::DecodeValue(lbit->second, ice_field->duck_type);
			upper = IcebergBoundsCodec::DecodeValue(ubit->second, ice_field->duck_type);
			if (!lower.IsNull() && !upper.IsNull()) {
				try {
					lower = lower.DefaultCastAs(col_def.Type());
					upper = upper.DefaultCastAs(col_def.Type());
					has_bounds = true;
				} catch (Exception &) {
					has_bounds = false;
				}
			}
		}

		auto vcit = file.value_counts.find(fid);
		auto ncit = file.null_value_counts.find(fid);
		bool has_vc = (vcit != file.value_counts.end());
		bool has_nc = (ncit != file.null_value_counts.end());
		int64_t vc = has_vc ? vcit->second : 0;
		int64_t nc = has_nc ? ncit->second : 0;

		bool may_have_nan = false;
		if (col_def.Type().id() == LogicalTypeId::FLOAT || col_def.Type().id() == LogicalTypeId::DOUBLE) {
			auto nan_it = file.nan_value_counts.find(fid);
			may_have_nan = (nan_it == file.nan_value_counts.end()) ? true : (nan_it->second > 0);
		}

		if (!has_bounds && !has_vc && !has_nc) {
			continue;
		}

		if (!FilterMatchesBounds(kv.Filter(), col_def.Type(), lower, upper, has_bounds, has_vc, vc, has_nc, nc,
		                         may_have_nan)) {
			return false;
		}
	}
	return true;
}

IcebergCacheStats IcebergCacheMetrics::Snapshot() {
	IcebergCacheStats s;
	s.metadata_hits = g_iceberg_cache_counters.metadata_hits.load(std::memory_order_relaxed);
	s.metadata_misses = g_iceberg_cache_counters.metadata_misses.load(std::memory_order_relaxed);
	s.manifest_list_hits = g_iceberg_cache_counters.manifest_list_hits.load(std::memory_order_relaxed);
	s.manifest_list_misses = g_iceberg_cache_counters.manifest_list_misses.load(std::memory_order_relaxed);
	s.manifest_hits = g_iceberg_cache_counters.manifest_hits.load(std::memory_order_relaxed);
	s.manifest_misses = g_iceberg_cache_counters.manifest_misses.load(std::memory_order_relaxed);
	s.parquet_schema_hits = g_iceberg_cache_counters.parquet_schema_hits.load(std::memory_order_relaxed);
	s.parquet_schema_misses = g_iceberg_cache_counters.parquet_schema_misses.load(std::memory_order_relaxed);
	s.snapshot_data_hits = g_iceberg_cache_counters.snapshot_data_hits.load(std::memory_order_relaxed);
	s.snapshot_data_misses = g_iceberg_cache_counters.snapshot_data_misses.load(std::memory_order_relaxed);
	s.merged_parquet_batches = g_iceberg_cache_counters.merged_parquet_batches.load(std::memory_order_relaxed);
	return s;
}

void IcebergCacheMetrics::Reset() {
	g_iceberg_cache_counters.metadata_hits.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.metadata_misses.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.manifest_list_hits.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.manifest_list_misses.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.manifest_hits.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.manifest_misses.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.parquet_schema_hits.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.parquet_schema_misses.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.snapshot_data_hits.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.snapshot_data_misses.store(0, std::memory_order_relaxed);
	g_iceberg_cache_counters.merged_parquet_batches.store(0, std::memory_order_relaxed);
}

void IcebergCacheMetrics::RecordMetadataHit() {
	g_iceberg_cache_counters.metadata_hits.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordMetadataMiss() {
	g_iceberg_cache_counters.metadata_misses.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordManifestListHit() {
	g_iceberg_cache_counters.manifest_list_hits.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordManifestListMiss() {
	g_iceberg_cache_counters.manifest_list_misses.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordManifestHit() {
	g_iceberg_cache_counters.manifest_hits.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordManifestMiss() {
	g_iceberg_cache_counters.manifest_misses.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordParquetSchemaHit() {
	g_iceberg_cache_counters.parquet_schema_hits.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordParquetSchemaMiss() {
	g_iceberg_cache_counters.parquet_schema_misses.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordSnapshotDataHit() {
	g_iceberg_cache_counters.snapshot_data_hits.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordSnapshotDataMiss() {
	g_iceberg_cache_counters.snapshot_data_misses.fetch_add(1, std::memory_order_relaxed);
}
void IcebergCacheMetrics::RecordMergedParquetBatch() {
	g_iceberg_cache_counters.merged_parquet_batches.fetch_add(1, std::memory_order_relaxed);
}

} // namespace duckdb
