#include "pg_overlay_internal.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "mbedtls_wrapper.hpp"
#include "yyjson.hpp"

#include <algorithm>

namespace duckdb {

using namespace duckdb_yyjson;

namespace detail {

Value EvaluateOverlayColumnDefault(ClientContext &context, const ColumnDefinition &col) {
	if (!col.HasDefaultValue()) {
		return Value(col.Type());
	}
	// Evaluate simple constant defaults (e.g., ALTER TABLE ADD COLUMN tag VARCHAR DEFAULT 'sale').
	auto &def_expr = col.DefaultValue();
	if (def_expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto val = def_expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return val.IsNull() ? Value(col.Type()) : val.DefaultCastAs(col.Type());
	}
	return Value(col.Type());
}

void WriteOverlayValueToVector(Vector &vec, idx_t row_idx, const Value &val) {
	const auto &target_type = vec.GetType();
	if (val.IsNull()) {
		switch (target_type.InternalType()) {
		case PhysicalType::BOOL:
			FlatVector::ScatterWriter<bool>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INT8:
			FlatVector::ScatterWriter<int8_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INT16:
			FlatVector::ScatterWriter<int16_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INT32:
			FlatVector::ScatterWriter<int32_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INT64:
			FlatVector::ScatterWriter<int64_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::UINT8:
			FlatVector::ScatterWriter<uint8_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::UINT16:
			FlatVector::ScatterWriter<uint16_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::UINT32:
			FlatVector::ScatterWriter<uint32_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::UINT64:
			FlatVector::ScatterWriter<uint64_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INT128:
			FlatVector::ScatterWriter<hugeint_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::UINT128:
			FlatVector::ScatterWriter<uhugeint_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::FLOAT:
			FlatVector::ScatterWriter<float>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::DOUBLE:
			FlatVector::ScatterWriter<double>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::INTERVAL:
			FlatVector::ScatterWriter<interval_t>(vec).SetInvalid(row_idx);
			return;
		case PhysicalType::VARCHAR:
			FlatVector::ScatterWriter<string_t>(vec).SetInvalid(row_idx);
			return;
		default: {
			Vector null_src(Value(target_type), count_t(1));
			VectorOperations::Copy(null_src, vec, 1, 0, row_idx);
			return;
		}
		}
	}

	Value casted_storage;
	const Value &v = (val.type() == target_type) ? val : (casted_storage = val.DefaultCastAs(target_type));

	switch (target_type.InternalType()) {
	case PhysicalType::BOOL:
		FlatVector::ScatterWriter<bool>(vec)[row_idx] = v.GetValueUnsafe<bool>();
		return;
	case PhysicalType::INT8:
		FlatVector::ScatterWriter<int8_t>(vec)[row_idx] = v.GetValueUnsafe<int8_t>();
		return;
	case PhysicalType::INT16:
		FlatVector::ScatterWriter<int16_t>(vec)[row_idx] = v.GetValueUnsafe<int16_t>();
		return;
	case PhysicalType::INT32:
		FlatVector::ScatterWriter<int32_t>(vec)[row_idx] = v.GetValueUnsafe<int32_t>();
		return;
	case PhysicalType::INT64:
		FlatVector::ScatterWriter<int64_t>(vec)[row_idx] = v.GetValueUnsafe<int64_t>();
		return;
	case PhysicalType::UINT8:
		FlatVector::ScatterWriter<uint8_t>(vec)[row_idx] = v.GetValueUnsafe<uint8_t>();
		return;
	case PhysicalType::UINT16:
		FlatVector::ScatterWriter<uint16_t>(vec)[row_idx] = v.GetValueUnsafe<uint16_t>();
		return;
	case PhysicalType::UINT32:
		FlatVector::ScatterWriter<uint32_t>(vec)[row_idx] = v.GetValueUnsafe<uint32_t>();
		return;
	case PhysicalType::UINT64:
		FlatVector::ScatterWriter<uint64_t>(vec)[row_idx] = v.GetValueUnsafe<uint64_t>();
		return;
	case PhysicalType::INT128:
		FlatVector::ScatterWriter<hugeint_t>(vec)[row_idx] = v.GetValueUnsafe<hugeint_t>();
		return;
	case PhysicalType::UINT128:
		FlatVector::ScatterWriter<uhugeint_t>(vec)[row_idx] = v.GetValueUnsafe<uhugeint_t>();
		return;
	case PhysicalType::FLOAT:
		FlatVector::ScatterWriter<float>(vec)[row_idx] = v.GetValueUnsafe<float>();
		return;
	case PhysicalType::DOUBLE:
		FlatVector::ScatterWriter<double>(vec)[row_idx] = v.GetValueUnsafe<double>();
		return;
	case PhysicalType::INTERVAL:
		FlatVector::ScatterWriter<interval_t>(vec)[row_idx] = v.GetValueUnsafe<interval_t>();
		return;
	case PhysicalType::VARCHAR: {
		auto sw = FlatVector::ScatterWriter<string_t>(vec);
		const auto &str = StringValue::Get(v);
		sw[row_idx] = string_t(str.data(), NumericCast<uint32_t>(str.size()));
		return;
	}
	default: {
		Vector src(v, count_t(1));
		VectorOperations::Copy(src, vec, 1, 0, row_idx);
		return;
	}
	}
}

string SerializeTagStringList(const vector<string> &items) {
	if (items.empty()) {
		return "";
	}
	bool needs_json = (!items[0].empty() && items[0][0] == '[');
	if (!needs_json) {
		for (auto &item : items) {
			if (item.find(',') != string::npos) {
				needs_json = true;
				break;
			}
		}
	}
	if (!needs_json) {
		return StringUtil::Join(items, ",");
	}
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *arr = yyjson_mut_arr(doc);
	yyjson_mut_doc_set_root(doc, arr);
	for (auto &item : items) {
		yyjson_mut_arr_add_strncpy(doc, arr, item.data(), item.size());
	}
	char *raw = yyjson_mut_write(doc, 0, nullptr);
	string out = raw ? string(raw) : string();
	if (raw) {
		free(raw);
	}
	yyjson_mut_doc_free(doc);
	return out;
}

vector<string> DeserializeTagStringList(const string &raw) {
	vector<string> out;
	if (raw.empty()) {
		return out;
	}
	if (raw[0] == '[') {
		yyjson_doc *doc = yyjson_read(raw.data(), raw.size(), 0);
		if (doc) {
			yyjson_val *root = yyjson_doc_get_root(doc);
			if (root && yyjson_is_arr(root)) {
				idx_t idx = 0;
				idx_t max = 0;
				yyjson_val *v = nullptr;
				bool all_str = true;
				yyjson_arr_foreach(root, idx, max, v) {
					if (!yyjson_is_str(v)) {
						all_str = false;
						break;
					}
					out.emplace_back(yyjson_get_str(v), yyjson_get_len(v));
				}
				yyjson_doc_free(doc);
				if (all_str) {
					return out;
				}
				out.clear();
			} else {
				yyjson_doc_free(doc);
			}
		}
	}
	return StringUtil::Split(raw, ',');
}

} // namespace detail

//===--------------------------------------------------------------------===//
// PgOverlayHelpers
//===--------------------------------------------------------------------===//
bool PgOverlayHelpers::IsPgOverlayTable(const DuckTableEntry &table) {
	auto it = table.tags.find(PgOverlayTagKeys::IS_OVERLAY);
	if (it != table.tags.end() && it->second == "1") {
		return true;
	}
	auto legacy_it = table.tags.find(PgOverlayTagKeys::LEGACY_IS_OVERLAY);
	return legacy_it != table.tags.end() && legacy_it->second == "1";
}

bool PgOverlayHelpers::IsLivePgOverlay(const DuckTableEntry &table) {
	if (!IsPgOverlayTable(table)) {
		return false;
	}
	auto it = table.tags.find(PgOverlayTagKeys::IS_FROZEN);
	if (it != table.tags.end()) {
		return it->second != "1";
	}
	auto legacy_it = table.tags.find(PgOverlayTagKeys::LEGACY_IS_FROZEN);
	return legacy_it == table.tags.end() || legacy_it->second != "1";
}

PgOverlayTableConfig PgOverlayHelpers::ParseConfig(const DuckTableEntry &table) {
	PgOverlayTableConfig cfg;
	cfg.local_table_name = table.name.GetIdentifierName();
	auto get_tag = [&](const char *key, const char *legacy_key = nullptr) -> string {
		auto it = table.tags.find(key);
		if (it != table.tags.end()) {
			return it->second;
		}
		if (legacy_key) {
			auto lit = table.tags.find(legacy_key);
			if (lit != table.tags.end()) {
				return lit->second;
			}
		}
		return string();
	};
	cfg.conn_str = get_tag(PgOverlayTagKeys::CONN_STR, PgOverlayTagKeys::LEGACY_CONN_STR);
	auto engine_str = get_tag(PgOverlayTagKeys::ENGINE);
	cfg.engine = engine_str.empty() ? DetectEngineTypeFromUri(cfg.conn_str) : UpstreamEngineTypeFromString(engine_str);
	cfg.pg_schema = get_tag(PgOverlayTagKeys::PG_SCHEMA, PgOverlayTagKeys::LEGACY_PG_SCHEMA);
	cfg.pg_table = get_tag(PgOverlayTagKeys::PG_TABLE, PgOverlayTagKeys::LEGACY_PG_TABLE);
	cfg.is_frozen = (get_tag(PgOverlayTagKeys::IS_FROZEN, PgOverlayTagKeys::LEGACY_IS_FROZEN) == "1");

	cfg.pk_columns =
	    detail::DeserializeTagStringList(get_tag(PgOverlayTagKeys::PK_COLS, PgOverlayTagKeys::LEGACY_PK_COLS));
	cfg.pg_columns =
	    detail::DeserializeTagStringList(get_tag(PgOverlayTagKeys::PG_COLS, PgOverlayTagKeys::LEGACY_PG_COLS));
	cfg.native_types = detail::DeserializeTagStringList(get_tag(PgOverlayTagKeys::NATIVE_TYPES));
	cfg.iceberg_table_loc = get_tag(PgOverlayTagKeys::ICEBERG_TABLE_LOC);
	cfg.iceberg_metadata_loc = get_tag(PgOverlayTagKeys::ICEBERG_METADATA_LOC);
	auto snap_str = get_tag(PgOverlayTagKeys::ICEBERG_SNAPSHOT_ID);
	if (!snap_str.empty()) {
		cfg.iceberg_snapshot_id = SafeParseInt64(snap_str, "graft_iceberg_snapshot_id");
	}
	auto schema_id_str = get_tag(PgOverlayTagKeys::ICEBERG_SCHEMA_ID);
	if (!schema_id_str.empty()) {
		cfg.iceberg_schema_id = SafeParseInt32(schema_id_str, "graft_iceberg_schema_id");
	}
	cfg.iceberg_ref = get_tag(PgOverlayTagKeys::ICEBERG_REF);
	cfg.parquet_path = get_tag(PgOverlayTagKeys::PARQUET_PATH);
	cfg.parquet_root = get_tag(PgOverlayTagKeys::PARQUET_ROOT);
	cfg.parquet_hive_partitioning = (get_tag(PgOverlayTagKeys::PARQUET_HIVE_MODE) == "1");
	cfg.parquet_hive_columns = detail::DeserializeTagStringList(get_tag(PgOverlayTagKeys::PARQUET_HIVE_COLS));
	auto hive_types_str = get_tag(PgOverlayTagKeys::PARQUET_HIVE_TYPES);
	if (!hive_types_str.empty()) {
		cfg.parquet_hive_types = ParquetCatalogClient::DeserializeHiveTypesJson(hive_types_str);
	}
	auto union_str = get_tag(PgOverlayTagKeys::PARQUET_UNION_BY_NAME);
	cfg.parquet_union_by_name = union_str.empty() ? true : (union_str == "1");
	return cfg;
}

string PgOverlayTableConfig::NativeTypeOf(const string &column) const {
	for (idx_t i = 0; i < pg_columns.size() && i < native_types.size(); i++) {
		if (StringUtil::CIEquals(pg_columns[i], column)) {
			return native_types[i] == "?" ? string() : native_types[i];
		}
	}
	return string();
}

vector<pair<string, LogicalType>> PgOverlayHelpers::MapUpstreamColumns(const UpstreamQueryResult &res,
                                                                       const ColumnList &columns) {
	vector<pair<string, LogicalType>> column_map;
	column_map.reserve(res.columns.size());
	for (auto &col : res.columns) {
		Identifier ident(col.name);
		if (columns.ColumnExists(ident)) {
			auto &local_col = columns.GetColumn(ident);
			column_map.emplace_back(local_col.Name().GetIdentifierName(), local_col.Type());
		} else {
			column_map.emplace_back(col.name, col.duck_type);
		}
	}
	return column_map;
}

void PgOverlayHelpers::ParseUpstreamRow(const UpstreamDialect &dialect, const UpstreamQueryResult &res,
                                        const vector<pair<string, LogicalType>> &column_map, const UpstreamRow &row,
                                        unordered_map<string, Value> &out_values) {
	D_ASSERT(column_map.size() == res.columns.size());
	auto count = MinValue<idx_t>(column_map.size(), row.values.size());
	for (idx_t c = 0; c < count; c++) {
		auto &target = column_map[c];
		out_values[target.first] = row.is_null[c]
		                               ? Value(target.second)
		                               : dialect.ParseWireValue(row.values[c], target.second, &res.columns[c]);
	}
}

string PgOverlayHelpers::DeltaTableName(const string &local_table_name) {
	return "__delta_" + local_table_name;
}

string PgOverlayHelpers::ComputePkKey(const vector<string> &pk_cols, const unordered_map<string, Value> &row_values) {
	if (pk_cols.empty()) {
		return "";
	}
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *arr = yyjson_mut_arr(doc);
	yyjson_mut_doc_set_root(doc, arr);
	for (auto &pk_col : pk_cols) {
		auto it = row_values.find(pk_col);
		if (it == row_values.end() || it->second.IsNull()) {
			yyjson_mut_arr_add_null(doc, arr);
		} else {
			auto s = OverlayValueCodec::FormatCanonicalJsonText(it->second);
			yyjson_mut_arr_add_strcpy(doc, arr, s.c_str());
		}
	}
	char *raw = yyjson_mut_write(doc, 0, nullptr);
	string result = raw ? string(raw) : string();
	if (raw) {
		free(raw);
	}
	yyjson_mut_doc_free(doc);
	return result;
}

string PgOverlayHelpers::ComputeRowHash(const vector<string> &col_names,
                                        const unordered_map<string, Value> &row_values) {
	auto canonical = SerializeRowJson(col_names, row_values);
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	sha.AddString(canonical);
	char hex[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT];
	sha.FinishHex(hex);
	return string(hex, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT);
}

string PgOverlayHelpers::SerializeRowJson(const vector<string> &col_names,
                                          const unordered_map<string, Value> &row_values) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, obj);

	for (auto &col : col_names) {
		auto it = row_values.find(col);
		if (it == row_values.end() || it->second.IsNull()) {
			yyjson_mut_obj_add_null(doc, obj, col.c_str());
		} else {
			auto s = OverlayValueCodec::FormatCanonicalJsonText(it->second);
			yyjson_mut_obj_add_strcpy(doc, obj, col.c_str(), s.c_str());
		}
	}
	char *raw = yyjson_mut_write(doc, 0, nullptr);
	string result = raw ? string(raw) : string("{}");
	if (raw) {
		free(raw);
	}
	yyjson_mut_doc_free(doc);
	return result;
}

unordered_map<string, Value> PgOverlayHelpers::DeserializeRowJson(const string &json, const ColumnList &columns) {
	unordered_map<string, Value> result;
	if (json.empty()) {
		return result;
	}
	yyjson_doc *doc = yyjson_read(json.data(), json.size(), 0);
	if (!doc) {
		throw IOException("Corrupt PG overlay delta JSON payload");
	}
	yyjson_val *root = yyjson_doc_get_root(doc);
	if (root && yyjson_is_obj(root)) {
		for (auto &col : columns.Physical()) {
			const auto &cname = col.Name().GetIdentifierName();
			yyjson_val *val = yyjson_obj_get(root, cname.c_str());
			if (!val) {
				// Column did not exist when this delta row was written; leave absent so caller applies DEFAULT.
				continue;
			}
			if (yyjson_is_null(val)) {
				result[cname] = Value(col.Type());
			} else if (yyjson_is_str(val)) {
				string s(yyjson_get_str(val), yyjson_get_len(val));
				result[cname] = OverlayValueCodec::ParseCanonicalTextValue(s, col.Type());
			} else {
				result[cname] = Value(col.Type());
			}
		}
	}
	yyjson_doc_free(doc);
	return result;
}

optional_ptr<DuckTableEntry> PgOverlayHelpers::LookupDeltaTable(Catalog &catalog, optional_ptr<ClientContext> context,
                                                                const string &local_table_name) {
	CatalogTransaction tx = context ? catalog.GetCatalogTransaction(*context)
	                                : CatalogTransaction::GetSystemTransaction(catalog.GetDatabase());
	auto delta_name = PgOverlayHelpers::DeltaTableName(local_table_name);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(delta_name));
	const char *schema_candidates[] = {PgOverlayTagKeys::SCHEMA_NAME, PgOverlayTagKeys::LEGACY_SCHEMA_NAME};
	for (const char *schema_name : schema_candidates) {
		auto schema_entry = catalog.GetSchema(tx, Identifier(schema_name), OnEntryNotFound::RETURN_NULL);
		if (!schema_entry) {
			continue;
		}
		auto entry = schema_entry->LookupEntry(tx, lookup);
		if (entry && entry->type == CatalogType::TABLE_ENTRY) {
			return &entry->Cast<DuckTableEntry>();
		}
	}
	return nullptr;
}

PgOverlayDeltaMap PgOverlayHelpers::ReadDeltaMap(Catalog &catalog, optional_ptr<ClientContext> context,
                                                 const string &local_table_name) {
	PgOverlayDeltaMap delta_map;
	auto delta_table = LookupDeltaTable(catalog, context, local_table_name);
	if (!delta_table) {
		return delta_map;
	}

	auto &dt = delta_table->GetStorage();
	idx_t col_count = delta_table->GetTypes().size();
	bool has_base_json = col_count >= 6;
	vector<StorageIndex> col_ids = {StorageIndex(0), StorageIndex(1), StorageIndex(2), StorageIndex(3),
	                                StorageIndex(4)};
	if (has_base_json) {
		col_ids.push_back(StorageIndex(5));
	}

	struct RawDeltaRow {
		int64_t seq;
		string pk_key;
		string op;
		string base_hash;
		string row_json;
		string base_json;
	};
	vector<RawDeltaRow> raw_rows;

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), delta_table->GetTypes());

	// Use caller's transaction when available (so uncommitted writes in BEGIN..COMMIT are visible),
	// otherwise use an internal read-only connection for AT (BRANCH/COMMIT => ...) snapshot catalogs.
	auto scan_into = [&](ClientContext &scan_ctx, DuckTransaction &tx) {
		TableScanState scan_state;
		dt.InitializeScan(scan_ctx, tx, scan_state, col_ids);
		while (true) {
			chunk.Reset();
			dt.Scan(tx, chunk, scan_state);
			idx_t count = chunk.size();
			if (count == 0) {
				break;
			}
			auto seq_vals = chunk.data[0].Values<int64_t>();
			auto pk_vals = chunk.data[1].Values<string_t>();
			auto op_vals = chunk.data[2].Values<string_t>();
			auto hash_vals = chunk.data[3].Values<string_t>();
			auto row_json_vals = chunk.data[4].Values<string_t>();
			if (has_base_json) {
				auto base_json_vals = chunk.data[5].Values<string_t>();
				for (idx_t r = 0; r < count; r++) {
					RawDeltaRow rr;
					auto se = seq_vals[r];
					rr.seq = se.IsValid() ? se.GetValue() : 0;
					auto pke = pk_vals[r];
					if (pke.IsValid()) {
						auto sv = pke.GetValue();
						rr.pk_key.assign(sv.GetData(), sv.GetSize());
					}
					auto ope = op_vals[r];
					if (ope.IsValid()) {
						auto sv = ope.GetValue();
						rr.op.assign(sv.GetData(), sv.GetSize());
					}
					auto he = hash_vals[r];
					if (he.IsValid()) {
						auto sv = he.GetValue();
						rr.base_hash.assign(sv.GetData(), sv.GetSize());
					}
					auto rje = row_json_vals[r];
					if (rje.IsValid()) {
						auto sv = rje.GetValue();
						rr.row_json.assign(sv.GetData(), sv.GetSize());
					}
					auto bje = base_json_vals[r];
					if (bje.IsValid()) {
						auto sv = bje.GetValue();
						rr.base_json.assign(sv.GetData(), sv.GetSize());
					}
					raw_rows.push_back(std::move(rr));
				}
			} else {
				for (idx_t r = 0; r < count; r++) {
					RawDeltaRow rr;
					auto se = seq_vals[r];
					rr.seq = se.IsValid() ? se.GetValue() : 0;
					auto pke = pk_vals[r];
					if (pke.IsValid()) {
						auto sv = pke.GetValue();
						rr.pk_key.assign(sv.GetData(), sv.GetSize());
					}
					auto ope = op_vals[r];
					if (ope.IsValid()) {
						auto sv = ope.GetValue();
						rr.op.assign(sv.GetData(), sv.GetSize());
					}
					auto he = hash_vals[r];
					if (he.IsValid()) {
						auto sv = he.GetValue();
						rr.base_hash.assign(sv.GetData(), sv.GetSize());
					}
					auto rje = row_json_vals[r];
					if (rje.IsValid()) {
						auto sv = rje.GetValue();
						rr.row_json.assign(sv.GetData(), sv.GetSize());
					}
					raw_rows.push_back(std::move(rr));
				}
			}
		}
	};

	if (context) {
		auto &tx = DuckTransaction::Get(*context, catalog.GetAttached());
		scan_into(*context, tx);
	} else {
		// Snapshot catalog loaded from checkpoint has all rows committed at timestamp 0;
		// scan via an internal read-only connection transaction.
		Connection conn(Connection::CreateInternal(catalog.GetDatabase()));
		conn.context->transaction.BeginTransaction();
		conn.context->transaction.SetReadOnly();
		auto &tx = DuckTransaction::Get(*conn.context, catalog.GetAttached());
		scan_into(*conn.context, tx);
		conn.context->transaction.Rollback(nullptr);
	}

	std::sort(raw_rows.begin(), raw_rows.end(),
	          [](const RawDeltaRow &a, const RawDeltaRow &b) { return a.seq < b.seq; });

	for (auto &rr : raw_rows) {
		if (rr.seq > delta_map.max_seq) {
			delta_map.max_seq = rr.seq;
		}
		// For keyless tables (empty pk_key), synthesize a unique local slot key so inserts are preserved.
		string key = rr.pk_key.empty() ? ("__local_seq_" + to_string(rr.seq)) : rr.pk_key;
		auto it = delta_map.entries.find(key);
		if (it == delta_map.entries.end()) {
			PgOverlayDeltaState st;
			st.pk_key = key;
			st.last_seq = rr.seq;
			st.orig_base_hash = rr.base_hash;
			st.orig_base_json = rr.base_json;
			if (rr.op == "DELETE") {
				st.is_deleted = true;
				st.op = "DELETE";
			} else {
				st.is_deleted = false;
				st.op = rr.op;
				st.latest_row_json = rr.row_json;
			}
			delta_map.insertion_order.push_back(key);
			delta_map.entries.emplace(key, std::move(st));
		} else {
			auto &st = it->second;
			st.last_seq = rr.seq;
			if (st.orig_base_hash.empty() && !rr.base_hash.empty()) {
				st.orig_base_hash = rr.base_hash;
			}
			if (st.orig_base_json.empty() && !rr.base_json.empty()) {
				st.orig_base_json = rr.base_json;
			}
			if (rr.op == "DELETE") {
				st.is_deleted = true;
				st.op = "DELETE";
				st.latest_row_json.clear();
			} else {
				st.is_deleted = false;
				st.op = st.orig_base_hash.empty() ? "INSERT" : "UPDATE";
				st.latest_row_json = rr.row_json;
			}
		}
	}
	return delta_map;
}

void PgOverlayHelpers::AppendDeltaRecord(ClientContext &context, DuckTableEntry &overlay_table, int64_t seq,
                                         const string &pk_key, const string &op, const string &base_row_hash,
                                         const string &row_json, const string &base_row_json) {
	auto &catalog = overlay_table.ParentCatalog();
	auto delta_table = LookupDeltaTable(catalog, &context, overlay_table.name.GetIdentifierName());
	if (!delta_table) {
		throw InternalException("PG overlay delta table for \"%s\" not found", overlay_table.name.GetIdentifierName());
	}

	auto &dt = delta_table->GetStorage();
	DataChunk append_chunk;
	append_chunk.Initialize(Allocator::Get(context), delta_table->GetTypes());
	{
		auto seq_w = FlatVector::Writer<int64_t>(append_chunk.data[0], 1);
		auto pk_w = FlatVector::Writer<string_t>(append_chunk.data[1], 1);
		auto op_w = FlatVector::Writer<string_t>(append_chunk.data[2], 1);
		auto hash_w = FlatVector::Writer<string_t>(append_chunk.data[3], 1);
		auto row_w = FlatVector::Writer<string_t>(append_chunk.data[4], 1);
		seq_w.WriteValue(seq);
		pk_w.WriteValue(string_t(pk_key.data(), NumericCast<uint32_t>(pk_key.size())));
		op_w.WriteValue(string_t(op.data(), NumericCast<uint32_t>(op.size())));
		hash_w.WriteValue(string_t(base_row_hash.data(), NumericCast<uint32_t>(base_row_hash.size())));
		row_w.WriteValue(string_t(row_json.data(), NumericCast<uint32_t>(row_json.size())));
		if (delta_table->GetTypes().size() >= 6) {
			auto base_w = FlatVector::Writer<string_t>(append_chunk.data[5], 1);
			base_w.WriteValue(string_t(base_row_json.data(), NumericCast<uint32_t>(base_row_json.size())));
		}
	}
	append_chunk.CheckCardinality(1);

	LocalAppendState append_state;
	vector<unique_ptr<BoundConstraint>> empty_constraints;
	dt.InitializeLocalAppend(append_state, *delta_table, context, empty_constraints);
	dt.LocalAppend(append_state, *delta_table, context, append_chunk, false);
	dt.FinalizeLocalAppend(append_state);
}

} // namespace duckdb
