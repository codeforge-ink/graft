#include "duckdb/branch/pg_overlay/pg_overlay.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/branch/upstream/upstream_pool.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "mbedtls_wrapper.hpp"
#include "yyjson.hpp"

#include <algorithm>

namespace duckdb {

using namespace duckdb_yyjson;

//===--------------------------------------------------------------------===//
// PgOverlayDmlRegistry
//===--------------------------------------------------------------------===//
PgOverlayDmlRegistry &PgOverlayDmlRegistry::Get() {
	static PgOverlayDmlRegistry instance;
	return instance;
}

row_t PgOverlayDmlRegistry::RegisterRow(PgOverlayDmlRow row) {
	lock_guard<mutex> guard(lock);
	static constexpr idx_t MAX_REGISTRY_ROWS = 2000000;
	while (rows.size() >= MAX_REGISTRY_ROWS && !insertion_order.empty()) {
		row_t oldest_id = insertion_order.front();
		insertion_order.pop_front();
		rows.erase(oldest_id);
	}
	row_t id = next_row_id++;
	rows.emplace(id, std::move(row));
	insertion_order.push_back(id);
	return id;
}

bool PgOverlayDmlRegistry::TryGetRow(row_t row_id, PgOverlayDmlRow &out_row) {
	lock_guard<mutex> guard(lock);
	auto it = rows.find(row_id);
	if (it == rows.end()) {
		return false;
	}
	out_row = it->second;
	return true;
}

void PgOverlayDmlRegistry::ClearTableRows() {
	lock_guard<mutex> guard(lock);
	rows.clear();
	insertion_order.clear();
}

//===--------------------------------------------------------------------===//
// PgOverlayHelpers
//===--------------------------------------------------------------------===//
bool PgOverlayHelpers::IsPgOverlayTable(const DuckTableEntry &table) {
	auto it = table.tags.find(PgOverlayTagKeys::IS_OVERLAY);
	return it != table.tags.end() && it->second == "1";
}

bool PgOverlayHelpers::IsLivePgOverlay(const DuckTableEntry &table) {
	if (!IsPgOverlayTable(table)) {
		return false;
	}
	auto it = table.tags.find(PgOverlayTagKeys::IS_FROZEN);
	return it == table.tags.end() || it->second != "1";
}

PgOverlayTableConfig PgOverlayHelpers::ParseConfig(const DuckTableEntry &table) {
	PgOverlayTableConfig cfg;
	cfg.local_table_name = table.name.GetIdentifierName();
	auto get_tag = [&](const char *key) -> string {
		auto it = table.tags.find(key);
		return it != table.tags.end() ? it->second : string();
	};
	cfg.conn_str = get_tag(PgOverlayTagKeys::CONN_STR);
	auto engine_str = get_tag(PgOverlayTagKeys::ENGINE);
	cfg.engine = engine_str.empty() ? DetectEngineTypeFromUri(cfg.conn_str) : UpstreamEngineTypeFromString(engine_str);
	cfg.pg_schema = get_tag(PgOverlayTagKeys::PG_SCHEMA);
	cfg.pg_table = get_tag(PgOverlayTagKeys::PG_TABLE);
	cfg.is_frozen = (get_tag(PgOverlayTagKeys::IS_FROZEN) == "1");

	auto pk_str = get_tag(PgOverlayTagKeys::PK_COLS);
	if (!pk_str.empty()) {
		cfg.pk_columns = StringUtil::Split(pk_str, ',');
	}
	auto pg_cols_str = get_tag(PgOverlayTagKeys::PG_COLS);
	if (!pg_cols_str.empty()) {
		cfg.pg_columns = StringUtil::Split(pg_cols_str, ',');
	}
	auto native_types_str = get_tag(PgOverlayTagKeys::NATIVE_TYPES);
	if (!native_types_str.empty()) {
		cfg.native_types = StringUtil::Split(native_types_str, ',');
	}
	cfg.iceberg_table_loc = get_tag(PgOverlayTagKeys::ICEBERG_TABLE_LOC);
	cfg.iceberg_metadata_loc = get_tag(PgOverlayTagKeys::ICEBERG_METADATA_LOC);
	auto snap_str = get_tag(PgOverlayTagKeys::ICEBERG_SNAPSHOT_ID);
	if (!snap_str.empty()) {
		cfg.iceberg_snapshot_id = std::stoll(snap_str);
	}
	auto schema_id_str = get_tag(PgOverlayTagKeys::ICEBERG_SCHEMA_ID);
	if (!schema_id_str.empty()) {
		cfg.iceberg_schema_id = static_cast<int32_t>(std::stoi(schema_id_str));
	}
	cfg.iceberg_ref = get_tag(PgOverlayTagKeys::ICEBERG_REF);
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

static optional_ptr<DuckTableEntry> LookupDeltaTable(Catalog &catalog, optional_ptr<ClientContext> context,
                                                     const string &local_table_name) {
	CatalogTransaction tx = context ? catalog.GetCatalogTransaction(*context)
	                                : CatalogTransaction::GetSystemTransaction(catalog.GetDatabase());
	auto schema_entry = catalog.GetSchema(tx, Identifier(PgOverlayTagKeys::SCHEMA_NAME), OnEntryNotFound::RETURN_NULL);
	if (!schema_entry) {
		return nullptr;
	}
	auto delta_name = PgOverlayHelpers::DeltaTableName(local_table_name);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(delta_name));
	auto entry = schema_entry->LookupEntry(tx, lookup);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return &entry->Cast<DuckTableEntry>();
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
	append_chunk.SetValue(0, 0, Value::BIGINT(seq));
	append_chunk.SetValue(1, 0, Value(pk_key));
	append_chunk.SetValue(2, 0, Value(op));
	append_chunk.SetValue(3, 0, Value(base_row_hash));
	append_chunk.SetValue(4, 0, Value(row_json));
	if (delta_table->GetTypes().size() >= 6) {
		append_chunk.SetValue(5, 0, Value(base_row_json));
	}
	append_chunk.SetChildCardinality(1);

	LocalAppendState append_state;
	vector<unique_ptr<BoundConstraint>> empty_constraints;
	dt.InitializeLocalAppend(append_state, *delta_table, context, empty_constraints);
	dt.LocalAppend(append_state, *delta_table, context, append_chunk, false);
	dt.FinalizeLocalAppend(append_state);
}

//===--------------------------------------------------------------------===//
// Merge-on-Read Scan TableFunction with Predicate & Projection Pushdown
//===--------------------------------------------------------------------===//
namespace {

string TryTranslateBoundExprToUpstreamSql(const UpstreamDialect &dialect, const string &col_name,
                                          const LogicalType &col_type, const string &native_type,
                                          const Expression &expr) {
	auto qcol = dialect.QuoteIdent(col_name);
	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &cmp = expr.Cast<BoundFunctionExpression>();
		if (!dialect.CanPushFilterOp(col_type, native_type, cmp.GetExpressionType())) {
			return "";
		}
		string op;
		switch (cmp.GetExpressionType()) {
		case ExpressionType::COMPARE_EQUAL:
			op = "=";
			break;
		case ExpressionType::COMPARE_NOTEQUAL:
			op = "<>";
			break;
		case ExpressionType::COMPARE_LESSTHAN:
			op = "<";
			break;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			op = "<=";
			break;
		case ExpressionType::COMPARE_GREATERTHAN:
			op = ">";
			break;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			op = ">=";
			break;
		default:
			return "";
		}
		auto &lhs = BoundComparisonExpression::Left(cmp);
		auto &rhs = BoundComparisonExpression::Right(cmp);
		if (lhs.GetExpressionClass() == ExpressionClass::BOUND_REF &&
		    rhs.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			auto &val = rhs.Cast<BoundConstantExpression>().GetValue();
			return StringUtil::Format("%s %s %s", qcol, op, dialect.FormatLiteral(val));
		}
		return "";
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR: {
		auto &bop = expr.Cast<BoundOperatorExpression>();
		auto &children = bop.GetChildren();
		if (!dialect.CanPushFilterOp(col_type, native_type, bop.GetExpressionType())) {
			return "";
		}
		if (bop.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL && children.size() == 1 &&
		    children[0]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			return qcol + " IS NULL";
		}
		if (bop.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL && children.size() == 1 &&
		    children[0]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			return qcol + " IS NOT NULL";
		}
		if (bop.GetExpressionType() == ExpressionType::COMPARE_IN && children.size() >= 2 &&
		    children[0]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			string list;
			for (idx_t i = 1; i < children.size(); i++) {
				if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return "";
				}
				if (i > 1) {
					list += ", ";
				}
				list += dialect.FormatLiteral(children[i]->Cast<BoundConstantExpression>().GetValue());
			}
			return StringUtil::Format("%s IN (%s)", qcol, list);
		}
		return "";
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		bool is_and = (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND);
		vector<string> parts;
		for (auto &child : conj.GetChildren()) {
			auto sub = TryTranslateBoundExprToUpstreamSql(dialect, col_name, col_type, native_type, *child);
			if (sub.empty()) {
				if (!is_and) {
					return "";
				}
				continue;
			}
			parts.push_back("(" + sub + ")");
		}
		return parts.empty() ? "" : StringUtil::Join(parts, is_and ? " AND " : " OR ");
	}
	default:
		return "";
	}
}

string TryTranslateFilterToUpstreamSql(const UpstreamDialect &dialect, const string &col_name,
                                       const LogicalType &col_type, const string &native_type,
                                       const TableFilter &filter) {
	try {
		if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
			auto &ef = filter.Cast<ExpressionFilter>();
			if (ef.expr) {
				return TryTranslateBoundExprToUpstreamSql(dialect, col_name, col_type, native_type, *ef.expr);
			}
			return "";
		}
		auto ef = ExpressionFilter::FromTableFilter(filter, col_type);
		return (ef && ef->expr)
		           ? TryTranslateBoundExprToUpstreamSql(dialect, col_name, col_type, native_type, *ef->expr)
		           : "";
	} catch (Exception &) {
		// Unrepresentable upstream literals (e.g. NaN, infinity) are evaluated locally instead.
		return "";
	}
}

void PgOverlayAppendJsonEscaped(string &out, const char *data, idx_t len) {
	static const char HEX_UPPER[] = "0123456789ABCDEF";
	out.push_back('"');
	for (idx_t i = 0; i < len; i++) {
		unsigned char ch = static_cast<unsigned char>(data[i]);
		switch (ch) {
		case '"':
			out.append("\\\"");
			break;
		case '\\':
			out.append("\\\\");
			break;
		case '\b':
			out.append("\\b");
			break;
		case '\f':
			out.append("\\f");
			break;
		case '\n':
			out.append("\\n");
			break;
		case '\r':
			out.append("\\r");
			break;
		case '\t':
			out.append("\\t");
			break;
		default:
			if (ch < 0x20) {
				out.append("\\u00");
				out.push_back(HEX_UPPER[(ch >> 4) & 0xF]);
				out.push_back(HEX_UPPER[ch & 0xF]);
			} else {
				out.push_back(static_cast<char>(ch));
			}
			break;
		}
	}
	out.push_back('"');
}

template <class T>
void PgOverlayDecodeFastNumericBatch(const UpstreamDialect &dialect, const UpstreamQueryResult &up_res, idx_t col_idx,
                                     const LogicalType &target_type, idx_t base_r, idx_t count, Vector &vec) {
	const auto &col_desc = up_res.columns[col_idx];
	auto writer = FlatVector::Writer<T>(vec, count);
	for (idx_t i = 0; i < count; i++) {
		const auto &row = up_res.rows[base_r + i];
		if (col_idx >= row.values.size() || row.is_null[col_idx]) {
			writer.WriteNull();
			continue;
		}
		const auto &raw = row.values[col_idx];
		T parsed;
		if (TryCast::Operation<string_t, T>(string_t(raw.data(), NumericCast<uint32_t>(raw.size())), parsed, false)) {
			writer.WriteValue(parsed);
		} else {
			writer.WriteValue(dialect.ParseWireValue(raw, target_type, &col_desc).template GetValue<T>());
		}
	}
}

void PgOverlayDecodeUpstreamColumnBatch(const UpstreamDialect &dialect, const UpstreamQueryResult &up_res,
                                        idx_t col_idx, const LogicalType &target_type, idx_t base_r, idx_t count,
                                        Vector &vec) {
	const auto &col_desc = up_res.columns[col_idx];
	const bool is_mysql_bit =
	    (dialect.EngineType() == UpstreamEngineType::MYSQL && col_desc.native_type == MysqlFieldType::BIT);
	const bool can_fast_cast = !col_desc.is_binary_wire && !is_mysql_bit;

	if (can_fast_cast) {
		switch (target_type.id()) {
		case LogicalTypeId::VARCHAR: {
			auto writer = FlatVector::Writer<string_t>(vec, count);
			for (idx_t i = 0; i < count; i++) {
				const auto &row = up_res.rows[base_r + i];
				if (col_idx >= row.values.size() || row.is_null[col_idx]) {
					writer.WriteNull();
				} else {
					const auto &raw = row.values[col_idx];
					writer.WriteValue(string_t(raw.data(), NumericCast<uint32_t>(raw.size())));
				}
			}
			return;
		}
		case LogicalTypeId::INTEGER:
			PgOverlayDecodeFastNumericBatch<int32_t>(dialect, up_res, col_idx, target_type, base_r, count, vec);
			return;
		case LogicalTypeId::BIGINT:
			PgOverlayDecodeFastNumericBatch<int64_t>(dialect, up_res, col_idx, target_type, base_r, count, vec);
			return;
		case LogicalTypeId::DOUBLE:
			PgOverlayDecodeFastNumericBatch<double>(dialect, up_res, col_idx, target_type, base_r, count, vec);
			return;
		case LogicalTypeId::BOOLEAN:
			PgOverlayDecodeFastNumericBatch<bool>(dialect, up_res, col_idx, target_type, base_r, count, vec);
			return;
		default:
			break;
		}
	}

	for (idx_t i = 0; i < count; i++) {
		const auto &row = up_res.rows[base_r + i];
		if (col_idx >= row.values.size() || row.is_null[col_idx]) {
			FlatVector::SetNull(vec, i, true);
		} else {
			vec.SetValue(i, dialect.ParseWireValue(row.values[col_idx], target_type, &col_desc));
		}
	}
}

shared_ptr<ColumnDataCollection> PgOverlayBuildBaseCollection(ClientContext &context, const UpstreamDialect &dialect,
                                                              const UpstreamQueryResult &up_res,
                                                              const ColumnList &columns,
                                                              vector<string> &out_col_names) {
	auto col_map = PgOverlayHelpers::MapUpstreamColumns(up_res, columns);
	out_col_names.clear();
	out_col_names.reserve(col_map.size());
	vector<LogicalType> col_types;
	col_types.reserve(col_map.size());
	for (auto &cm : col_map) {
		out_col_names.push_back(cm.first);
		col_types.push_back(cm.second);
	}

	auto collection = make_shared_ptr<ColumnDataCollection>(BufferManager::GetBufferManager(context), col_types,
	                                                        ColumnDataCollectionLifetime::REGULAR);
	idx_t total_rows = up_res.rows.size();
	if (total_rows == 0) {
		return collection;
	}

	DataChunk batch;
	batch.Initialize(Allocator::Get(context), col_types);
	ColumnDataAppendState append_state;
	collection->InitializeAppend(append_state);

	for (idx_t base_r = 0; base_r < total_rows; base_r += STANDARD_VECTOR_SIZE) {
		idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, total_rows - base_r);
		batch.Reset();
		for (idx_t c = 0; c < col_types.size(); c++) {
			PgOverlayDecodeUpstreamColumnBatch(dialect, up_res, c, col_types[c], base_r, count, batch.data[c]);
		}
		batch.SetChildCardinality(count);
		collection->Append(append_state, batch);
	}
	return collection;
}

struct DeltaPkMask {
	enum class Kind : uint8_t { NONE, INT64, UINT64, VARCHAR, GENERAL };

	Kind kind = Kind::NONE;
	LogicalType single_pk_type;
	idx_t single_pk_scan_idx = DConstants::INVALID_INDEX;
	bool has_null_pk = false;
	unordered_set<int64_t> int_pks;
	unordered_set<uint64_t> uint_pks;
	unordered_set<string> str_pks;
	string str_scratch;

	// General / composite PK fallback
	vector<idx_t> pk_scan_indices;
	vector<LogicalType> pk_types;
	vector<Value> pk_defaults;
	unordered_set<string> general_pks;

	SelectionVector sel_buf;

	static bool IsSignedFastInt(LogicalTypeId id) {
		return id == LogicalTypeId::TINYINT || id == LogicalTypeId::SMALLINT || id == LogicalTypeId::INTEGER ||
		       id == LogicalTypeId::BIGINT;
	}
	static bool IsUnsignedFastInt(LogicalTypeId id) {
		return id == LogicalTypeId::UTINYINT || id == LogicalTypeId::USMALLINT || id == LogicalTypeId::UINTEGER ||
		       id == LogicalTypeId::UBIGINT;
	}

	void Initialize(const PgOverlayDeltaMap &delta_map, const vector<string> &pk_columns, const ColumnList &columns,
	                const vector<idx_t> &phys_to_scan_idx, const vector<Value> &col_defaults) {
		if (delta_map.entries.empty() || pk_columns.empty()) {
			kind = Kind::NONE;
			return;
		}
		sel_buf.Initialize(STANDARD_VECTOR_SIZE);

		pk_scan_indices.reserve(pk_columns.size());
		pk_types.reserve(pk_columns.size());
		pk_defaults.reserve(pk_columns.size());
		for (auto &pk_name : pk_columns) {
			Identifier ident(pk_name);
			if (columns.ColumnExists(ident)) {
				auto &col_def = columns.GetColumn(ident);
				auto phys_idx = col_def.Physical().index;
				pk_scan_indices.push_back(phys_idx < phys_to_scan_idx.size() ? phys_to_scan_idx[phys_idx]
				                                                             : DConstants::INVALID_INDEX);
				pk_types.push_back(col_def.Type());
				pk_defaults.push_back(phys_idx < col_defaults.size() ? col_defaults[phys_idx] : Value(col_def.Type()));
			} else {
				pk_scan_indices.push_back(DConstants::INVALID_INDEX);
				pk_types.push_back(LogicalType::VARCHAR);
				pk_defaults.push_back(Value(LogicalType::VARCHAR));
			}
		}

		if (pk_columns.size() == 1 && pk_scan_indices[0] != DConstants::INVALID_INDEX) {
			single_pk_scan_idx = pk_scan_indices[0];
			single_pk_type = pk_types[0];
			auto tid = single_pk_type.id();

			if (IsSignedFastInt(tid) && TryBuildSignedIntSet(delta_map)) {
				kind = Kind::INT64;
				return;
			}
			if (IsUnsignedFastInt(tid) && TryBuildUnsignedIntSet(delta_map)) {
				kind = Kind::UINT64;
				return;
			}
			if (tid == LogicalTypeId::VARCHAR && TryBuildStringSet(delta_map)) {
				kind = Kind::VARCHAR;
				return;
			}
		}

		kind = Kind::GENERAL;
		general_pks.reserve(delta_map.entries.size());
		for (auto &kv : delta_map.entries) {
			general_pks.insert(kv.first);
		}
	}

	void FilterChunk(DataChunk &chunk, idx_t count, SelectionVector &out_sel, idx_t &out_keep_count) {
		if (kind == Kind::NONE || count == 0) {
			out_keep_count = count;
			return;
		}
		if (count > sel_buf.Capacity()) {
			sel_buf.Initialize(count);
		}
		idx_t keep = 0;
		switch (kind) {
		case Kind::INT64:
			keep = FilterSignedInt(chunk.data[single_pk_scan_idx], count);
			break;
		case Kind::UINT64:
			keep = FilterUnsignedInt(chunk.data[single_pk_scan_idx], count);
			break;
		case Kind::VARCHAR:
			keep = FilterVarchar(chunk.data[single_pk_scan_idx], count);
			break;
		case Kind::GENERAL:
			keep = FilterGeneral(chunk, count);
			break;
		default:
			out_keep_count = count;
			return;
		}
		out_keep_count = keep;
		if (keep > 0 && keep < count) {
			out_sel.Initialize(sel_buf);
		}
	}

private:
	bool TryBuildSignedIntSet(const PgOverlayDeltaMap &delta_map) {
		int_pks.clear();
		has_null_pk = false;
		int_pks.reserve(delta_map.entries.size());
		for (auto &kv : delta_map.entries) {
			yyjson_doc *doc = yyjson_read(kv.first.data(), kv.first.size(), 0);
			if (!doc) {
				return false;
			}
			yyjson_val *root = yyjson_doc_get_root(doc);
			bool ok = (root && yyjson_is_arr(root) && yyjson_arr_size(root) == 1);
			if (ok) {
				yyjson_val *elem = yyjson_arr_get_first(root);
				if (yyjson_is_null(elem)) {
					has_null_pk = true;
				} else if (yyjson_is_str(elem)) {
					int64_t parsed = 0;
					string_t sv(yyjson_get_str(elem), NumericCast<uint32_t>(yyjson_get_len(elem)));
					ok = TryCast::Operation<string_t, int64_t>(sv, parsed, false);
					if (ok) {
						int_pks.insert(parsed);
					}
				} else {
					ok = false;
				}
			}
			yyjson_doc_free(doc);
			if (!ok) {
				int_pks.clear();
				return false;
			}
		}
		return true;
	}

	bool TryBuildUnsignedIntSet(const PgOverlayDeltaMap &delta_map) {
		uint_pks.clear();
		has_null_pk = false;
		uint_pks.reserve(delta_map.entries.size());
		for (auto &kv : delta_map.entries) {
			yyjson_doc *doc = yyjson_read(kv.first.data(), kv.first.size(), 0);
			if (!doc) {
				return false;
			}
			yyjson_val *root = yyjson_doc_get_root(doc);
			bool ok = (root && yyjson_is_arr(root) && yyjson_arr_size(root) == 1);
			if (ok) {
				yyjson_val *elem = yyjson_arr_get_first(root);
				if (yyjson_is_null(elem)) {
					has_null_pk = true;
				} else if (yyjson_is_str(elem)) {
					uint64_t parsed = 0;
					string_t sv(yyjson_get_str(elem), NumericCast<uint32_t>(yyjson_get_len(elem)));
					ok = TryCast::Operation<string_t, uint64_t>(sv, parsed, false);
					if (ok) {
						uint_pks.insert(parsed);
					}
				} else {
					ok = false;
				}
			}
			yyjson_doc_free(doc);
			if (!ok) {
				uint_pks.clear();
				return false;
			}
		}
		return true;
	}

	bool TryBuildStringSet(const PgOverlayDeltaMap &delta_map) {
		str_pks.clear();
		has_null_pk = false;
		str_pks.reserve(delta_map.entries.size());
		for (auto &kv : delta_map.entries) {
			yyjson_doc *doc = yyjson_read(kv.first.data(), kv.first.size(), 0);
			if (!doc) {
				return false;
			}
			yyjson_val *root = yyjson_doc_get_root(doc);
			bool ok = (root && yyjson_is_arr(root) && yyjson_arr_size(root) == 1);
			if (ok) {
				yyjson_val *elem = yyjson_arr_get_first(root);
				if (yyjson_is_null(elem)) {
					has_null_pk = true;
				} else if (yyjson_is_str(elem)) {
					str_pks.emplace(yyjson_get_str(elem), yyjson_get_len(elem));
				} else {
					ok = false;
				}
			}
			yyjson_doc_free(doc);
			if (!ok) {
				str_pks.clear();
				return false;
			}
		}
		return true;
	}

	template <class T>
	idx_t FilterSignedTyped(Vector &vec, idx_t count) {
		auto vals = vec.Values<T>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = !e.IsValid() ? has_null_pk : (int_pks.count(static_cast<int64_t>(e.GetValue())) > 0);
			if (!masked) {
				sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	template <class T>
	idx_t FilterUnsignedTyped(Vector &vec, idx_t count) {
		auto vals = vec.Values<T>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = !e.IsValid() ? has_null_pk : (uint_pks.count(static_cast<uint64_t>(e.GetValue())) > 0);
			if (!masked) {
				sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	idx_t FilterSignedInt(Vector &vec, idx_t count) {
		switch (single_pk_type.id()) {
		case LogicalTypeId::TINYINT:
			return FilterSignedTyped<int8_t>(vec, count);
		case LogicalTypeId::SMALLINT:
			return FilterSignedTyped<int16_t>(vec, count);
		case LogicalTypeId::INTEGER:
			return FilterSignedTyped<int32_t>(vec, count);
		case LogicalTypeId::BIGINT:
			return FilterSignedTyped<int64_t>(vec, count);
		default:
			throw InternalException("Unexpected signed PK type in DeltaPkMask");
		}
	}

	idx_t FilterUnsignedInt(Vector &vec, idx_t count) {
		switch (single_pk_type.id()) {
		case LogicalTypeId::UTINYINT:
			return FilterUnsignedTyped<uint8_t>(vec, count);
		case LogicalTypeId::USMALLINT:
			return FilterUnsignedTyped<uint16_t>(vec, count);
		case LogicalTypeId::UINTEGER:
			return FilterUnsignedTyped<uint32_t>(vec, count);
		case LogicalTypeId::UBIGINT:
			return FilterUnsignedTyped<uint64_t>(vec, count);
		default:
			throw InternalException("Unexpected unsigned PK type in DeltaPkMask");
		}
	}

	idx_t FilterVarchar(Vector &vec, idx_t count) {
		auto vals = vec.Values<string_t>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = false;
			if (!e.IsValid()) {
				masked = has_null_pk;
			} else {
				const auto &sv = e.GetValue();
				str_scratch.assign(sv.GetData(), sv.GetSize());
				masked = (str_pks.count(str_scratch) > 0);
			}
			if (!masked) {
				sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	idx_t FilterGeneral(DataChunk &chunk, idx_t count) {
		vector<UnifiedVectorFormat> formats(pk_scan_indices.size());
		for (idx_t k = 0; k < pk_scan_indices.size(); k++) {
			if (pk_scan_indices[k] != DConstants::INVALID_INDEX) {
				chunk.data[pk_scan_indices[k]].ToUnifiedFormat(formats[k]);
			}
		}
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			str_scratch.clear();
			str_scratch.push_back('[');
			for (idx_t k = 0; k < pk_scan_indices.size(); k++) {
				if (k > 0) {
					str_scratch.push_back(',');
				}
				idx_t sidx = pk_scan_indices[k];
				if (sidx == DConstants::INVALID_INDEX) {
					if (pk_defaults[k].IsNull()) {
						str_scratch.append("null");
					} else {
						auto text = OverlayValueCodec::FormatCanonicalJsonText(pk_defaults[k]);
						PgOverlayAppendJsonEscaped(str_scratch, text.data(), text.size());
					}
					continue;
				}
				auto &vf = formats[k];
				auto vidx = vf.sel->get_index(r);
				if (!vf.validity.RowIsValid(vidx)) {
					str_scratch.append("null");
					continue;
				}
				switch (pk_types[k].id()) {
				case LogicalTypeId::VARCHAR: {
					auto *data = UnifiedVectorFormat::GetData<string_t>(vf);
					const auto &sv = data[vidx];
					PgOverlayAppendJsonEscaped(str_scratch, sv.GetData(), sv.GetSize());
					break;
				}
				case LogicalTypeId::BLOB: {
					auto *data = UnifiedVectorFormat::GetData<string_t>(vf);
					const auto &sv = data[vidx];
					str_scratch.append("\"\\\\x");
					str_scratch.append(OverlayValueCodec::BytesToHexLower(
					    reinterpret_cast<const uint8_t *>(sv.GetData()), sv.GetSize()));
					str_scratch.push_back('"');
					break;
				}
				case LogicalTypeId::INTEGER: {
					auto *data = UnifiedVectorFormat::GetData<int32_t>(vf);
					str_scratch.push_back('"');
					str_scratch.append(to_string(data[vidx]));
					str_scratch.push_back('"');
					break;
				}
				case LogicalTypeId::BIGINT: {
					auto *data = UnifiedVectorFormat::GetData<int64_t>(vf);
					str_scratch.push_back('"');
					str_scratch.append(to_string(data[vidx]));
					str_scratch.push_back('"');
					break;
				}
				default: {
					auto val = chunk.data[sidx].GetValue(r);
					auto text = OverlayValueCodec::FormatCanonicalJsonText(val);
					PgOverlayAppendJsonEscaped(str_scratch, text.data(), text.size());
					break;
				}
				}
			}
			str_scratch.push_back(']');
			if (general_pks.count(str_scratch) == 0) {
				sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}
};

struct CompiledOverlayFilter {
	idx_t output_proj_idx = 0;
	idx_t phys_col_idx = 0;
	unique_ptr<ExpressionFilter> owned_filter;
	unique_ptr<TableFilterState> state;

	CompiledOverlayFilter(ClientContext &context, idx_t output_proj_idx_p, idx_t phys_col_idx_p,
	                      const LogicalType &col_type, const TableFilter &filter)
	    : output_proj_idx(output_proj_idx_p), phys_col_idx(phys_col_idx_p) {
		const TableFilter *eff_filter = &filter;
		if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
			owned_filter = ExpressionFilter::FromTableFilter(filter, col_type);
			eff_filter = owned_filter.get();
		}
		state = TableFilterState::Initialize(context, *eff_filter);
	}
};

struct PgOverlayScanBindData : public TableFunctionData {
	explicit PgOverlayScanBindData(DuckTableEntry &table_p) : table(table_p) {
	}

	DuckTableEntry &table;

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<PgOverlayScanBindData>();
		return &table == &other.table;
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<PgOverlayScanBindData>(table);
	}
};

struct PgOverlayScanGlobalState : public GlobalTableFunctionState {
	vector<column_t> column_ids;
	bool need_row_id = false;
	PgOverlayTableConfig cfg;

	vector<string> physical_col_names;
	vector<LogicalType> physical_col_types;
	vector<Value> col_defaults;

	shared_ptr<const ColumnDataCollection> base_collection;
	shared_ptr<void> base_cache_pin;
	vector<column_t> base_scan_cids;
	vector<idx_t> out_to_base_scan_idx;
	vector<idx_t> phys_to_base_scan_idx;

	unique_ptr<DeltaPkMask> pk_mask;

	shared_ptr<ColumnDataCollection> delta_collection;
	vector<column_t> delta_scan_cids;
	vector<idx_t> out_to_delta_scan_idx;
	vector<idx_t> phys_to_delta_scan_idx;
	vector<string> delta_pk_keys;
	vector<string> delta_base_hashes;

	idx_t MaxThreads() const override {
		return 1;
	}
};

struct PgOverlayScanLocalState : public LocalTableFunctionState {
	ColumnDataScanState base_scan_state;
	DataChunk base_chunk;
	bool base_done = false;

	ColumnDataScanState delta_scan_state;
	DataChunk delta_chunk;
	bool delta_done = false;
	idx_t delta_row_offset = 0;

	vector<CompiledOverlayFilter> compiled_filters;
};

static Value EvaluateColumnDefault(ClientContext &context, const ColumnDefinition &col) {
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

static void PgOverlayBuildDeltaCollection(ClientContext &context, const PgOverlayDeltaMap &delta_map,
                                          const vector<string> &delta_col_names,
                                          const vector<LogicalType> &delta_col_types,
                                          const vector<Value> &delta_col_defaults, bool need_row_id,
                                          PgOverlayScanGlobalState &gstate) {
	vector<const PgOverlayDeltaState *> live_rows;
	live_rows.reserve(delta_map.insertion_order.size());
	for (auto &key : delta_map.insertion_order) {
		auto &st = delta_map.entries.at(key);
		if (!st.is_deleted) {
			live_rows.push_back(&st);
		}
	}
	if (live_rows.empty()) {
		return;
	}

	auto collection = make_shared_ptr<ColumnDataCollection>(BufferManager::GetBufferManager(context), delta_col_types,
	                                                        ColumnDataCollectionLifetime::REGULAR);
	ColumnDataAppendState append_state;
	collection->InitializeAppend(append_state);

	if (need_row_id) {
		gstate.delta_pk_keys.reserve(live_rows.size());
		gstate.delta_base_hashes.reserve(live_rows.size());
		for (auto *st : live_rows) {
			gstate.delta_pk_keys.push_back(st->pk_key);
			gstate.delta_base_hashes.push_back(st->orig_base_hash);
		}
	}

	if (delta_col_types.empty()) {
		DataChunk empty_chunk;
		empty_chunk.InitializeEmpty({});
		idx_t rem = live_rows.size();
		while (rem > 0) {
			idx_t n = MinValue<idx_t>(rem, STANDARD_VECTOR_SIZE);
			empty_chunk.SetCardinalityUnsafe(n);
			collection->Append(append_state, empty_chunk);
			rem -= n;
		}
		gstate.delta_collection = std::move(collection);
		return;
	}

	DataChunk batch;
	batch.Initialize(Allocator::Get(context), delta_col_types);

	for (idx_t base_r = 0; base_r < live_rows.size(); base_r += STANDARD_VECTOR_SIZE) {
		idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, live_rows.size() - base_r);
		batch.Reset();
		for (idx_t i = 0; i < count; i++) {
			const auto &json = live_rows[base_r + i]->latest_row_json;
			if (json.empty()) {
				for (idx_t c = 0; c < delta_col_names.size(); c++) {
					batch.SetValue(c, i, delta_col_defaults[c]);
				}
				continue;
			}
			yyjson_doc *doc = yyjson_read(json.data(), json.size(), 0);
			if (!doc) {
				throw IOException("Corrupt PG overlay delta JSON payload");
			}
			yyjson_val *root = yyjson_doc_get_root(doc);
			for (idx_t c = 0; c < delta_col_names.size(); c++) {
				yyjson_val *val =
				    (root && yyjson_is_obj(root)) ? yyjson_obj_get(root, delta_col_names[c].c_str()) : nullptr;
				if (!val) {
					batch.SetValue(c, i, delta_col_defaults[c]);
				} else if (yyjson_is_null(val)) {
					FlatVector::SetNull(batch.data[c], i, true);
				} else if (yyjson_is_str(val)) {
					string s(yyjson_get_str(val), yyjson_get_len(val));
					batch.SetValue(c, i, OverlayValueCodec::ParseCanonicalTextValue(s, delta_col_types[c]));
				} else {
					FlatVector::SetNull(batch.data[c], i, true);
				}
			}
			yyjson_doc_free(doc);
		}
		batch.SetChildCardinality(count);
		collection->Append(append_state, batch);
	}
	gstate.delta_collection = std::move(collection);
}

static unique_ptr<GlobalTableFunctionState> PgOverlayScanInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PgOverlayScanBindData>();
	auto &table = bind.table;
	auto cfg = PgOverlayHelpers::ParseConfig(table);

	auto state = make_uniq<PgOverlayScanGlobalState>();
	state->column_ids = input.column_ids;
	state->cfg = cfg;

	bool need_row_id = false;
	for (auto cid : input.column_ids) {
		if (cid == COLUMN_IDENTIFIER_ROW_ID) {
			need_row_id = true;
			break;
		}
	}
	state->need_row_id = need_row_id;

	// Determine whether this scan is reading the active catalog or a read-only AT (BRANCH/COMMIT) snapshot catalog.
	bool is_active_catalog = (&table.ParentCatalog() == &table.ParentCatalog().GetAttached().GetCatalog());
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(table.ParentCatalog(), is_active_catalog ? &context : nullptr,
	                                                cfg.local_table_name);
	bool empty_delta = delta_map.entries.empty();

	// Precompute physical column metadata & defaults for locally added columns (ALTER TABLE ADD COLUMN).
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	state->physical_col_names.reserve(phys_count);
	state->physical_col_types.reserve(phys_count);
	state->col_defaults.reserve(phys_count);
	unordered_map<string, idx_t> lower_phys_map;
	lower_phys_map.reserve(phys_count);
	for (idx_t p = 0; p < phys_count; p++) {
		auto &col = columns.GetColumn(PhysicalIndex(p));
		const auto &cname = col.Name().GetIdentifierName();
		state->physical_col_names.push_back(cname);
		state->physical_col_types.push_back(col.Type());
		state->col_defaults.push_back(EvaluateColumnDefault(context, col));
		lower_phys_map[StringUtil::Lower(cname)] = p;
	}

	unordered_set<string> pg_col_set(cfg.pg_columns.begin(), cfg.pg_columns.end());
	const auto &dialect = UpstreamFactory::GetDialect(cfg.engine);

	// Build pushed-down WHERE predicates (only on columns that exist upstream).
	vector<string> pushed_predicates;
	if (input.filters) {
		for (auto &kv : *input.filters) {
			idx_t proj_idx = kv.GetIndex();
			if (proj_idx >= input.column_ids.size()) {
				continue;
			}
			auto col_id = input.column_ids[proj_idx];
			if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id == COLUMN_IDENTIFIER_EMPTY || col_id >= phys_count) {
				continue;
			}
			auto &col_def = columns.GetColumn(PhysicalIndex(col_id));
			const auto &cname = col_def.Name().GetIdentifierName();
			if (pg_col_set.find(cname) != pg_col_set.end()) {
				auto sql_pred = TryTranslateFilterToUpstreamSql(dialect, cname, col_def.Type(), cfg.NativeTypeOf(cname),
				                                                kv.Filter());
				if (!sql_pred.empty()) {
					pushed_predicates.push_back("(" + sql_pred + ")");
				}
			}
		}
	}
	string where_sql = StringUtil::Join(pushed_predicates, " AND ");

	// Decide which upstream columns to fetch:
	// - DML (need_row_id): fetch all upstream columns so PgOverlayDmlRegistry has full rows & hashes.
	// - Empty delta & !need_row_id: only fetch columns present in input.column_ids (no forced PK columns!).
	// - Non-empty delta & !need_row_id: fetch PK columns + projected columns.
	vector<string> fetch_cols;
	if (need_row_id || cfg.pg_columns.empty()) {
		fetch_cols = cfg.pg_columns;
	} else {
		unordered_set<string> wanted;
		if (!empty_delta) {
			for (auto &pk : cfg.pk_columns) {
				if (pg_col_set.find(pk) != pg_col_set.end()) {
					wanted.insert(pk);
				}
			}
		}
		for (auto cid : input.column_ids) {
			if (cid != COLUMN_IDENTIFIER_ROW_ID && cid != COLUMN_IDENTIFIER_EMPTY && cid < phys_count) {
				const auto &cname = state->physical_col_names[cid];
				if (pg_col_set.find(cname) != pg_col_set.end()) {
					wanted.insert(cname);
				}
			}
		}
		for (auto &pgc : cfg.pg_columns) {
			if (wanted.find(pgc) != wanted.end()) {
				fetch_cols.push_back(pgc);
			}
		}
		if (fetch_cols.empty() && !cfg.pg_columns.empty()) {
			fetch_cols.push_back(cfg.pg_columns[0]);
		}
	}

	// 1. Acquire columnar base snapshot (Iceberg cached ColumnDataCollection, or PG/MySQL columnar decode).
	vector<string> base_col_names;
	if (cfg.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(cfg.conn_str);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded = ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, cfg.iceberg_metadata_loc, cfg.iceberg_table_loc,
		                                   &context);
		IcebergSnapshotScanResult snap_result;
		IcebergScanEngine::AcquireSnapshotForScan(context, loaded.metadata, cfg.iceberg_snapshot_id, cfg.iceberg_ref,
		                                          fetch_cols, columns, input.column_ids, input.filters, snap_result);
		state->base_collection = std::move(snap_result.collection);
		state->base_cache_pin = std::move(snap_result.cache_pin);
		base_col_names = std::move(snap_result.column_names);
	} else {
		auto up_res = UpstreamConnectionPool::ExecuteReadOnly(context, cfg.conn_str, [&](UpstreamClient &client) {
			return client.FetchTableRows(cfg.pg_schema, cfg.pg_table, fetch_cols, where_sql);
		});
		state->base_collection = PgOverlayBuildBaseCollection(context, dialect, up_res, columns, base_col_names);
	}

	// Map base_collection columns -> base_scan_cids (for zero-copy scan of only needed columns).
	unordered_map<string, idx_t> lower_base_map;
	lower_base_map.reserve(base_col_names.size());
	for (idx_t i = 0; i < base_col_names.size(); i++) {
		lower_base_map[StringUtil::Lower(base_col_names[i])] = i;
	}

	unordered_map<idx_t, idx_t> base_cid_to_scan_pos;
	auto add_base_scan_col = [&](idx_t base_cid) -> idx_t {
		auto it = base_cid_to_scan_pos.find(base_cid);
		if (it != base_cid_to_scan_pos.end()) {
			return it->second;
		}
		idx_t pos = state->base_scan_cids.size();
		state->base_scan_cids.push_back(base_cid);
		base_cid_to_scan_pos[base_cid] = pos;
		return pos;
	};

	state->phys_to_base_scan_idx.assign(phys_count, DConstants::INVALID_INDEX);
	state->out_to_base_scan_idx.assign(input.column_ids.size(), DConstants::INVALID_INDEX);

	if (need_row_id) {
		for (idx_t p = 0; p < phys_count; p++) {
			auto bit = lower_base_map.find(StringUtil::Lower(state->physical_col_names[p]));
			if (bit != lower_base_map.end()) {
				state->phys_to_base_scan_idx[p] = add_base_scan_col(bit->second);
			}
		}
	}
	for (idx_t c = 0; c < input.column_ids.size(); c++) {
		auto cid = input.column_ids[c];
		if (cid == COLUMN_IDENTIFIER_ROW_ID || cid == COLUMN_IDENTIFIER_EMPTY || cid >= phys_count) {
			continue;
		}
		if (state->phys_to_base_scan_idx[cid] != DConstants::INVALID_INDEX) {
			state->out_to_base_scan_idx[c] = state->phys_to_base_scan_idx[cid];
		} else {
			auto bit = lower_base_map.find(StringUtil::Lower(state->physical_col_names[cid]));
			if (bit != lower_base_map.end()) {
				idx_t spos = add_base_scan_col(bit->second);
				state->out_to_base_scan_idx[c] = spos;
				state->phys_to_base_scan_idx[cid] = spos;
			}
		}
	}
	if (!empty_delta && !need_row_id) {
		for (auto &pk_name : cfg.pk_columns) {
			auto pit = lower_phys_map.find(StringUtil::Lower(pk_name));
			if (pit == lower_phys_map.end()) {
				continue;
			}
			idx_t p = pit->second;
			if (state->phys_to_base_scan_idx[p] == DConstants::INVALID_INDEX) {
				auto bit = lower_base_map.find(StringUtil::Lower(state->physical_col_names[p]));
				if (bit != lower_base_map.end()) {
					state->phys_to_base_scan_idx[p] = add_base_scan_col(bit->second);
				}
			}
		}
	}

	// 2. Build DeltaPkMask and vectorized delta_collection when delta_map is non-empty.
	if (!empty_delta) {
		if (cfg.HasPrimaryKey() && state->base_collection && state->base_collection->Count() > 0) {
			state->pk_mask = make_uniq<DeltaPkMask>();
			state->pk_mask->Initialize(delta_map, cfg.pk_columns, columns, state->phys_to_base_scan_idx,
			                           state->col_defaults);
			if (state->pk_mask->kind == DeltaPkMask::Kind::NONE) {
				state->pk_mask.reset();
			}
		}

		vector<string> delta_col_names;
		vector<LogicalType> delta_col_types;
		vector<Value> delta_col_defaults;
		state->phys_to_delta_scan_idx.assign(phys_count, DConstants::INVALID_INDEX);
		state->out_to_delta_scan_idx.assign(input.column_ids.size(), DConstants::INVALID_INDEX);

		auto add_delta_col = [&](idx_t phys_idx) -> idx_t {
			if (state->phys_to_delta_scan_idx[phys_idx] != DConstants::INVALID_INDEX) {
				return state->phys_to_delta_scan_idx[phys_idx];
			}
			idx_t pos = delta_col_names.size();
			delta_col_names.push_back(state->physical_col_names[phys_idx]);
			delta_col_types.push_back(state->physical_col_types[phys_idx]);
			delta_col_defaults.push_back(state->col_defaults[phys_idx]);
			state->delta_scan_cids.push_back(pos);
			state->phys_to_delta_scan_idx[phys_idx] = pos;
			return pos;
		};

		if (need_row_id) {
			for (idx_t p = 0; p < phys_count; p++) {
				add_delta_col(p);
			}
		}
		for (idx_t c = 0; c < input.column_ids.size(); c++) {
			auto cid = input.column_ids[c];
			if (cid == COLUMN_IDENTIFIER_ROW_ID || cid == COLUMN_IDENTIFIER_EMPTY || cid >= phys_count) {
				continue;
			}
			state->out_to_delta_scan_idx[c] = add_delta_col(cid);
		}
		PgOverlayBuildDeltaCollection(context, delta_map, delta_col_names, delta_col_types, delta_col_defaults,
		                              need_row_id, *state);
	}

	return std::move(state);
}

static unique_ptr<LocalTableFunctionState> PgOverlayScanLocalInit(ExecutionContext &context,
                                                                  TableFunctionInitInput &input,
                                                                  GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<PgOverlayScanGlobalState>();
	auto lstate = make_uniq<PgOverlayScanLocalState>();

	if (gstate.base_collection && gstate.base_collection->Count() > 0) {
		gstate.base_collection->InitializeScan(lstate->base_scan_state, gstate.base_scan_cids,
		                                       ColumnDataScanProperties::ALLOW_ZERO_COPY);
		gstate.base_collection->InitializeScanChunk(lstate->base_scan_state, lstate->base_chunk);
	} else {
		lstate->base_done = true;
	}

	if (gstate.delta_collection && gstate.delta_collection->Count() > 0) {
		gstate.delta_collection->InitializeScan(lstate->delta_scan_state, gstate.delta_scan_cids,
		                                        ColumnDataScanProperties::ALLOW_ZERO_COPY);
		gstate.delta_collection->InitializeScanChunk(lstate->delta_scan_state, lstate->delta_chunk);
	} else {
		lstate->delta_done = true;
	}

	if (input.filters) {
		lstate->compiled_filters.reserve(input.filters->FilterCount());
		for (auto &kv : *input.filters) {
			idx_t proj_idx = kv.GetIndex();
			if (proj_idx >= gstate.column_ids.size()) {
				continue;
			}
			auto col_id = gstate.column_ids[proj_idx];
			if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id == COLUMN_IDENTIFIER_EMPTY ||
			    col_id >= gstate.physical_col_types.size()) {
				continue;
			}
			lstate->compiled_filters.emplace_back(context.client, proj_idx, col_id, gstate.physical_col_types[col_id],
			                                      kv.Filter());
		}
	}

	return std::move(lstate);
}

static void ApplyVectorizedFilters(DataChunk &output, PgOverlayScanLocalState &lstate) {
	idx_t count = output.size();
	if (count == 0 || lstate.compiled_filters.empty()) {
		return;
	}
	SelectionVector sel;
	idx_t approved_count = count;
	for (auto &cf : lstate.compiled_filters) {
		ColumnSegment::FilterSelection(sel, output.data[cf.output_proj_idx], *cf.state, count, approved_count);
		if (approved_count == 0) {
			output.Reset();
			output.SetChildCardinality(0);
			return;
		}
	}
	if (approved_count < count) {
		output.Slice(sel, approved_count);
	}
}

static void ProjectChunkToOutput(const PgOverlayScanGlobalState &gstate, DataChunk &src_chunk,
                                 const vector<idx_t> &out_to_src_idx, idx_t count, DataChunk &output) {
	output.Reset();
	for (idx_t c = 0; c < output.ColumnCount() && c < gstate.column_ids.size(); c++) {
		auto cid = gstate.column_ids[c];
		if (cid == COLUMN_IDENTIFIER_EMPTY) {
			ConstantVector::SetNull(output.data[c], count_t(count));
		} else if (out_to_src_idx[c] != DConstants::INVALID_INDEX) {
			output.data[c].Reference(src_chunk.data[out_to_src_idx[c]]);
		} else if (cid < gstate.col_defaults.size()) {
			output.data[c].Reference(gstate.col_defaults[cid], count_t(count));
		} else {
			ConstantVector::SetNull(output.data[c], count_t(count));
		}
	}
	output.SetChildCardinality(count);
}

static idx_t FilterPhysicalChunkForDml(const PgOverlayScanGlobalState &gstate, PgOverlayScanLocalState &lstate,
                                       DataChunk &src_chunk, const vector<idx_t> &phys_to_src_idx, idx_t orig_count,
                                       SelectionVector &sel, idx_t approved_count) {
	if (approved_count == 0 || lstate.compiled_filters.empty()) {
		return approved_count;
	}
	for (auto &cf : lstate.compiled_filters) {
		idx_t sidx = phys_to_src_idx[cf.phys_col_idx];
		if (sidx != DConstants::INVALID_INDEX) {
			ColumnSegment::FilterSelection(sel, src_chunk.data[sidx], *cf.state, orig_count, approved_count);
		} else {
			Vector const_vec(gstate.col_defaults[cf.phys_col_idx], count_t(orig_count));
			ColumnSegment::FilterSelection(sel, const_vec, *cf.state, orig_count, approved_count);
		}
		if (approved_count == 0) {
			return 0;
		}
	}
	return approved_count;
}

static void RegisterAndEmitDmlChunk(const PgOverlayScanGlobalState &gstate, DataChunk &src_chunk,
                                    const vector<idx_t> &phys_to_src_idx, const vector<idx_t> &out_to_src_idx,
                                    bool came_from_pg, const SelectionVector *sel, idx_t approved_count,
                                    idx_t delta_row_offset, DataChunk &output) {
	output.Reset();
	vector<row_t> registered_ids;
	registered_ids.reserve(approved_count);

	idx_t phys_count = gstate.physical_col_names.size();
	for (idx_t i = 0; i < approved_count; i++) {
		idx_t r = (sel && sel->IsSet()) ? sel->get_index(i) : i;
		PgOverlayDmlRow dml_row;
		dml_row.came_from_pg = came_from_pg;
		dml_row.row_values.reserve(phys_count);
		for (idx_t p = 0; p < phys_count; p++) {
			idx_t sidx = phys_to_src_idx[p];
			dml_row.row_values[gstate.physical_col_names[p]] =
			    (sidx != DConstants::INVALID_INDEX) ? src_chunk.GetValue(sidx, r) : gstate.col_defaults[p];
		}
		if (came_from_pg) {
			dml_row.pk_key = PgOverlayHelpers::ComputePkKey(gstate.cfg.pk_columns, dml_row.row_values);
			dml_row.base_row_hash = PgOverlayHelpers::ComputeRowHash(gstate.cfg.pg_columns, dml_row.row_values);
		} else {
			idx_t global_delta_idx = delta_row_offset + r;
			dml_row.pk_key = gstate.delta_pk_keys[global_delta_idx];
			dml_row.base_row_hash = gstate.delta_base_hashes[global_delta_idx];
		}
		registered_ids.push_back(PgOverlayDmlRegistry::Get().RegisterRow(std::move(dml_row)));
	}

	if (sel && sel->IsSet() && approved_count < src_chunk.size()) {
		src_chunk.Slice(*sel, approved_count);
	}

	for (idx_t c = 0; c < output.ColumnCount() && c < gstate.column_ids.size(); c++) {
		auto cid = gstate.column_ids[c];
		if (cid == COLUMN_IDENTIFIER_ROW_ID) {
			auto writer = FlatVector::Writer<int64_t>(output.data[c], approved_count);
			for (idx_t i = 0; i < approved_count; i++) {
				writer.WriteValue(registered_ids[i]);
			}
		} else if (cid == COLUMN_IDENTIFIER_EMPTY) {
			ConstantVector::SetNull(output.data[c], count_t(approved_count));
		} else if (out_to_src_idx[c] != DConstants::INVALID_INDEX) {
			output.data[c].Reference(src_chunk.data[out_to_src_idx[c]]);
		} else if (cid < gstate.col_defaults.size()) {
			output.data[c].Reference(gstate.col_defaults[cid], count_t(approved_count));
		} else {
			ConstantVector::SetNull(output.data[c], count_t(approved_count));
		}
	}
	output.SetChildCardinality(approved_count);
}

static void PgOverlayScanExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &gstate = data_p.global_state->Cast<PgOverlayScanGlobalState>();
	auto &lstate = data_p.local_state->Cast<PgOverlayScanLocalState>();

	// 1. Stream base chunks (zero-copy passthrough when delta is empty, DataChunk-level PK masking otherwise).
	while (!lstate.base_done) {
		if (!gstate.base_collection->Scan(lstate.base_scan_state, lstate.base_chunk)) {
			lstate.base_done = true;
			break;
		}
		idx_t count = lstate.base_chunk.size();
		if (count == 0) {
			continue;
		}

		SelectionVector sel;
		idx_t approved_count = count;
		if (gstate.pk_mask) {
			gstate.pk_mask->FilterChunk(lstate.base_chunk, count, sel, approved_count);
			if (approved_count == 0) {
				continue;
			}
		}

		if (gstate.need_row_id) {
			approved_count = FilterPhysicalChunkForDml(gstate, lstate, lstate.base_chunk, gstate.phys_to_base_scan_idx,
			                                           count, sel, approved_count);
			if (approved_count == 0) {
				continue;
			}
			RegisterAndEmitDmlChunk(gstate, lstate.base_chunk, gstate.phys_to_base_scan_idx,
			                        gstate.out_to_base_scan_idx, true, &sel, approved_count, 0, output);
			return;
		}

		if (approved_count < count) {
			lstate.base_chunk.Slice(sel, approved_count);
			count = approved_count;
		}
		ProjectChunkToOutput(gstate, lstate.base_chunk, gstate.out_to_base_scan_idx, count, output);
		ApplyVectorizedFilters(output, lstate);
		if (output.size() > 0) {
			return;
		}
	}

	// 2. Stream live rows from delta_collection.
	while (!lstate.delta_done) {
		if (!gstate.delta_collection->Scan(lstate.delta_scan_state, lstate.delta_chunk)) {
			lstate.delta_done = true;
			break;
		}
		idx_t count = lstate.delta_chunk.size();
		if (count == 0) {
			continue;
		}
		idx_t chunk_offset = lstate.delta_row_offset;
		lstate.delta_row_offset += count;

		if (gstate.need_row_id) {
			SelectionVector sel;
			idx_t approved_count = FilterPhysicalChunkForDml(gstate, lstate, lstate.delta_chunk,
			                                                 gstate.phys_to_delta_scan_idx, count, sel, count);
			if (approved_count == 0) {
				continue;
			}
			RegisterAndEmitDmlChunk(gstate, lstate.delta_chunk, gstate.phys_to_delta_scan_idx,
			                        gstate.out_to_delta_scan_idx, false, &sel, approved_count, chunk_offset, output);
			return;
		}

		ProjectChunkToOutput(gstate, lstate.delta_chunk, gstate.out_to_delta_scan_idx, count, output);
		ApplyVectorizedFilters(output, lstate);
		if (output.size() > 0) {
			return;
		}
	}

	output.Reset();
	output.SetChildCardinality(0);
}

static optional_ptr<TableCatalogEntry> PgOverlayGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PgOverlayScanBindData>();
	return &bind_data.table;
}

static virtual_column_map_t PgOverlayGetVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PgOverlayScanBindData>();
	auto virtual_columns = bind_data.table.GetVirtualColumns();
	virtual_columns.insert(make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
	return virtual_columns;
}

static vector<column_t> PgOverlayGetRowIdColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	vector<column_t> result;
	result.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	return result;
}

static bool PgOverlayPushdownExpression(ClientContext &context, const LogicalGet &get, Expression &expr) {
	return expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
	       expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL;
}

} // namespace

TableFunction PgOverlayHelpers::GetScanFunction(DuckTableEntry &table, unique_ptr<FunctionData> &bind_data) {
	bind_data = make_uniq<PgOverlayScanBindData>(table);
	TableFunction fn("pg_overlay_scan", {}, PgOverlayScanExecute, nullptr, PgOverlayScanInit, PgOverlayScanLocalInit);
	fn.get_table_entry = PgOverlayGetTableEntry;
	fn.get_virtual_columns = PgOverlayGetVirtualColumns;
	fn.get_row_id_columns = PgOverlayGetRowIdColumns;
	fn.pushdown_expression = PgOverlayPushdownExpression;
	fn.projection_pushdown = true;
	fn.filter_pushdown = true;
	return fn;
}

//===--------------------------------------------------------------------===//
// PgOverlayManager: MOUNT PG / FREEZE TABLE / SHOW PG TABLES
//===--------------------------------------------------------------------===//
static SingleFileStorageManager &GetBranchableStorage(ClientContext &context) {
	auto &db_manager = DatabaseManager::Get(context);
	auto db_name = db_manager.GetDefaultDatabase(context);
	auto db = db_manager.GetDatabase(context, db_name);
	if (!db || !db->HasStorageManager()) {
		throw InvalidInputException("Default database \"%s\" does not support PG overlay mounting",
		                            db_name.GetIdentifierName());
	}
	return db->GetStorageManager().Cast<SingleFileStorageManager>();
}

static string FormatRedactedSourceUri(const string &conn_str) {
	if (conn_str.empty()) {
		return "";
	}
	try {
		return UpstreamConnectionParams::Parse(conn_str).ToRedactedString();
	} catch (const std::exception &) {
		return "";
	}
}

static void EnsureOverlaySchemaExists(Catalog &catalog, CatalogTransaction tx) {
	CreateSchemaInfo schema_info;
	schema_info.SetQualifiedName(QualifiedName({Identifier(PgOverlayTagKeys::SCHEMA_NAME)}, Identifier()));
	schema_info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(tx, schema_info);
}

vector<PgMountTableResult> PgOverlayManager::MountPg(ClientContext &context, const string &conn_str,
                                                     const string &schema_override, const string &table_filter) {
	UpstreamFactory::ValidateUriScheme(conn_str);
	auto params = UpstreamConnectionParams::Parse(conn_str);
	if (!schema_override.empty()) {
		params.schema = schema_override;
	}
	if (params.engine == UpstreamEngineType::MYSQL && params.schema.empty()) {
		throw InvalidInputException(
		    "MySQL MOUNT requires a database name in the URI (e.g., mysql://user:pass@host:3306/dbname) or an "
		    "explicit SCHEMA '<dbname>' clause");
	}

	struct ExtraIcebergMountMeta {
		string table_loc;
		string metadata_loc;
		int64_t snapshot_id = -1;
		int32_t schema_id = 0;
		string ref;
	};
	vector<UpstreamTableMeta> up_tables;
	vector<ExtraIcebergMountMeta> iceberg_extras;

	if (params.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(conn_str);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded_tables = ice_client.IntrospectTables(schema_override, table_filter);
		for (auto &lt : loaded_tables) {
			auto snap = lt.metadata.ResolveSnapshot(ice_uri.snapshot_id, ice_uri.ref);
			const auto &schema = snap ? lt.metadata.GetSchemaById(snap->schema_id) : lt.metadata.GetCurrentSchema();

			UpstreamTableMeta utm;
			utm.schema_name = lt.namespace_name;
			utm.table_name = lt.table_name;
			for (auto &f : schema.fields) {
				UpstreamTableColumnMeta cm;
				cm.name = f.name;
				cm.native_type_name = f.iceberg_type;
				cm.duck_type = f.duck_type;
				cm.nullable = !f.required;
				utm.columns.push_back(std::move(cm));
			}

			if (!ice_uri.key_columns.empty()) {
				for (auto &kc : ice_uri.key_columns) {
					auto f = schema.FindFieldByName(kc);
					if (!f) {
						throw InvalidInputException("Iceberg MOUNT key column \"%s\" not found in table \"%s\"", kc,
						                            lt.table_name);
					}
					utm.primary_key_columns.push_back(f->name);
				}
			} else {
				utm.primary_key_columns = schema.GetIdentifierColumnNames();
			}

			ExtraIcebergMountMeta ex;
			ex.table_loc = lt.table_location;
			ex.metadata_loc = lt.metadata_location;
			ex.snapshot_id = snap ? snap->snapshot_id : -1;
			ex.schema_id = schema.schema_id;
			ex.ref = ice_uri.ref;

			up_tables.push_back(std::move(utm));
			iceberg_extras.push_back(std::move(ex));
		}
	} else {
		up_tables = UpstreamConnectionPool::ExecuteReadOnly(
		    context, conn_str, [&](UpstreamClient &client) { return client.IntrospectSchema(params.schema); });
	}

	auto &storage = GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot MOUNT on read-only database \"%s\"", db.GetName());
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	EnsureOverlaySchemaExists(catalog, tx);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	auto pgbranch_schema =
	    catalog.GetSchema(tx, Identifier(PgOverlayTagKeys::SCHEMA_NAME), OnEntryNotFound::THROW_EXCEPTION);

	vector<PgMountTableResult> results;
	for (idx_t tbl_idx = 0; tbl_idx < up_tables.size(); tbl_idx++) {
		auto &up_tbl = up_tables[tbl_idx];
		if (!table_filter.empty() && up_tbl.table_name != table_filter) {
			continue;
		}
		if (up_tbl.columns.empty()) {
			continue;
		}

		// 1. Create the user-facing overlay table entry in main schema (0 rows copied!).
		auto create_info = make_uniq<CreateTableInfo>(*main_schema, Identifier(up_tbl.table_name));
		create_info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		vector<string> up_col_names;
		vector<string> up_native_types;
		for (auto &col : up_tbl.columns) {
			create_info->columns.AddColumn(ColumnDefinition(Identifier(col.name), col.duck_type));
			up_col_names.push_back(col.name);
			up_native_types.push_back(col.native_type_name.empty() ? "?" : StringUtil::Lower(col.native_type_name));
		}
		create_info->tags[PgOverlayTagKeys::IS_OVERLAY] = "1";
		create_info->tags[PgOverlayTagKeys::IS_FROZEN] = "0";
		create_info->tags[PgOverlayTagKeys::ENGINE] = UpstreamEngineTypeToString(params.engine);
		create_info->tags[PgOverlayTagKeys::CONN_STR] = conn_str;
		create_info->tags[PgOverlayTagKeys::PG_SCHEMA] = up_tbl.schema_name;
		create_info->tags[PgOverlayTagKeys::PG_TABLE] = up_tbl.table_name;
		create_info->tags[PgOverlayTagKeys::PK_COLS] = StringUtil::Join(up_tbl.primary_key_columns, ",");
		create_info->tags[PgOverlayTagKeys::PG_COLS] = StringUtil::Join(up_col_names, ",");
		create_info->tags[PgOverlayTagKeys::NATIVE_TYPES] = StringUtil::Join(up_native_types, ",");
		if (params.engine == UpstreamEngineType::ICEBERG && tbl_idx < iceberg_extras.size()) {
			auto &ex = iceberg_extras[tbl_idx];
			create_info->tags[PgOverlayTagKeys::ICEBERG_TABLE_LOC] = ex.table_loc;
			create_info->tags[PgOverlayTagKeys::ICEBERG_METADATA_LOC] = ex.metadata_loc;
			create_info->tags[PgOverlayTagKeys::ICEBERG_SNAPSHOT_ID] = to_string(ex.snapshot_id);
			create_info->tags[PgOverlayTagKeys::ICEBERG_SCHEMA_ID] = to_string(ex.schema_id);
			if (!ex.ref.empty()) {
				create_info->tags[PgOverlayTagKeys::ICEBERG_REF] = ex.ref;
			}
		}

		auto binder = Binder::CreateBinder(context);
		auto bound_info = binder->BindCreateTableInfo(std::move(create_info), *main_schema);
		catalog.CreateTable(tx, *bound_info);

		// 2. Create the per-table CoW delta log table in __pgbranch schema.
		auto delta_info = make_uniq<CreateTableInfo>(*pgbranch_schema,
		                                             Identifier(PgOverlayHelpers::DeltaTableName(up_tbl.table_name)));
		delta_info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("seq"), LogicalType::BIGINT));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("pk_key"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("op"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("base_row_hash"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("row_json"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("base_row_json"), LogicalType::VARCHAR));
		auto bound_delta = binder->BindCreateTableInfo(std::move(delta_info), *pgbranch_schema);
		catalog.CreateTable(tx, *bound_delta);

		PgMountTableResult r;
		r.table_name = up_tbl.table_name;
		r.pg_schema = up_tbl.schema_name;
		r.pg_table = up_tbl.table_name;
		r.column_count = up_tbl.columns.size();
		r.pk_columns = StringUtil::Join(up_tbl.primary_key_columns, ",");
		r.is_frozen = false;
		r.source_engine = UpstreamEngineTypeToString(params.engine);
		r.source_uri = FormatRedactedSourceUri(conn_str);
		results.push_back(std::move(r));
	}

	return results;
}

idx_t PgOverlayManager::FreezeTable(ClientContext &context, const string &table_name) {
	auto &storage = GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot FREEZE TABLE on read-only database \"%s\"", db.GetName());
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::INSERT_DATA |
	                                                     DatabaseModificationType::ALTER_TABLE);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(table_name));
	auto entry = main_schema->LookupEntry(tx, lookup);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		throw CatalogException("Table \"%s\" does not exist", table_name);
	}
	auto &table = entry->Cast<DuckTableEntry>();
	if (!PgOverlayHelpers::IsPgOverlayTable(table)) {
		throw InvalidInputException("Table \"%s\" is not a mounted PG overlay table", table_name);
	}
	if (!PgOverlayHelpers::IsLivePgOverlay(table)) {
		return 0; // Already frozen
	}

	auto cfg = PgOverlayHelpers::ParseConfig(table);
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(catalog, &context, cfg.local_table_name);
	auto &columns = table.GetColumns();

	unordered_map<string, Value> col_defaults;
	for (auto &col : columns.Physical()) {
		col_defaults[col.Name().GetIdentifierName()] = EvaluateColumnDefault(context, col);
	}

	// Fetch all live upstream rows and merge with delta_map, then materialize into table's native columnar DataTable.
	auto &dt = table.GetStorage();
	LocalAppendState append_state;
	vector<unique_ptr<BoundConstraint>> empty_constraints;
	dt.InitializeLocalAppend(append_state, table, context, empty_constraints);

	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), table.GetTypes());
	idx_t total_rows = 0;

	auto flush_chunk = [&]() {
		if (chunk.size() > 0) {
			dt.LocalAppend(append_state, table, context, chunk, false);
			chunk.Reset();
		}
	};

	auto append_row_map = [&](const unordered_map<string, Value> &row_vals) {
		idx_t r = chunk.size();
		for (idx_t c = 0; c < columns.PhysicalColumnCount(); c++) {
			auto &col = columns.GetColumn(PhysicalIndex(c));
			const auto &cname = col.Name().GetIdentifierName();
			auto vit = row_vals.find(cname);
			chunk.SetValue(c, r, vit != row_vals.end() ? vit->second : col_defaults[cname]);
		}
		chunk.SetChildCardinality(r + 1);
		total_rows++;
		if (chunk.size() == STANDARD_VECTOR_SIZE) {
			flush_chunk();
		}
	};

	if (cfg.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(cfg.conn_str);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded =
		    ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, cfg.iceberg_metadata_loc, cfg.iceberg_table_loc);
		vector<column_t> empty_cids;
		IcebergScanEngine::ScanSnapshot(
		    context, loaded.metadata, cfg.iceberg_snapshot_id, cfg.iceberg_ref, cfg.pg_columns, columns, empty_cids,
		    nullptr, [&](unordered_map<string, Value> &row_vals, const string &, int64_t) {
			    string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
			    if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
				    return;
			    }
			    append_row_map(row_vals);
		    });
	} else {
		const auto &dialect = UpstreamFactory::GetDialect(cfg.engine);
		auto up_res = UpstreamConnectionPool::ExecuteReadOnly(context, cfg.conn_str, [&](UpstreamClient &client) {
			return client.FetchTableRows(cfg.pg_schema, cfg.pg_table, cfg.pg_columns);
		});

		auto col_map = PgOverlayHelpers::MapUpstreamColumns(up_res, columns);
		for (auto &up_row : up_res.rows) {
			unordered_map<string, Value> row_vals;
			PgOverlayHelpers::ParseUpstreamRow(dialect, up_res, col_map, up_row, row_vals);
			string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
			if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
				continue;
			}
			append_row_map(row_vals);
		}
	}

	for (auto &key : delta_map.insertion_order) {
		auto &st = delta_map.entries.at(key);
		if (st.is_deleted) {
			continue;
		}
		auto row_vals = PgOverlayHelpers::DeserializeRowJson(st.latest_row_json, columns);
		append_row_map(row_vals);
	}
	flush_chunk();
	dt.FinalizeLocalAppend(append_state);

	// Flip table to frozen so all subsequent reads & DML execute 100% natively in DuckDB CoW storage.
	table.tags[PgOverlayTagKeys::IS_FROZEN] = "1";
	return total_rows;
}

PgMountTableResult PgOverlayManager::SetTableKey(ClientContext &context, const string &table_name,
                                                 const string &key_cols_csv) {
	auto &storage = GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot set table key on read-only database \"%s\"", db.GetName());
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::ALTER_TABLE);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(table_name));
	auto entry = main_schema->LookupEntry(tx, lookup);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		throw CatalogException("Table \"%s\" does not exist", table_name);
	}
	auto &table = entry->Cast<DuckTableEntry>();
	if (!PgOverlayHelpers::IsPgOverlayTable(table)) {
		throw InvalidInputException("Table \"%s\" is not a mounted overlay table", table_name);
	}

	vector<string> resolved_keys;
	auto &columns = table.GetColumns();
	for (auto raw_col : StringUtil::Split(key_cols_csv, ',')) {
		StringUtil::Trim(raw_col);
		if (raw_col.empty()) {
			continue;
		}
		if (!columns.ColumnExists(Identifier(raw_col))) {
			throw InvalidInputException("Key column \"%s\" does not exist in mounted table \"%s\"", raw_col,
			                            table_name);
		}
		resolved_keys.push_back(columns.GetColumn(Identifier(raw_col)).Name().GetIdentifierName());
	}
	if (resolved_keys.empty()) {
		throw InvalidInputException("set_table_key requires at least one key column name");
	}

	table.tags[PgOverlayTagKeys::PK_COLS] = StringUtil::Join(resolved_keys, ",");
	auto cfg = PgOverlayHelpers::ParseConfig(table);
	PgMountTableResult r;
	r.table_name = cfg.local_table_name;
	r.pg_schema = cfg.pg_schema;
	r.pg_table = cfg.pg_table;
	r.column_count = columns.PhysicalColumnCount();
	r.pk_columns = StringUtil::Join(cfg.pk_columns, ",");
	r.is_frozen = cfg.is_frozen;
	r.source_engine = UpstreamEngineTypeToString(cfg.engine);
	r.source_uri = FormatRedactedSourceUri(cfg.conn_str);
	return r;
}

vector<PgMountTableResult> PgOverlayManager::ListPgTables(ClientContext &context) {
	vector<PgMountTableResult> results;
	auto &storage = GetBranchableStorage(context);
	auto &catalog = storage.GetAttached().GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);
	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
	if (!main_schema) {
		return results;
	}
	main_schema->Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
		if (entry.type != CatalogType::TABLE_ENTRY) {
			return;
		}
		auto &tbl = entry.Cast<DuckTableEntry>();
		if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
			return;
		}
		auto cfg = PgOverlayHelpers::ParseConfig(tbl);
		PgMountTableResult r;
		r.table_name = cfg.local_table_name;
		r.pg_schema = cfg.pg_schema;
		r.pg_table = cfg.pg_table;
		r.column_count = tbl.GetColumns().PhysicalColumnCount();
		r.pk_columns = StringUtil::Join(cfg.pk_columns, ",");
		r.is_frozen = cfg.is_frozen;
		r.source_engine = UpstreamEngineTypeToString(cfg.engine);
		r.source_uri = FormatRedactedSourceUri(cfg.conn_str);
		results.push_back(std::move(r));
	});
	std::sort(results.begin(), results.end(),
	          [](const PgMountTableResult &a, const PgMountTableResult &b) { return a.table_name < b.table_name; });
	return results;
}

//===--------------------------------------------------------------------===//
// SQL Table Functions: mount_pg / freeze_pg_table / pg_overlay_tables
//===--------------------------------------------------------------------===//
namespace {

struct MountPgBindData : public TableFunctionData {
	string conn_str;
	string schema_override;
	string table_filter;
};

struct MountPgState : public GlobalTableFunctionState {
	vector<PgMountTableResult> rows;
	idx_t offset = 0;
};

static void AppendMountResultColumns(vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_schema");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_table");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("column_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pk_columns");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("is_frozen");
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("source_engine");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_uri");
	return_types.emplace_back(LogicalType::VARCHAR);
}

static unique_ptr<FunctionData> MountPgBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<MountPgBindData>();
	data->conn_str = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->schema_override = input.inputs[1].GetValue<string>();
	}
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	AppendMountResultColumns(return_types, names);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> MountPgInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<MountPgBindData>();
	auto state = make_uniq<MountPgState>();
	state->rows = PgOverlayManager::MountPg(context, bind.conn_str, bind.schema_override, bind.table_filter);
	return std::move(state);
}

static void EmitMountRows(MountPgState &state, DataChunk &output) {
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &r = state.rows[state.offset++];
		output.SetValue(0, count, Value(r.table_name));
		output.SetValue(1, count, Value(r.pg_schema));
		output.SetValue(2, count, Value(r.pg_table));
		output.SetValue(3, count, Value::UBIGINT(r.column_count));
		output.SetValue(4, count, Value(r.pk_columns));
		output.SetValue(5, count, Value::BOOLEAN(r.is_frozen));
		output.SetValue(6, count, Value(r.source_engine));
		output.SetValue(7, count, Value(r.source_uri));
		count++;
	}
	output.SetChildCardinality(count);
}

static void MountPgExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	EmitMountRows(data_p.global_state->Cast<MountPgState>(), output);
}

static unique_ptr<FunctionData> ListPgTablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	AppendMountResultColumns(return_types, names);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> ListPgTablesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<MountPgState>();
	state->rows = PgOverlayManager::ListPgTables(context);
	return std::move(state);
}

struct FreezeBindData : public TableFunctionData {
	string table_name;
};

struct FreezeState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> FreezeBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<FreezeBindData>();
	data->table_name = input.inputs[0].GetValue<string>();
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("frozen_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> FreezeInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<FreezeState>();
}

static void FreezeExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FreezeState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &bind = data_p.bind_data->Cast<FreezeBindData>();
	auto rows = PgOverlayManager::FreezeTable(context, bind.table_name);
	output.SetValue(0, 0, Value(bind.table_name));
	output.SetValue(1, 0, Value::UBIGINT(rows));
	output.SetChildCardinality(1);
}

struct SetKeyBindData : public TableFunctionData {
	string table_name;
	string key_cols;
};

static unique_ptr<FunctionData> SetKeyBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<SetKeyBindData>();
	data->table_name = input.inputs[0].GetValue<string>();
	data->key_cols = input.inputs[1].GetValue<string>();
	AppendMountResultColumns(return_types, names);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> SetKeyInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<SetKeyBindData>();
	auto state = make_uniq<MountPgState>();
	state->rows.push_back(PgOverlayManager::SetTableKey(context, bind.table_name, bind.key_cols));
	return std::move(state);
}

struct IcebergStatsState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> IcebergStatsBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("total_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pruned_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("scanned_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("position_delete_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("equality_delete_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("rows_deleted_by_pos");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("rows_deleted_by_eq");
	return_types.emplace_back(LogicalType::UBIGINT);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> IcebergStatsInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<IcebergStatsState>();
}

static void IcebergStatsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<IcebergStatsState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto st = IcebergScanEngine::GetLastScanStats();
	output.SetValue(0, 0, Value::UBIGINT(st.total_data_files));
	output.SetValue(1, 0, Value::UBIGINT(st.pruned_data_files));
	output.SetValue(2, 0, Value::UBIGINT(st.scanned_data_files));
	output.SetValue(3, 0, Value::UBIGINT(st.position_delete_files));
	output.SetValue(4, 0, Value::UBIGINT(st.equality_delete_files));
	output.SetValue(5, 0, Value::UBIGINT(st.rows_deleted_by_pos));
	output.SetValue(6, 0, Value::UBIGINT(st.rows_deleted_by_eq));
	output.SetChildCardinality(1);
}

} // namespace

void PgOverlayManager::RegisterFunctions(BuiltinFunctions &set) {
	TableFunctionSet mount_set("mount_source");
	mount_set.AddFunction(TableFunction({LogicalType::VARCHAR}, MountPgExecute, MountPgBind, MountPgInit));
	mount_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, MountPgExecute, MountPgBind, MountPgInit));
	mount_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                    MountPgExecute, MountPgBind, MountPgInit));
	set.AddFunction(mount_set);

	TableFunction freeze_fn("freeze_table", {LogicalType::VARCHAR}, FreezeExecute, FreezeBind, FreezeInit);
	set.AddFunction(freeze_fn);

	TableFunction list_fn("mounted_tables", {}, MountPgExecute, ListPgTablesBind, ListPgTablesInit);
	set.AddFunction(list_fn);

	TableFunction set_key_fn("set_table_key", {LogicalType::VARCHAR, LogicalType::VARCHAR}, MountPgExecute, SetKeyBind,
	                         SetKeyInit);
	set.AddFunction(set_key_fn);

	TableFunction ice_stats_fn("graft_iceberg_scan_stats", {}, IcebergStatsExecute, IcebergStatsBind, IcebergStatsInit);
	set.AddFunction(ice_stats_fn);
}

} // namespace duckdb
