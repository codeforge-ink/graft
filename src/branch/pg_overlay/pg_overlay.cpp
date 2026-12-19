#include "duckdb/branch/pg_overlay/pg_overlay.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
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
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/append_state.hpp"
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
	if (rows.size() > 1000000) {
		rows.clear();
	}
	row_t id = next_row_id++;
	rows.emplace(id, std::move(row));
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
			if (chunk.size() == 0) {
				break;
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				RawDeltaRow rr;
				rr.seq = chunk.GetValue(0, r).GetValue<int64_t>();
				rr.pk_key = chunk.GetValue(1, r).IsNull() ? "" : chunk.GetValue(1, r).GetValue<string>();
				rr.op = chunk.GetValue(2, r).IsNull() ? "" : chunk.GetValue(2, r).GetValue<string>();
				rr.base_hash = chunk.GetValue(3, r).IsNull() ? "" : chunk.GetValue(3, r).GetValue<string>();
				rr.row_json = chunk.GetValue(4, r).IsNull() ? "" : chunk.GetValue(4, r).GetValue<string>();
				if (has_base_json) {
					rr.base_json = chunk.GetValue(5, r).IsNull() ? "" : chunk.GetValue(5, r).GetValue<string>();
				}
				raw_rows.push_back(std::move(rr));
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
	append_chunk.SetCardinality(1);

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

bool EvaluateFilterOnValue(ClientContext &context, const Value &val, const LogicalType &col_type,
                           const TableFilter &filter) {
	if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
		auto &ef = filter.Cast<ExpressionFilter>();
		return ef.EvaluateWithConstant(context, val);
	}
	auto ef = ExpressionFilter::FromTableFilter(filter, col_type);
	return ef ? ef->EvaluateWithConstant(context, val) : true;
}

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
	vector<vector<Value>> materialized_rows;
	idx_t offset = 0;

	idx_t MaxThreads() const override {
		return 1;
	}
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

static unique_ptr<GlobalTableFunctionState> PgOverlayScanInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PgOverlayScanBindData>();
	auto &table = bind.table;
	auto cfg = PgOverlayHelpers::ParseConfig(table);

	auto state = make_uniq<PgOverlayScanGlobalState>();
	state->column_ids = input.column_ids;

	bool need_row_id = false;
	for (auto cid : input.column_ids) {
		if (cid == COLUMN_IDENTIFIER_ROW_ID) {
			need_row_id = true;
			break;
		}
	}

	// Determine whether this scan is reading the active catalog or a read-only AT (BRANCH/COMMIT) snapshot catalog.
	bool is_active_catalog = (&table.ParentCatalog() == &table.ParentCatalog().GetAttached().GetCatalog());
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(table.ParentCatalog(), is_active_catalog ? &context : nullptr,
	                                                cfg.local_table_name);

	// Precompute default values for any columns added locally via ALTER TABLE ADD COLUMN.
	auto &columns = table.GetColumns();
	unordered_map<string, Value> col_defaults;
	unordered_set<string> pg_col_set(cfg.pg_columns.begin(), cfg.pg_columns.end());
	vector<string> current_col_names;
	for (auto &col : columns.Physical()) {
		const auto &cname = col.Name().GetIdentifierName();
		current_col_names.push_back(cname);
		col_defaults[cname] = EvaluateColumnDefault(context, col);
	}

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
			if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id >= columns.PhysicalColumnCount()) {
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

	// Decide which columns to request from PG: always include PK columns + needed PG columns (or all PG cols for DML).
	vector<string> fetch_cols;
	if (need_row_id || cfg.pg_columns.empty()) {
		fetch_cols = cfg.pg_columns;
	} else {
		unordered_set<string> wanted;
		for (auto &pk : cfg.pk_columns) {
			if (pg_col_set.find(pk) != pg_col_set.end()) {
				wanted.insert(pk);
			}
		}
		for (auto cid : input.column_ids) {
			if (cid != COLUMN_IDENTIFIER_ROW_ID && cid < columns.PhysicalColumnCount()) {
				const auto &cname = columns.GetColumn(PhysicalIndex(cid)).Name().GetIdentifierName();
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

	auto matches_all_filters = [&](const unordered_map<string, Value> &row_vals) -> bool {
		if (!input.filters) {
			return true;
		}
		for (auto &kv : *input.filters) {
			idx_t proj_idx = kv.GetIndex();
			if (proj_idx >= input.column_ids.size()) {
				continue;
			}
			auto col_id = input.column_ids[proj_idx];
			if (col_id == COLUMN_IDENTIFIER_ROW_ID || col_id >= columns.PhysicalColumnCount()) {
				continue;
			}
			auto &col_def = columns.GetColumn(PhysicalIndex(col_id));
			const auto &cname = col_def.Name().GetIdentifierName();
			auto vit = row_vals.find(cname);
			Value v = (vit != row_vals.end()) ? vit->second : col_defaults[cname];
			if (!EvaluateFilterOnValue(context, v, col_def.Type(), kv.Filter())) {
				return false;
			}
		}
		return true;
	};

	auto emit_row = [&](const unordered_map<string, Value> &row_vals, const string &pk_key, bool came_from_pg,
	                    const string &base_hash) {
		if (!matches_all_filters(row_vals)) {
			return;
		}
		row_t synthetic_row_id = -1;
		if (need_row_id) {
			PgOverlayDmlRow dml_row;
			dml_row.pk_key = pk_key;
			dml_row.came_from_pg = came_from_pg;
			dml_row.base_row_hash = base_hash;
			dml_row.row_values = row_vals;
			synthetic_row_id = PgOverlayDmlRegistry::Get().RegisterRow(std::move(dml_row));
		}

		vector<Value> projected;
		projected.reserve(input.column_ids.size());
		for (auto cid : input.column_ids) {
			if (cid == COLUMN_IDENTIFIER_ROW_ID) {
				projected.push_back(Value::BIGINT(synthetic_row_id));
			} else if (cid < columns.PhysicalColumnCount()) {
				auto &col_def = columns.GetColumn(PhysicalIndex(cid));
				const auto &cname = col_def.Name().GetIdentifierName();
				auto vit = row_vals.find(cname);
				if (vit != row_vals.end()) {
					projected.push_back(vit->second);
				} else {
					projected.push_back(col_defaults[cname]);
				}
			} else {
				projected.push_back(Value());
			}
		}
		state->materialized_rows.push_back(std::move(projected));
	};

	// 1. Stream live upstream rows and mask any PK present in delta_map (deleted or overridden by update).
	auto client = UpstreamFactory::CreateClient(cfg.conn_str);
	client->Connect();
	auto up_res = client->FetchTableRows(cfg.pg_schema, cfg.pg_table, fetch_cols, where_sql);

	auto col_map = PgOverlayHelpers::MapUpstreamColumns(up_res, columns);
	for (auto &up_row : up_res.rows) {
		unordered_map<string, Value> row_vals;
		PgOverlayHelpers::ParseUpstreamRow(dialect, up_res, col_map, up_row, row_vals);
		// Fill any locally added columns with their defaults.
		for (auto &col : columns.Physical()) {
			const auto &cname = col.Name().GetIdentifierName();
			if (row_vals.find(cname) == row_vals.end()) {
				row_vals[cname] = col_defaults[cname];
			}
		}

		string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
		if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
			continue; // Masked by branch DELETE or UPDATE
		}

		string base_hash = need_row_id ? PgOverlayHelpers::ComputeRowHash(cfg.pg_columns, row_vals) : "";
		emit_row(row_vals, pk_key, true, base_hash);
	}

	// 2. Emit all live (non-deleted) rows from the branch's CoW delta map.
	for (auto &key : delta_map.insertion_order) {
		auto &st = delta_map.entries.at(key);
		if (st.is_deleted) {
			continue;
		}
		auto row_vals = PgOverlayHelpers::DeserializeRowJson(st.latest_row_json, columns);
		for (auto &col : columns.Physical()) {
			const auto &cname = col.Name().GetIdentifierName();
			if (row_vals.find(cname) == row_vals.end()) {
				row_vals[cname] = col_defaults[cname];
			}
		}
		emit_row(row_vals, st.pk_key, false, st.orig_base_hash);
	}

	return std::move(state);
}

static void PgOverlayScanExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<PgOverlayScanGlobalState>();
	idx_t remaining = state.materialized_rows.size() - state.offset;
	idx_t count = MinValue<idx_t>(remaining, STANDARD_VECTOR_SIZE);
	if (count == 0) {
		output.SetCardinality(0);
		return;
	}
	for (idx_t r = 0; r < count; r++) {
		auto &row = state.materialized_rows[state.offset + r];
		for (idx_t c = 0; c < output.ColumnCount() && c < row.size(); c++) {
			output.SetValue(c, r, row[c]);
		}
	}
	state.offset += count;
	output.SetCardinality(count);
}

static optional_ptr<TableCatalogEntry> PgOverlayGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PgOverlayScanBindData>();
	return &bind_data.table;
}

static virtual_column_map_t PgOverlayGetVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PgOverlayScanBindData>();
	return bind_data.table.GetVirtualColumns();
}

static vector<column_t> PgOverlayGetRowIdColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	vector<column_t> result;
	result.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	return result;
}

} // namespace

TableFunction PgOverlayHelpers::GetScanFunction(DuckTableEntry &table, unique_ptr<FunctionData> &bind_data) {
	bind_data = make_uniq<PgOverlayScanBindData>(table);
	TableFunction fn("pg_overlay_scan", {}, PgOverlayScanExecute, nullptr, PgOverlayScanInit);
	fn.get_table_entry = PgOverlayGetTableEntry;
	fn.get_virtual_columns = PgOverlayGetVirtualColumns;
	fn.get_row_id_columns = PgOverlayGetRowIdColumns;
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

	auto client = UpstreamFactory::CreateClient(conn_str);
	client->Connect();
	auto up_tables = client->IntrospectSchema(params.schema);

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
	for (auto &up_tbl : up_tables) {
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
	auto client = UpstreamFactory::CreateClient(cfg.conn_str);
	const auto &dialect = client->Dialect();
	client->Connect();
	auto up_res = client->FetchTableRows(cfg.pg_schema, cfg.pg_table, cfg.pg_columns);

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
		chunk.SetCardinality(r + 1);
		total_rows++;
		if (chunk.size() == STANDARD_VECTOR_SIZE) {
			flush_chunk();
		}
	};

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
		count++;
	}
	output.SetCardinality(count);
}

static void MountPgExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	EmitMountRows(data_p.global_state->Cast<MountPgState>(), output);
}

static unique_ptr<FunctionData> ListPgTablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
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
	output.SetCardinality(1);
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
}

} // namespace duckdb
