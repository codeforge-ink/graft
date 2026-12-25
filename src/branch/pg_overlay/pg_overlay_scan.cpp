#include "pg_overlay_internal.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/branch/upstream/upstream_pool.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "yyjson.hpp"

namespace duckdb {

using namespace duckdb_yyjson;

//===--------------------------------------------------------------------===//
// PgOverlayContextState
//===--------------------------------------------------------------------===//
PgOverlayContextState &PgOverlayContextState::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<PgOverlayContextState>(STATE_KEY);
}

row_t PgOverlayContextState::RegisterRow(PgOverlayDmlRow row) {
	lock_guard<mutex> guard(lock);
	row_t id = next_row_id++;
	rows.emplace(id, std::move(row));
	return id;
}

void PgOverlayContextState::RegisterRows(vector<PgOverlayDmlRow> &batch, vector<row_t> &out_ids) {
	out_ids.clear();
	out_ids.reserve(batch.size());
	lock_guard<mutex> guard(lock);
	for (auto &row : batch) {
		row_t id = next_row_id++;
		rows.emplace(id, std::move(row));
		out_ids.push_back(id);
	}
}

bool PgOverlayContextState::TryGetRow(row_t row_id, PgOverlayDmlRow &out_row) {
	lock_guard<mutex> guard(lock);
	auto it = rows.find(row_id);
	if (it == rows.end()) {
		return false;
	}
	out_row = it->second;
	return true;
}

void PgOverlayContextState::Clear() {
	lock_guard<mutex> guard(lock);
	rows.clear();
	next_row_id = 1;
}

//===--------------------------------------------------------------------===//
// Merge-on-Read Scan TableFunction with Predicate & Projection Pushdown
//===--------------------------------------------------------------------===//
namespace detail {

static string TryTranslateBoundExprToUpstreamSql(const UpstreamDialect &dialect, const string &col_name,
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

static string TryTranslateFilterToUpstreamSql(const UpstreamDialect &dialect, const string &col_name,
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

static void PgOverlayAppendJsonEscaped(string &out, const char *data, idx_t len) {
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
static void PgOverlayDecodeFastNumericBatch(const UpstreamDialect &dialect, const UpstreamQueryResult &up_res,
                                            idx_t col_idx, const LogicalType &target_type, idx_t base_r, idx_t count,
                                            Vector &vec) {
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

static void PgOverlayDecodeUpstreamColumnBatch(const UpstreamDialect &dialect, const UpstreamQueryResult &up_res,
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
			WriteOverlayValueToVector(vec, i, Value(target_type));
		} else {
			WriteOverlayValueToVector(vec, i, dialect.ParseWireValue(row.values[col_idx], target_type, &col_desc));
		}
	}
}

static shared_ptr<ColumnDataCollection>
PgOverlayBuildBaseCollection(ClientContext &context, const UpstreamDialect &dialect, const UpstreamQueryResult &up_res,
                             const ColumnList &columns, vector<string> &out_col_names) {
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

struct DeltaPkMaskScratch {
	string str_scratch;
	SelectionVector sel_buf;

	void EnsureCapacity(idx_t count) {
		if (!sel_buf.IsSet() || count > sel_buf.Capacity()) {
			sel_buf.Initialize(MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
		}
	}
};

struct DeltaPkColReader {
	LogicalTypeId type_id = LogicalTypeId::INVALID;
	unique_ptr<VectorIterator<string_t>> str_it;
	unique_ptr<VectorIterator<int32_t>> i32_it;
	unique_ptr<VectorIterator<int64_t>> i64_it;
	unique_ptr<VectorValidityIterator> val_it;

	void Bind(const Vector &vec) {
		type_id = vec.GetType().id();
		switch (type_id) {
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::BLOB:
			str_it = make_uniq<VectorIterator<string_t>>(vec);
			break;
		case LogicalTypeId::INTEGER:
			i32_it = make_uniq<VectorIterator<int32_t>>(vec);
			break;
		case LogicalTypeId::BIGINT:
			i64_it = make_uniq<VectorIterator<int64_t>>(vec);
			break;
		default:
			val_it = make_uniq<VectorValidityIterator>(vec);
			break;
		}
	}
};

struct DeltaPkMask {
	enum class Kind : uint8_t { NONE, INT64, UINT64, VARCHAR, GENERAL };

	Kind kind = Kind::NONE;
	LogicalType single_pk_type;
	idx_t single_pk_scan_idx = DConstants::INVALID_INDEX;
	bool has_null_pk = false;
	unordered_set<int64_t> int_pks;
	unordered_set<uint64_t> uint_pks;
	unordered_set<string> str_pks;

	// General / composite PK fallback
	vector<idx_t> pk_scan_indices;
	vector<LogicalType> pk_types;
	vector<Value> pk_defaults;
	unordered_set<string> general_pks;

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

	void FilterChunk(DataChunk &chunk, idx_t count, SelectionVector &out_sel, idx_t &out_keep_count,
	                 DeltaPkMaskScratch &scratch) const {
		if (kind == Kind::NONE || count == 0) {
			out_keep_count = count;
			return;
		}
		scratch.EnsureCapacity(count);
		idx_t keep = 0;
		switch (kind) {
		case Kind::INT64:
			keep = FilterSignedInt(chunk.data[single_pk_scan_idx], count, scratch);
			break;
		case Kind::UINT64:
			keep = FilterUnsignedInt(chunk.data[single_pk_scan_idx], count, scratch);
			break;
		case Kind::VARCHAR:
			keep = FilterVarchar(chunk.data[single_pk_scan_idx], count, scratch);
			break;
		case Kind::GENERAL:
			keep = FilterGeneral(chunk, count, scratch);
			break;
		default:
			out_keep_count = count;
			return;
		}
		out_keep_count = keep;
		if (keep > 0 && keep < count) {
			out_sel.Initialize(scratch.sel_buf);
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
	idx_t FilterSignedTyped(Vector &vec, idx_t count, DeltaPkMaskScratch &scratch) const {
		auto vals = vec.Values<T>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = !e.IsValid() ? has_null_pk : (int_pks.count(static_cast<int64_t>(e.GetValue())) > 0);
			if (!masked) {
				scratch.sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	template <class T>
	idx_t FilterUnsignedTyped(Vector &vec, idx_t count, DeltaPkMaskScratch &scratch) const {
		auto vals = vec.Values<T>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = !e.IsValid() ? has_null_pk : (uint_pks.count(static_cast<uint64_t>(e.GetValue())) > 0);
			if (!masked) {
				scratch.sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	idx_t FilterSignedInt(Vector &vec, idx_t count, DeltaPkMaskScratch &scratch) const {
		switch (single_pk_type.id()) {
		case LogicalTypeId::TINYINT:
			return FilterSignedTyped<int8_t>(vec, count, scratch);
		case LogicalTypeId::SMALLINT:
			return FilterSignedTyped<int16_t>(vec, count, scratch);
		case LogicalTypeId::INTEGER:
			return FilterSignedTyped<int32_t>(vec, count, scratch);
		case LogicalTypeId::BIGINT:
			return FilterSignedTyped<int64_t>(vec, count, scratch);
		default:
			throw InternalException("Unexpected signed PK type in DeltaPkMask");
		}
	}

	idx_t FilterUnsignedInt(Vector &vec, idx_t count, DeltaPkMaskScratch &scratch) const {
		switch (single_pk_type.id()) {
		case LogicalTypeId::UTINYINT:
			return FilterUnsignedTyped<uint8_t>(vec, count, scratch);
		case LogicalTypeId::USMALLINT:
			return FilterUnsignedTyped<uint16_t>(vec, count, scratch);
		case LogicalTypeId::UINTEGER:
			return FilterUnsignedTyped<uint32_t>(vec, count, scratch);
		case LogicalTypeId::UBIGINT:
			return FilterUnsignedTyped<uint64_t>(vec, count, scratch);
		default:
			throw InternalException("Unexpected unsigned PK type in DeltaPkMask");
		}
	}

	idx_t FilterVarchar(Vector &vec, idx_t count, DeltaPkMaskScratch &scratch) const {
		auto vals = vec.Values<string_t>();
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			auto e = vals[r];
			bool masked = false;
			if (!e.IsValid()) {
				masked = has_null_pk;
			} else {
				const auto &sv = e.GetValue();
				scratch.str_scratch.assign(sv.GetData(), sv.GetSize());
				masked = (str_pks.count(scratch.str_scratch) > 0);
			}
			if (!masked) {
				scratch.sel_buf.set_index(keep++, r);
			}
		}
		return keep;
	}

	idx_t FilterGeneral(DataChunk &chunk, idx_t count, DeltaPkMaskScratch &scratch) const {
		vector<DeltaPkColReader> readers(pk_scan_indices.size());
		for (idx_t k = 0; k < pk_scan_indices.size(); k++) {
			if (pk_scan_indices[k] != DConstants::INVALID_INDEX) {
				readers[k].Bind(chunk.data[pk_scan_indices[k]]);
			}
		}
		idx_t keep = 0;
		for (idx_t r = 0; r < count; r++) {
			scratch.str_scratch.clear();
			scratch.str_scratch.push_back('[');
			for (idx_t k = 0; k < pk_scan_indices.size(); k++) {
				if (k > 0) {
					scratch.str_scratch.push_back(',');
				}
				idx_t sidx = pk_scan_indices[k];
				if (sidx == DConstants::INVALID_INDEX) {
					if (pk_defaults[k].IsNull()) {
						scratch.str_scratch.append("null");
					} else {
						auto text = OverlayValueCodec::FormatCanonicalJsonText(pk_defaults[k]);
						PgOverlayAppendJsonEscaped(scratch.str_scratch, text.data(), text.size());
					}
					continue;
				}
				const auto &reader = readers[k];
				switch (reader.type_id) {
				case LogicalTypeId::VARCHAR: {
					auto e = (*reader.str_it)[r];
					if (!e.IsValid()) {
						scratch.str_scratch.append("null");
					} else {
						const auto &sv = e.GetValue();
						PgOverlayAppendJsonEscaped(scratch.str_scratch, sv.GetData(), sv.GetSize());
					}
					break;
				}
				case LogicalTypeId::BLOB: {
					auto e = (*reader.str_it)[r];
					if (!e.IsValid()) {
						scratch.str_scratch.append("null");
					} else {
						const auto &sv = e.GetValue();
						scratch.str_scratch.append("\"\\\\x");
						scratch.str_scratch.append(OverlayValueCodec::BytesToHexLower(
						    reinterpret_cast<const uint8_t *>(sv.GetData()), sv.GetSize()));
						scratch.str_scratch.push_back('"');
					}
					break;
				}
				case LogicalTypeId::INTEGER: {
					auto e = (*reader.i32_it)[r];
					if (!e.IsValid()) {
						scratch.str_scratch.append("null");
					} else {
						scratch.str_scratch.push_back('"');
						scratch.str_scratch.append(to_string(e.GetValue()));
						scratch.str_scratch.push_back('"');
					}
					break;
				}
				case LogicalTypeId::BIGINT: {
					auto e = (*reader.i64_it)[r];
					if (!e.IsValid()) {
						scratch.str_scratch.append("null");
					} else {
						scratch.str_scratch.push_back('"');
						scratch.str_scratch.append(to_string(e.GetValue()));
						scratch.str_scratch.push_back('"');
					}
					break;
				}
				default: {
					if (!reader.val_it->IsValid(r)) {
						scratch.str_scratch.append("null");
					} else {
						auto val = chunk.data[sidx].GetValue(r);
						auto text = OverlayValueCodec::FormatCanonicalJsonText(val);
						PgOverlayAppendJsonEscaped(scratch.str_scratch, text.data(), text.size());
					}
					break;
				}
				}
			}
			scratch.str_scratch.push_back(']');
			if (general_pks.count(scratch.str_scratch) == 0) {
				scratch.sel_buf.set_index(keep++, r);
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
	explicit PgOverlayScanBindData(DuckTableEntry &table_p, shared_ptr<DuckCatalog> snapshot_pin_p = nullptr)
	    : table(table_p), snapshot_catalog_pin(std::move(snapshot_pin_p)) {
	}

	DuckTableEntry &table;
	shared_ptr<DuckCatalog> snapshot_catalog_pin;

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<PgOverlayScanBindData>();
		return &table == &other.table && snapshot_catalog_pin.get() == other.snapshot_catalog_pin.get();
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<PgOverlayScanBindData>(table, snapshot_catalog_pin);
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
	vector<ColumnDataChunkPosition> base_chunk_positions;
	atomic<idx_t> next_base_chunk_idx {0};

	unique_ptr<DeltaPkMask> pk_mask;

	shared_ptr<ColumnDataCollection> delta_collection;
	vector<column_t> delta_scan_cids;
	vector<idx_t> out_to_delta_scan_idx;
	vector<idx_t> phys_to_delta_scan_idx;
	vector<string> delta_pk_keys;
	vector<string> delta_base_hashes;
	atomic<bool> delta_claimed {false};

	idx_t max_threads = 1;

	idx_t MaxThreads() const override {
		return max_threads;
	}
};

struct PgOverlayScanLocalState : public LocalTableFunctionState {
	ColumnDataScanState base_scan_state;
	DataChunk base_chunk;
	bool base_done = false;

	ColumnDataScanState delta_scan_state;
	DataChunk delta_chunk;
	bool delta_initialized = false;
	bool delta_done = false;
	idx_t delta_row_offset = 0;

	DeltaPkMaskScratch pk_mask_scratch;
	vector<CompiledOverlayFilter> compiled_filters;
};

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
					WriteOverlayValueToVector(batch.data[c], i, delta_col_defaults[c]);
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
					WriteOverlayValueToVector(batch.data[c], i, delta_col_defaults[c]);
				} else if (yyjson_is_null(val)) {
					WriteOverlayValueToVector(batch.data[c], i, Value(delta_col_types[c]));
				} else if (yyjson_is_str(val)) {
					string s(yyjson_get_str(val), yyjson_get_len(val));
					WriteOverlayValueToVector(batch.data[c], i,
					                          OverlayValueCodec::ParseCanonicalTextValue(s, delta_col_types[c]));
				} else {
					WriteOverlayValueToVector(batch.data[c], i, Value(delta_col_types[c]));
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
		state->col_defaults.push_back(EvaluateOverlayColumnDefault(context, col));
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
	// - DML (need_row_id): fetch all upstream columns so PgOverlayContextState has full rows & hashes.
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
	string effective_conn = cfg.conn_str;
	if (auto cred_cache = GraftCredentialCache::GetOrCreate(context)) {
		effective_conn = cred_cache->Resolve(cfg.conn_str);
	}
	vector<string> base_col_names;
	if (cfg.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(effective_conn);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded = ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, cfg.iceberg_metadata_loc, cfg.iceberg_table_loc,
		                                   &context);
		IcebergSnapshotScanResult snap_result;
		auto &diag_state = GraftContextDiagnosticsState::Get(context);
		IcebergScanEngine::AcquireSnapshotForScan(context, loaded.metadata, cfg.iceberg_snapshot_id, cfg.iceberg_ref,
		                                          fetch_cols, columns, input.column_ids, input.filters, snap_result,
		                                          &diag_state.last_iceberg_scan_stats);
		state->base_collection = std::move(snap_result.collection);
		state->base_cache_pin = std::move(snap_result.cache_pin);
		base_col_names = std::move(snap_result.column_names);
	} else if (cfg.engine == UpstreamEngineType::PARQUET) {
		IcebergSnapshotScanResult scan_result;
		auto &diag_state = GraftContextDiagnosticsState::Get(context);
		ParquetScanEngine::AcquireDatasetForScan(context, cfg, fetch_cols, columns, input.column_ids, input.filters,
		                                         where_sql, scan_result, &diag_state.last_parquet_scan_stats);
		state->base_collection = std::move(scan_result.collection);
		state->base_cache_pin = std::move(scan_result.cache_pin);
		base_col_names = std::move(scan_result.column_names);
	} else {
		auto up_res = UpstreamConnectionPool::ExecuteReadOnly(context, effective_conn, [&](UpstreamClient &client) {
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

	if (need_row_id) {
		PgOverlayContextState::Get(context);
	}

	if (state->base_collection && state->base_collection->Count() > 0) {
		ColumnDataChunkCursor cursor(*state->base_collection);
		state->base_chunk_positions.reserve(state->base_collection->ChunkCount());
		while (cursor.Next()) {
			state->base_chunk_positions.push_back(cursor.Position());
		}
	}
	idx_t num_threads = TaskScheduler::GetScheduler(context).NumberOfThreads();
	idx_t base_chunks = state->base_collection ? state->base_collection->ChunkCount() : 0;
	state->max_threads = MaxValue<idx_t>(1, MinValue<idx_t>(num_threads, MaxValue<idx_t>(1, base_chunks)));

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

	lstate->delta_done = !(gstate.delta_collection && gstate.delta_collection->Count() > 0);
	lstate->delta_initialized = false;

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

static void RegisterAndEmitDmlChunk(ClientContext &context, const PgOverlayScanGlobalState &gstate,
                                    DataChunk &src_chunk, const vector<idx_t> &phys_to_src_idx,
                                    const vector<idx_t> &out_to_src_idx, bool came_from_pg, const SelectionVector *sel,
                                    idx_t approved_count, idx_t delta_row_offset, DataChunk &output) {
	output.Reset();
	vector<PgOverlayDmlRow> batch;
	batch.reserve(approved_count);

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
		batch.push_back(std::move(dml_row));
	}
	vector<row_t> registered_ids;
	PgOverlayContextState::Get(context).RegisterRows(batch, registered_ids);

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

	// 1. Distribute base chunks across threads via atomic next_base_chunk_idx.
	while (!lstate.base_done) {
		idx_t cidx = gstate.next_base_chunk_idx.fetch_add(1, std::memory_order_relaxed);
		if (cidx >= gstate.base_chunk_positions.size()) {
			lstate.base_done = true;
			break;
		}
		gstate.base_collection->SeekScan(lstate.base_scan_state, gstate.base_chunk_positions[cidx]);
		if (!gstate.base_collection->Scan(lstate.base_scan_state, lstate.base_chunk)) {
			continue;
		}
		idx_t count = lstate.base_chunk.size();
		if (count == 0) {
			continue;
		}

		SelectionVector sel;
		idx_t approved_count = count;
		if (gstate.pk_mask) {
			gstate.pk_mask->FilterChunk(lstate.base_chunk, count, sel, approved_count, lstate.pk_mask_scratch);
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
			RegisterAndEmitDmlChunk(context, gstate, lstate.base_chunk, gstate.phys_to_base_scan_idx,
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

	// 2. Claim and stream delta_collection at most once across all worker threads.
	while (!lstate.delta_done) {
		if (!lstate.delta_initialized) {
			bool expected = false;
			if (!gstate.delta_claimed.compare_exchange_strong(expected, true)) {
				lstate.delta_done = true;
				break;
			}
			gstate.delta_collection->InitializeScan(lstate.delta_scan_state, gstate.delta_scan_cids,
			                                        ColumnDataScanProperties::ALLOW_ZERO_COPY);
			gstate.delta_collection->InitializeScanChunk(lstate.delta_scan_state, lstate.delta_chunk);
			lstate.delta_initialized = true;
		}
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
			RegisterAndEmitDmlChunk(context, gstate, lstate.delta_chunk, gstate.phys_to_delta_scan_idx,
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

} // namespace detail

TableFunction PgOverlayHelpers::GetScanFunction(DuckTableEntry &table, unique_ptr<FunctionData> &bind_data) {
	shared_ptr<DuckCatalog> snapshot_pin;
	if (table.ParentCatalog().IsDuckCatalog()) {
		snapshot_pin = table.ParentCatalog().Cast<DuckCatalog>().TryGetSnapshotOwner();
	}
	bind_data = make_uniq<detail::PgOverlayScanBindData>(table, std::move(snapshot_pin));
	TableFunction fn("pg_overlay_scan", {}, detail::PgOverlayScanExecute, nullptr, detail::PgOverlayScanInit,
	                 detail::PgOverlayScanLocalInit);
	fn.get_table_entry = detail::PgOverlayGetTableEntry;
	fn.get_virtual_columns = detail::PgOverlayGetVirtualColumns;
	fn.get_row_id_columns = detail::PgOverlayGetRowIdColumns;
	fn.pushdown_expression = detail::PgOverlayPushdownExpression;
	fn.projection_pushdown = true;
	fn.filter_pushdown = true;
	return fn;
}

} // namespace duckdb
