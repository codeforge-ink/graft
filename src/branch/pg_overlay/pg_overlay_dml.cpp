#include "duckdb/branch/pg_overlay/pg_overlay_dml.hpp"

#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

namespace {

struct PgOverlayDmlGlobalState : public GlobalSinkState {
	int64_t affected_count = 0;
	int64_t next_seq = 1;
	bool seq_initialized = false;
	PgOverlayTableConfig cfg;
	vector<string> col_names;
};

static void InitDmlGlobalState(ClientContext &context, DuckTableEntry &table, PgOverlayDmlGlobalState &gstate) {
	if (gstate.seq_initialized) {
		return;
	}
	gstate.cfg = PgOverlayHelpers::ParseConfig(table);
	gstate.col_names.clear();
	for (auto &col : table.GetColumns().Physical()) {
		gstate.col_names.push_back(col.Name().GetIdentifierName());
	}
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(table.ParentCatalog(), &context, gstate.cfg.local_table_name);
	gstate.next_seq = delta_map.max_seq + 1;
	gstate.seq_initialized = true;
}

} // namespace

//===--------------------------------------------------------------------===//
// PhysicalPgOverlayInsert
//===--------------------------------------------------------------------===//
PhysicalPgOverlayInsert::PhysicalPgOverlayInsert(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                                 DuckTableEntry &table_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::INSERT, std::move(types), estimated_cardinality),
      table(table_p) {
}

unique_ptr<GlobalSinkState> PhysicalPgOverlayInsert::GetGlobalSinkState(ClientContext &context) const {
	auto state = make_uniq<PgOverlayDmlGlobalState>();
	InitDmlGlobalState(context, table, *state);
	return std::move(state);
}

SinkResultType PhysicalPgOverlayInsert::Sink(ExecutionContext &context, DataChunk &chunk,
                                             OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PgOverlayDmlGlobalState>();
	chunk.Flatten();
	auto &columns = table.GetColumns();

	for (idx_t r = 0; r < chunk.size(); r++) {
		unordered_map<string, Value> row_vals;
		for (idx_t c = 0; c < columns.PhysicalColumnCount() && c < chunk.ColumnCount(); c++) {
			auto &col = columns.GetColumn(PhysicalIndex(c));
			row_vals[col.Name().GetIdentifierName()] = chunk.GetValue(c, r);
		}
		string pk_key = PgOverlayHelpers::ComputePkKey(gstate.cfg.pk_columns, row_vals);
		string row_json = PgOverlayHelpers::SerializeRowJson(gstate.col_names, row_vals);
		PgOverlayHelpers::AppendDeltaRecord(context.client, table, gstate.next_seq++, pk_key, "INSERT", "", row_json);
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SourceResultType PhysicalPgOverlayInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	chunk.SetValue(0, 0, Value::BIGINT(gstate.affected_count));
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// PhysicalPgOverlayDelete
//===--------------------------------------------------------------------===//
PhysicalPgOverlayDelete::PhysicalPgOverlayDelete(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                                 DuckTableEntry &table_p, idx_t row_id_index_p,
                                                 idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::DELETE_OPERATOR, std::move(types), estimated_cardinality),
      table(table_p), row_id_index(row_id_index_p) {
}

unique_ptr<GlobalSinkState> PhysicalPgOverlayDelete::GetGlobalSinkState(ClientContext &context) const {
	auto state = make_uniq<PgOverlayDmlGlobalState>();
	InitDmlGlobalState(context, table, *state);
	if (!state->cfg.HasPrimaryKey()) {
		throw InvalidInputException(
		    "Overlay table \"%s\" has no PRIMARY KEY; declare a logical key via set_table_key('%s', '<col>') or "
		    "run FREEZE TABLE %s before DELETE or UPDATE",
		    state->cfg.local_table_name, state->cfg.local_table_name, state->cfg.local_table_name);
	}
	return std::move(state);
}

SinkResultType PhysicalPgOverlayDelete::Sink(ExecutionContext &context, DataChunk &chunk,
                                             OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PgOverlayDmlGlobalState>();
	chunk.Flatten();
	auto &row_id_vec = chunk.data[row_id_index];

	for (idx_t r = 0; r < chunk.size(); r++) {
		auto rid = row_id_vec.GetValue(r).GetValue<int64_t>();
		PgOverlayDmlRow dml_row;
		if (!PgOverlayDmlRegistry::Get().TryGetRow(rid, dml_row)) {
			throw InternalException("PG overlay DELETE failed to resolve synthetic row_id %lld", rid);
		}
		string base_json =
		    dml_row.came_from_pg ? PgOverlayHelpers::SerializeRowJson(gstate.cfg.pg_columns, dml_row.row_values) : "";
		PgOverlayHelpers::AppendDeltaRecord(context.client, table, gstate.next_seq++, dml_row.pk_key, "DELETE",
		                                    dml_row.base_row_hash, "", base_json);
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SourceResultType PhysicalPgOverlayDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	chunk.SetValue(0, 0, Value::BIGINT(gstate.affected_count));
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// PhysicalPgOverlayUpdate
//===--------------------------------------------------------------------===//
PhysicalPgOverlayUpdate::PhysicalPgOverlayUpdate(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                                 DuckTableEntry &table_p, vector<PhysicalIndex> columns_p,
                                                 vector<unique_ptr<Expression>> expressions_p,
                                                 vector<unique_ptr<Expression>> bound_defaults_p,
                                                 idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::UPDATE, std::move(types), estimated_cardinality),
      table(table_p), columns(std::move(columns_p)), expressions(std::move(expressions_p)),
      bound_defaults(std::move(bound_defaults_p)) {
}

unique_ptr<GlobalSinkState> PhysicalPgOverlayUpdate::GetGlobalSinkState(ClientContext &context) const {
	auto state = make_uniq<PgOverlayDmlGlobalState>();
	InitDmlGlobalState(context, table, *state);
	if (!state->cfg.HasPrimaryKey()) {
		throw InvalidInputException(
		    "Overlay table \"%s\" has no PRIMARY KEY; declare a logical key via set_table_key('%s', '<col>') or "
		    "run FREEZE TABLE %s before DELETE or UPDATE",
		    state->cfg.local_table_name, state->cfg.local_table_name, state->cfg.local_table_name);
	}
	return std::move(state);
}

SinkResultType PhysicalPgOverlayUpdate::Sink(ExecutionContext &context, DataChunk &chunk,
                                             OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PgOverlayDmlGlobalState>();
	chunk.Flatten();

	ExpressionExecutor default_executor(context.client, bound_defaults);
	default_executor.SetChunk(chunk);

	vector<LogicalType> update_types;
	update_types.reserve(expressions.size());
	for (auto &expr : expressions) {
		update_types.push_back(expr->GetReturnType());
	}
	DataChunk update_chunk;
	update_chunk.Initialize(Allocator::Get(context.client), update_types);
	for (idx_t i = 0; i < expressions.size(); i++) {
		if (expressions[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			default_executor.ExecuteExpression(columns[i].index, update_chunk.data[i]);
		} else {
			auto &binding = expressions[i]->Cast<BoundReferenceExpression>();
			update_chunk.data[i].Reference(chunk.data[binding.Index()]);
		}
	}
	update_chunk.SetChildCardinality(chunk.size());

	auto &row_id_vec = chunk.data[chunk.ColumnCount() - 1];
	auto &table_cols = table.GetColumns();

	for (idx_t r = 0; r < chunk.size(); r++) {
		auto rid = row_id_vec.GetValue(r).GetValue<int64_t>();
		PgOverlayDmlRow dml_row;
		if (!PgOverlayDmlRegistry::Get().TryGetRow(rid, dml_row)) {
			throw InternalException("PG overlay UPDATE failed to resolve synthetic row_id %lld", rid);
		}
		auto new_vals = dml_row.row_values;
		for (idx_t i = 0; i < columns.size(); i++) {
			auto &col_def = table_cols.GetColumn(columns[i]);
			new_vals[col_def.Name().GetIdentifierName()] = update_chunk.GetValue(i, r);
		}
		string new_pk_key = PgOverlayHelpers::ComputePkKey(gstate.cfg.pk_columns, new_vals);
		string new_json = PgOverlayHelpers::SerializeRowJson(gstate.col_names, new_vals);

		string base_json =
		    dml_row.came_from_pg ? PgOverlayHelpers::SerializeRowJson(gstate.cfg.pg_columns, dml_row.row_values) : "";

		// If the primary key itself changed, mask the old PK and insert under the new PK.
		if (new_pk_key != dml_row.pk_key) {
			PgOverlayHelpers::AppendDeltaRecord(context.client, table, gstate.next_seq++, dml_row.pk_key, "DELETE",
			                                    dml_row.base_row_hash, "", base_json);
			PgOverlayHelpers::AppendDeltaRecord(context.client, table, gstate.next_seq++, new_pk_key, "INSERT", "",
			                                    new_json, "");
		} else {
			string op = (dml_row.came_from_pg || !dml_row.base_row_hash.empty()) ? "UPDATE" : "INSERT";
			PgOverlayHelpers::AppendDeltaRecord(context.client, table, gstate.next_seq++, new_pk_key, op,
			                                    dml_row.base_row_hash, new_json, base_json);
		}
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SourceResultType PhysicalPgOverlayUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	chunk.SetValue(0, 0, Value::BIGINT(gstate.affected_count));
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
