#include "duckdb/branch/pg_overlay/pg_overlay_dml.hpp"

#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/append_state.hpp"

namespace duckdb {

namespace {

struct PendingDeltaRow {
	int64_t seq = 0;
	string pk_key;
	string op;
	string base_row_hash;
	string row_json;
	string base_row_json;
};

struct PgOverlayDmlGlobalState : public GlobalSinkState {
	int64_t affected_count = 0;
	int64_t next_seq = 1;
	bool seq_initialized = false;
	PgOverlayTableConfig cfg;
	vector<string> col_names;

	optional_ptr<DuckTableEntry> delta_table;
	bool has_base_json = false;
	bool append_initialized = false;
	LocalAppendState append_state;
	vector<unique_ptr<BoundConstraint>> empty_constraints;
	DataChunk delta_chunk;
	vector<PendingDeltaRow> pending_rows;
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
	gstate.delta_table =
	    PgOverlayHelpers::LookupDeltaTable(table.ParentCatalog(), &context, gstate.cfg.local_table_name);
	if (!gstate.delta_table) {
		throw InternalException("PG overlay delta table for \"%s\" not found", gstate.cfg.local_table_name);
	}
	gstate.has_base_json = (gstate.delta_table->GetTypes().size() >= 6);
	gstate.delta_chunk.Initialize(Allocator::Get(context), gstate.delta_table->GetTypes());
	gstate.pending_rows.reserve(STANDARD_VECTOR_SIZE);

	auto delta_map = PgOverlayHelpers::ReadDeltaMap(table.ParentCatalog(), &context, gstate.cfg.local_table_name);
	gstate.next_seq = delta_map.max_seq + 1;
	gstate.seq_initialized = true;
}

static void FlushDeltaChunk(ClientContext &context, PgOverlayDmlGlobalState &gstate, idx_t start_idx, idx_t count) {
	auto &dt = gstate.delta_table->GetStorage();
	if (!gstate.append_initialized) {
		dt.InitializeLocalAppend(gstate.append_state, *gstate.delta_table, context, gstate.empty_constraints);
		gstate.append_initialized = true;
	}
	gstate.delta_chunk.Reset();
	{
		auto seq_w = FlatVector::Writer<int64_t>(gstate.delta_chunk.data[0], count);
		auto pk_w = FlatVector::Writer<string_t>(gstate.delta_chunk.data[1], count);
		auto op_w = FlatVector::Writer<string_t>(gstate.delta_chunk.data[2], count);
		auto hash_w = FlatVector::Writer<string_t>(gstate.delta_chunk.data[3], count);
		auto row_w = FlatVector::Writer<string_t>(gstate.delta_chunk.data[4], count);
		for (idx_t i = 0; i < count; i++) {
			const auto &r = gstate.pending_rows[start_idx + i];
			seq_w.WriteValue(r.seq);
			pk_w.WriteValue(string_t(r.pk_key.data(), NumericCast<uint32_t>(r.pk_key.size())));
			op_w.WriteValue(string_t(r.op.data(), NumericCast<uint32_t>(r.op.size())));
			hash_w.WriteValue(string_t(r.base_row_hash.data(), NumericCast<uint32_t>(r.base_row_hash.size())));
			row_w.WriteValue(string_t(r.row_json.data(), NumericCast<uint32_t>(r.row_json.size())));
		}
		if (gstate.has_base_json) {
			auto base_w = FlatVector::Writer<string_t>(gstate.delta_chunk.data[5], count);
			for (idx_t i = 0; i < count; i++) {
				const auto &r = gstate.pending_rows[start_idx + i];
				base_w.WriteValue(string_t(r.base_row_json.data(), NumericCast<uint32_t>(r.base_row_json.size())));
			}
		}
	}
	gstate.delta_chunk.CheckCardinality(count);
	dt.LocalAppend(gstate.append_state, *gstate.delta_table, context, gstate.delta_chunk, false);
}

static void FlushPendingDeltas(ClientContext &context, PgOverlayDmlGlobalState &gstate, bool force_all) {
	idx_t total = gstate.pending_rows.size();
	idx_t offset = 0;
	while (total - offset >= STANDARD_VECTOR_SIZE) {
		FlushDeltaChunk(context, gstate, offset, STANDARD_VECTOR_SIZE);
		offset += STANDARD_VECTOR_SIZE;
	}
	if (force_all && offset < total) {
		FlushDeltaChunk(context, gstate, offset, total - offset);
		offset = total;
	}
	if (offset == total) {
		gstate.pending_rows.clear();
	} else if (offset > 0) {
		gstate.pending_rows.erase(gstate.pending_rows.begin(),
		                          gstate.pending_rows.begin() + static_cast<std::ptrdiff_t>(offset));
	}
}

static void QueueDeltaRecord(ClientContext &context, PgOverlayDmlGlobalState &gstate, string pk_key, string op,
                             string base_row_hash, string row_json, string base_row_json = "") {
	PendingDeltaRow row;
	row.seq = gstate.next_seq++;
	row.pk_key = std::move(pk_key);
	row.op = std::move(op);
	row.base_row_hash = std::move(base_row_hash);
	row.row_json = std::move(row_json);
	row.base_row_json = std::move(base_row_json);
	gstate.pending_rows.push_back(std::move(row));
	if (gstate.pending_rows.size() >= STANDARD_VECTOR_SIZE) {
		FlushPendingDeltas(context, gstate, false);
	}
}

static SinkFinalizeType FinalizeDmlState(ClientContext &context, PgOverlayDmlGlobalState &gstate) {
	FlushPendingDeltas(context, gstate, true);
	if (gstate.append_initialized) {
		gstate.delta_table->GetStorage().FinalizeLocalAppend(gstate.append_state);
		gstate.append_initialized = false;
	}
	return SinkFinalizeType::READY;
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
	auto &columns = table.GetColumns();

	for (idx_t r = 0; r < chunk.size(); r++) {
		unordered_map<string, Value> row_vals;
		for (idx_t c = 0; c < columns.PhysicalColumnCount() && c < chunk.ColumnCount(); c++) {
			auto &col = columns.GetColumn(PhysicalIndex(c));
			row_vals[col.Name().GetIdentifierName()] = chunk.GetValue(c, r);
		}
		string pk_key = PgOverlayHelpers::ComputePkKey(gstate.cfg.pk_columns, row_vals);
		string row_json = PgOverlayHelpers::SerializeRowJson(gstate.col_names, row_vals);
		QueueDeltaRecord(context.client, gstate, std::move(pk_key), "INSERT", "", std::move(row_json));
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType PhysicalPgOverlayInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                   OperatorSinkFinalizeInput &input) const {
	return FinalizeDmlState(context, input.global_state.Cast<PgOverlayDmlGlobalState>());
}

SourceResultType PhysicalPgOverlayInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	FlatVector::Writer<int64_t>(chunk.data[0], 1).WriteValue(gstate.affected_count);
	chunk.CheckCardinality(1);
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
	auto &ctx_state = PgOverlayContextState::Get(context.client);
	auto row_ids = chunk.data[row_id_index].Values<int64_t>();

	for (idx_t r = 0; r < chunk.size(); r++) {
		auto rid = row_ids[r].GetValue();
		PgOverlayDmlRow dml_row;
		if (!ctx_state.TryGetRow(rid, dml_row)) {
			throw InternalException("PG overlay DELETE failed to resolve synthetic row_id %lld", rid);
		}
		string base_json =
		    dml_row.came_from_pg ? PgOverlayHelpers::SerializeRowJson(gstate.cfg.pg_columns, dml_row.row_values) : "";
		QueueDeltaRecord(context.client, gstate, std::move(dml_row.pk_key), "DELETE", std::move(dml_row.base_row_hash),
		                 "", std::move(base_json));
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType PhysicalPgOverlayDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                   OperatorSinkFinalizeInput &input) const {
	return FinalizeDmlState(context, input.global_state.Cast<PgOverlayDmlGlobalState>());
}

SourceResultType PhysicalPgOverlayDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	FlatVector::Writer<int64_t>(chunk.data[0], 1).WriteValue(gstate.affected_count);
	chunk.CheckCardinality(1);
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
	auto &ctx_state = PgOverlayContextState::Get(context.client);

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

	auto row_ids = chunk.data[chunk.ColumnCount() - 1].Values<int64_t>();
	auto &table_cols = table.GetColumns();

	for (idx_t r = 0; r < chunk.size(); r++) {
		auto rid = row_ids[r].GetValue();
		PgOverlayDmlRow dml_row;
		if (!ctx_state.TryGetRow(rid, dml_row)) {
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
			QueueDeltaRecord(context.client, gstate, dml_row.pk_key, "DELETE", dml_row.base_row_hash, "", base_json);
			QueueDeltaRecord(context.client, gstate, std::move(new_pk_key), "INSERT", "", std::move(new_json), "");
		} else {
			string op = (dml_row.came_from_pg || !dml_row.base_row_hash.empty()) ? "UPDATE" : "INSERT";
			QueueDeltaRecord(context.client, gstate, std::move(new_pk_key), std::move(op),
			                 std::move(dml_row.base_row_hash), std::move(new_json), std::move(base_json));
		}
		gstate.affected_count++;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType PhysicalPgOverlayUpdate::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                   OperatorSinkFinalizeInput &input) const {
	return FinalizeDmlState(context, input.global_state.Cast<PgOverlayDmlGlobalState>());
}

SourceResultType PhysicalPgOverlayUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                          OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<PgOverlayDmlGlobalState>();
	FlatVector::Writer<int64_t>(chunk.data[0], 1).WriteValue(gstate.affected_count);
	chunk.CheckCardinality(1);
	return SourceResultType::FINISHED;
}

} // namespace duckdb
