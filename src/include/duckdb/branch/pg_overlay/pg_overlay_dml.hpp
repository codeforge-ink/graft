//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/pg_overlay/pg_overlay_dml.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/storage/table/column_segment.hpp"

namespace duckdb {

class DuckTableEntry;

//! Intercepts INSERT INTO <pg_overlay_table> and writes rows into __graft.__delta_<T>.
class PhysicalPgOverlayInsert : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::INSERT;

public:
	PhysicalPgOverlayInsert(PhysicalPlan &physical_plan, vector<LogicalType> types, DuckTableEntry &table,
	                        idx_t estimated_cardinality);

	DuckTableEntry &table;

public:
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return false;
	}
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
};

//! Intercepts DELETE FROM <pg_overlay_table> and writes tombstone records into __graft.__delta_<T>.
class PhysicalPgOverlayDelete : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::DELETE_OPERATOR;

public:
	PhysicalPgOverlayDelete(PhysicalPlan &physical_plan, vector<LogicalType> types, DuckTableEntry &table,
	                        idx_t row_id_index, idx_t estimated_cardinality);

	DuckTableEntry &table;
	idx_t row_id_index;

public:
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return false;
	}
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
};

//! Intercepts UPDATE <pg_overlay_table> SET ... and writes updated delta records into __graft.__delta_<T>.
class PhysicalPgOverlayUpdate : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::UPDATE;

public:
	PhysicalPgOverlayUpdate(PhysicalPlan &physical_plan, vector<LogicalType> types, DuckTableEntry &table,
	                        vector<PhysicalIndex> columns, vector<unique_ptr<Expression>> expressions,
	                        vector<unique_ptr<Expression>> bound_defaults, idx_t estimated_cardinality);

	DuckTableEntry &table;
	vector<PhysicalIndex> columns;
	vector<unique_ptr<Expression>> expressions;
	vector<unique_ptr<Expression>> bound_defaults;

public:
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return false;
	}
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;
};

} // namespace duckdb
