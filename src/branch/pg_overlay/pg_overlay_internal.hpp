//===----------------------------------------------------------------------===//
//                         DuckDB
//
// src/branch/pg_overlay/pg_overlay_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/parser/column_definition.hpp"

namespace duckdb {
namespace detail {

Value EvaluateOverlayColumnDefault(ClientContext &context, const ColumnDefinition &col);
void WriteOverlayValueToVector(Vector &vec, idx_t row_idx, const Value &val);
string SerializeTagStringList(const vector<string> &items);
vector<string> DeserializeTagStringList(const string &raw);

} // namespace detail
} // namespace duckdb
