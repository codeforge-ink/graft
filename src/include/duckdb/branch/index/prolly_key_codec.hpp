//===----------------------------------------------------------------------===//
//                         Graft (DuckDB Branching Engine)
//
// duckdb/branch/index/prolly_key_codec.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/index/prolly_types.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! Order-preserving binary key encoder (single & composite keys) and canonical 128-bit row hasher.
class ProllyKeyCodec {
public:
	//! Append an order-preserving binary encoding of a single Value to `out`.
	//! Guarantees memcmp(Encode(a), Encode(b)) matches SQL ascending order (NULLs sort last).
	static void AppendEncodedValue(const Value &val, string &out);

	//! Encode a single-column or composite key from a vector of Values.
	static string EncodeKey(const vector<Value> &key_values);

	//! Encode a single-column or composite key directly from row `row_idx` of a DataChunk.
	static string EncodeKeyFromChunk(DataChunk &key_chunk, idx_t row_idx);

	//! Encode a single-column key from a Value (used for index scan bounds).
	static string EncodeSingleValue(const Value &val);

	//! Compute canonical 128-bit content hash for a row in a DataChunk.
	//! Columns are hashed in canonical sorted column-name order; NULL columns are skipped so
	//! `ALTER TABLE ADD COLUMN ... DEFAULT NULL` does not invalidate existing row hashes.
	static ProllyHash ComputeRowHashFromChunk(DataChunk &full_chunk, idx_t row_idx,
	                                          const vector<string> &sorted_col_names,
	                                          const vector<idx_t> &sorted_col_chunk_indices);

	//! Build canonical column order mapping (sorted by lowercase column name) from ColumnList.
	static void BuildCanonicalColumnOrder(const ColumnList &columns, vector<string> &out_names,
	                                      vector<idx_t> &out_physical_indices);

	//! Compute a schema fingerprint over physical columns (names, types, and non-NULL defaults).
	static uint64_t ComputeSchemaFingerprint(const ColumnList &columns);

	//! Compute canonical 128-bit row hash from a Value map (e.g., during FREEZE TABLE).
	static ProllyHash ComputeRowHashFromValues(const vector<string> &sorted_col_names,
	                                           const vector<Value> &sorted_values);
};

} // namespace duckdb
