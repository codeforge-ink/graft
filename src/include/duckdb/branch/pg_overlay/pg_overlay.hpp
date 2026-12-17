//===----------------------------------------------------------------------===//
//                         DuckDB / PGBranch
//
// duckdb/branch/pg_overlay/pg_overlay.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/pg_wire/pg_client.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

class BuiltinFunctions;
class Catalog;
class ClientContext;
class ColumnList;
class DuckTableEntry;

struct PgOverlayTagKeys {
	static constexpr const char *SCHEMA_NAME = "__pgbranch";
	static constexpr const char *IS_OVERLAY = "pgbranch_overlay";
	static constexpr const char *IS_FROZEN = "pgbranch_frozen";
	static constexpr const char *CONN_STR = "pgbranch_conn";
	static constexpr const char *PG_SCHEMA = "pgbranch_pg_schema";
	static constexpr const char *PG_TABLE = "pgbranch_pg_table";
	static constexpr const char *PK_COLS = "pgbranch_pk";
	static constexpr const char *PG_COLS = "pgbranch_pg_cols";
};

struct PgOverlayTableConfig {
	string local_table_name;
	string conn_str;
	string pg_schema;
	string pg_table;
	vector<string> pk_columns;
	vector<string> pg_columns;
	bool is_frozen = false;

	bool HasPrimaryKey() const {
		return !pk_columns.empty();
	}
};

struct PgOverlayDeltaState {
	string pk_key;
	string op;             // "INSERT", "UPDATE", "DELETE"
	string orig_base_hash; // SHA-256 of original PG row (empty if row originated locally)
	string orig_base_json; // JSON snapshot of original PG row for DIFF and OCC PATCH
	string latest_row_json;
	bool is_deleted = false;
	int64_t last_seq = 0;
};

struct PgOverlayDeltaMap {
	unordered_map<string, PgOverlayDeltaState> entries;
	vector<string> insertion_order;
	int64_t max_seq = 0;
};

struct PgOverlayDmlRow {
	string pk_key;
	bool came_from_pg = false;
	string base_row_hash;
	unordered_map<string, Value> row_values;
};

struct PgMountTableResult {
	string table_name;
	string pg_schema;
	string pg_table;
	idx_t column_count = 0;
	string pk_columns;
	bool is_frozen = false;
};

//! Thread-safe registry mapping synthetic row_t IDs emitted by PgOverlayScan to PK + old row metadata for DML sinks.
class PgOverlayDmlRegistry {
public:
	static PgOverlayDmlRegistry &Get();

	row_t RegisterRow(PgOverlayDmlRow row);
	bool TryGetRow(row_t row_id, PgOverlayDmlRow &out_row);
	void ClearTableRows();

private:
	mutex lock;
	int64_t next_row_id = 1;
	unordered_map<row_t, PgOverlayDmlRow> rows;
};

struct PgOverlayHelpers {
	static bool IsPgOverlayTable(const DuckTableEntry &table);
	static bool IsLivePgOverlay(const DuckTableEntry &table);
	static PgOverlayTableConfig ParseConfig(const DuckTableEntry &table);
	static string DeltaTableName(const string &local_table_name);

	static string ComputePkKey(const vector<string> &pk_cols, const unordered_map<string, Value> &row_values);
	static string ComputeRowHash(const vector<string> &col_names, const unordered_map<string, Value> &row_values);
	static string SerializeRowJson(const vector<string> &col_names, const unordered_map<string, Value> &row_values);
	static unordered_map<string, Value> DeserializeRowJson(const string &json, const ColumnList &columns);

	//! Reads the current net per-PK delta map from __pgbranch.__delta_<T> in the given catalog.
	static PgOverlayDeltaMap ReadDeltaMap(Catalog &catalog, optional_ptr<ClientContext> context,
	                                      const string &local_table_name);

	//! Appends a delta log record into __pgbranch.__delta_<T> in the caller's active transaction.
	static void AppendDeltaRecord(ClientContext &context, DuckTableEntry &overlay_table, int64_t seq,
	                              const string &pk_key, const string &op, const string &base_row_hash,
	                              const string &row_json, const string &base_row_json = "");

	//! Returns the Scan TableFunction for a live PG Overlay table.
	static TableFunction GetScanFunction(DuckTableEntry &table, unique_ptr<FunctionData> &bind_data);
};

struct PgOverlayManager {
	static vector<PgMountTableResult> MountPg(ClientContext &context, const string &conn_str,
	                                          const string &schema_override = "", const string &table_filter = "");
	static idx_t FreezeTable(ClientContext &context, const string &table_name);
	static vector<PgMountTableResult> ListPgTables(ClientContext &context);
	static void RegisterFunctions(BuiltinFunctions &set);
};

} // namespace duckdb
