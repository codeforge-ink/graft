//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/branch_diff_merge.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class BuiltinFunctions;
class ClientContext;

struct BranchDiffRow {
	string table_name;
	string diff_type; // "ADDED", "MODIFIED", "DELETED"
	string pk_key;
	string from_row;
	string to_row;
	bool from_is_null = false;
	bool to_is_null = false;
};

struct BranchMergeResult {
	string source_branch;
	string target_branch;
	branch_commit_id_t lca_commit_id = INVALID_BRANCH_COMMIT_ID;
	branch_commit_id_t merge_commit_id = INVALID_BRANCH_COMMIT_ID;
	idx_t applied_changes = 0;
	idx_t conflict_count = 0;
	string status; // "MERGED", "UP_TO_DATE", "CONFLICT"
};

struct BranchPatchStatement {
	idx_t seq = 0;
	string table_name;
	string stmt_type; // "TX", "DDL", "INSERT", "UPDATE", "DELETE"
	string sql;
};

struct BranchPushTableResult {
	string table_name;
	idx_t inserted_rows = 0;
	idx_t updated_rows = 0;
	idx_t deleted_rows = 0;
	idx_t ddl_statements = 0;
	string status;
};

struct BranchPushDriftConflict {
	string table_name;
	string op; // "INSERT", "UPDATE", "DELETE", "SNAPSHOT", "SCHEMA", "DDL"
	string pk_key;
	string reason;
};

struct BranchDryRunPushResult {
	string table_name;
	string engine;
	idx_t inserted_rows = 0;
	idx_t updated_rows = 0;
	idx_t deleted_rows = 0;
	idx_t ddl_statements = 0;
	idx_t conflict_count = 0;
	string status; // "READY", "CONFLICT"
	string details;
	vector<BranchPushDriftConflict> conflicts;
};

struct BranchExportResult {
	string table_name;
	string format; // "PARQUET" or "ICEBERG"
	string output_path;
	idx_t exported_rows = 0;
	idx_t files_written = 0;
	string partition_columns;
	string status; // "EXPORTED"
};

struct BranchDiffMergeManager {
	static vector<BranchDiffRow> DiffBranches(ClientContext &context, const string &from_ref, const string &to_ref,
	                                          const string &table_filter = "");

	static BranchMergeResult MergeBranch(ClientContext &context, const string &source_branch,
	                                     const string &strategy = "abort");

	static vector<BranchMergeConflict> GetLastMergeConflicts(ClientContext &context);

	static vector<BranchPatchStatement> ExportPatch(ClientContext &context, const string &from_ref,
	                                                const string &to_ref, const string &table_filter = "");

	static vector<BranchPushTableResult> PushBranchToPg(ClientContext &context, const string &branch_ref,
	                                                    const string &write_conn_override = "",
	                                                    const string &table_filter = "");

	static vector<BranchDryRunPushResult> DryRunPushBranch(ClientContext &context, const string &branch_ref,
	                                                       const string &write_conn_override = "",
	                                                       const string &table_filter = "");

	static vector<BranchExportResult> ExportBranchToParquet(ClientContext &context, const string &branch_ref,
	                                                        const string &output_path, const string &table_filter = "",
	                                                        const vector<string> &partition_cols = {});

	static vector<BranchExportResult> ExportBranchToIceberg(ClientContext &context, const string &branch_ref,
	                                                        const string &output_path, const string &table_filter = "",
	                                                        const vector<string> &partition_cols = {});

	static void RegisterFunctions(BuiltinFunctions &set);
};

} // namespace duckdb
