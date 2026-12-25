#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

namespace duckdb {

static unique_ptr<SQLStatement> MakeBranchTableFunctionQuery(const string &fn_name,
                                                             vector<unique_ptr<ParsedExpression>> args) {
	auto func_expr = make_uniq<FunctionExpression>(Identifier(fn_name), std::move(args));
	auto table_ref = make_uniq<TableFunctionRef>();
	table_ref->function = std::move(func_expr);

	auto select_node = make_uniq<SelectNode>();
	select_node->select_list.push_back(make_uniq<StarExpression>());
	select_node->from_table = std::move(table_ref);

	auto stmt = make_uniq<SelectStatement>();
	stmt->node = std::move(select_node);
	return std::move(stmt);
}

// BranchNameRef <- Identifier / StringLiteral
string PEGTransformerFactory::TransformBranchNameRef(PEGTransformer &transformer, const string &name) {
	return name;
}

// BranchFromClause <- 'FROM' BranchNameRef
string PEGTransformerFactory::TransformBranchFromClause(PEGTransformer &transformer, const string &from_ref) {
	return from_ref;
}

// CreateBranchStatement <- 'CREATE' 'BRANCH' BranchNameRef BranchFromClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateBranchStatement(PEGTransformer &transformer,
                                                                               const string &branch_name,
                                                                               const optional<string> &from_ref) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_name));
	if (from_ref) {
		args.push_back(ConstantExpression::String(*from_ref));
	}
	return MakeBranchTableFunctionQuery("create_branch", std::move(args));
}

// UseBranchStatement <- 'USE' 'BRANCH' BranchNameRef
unique_ptr<SQLStatement> PEGTransformerFactory::TransformUseBranchStatement(PEGTransformer &transformer,
                                                                            const string &branch_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_name));
	return MakeBranchTableFunctionQuery("use_branch", std::move(args));
}

// DropBranchStatement <- 'DROP' 'BRANCH' BranchNameRef
unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropBranchStatement(PEGTransformer &transformer,
                                                                             const string &branch_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_name));
	return MakeBranchTableFunctionQuery("drop_branch", std::move(args));
}

// CommitBranchStatement <- 'COMMIT' 'BRANCH' StringLiteral?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommitBranchStatement(PEGTransformer &transformer,
                                                                               const optional<string> &message) {
	vector<unique_ptr<ParsedExpression>> args;
	if (message) {
		args.push_back(ConstantExpression::String(*message));
	}
	return MakeBranchTableFunctionQuery("commit_branch", std::move(args));
}

// ResetBranchStatement <- 'RESET' 'BRANCH' BranchNameRef 'TO' 'COMMIT' NumberLiteral
unique_ptr<SQLStatement>
PEGTransformerFactory::TransformResetBranchStatement(PEGTransformer &transformer, const string &branch_name,
                                                     unique_ptr<ParsedExpression> commit_expr) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_name));
	args.push_back(std::move(commit_expr));
	return MakeBranchTableFunctionQuery("reset_branch", std::move(args));
}

// ShowBranchesStatement <- 'SHOW' 'BRANCHES'
unique_ptr<SQLStatement> PEGTransformerFactory::TransformShowBranchesStatement(PEGTransformer &transformer) {
	vector<unique_ptr<ParsedExpression>> args;
	return MakeBranchTableFunctionQuery("branches", std::move(args));
}

// ShowBranchLogStatement <- 'SHOW' 'BRANCH' 'LOG' BranchNameRef?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformShowBranchLogStatement(PEGTransformer &transformer,
                                                                                const optional<string> &branch_name) {
	vector<unique_ptr<ParsedExpression>> args;
	if (branch_name) {
		args.push_back(ConstantExpression::String(*branch_name));
	}
	return MakeBranchTableFunctionQuery("branch_log", std::move(args));
}

// VacuumBranchesStatement <- 'VACUUM' 'BRANCHES'
unique_ptr<SQLStatement> PEGTransformerFactory::TransformVacuumBranchesStatement(PEGTransformer &transformer) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::Boolean(true));
	return MakeBranchTableFunctionQuery("branch_gc", std::move(args));
}

// MountSchemaClause <- 'SCHEMA' BranchNameRef
string PEGTransformerFactory::TransformMountSchemaClause(PEGTransformer &transformer, const string &schema_name) {
	return schema_name;
}

// MountStatement <- 'MOUNT' StringLiteral MountSchemaClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformMountStatement(PEGTransformer &transformer,
                                                                        const string &conn_str,
                                                                        const optional<string> &schema_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(conn_str));
	if (schema_name) {
		args.push_back(ConstantExpression::String(*schema_name));
	}
	return MakeBranchTableFunctionQuery("mount_source", std::move(args));
}

// FreezeTableStatement <- 'FREEZE' 'TABLE' BranchNameRef
unique_ptr<SQLStatement> PEGTransformerFactory::TransformFreezeTableStatement(PEGTransformer &transformer,
                                                                              const string &table_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(table_name));
	return MakeBranchTableFunctionQuery("freeze_table", std::move(args));
}

// ShowMountedTablesStatement <- 'SHOW' 'MOUNTED' 'TABLES'
unique_ptr<SQLStatement> PEGTransformerFactory::TransformShowMountedTablesStatement(PEGTransformer &transformer) {
	vector<unique_ptr<ParsedExpression>> args;
	return MakeBranchTableFunctionQuery("mounted_tables", std::move(args));
}

// MergeBranchStrategyClause <- 'WITH' 'STRATEGY' BranchNameRef
string PEGTransformerFactory::TransformMergeBranchStrategyClause(PEGTransformer &transformer, const string &strategy) {
	return strategy;
}

// BranchTableFilterClause <- 'TABLE' BranchNameRef
string PEGTransformerFactory::TransformBranchTableFilterClause(PEGTransformer &transformer, const string &table_name) {
	return table_name;
}

// PushTargetConnClause <- 'TO' StringLiteral
string PEGTransformerFactory::TransformPushTargetConnClause(PEGTransformer &transformer, const string &conn_str) {
	return conn_str;
}

// MergeBranchStatement <- 'MERGE' 'BRANCH' BranchNameRef MergeBranchStrategyClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformMergeBranchStatement(PEGTransformer &transformer,
                                                                              const string &source_branch,
                                                                              const optional<string> &strategy) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(source_branch));
	if (strategy) {
		args.push_back(ConstantExpression::String(*strategy));
	}
	return MakeBranchTableFunctionQuery("merge_branch", std::move(args));
}

// ExportPatchStatement <- 'EXPORT' 'PATCH' 'FROM' BranchNameRef 'TO' BranchNameRef BranchTableFilterClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformExportPatchStatement(PEGTransformer &transformer,
                                                                              const string &from_ref,
                                                                              const string &to_ref,
                                                                              const optional<string> &table_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(from_ref));
	args.push_back(ConstantExpression::String(to_ref));
	if (table_name) {
		args.push_back(ConstantExpression::String(*table_name));
	}
	return MakeBranchTableFunctionQuery("export_patch", std::move(args));
}

// ExportBranchPartitionClause <- 'PARTITION' 'BY' Parens(List(BranchNameRef))
vector<string> PEGTransformerFactory::TransformExportBranchPartitionClause(PEGTransformer &transformer,
                                                                           const vector<string> &partition_cols) {
	return partition_cols;
}

// ExportBranchStatement <- 'EXPORT' 'BRANCH' BranchNameRef 'TO' ExportBranchFormat StringLiteral
//                          BranchTableFilterClause? ExportBranchPartitionClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformExportBranchStatement(
    PEGTransformer &transformer, const string &branch_ref, const string &format, const string &output_path,
    const optional<string> &table_name, const optional<vector<string>> &partition_cols) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_ref));
	args.push_back(ConstantExpression::String(output_path));
	if (table_name || (partition_cols && !partition_cols->empty())) {
		args.push_back(table_name ? ConstantExpression::String(*table_name) : ConstantExpression::Null());
	}
	if (partition_cols && !partition_cols->empty()) {
		args.push_back(ConstantExpression::String(StringUtil::Join(*partition_cols, ",")));
	}
	const string fn_name = StringUtil::CIEquals(format, "ICEBERG") ? "export_branch_iceberg" : "export_branch_parquet";
	return MakeBranchTableFunctionQuery(fn_name, std::move(args));
}

// PushBranchStatement <- 'PUSH' 'BRANCH' BranchNameRef PushTargetConnClause? BranchTableFilterClause?
unique_ptr<SQLStatement> PEGTransformerFactory::TransformPushBranchStatement(PEGTransformer &transformer,
                                                                             const string &branch_ref,
                                                                             const optional<string> &conn_str,
                                                                             const optional<string> &table_name) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(branch_ref));
	if (conn_str || table_name) {
		args.push_back(conn_str ? ConstantExpression::String(*conn_str) : ConstantExpression::Null());
	}
	if (table_name) {
		args.push_back(ConstantExpression::String(*table_name));
	}
	return MakeBranchTableFunctionQuery("push_branch", std::move(args));
}

} // namespace duckdb
