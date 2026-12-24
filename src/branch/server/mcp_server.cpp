#include "duckdb/branch/server/mcp_server.hpp"

#include "duckdb/branch/branch_diff_merge.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <iostream>
#include <map>
#include <stdexcept>

namespace duckdb {

namespace mcp_detail {

namespace yy = duckdb_yyjson;

struct YyDocGuard {
	yy::yyjson_doc *doc = nullptr;
	explicit YyDocGuard(yy::yyjson_doc *d) : doc(d) {
	}
	~YyDocGuard() {
		if (doc) {
			yy::yyjson_doc_free(doc);
		}
	}
	YyDocGuard(const YyDocGuard &) = delete;
	YyDocGuard &operator=(const YyDocGuard &) = delete;
};

struct YyMutDocGuard {
	yy::yyjson_mut_doc *doc = nullptr;
	YyMutDocGuard() : doc(yy::yyjson_mut_doc_new(nullptr)) {
	}
	~YyMutDocGuard() {
		if (doc) {
			yy::yyjson_mut_doc_free(doc);
		}
	}
	YyMutDocGuard(const YyMutDocGuard &) = delete;
	YyMutDocGuard &operator=(const YyMutDocGuard &) = delete;

	string WriteString() const {
		char *raw = yy::yyjson_mut_write(doc, 0, nullptr);
		if (!raw) {
			return "{}";
		}
		string out(raw);
		free(raw);
		return out;
	}
};

class McpInvalidParamsError : public std::runtime_error {
public:
	explicit McpInvalidParamsError(const string &msg) : std::runtime_error(msg) {
	}
};

static string QuoteSqlIdent(const string &ident) {
	return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
}

static string QuoteSqlLiteral(const string &val) {
	return "'" + StringUtil::Replace(val, "'", "''") + "'";
}

static string RequireStringParam(yy::yyjson_val *args, const char *key) {
	yy::yyjson_val *val = args ? yy::yyjson_obj_get(args, key) : nullptr;
	if (!val || !yy::yyjson_is_str(val)) {
		throw McpInvalidParamsError(StringUtil::Format("Missing or invalid string parameter: '%s'", key));
	}
	string out(yy::yyjson_get_str(val), yy::yyjson_get_len(val));
	if (out.empty()) {
		throw McpInvalidParamsError(StringUtil::Format("Missing or invalid string parameter: '%s'", key));
	}
	return out;
}

static bool OptionalStringParam(yy::yyjson_val *args, const char *key, string &out) {
	out.clear();
	yy::yyjson_val *val = args ? yy::yyjson_obj_get(args, key) : nullptr;
	if (!val || yy::yyjson_is_null(val)) {
		return false;
	}
	if (!yy::yyjson_is_str(val)) {
		throw McpInvalidParamsError(StringUtil::Format("Invalid string parameter: '%s'", key));
	}
	out.assign(yy::yyjson_get_str(val), yy::yyjson_get_len(val));
	return !out.empty();
}

static uint64_t RequirePositiveUintParam(yy::yyjson_val *args, const char *key) {
	yy::yyjson_val *val = args ? yy::yyjson_obj_get(args, key) : nullptr;
	if (!val || !yy::yyjson_is_int(val)) {
		throw McpInvalidParamsError(StringUtil::Format("Missing or invalid integer parameter: '%s'", key));
	}
	if (yy::yyjson_is_sint(val)) {
		int64_t sv = yy::yyjson_get_sint(val);
		if (sv <= 0) {
			throw McpInvalidParamsError(StringUtil::Format("Parameter '%s' must be a positive integer", key));
		}
		return static_cast<uint64_t>(sv);
	}
	uint64_t uv = yy::yyjson_get_uint(val);
	if (uv == 0) {
		throw McpInvalidParamsError(StringUtil::Format("Parameter '%s' must be a positive integer", key));
	}
	return uv;
}

static bool OptionalPositiveUintParam(yy::yyjson_val *args, const char *key, uint64_t &out) {
	out = 0;
	yy::yyjson_val *val = args ? yy::yyjson_obj_get(args, key) : nullptr;
	if (!val || yy::yyjson_is_null(val)) {
		return false;
	}
	if (!yy::yyjson_is_int(val)) {
		throw McpInvalidParamsError(StringUtil::Format("Invalid integer parameter: '%s'", key));
	}
	if (yy::yyjson_is_sint(val)) {
		int64_t sv = yy::yyjson_get_sint(val);
		if (sv <= 0) {
			throw McpInvalidParamsError(StringUtil::Format("Parameter '%s' must be a positive integer", key));
		}
		out = static_cast<uint64_t>(sv);
		return true;
	}
	uint64_t uv = yy::yyjson_get_uint(val);
	if (uv == 0) {
		throw McpInvalidParamsError(StringUtil::Format("Parameter '%s' must be a positive integer", key));
	}
	out = uv;
	return true;
}

static void AppendDuckValueToJsonArray(yy::yyjson_mut_doc *doc, yy::yyjson_mut_val *row_arr, const Value &val) {
	if (val.IsNull()) {
		yy::yyjson_mut_arr_add_null(doc, row_arr);
		return;
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		yy::yyjson_mut_arr_add_bool(doc, row_arr, BooleanValue::Get(val));
		break;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		yy::yyjson_mut_arr_add_sint(doc, row_arr, val.GetValue<int64_t>());
		break;
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		yy::yyjson_mut_arr_add_uint(doc, row_arr, val.GetValue<uint64_t>());
		break;
	case LogicalTypeId::FLOAT: {
		double dv = static_cast<double>(FloatValue::Get(val));
		if (std::isfinite(dv)) {
			yy::yyjson_mut_arr_add_real(doc, row_arr, dv);
		} else {
			string s = val.ToString();
			yy::yyjson_mut_arr_add_strncpy(doc, row_arr, s.data(), s.size());
		}
		break;
	}
	case LogicalTypeId::DOUBLE: {
		double dv = DoubleValue::Get(val);
		if (std::isfinite(dv)) {
			yy::yyjson_mut_arr_add_real(doc, row_arr, dv);
		} else {
			string s = val.ToString();
			yy::yyjson_mut_arr_add_strncpy(doc, row_arr, s.data(), s.size());
		}
		break;
	}
	default: {
		string s = val.ToString();
		yy::yyjson_mut_arr_add_strncpy(doc, row_arr, s.data(), s.size());
		break;
	}
	}
}

static string SerializeQueryResultPayload(optional_ptr<QueryResult> last_res, double elapsed_sec) {
	YyMutDocGuard doc;
	auto *root = yy::yyjson_mut_obj(doc.doc);
	yy::yyjson_mut_doc_set_root(doc.doc, root);
	yy::yyjson_mut_obj_add_bool(doc.doc, root, "ok", true);
	yy::yyjson_mut_obj_add_real(doc.doc, root, "elapsed_sec", elapsed_sec);

	auto *cols_arr = yy::yyjson_mut_arr(doc.doc);
	auto *rows_arr = yy::yyjson_mut_arr(doc.doc);
	idx_t row_count = 0;

	if (last_res && last_res->ColumnCount() > 0) {
		auto &names = last_res->GetNames();
		idx_t ncols = last_res->ColumnCount();
		for (idx_t c = 0; c < ncols; c++) {
			const auto &cname = names[c].GetIdentifierName();
			yy::yyjson_mut_arr_add_strncpy(doc.doc, cols_arr, cname.data(), cname.size());
		}
		auto &col_data = last_res->Collection();
		for (auto &chunk : col_data.Chunks()) {
			idx_t chunk_size = chunk.size();
			for (idx_t r = 0; r < chunk_size; r++) {
				auto *row_arr = yy::yyjson_mut_arr(doc.doc);
				for (idx_t c = 0; c < ncols; c++) {
					AppendDuckValueToJsonArray(doc.doc, row_arr, chunk.GetValue(c, r));
				}
				yy::yyjson_mut_arr_append(rows_arr, row_arr);
				row_count++;
			}
		}
	}

	yy::yyjson_mut_obj_add_uint(doc.doc, root, "row_count", row_count);
	yy::yyjson_mut_obj_add_val(doc.doc, root, "columns", cols_arr);
	yy::yyjson_mut_obj_add_val(doc.doc, root, "rows", rows_arr);
	return doc.WriteString();
}

struct McpToolCallResult {
	bool is_error = false;
	string text;
};

static McpToolCallResult RunSqlAndSerialize(GraftSessionRunner &runner, GraftSessionState &session, const string &sql) {
	auto start = std::chrono::steady_clock::now();
	auto res = runner.ExecuteQuery(session, sql, false);
	auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	optional_ptr<QueryResult> last_res;
	for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
		if (cur->HasError()) {
			return {true, cur->GetError()};
		}
		last_res = cur;
	}
	return {false, SerializeQueryResultPayload(last_res, elapsed)};
}

static yy::yyjson_mut_val *BuildPropSpec(yy::yyjson_mut_doc *doc, const char *type, const char *desc,
                                         const char *default_str = nullptr) {
	auto *obj = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_str(doc, obj, "type", type);
	if (desc) {
		yy::yyjson_mut_obj_add_str(doc, obj, "description", desc);
	}
	if (default_str) {
		yy::yyjson_mut_obj_add_str(doc, obj, "default", default_str);
	}
	return obj;
}

static yy::yyjson_mut_val *BuildToolEntry(yy::yyjson_mut_doc *doc, const char *name, const char *desc,
                                          yy::yyjson_mut_val *props, const vector<const char *> &required) {
	auto *tool = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_str(doc, tool, "name", name);
	yy::yyjson_mut_obj_add_str(doc, tool, "description", desc);

	auto *schema = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_str(doc, schema, "type", "object");
	yy::yyjson_mut_obj_add_val(doc, schema, "properties", props);
	auto *req_arr = yy::yyjson_mut_arr(doc);
	for (const char *r : required) {
		yy::yyjson_mut_arr_add_str(doc, req_arr, r);
	}
	yy::yyjson_mut_obj_add_val(doc, schema, "required", req_arr);
	yy::yyjson_mut_obj_add_val(doc, tool, "inputSchema", schema);
	return tool;
}

static yy::yyjson_mut_val *BuildToolsListResult(yy::yyjson_mut_doc *doc) {
	auto *result = yy::yyjson_mut_obj(doc);
	auto *tools = yy::yyjson_mut_arr(doc);

	// 1. graft_list_branches
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_arr_append(
		    tools,
		    BuildToolEntry(doc, "graft_list_branches",
		                   "List all Copy-on-Write branches and their HEAD commits in the Graft store.", props, {}));
	}

	// 2. graft_create_branch
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "branch_name", BuildPropSpec(doc, "string", "Name of the new branch"));
		yy::yyjson_mut_obj_add_val(
		    doc, props, "from_branch",
		    BuildPropSpec(doc, "string", "Optional parent branch name (defaults to current branch)"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_create_branch",
		                          "Create an instant O(1) zero-copy branch from main or an existing branch.", props,
		                          {"branch_name"}));
	}

	// 3. graft_query
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "branch",
		                           BuildPropSpec(doc, "string", "Target branch to execute against"));
		yy::yyjson_mut_obj_add_val(doc, props, "sql", BuildPropSpec(doc, "string", "SQL statement(s) to execute"));
		yy::yyjson_mut_obj_add_val(
		    doc, props, "commit_message",
		    BuildPropSpec(doc, "string", "Optional commit message to seal changes into an immutable CoW commit"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_query",
		                          "Execute arbitrary SQL (SELECT, INSERT, UPDATE, DELETE, ALTER TABLE) inside an "
		                          "isolated Graft branch. Upstream production database receives ZERO writes.",
		                          props, {"branch", "sql"}));
	}

	// 4. graft_schema
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(
		    doc, props, "branch",
		    BuildPropSpec(doc, "string", "Optional branch or commit ref to inspect (defaults to active branch)"));
		yy::yyjson_mut_obj_add_val(doc, props, "table_name",
		                           BuildPropSpec(doc, "string", "Optional table name filter (case-insensitive)"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_schema",
		                          "Inspect tables, columns, primary keys, and redacted mount metadata on a Graft "
		                          "branch without scanning upstream rows.",
		                          props, {}));
	}

	// 5. graft_branch_log
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(
		    doc, props, "branch",
		    BuildPropSpec(doc, "string", "Optional branch name to inspect (defaults to current session branch)"));
		yy::yyjson_mut_obj_add_val(doc, props, "limit",
		                           BuildPropSpec(doc, "integer", "Optional maximum number of commits to return"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_branch_log",
		                          "Show the commit DAG history (commit_id, parent_ids, author, message, timestamp) of "
		                          "a branch.",
		                          props, {}));
	}

	// 6. graft_reset_branch
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "branch_name", BuildPropSpec(doc, "string", "Branch name to rewind"));
		yy::yyjson_mut_obj_add_val(doc, props, "commit_id",
		                           BuildPropSpec(doc, "integer", "Target commit ID to reset the branch HEAD to"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_reset_branch",
		                          "Rewind a Graft branch HEAD pointer to an earlier immutable commit ID.", props,
		                          {"branch_name", "commit_id"}));
	}

	// 7. graft_diff
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "from_branch",
		                           BuildPropSpec(doc, "string", "Base branch or commit ref", "main"));
		yy::yyjson_mut_obj_add_val(doc, props, "to_branch",
		                           BuildPropSpec(doc, "string", "Target branch or commit ref"));
		yy::yyjson_mut_obj_add_val(doc, props, "table_name", BuildPropSpec(doc, "string", "Optional table filter"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_diff",
		                          "Compute fast delta-only DIFF between two branches or commits (0 queries to "
		                          "upstream DB).",
		                          props, {"from_branch", "to_branch"}));
	}

	// 8. graft_export_patch
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "from_branch",
		                           BuildPropSpec(doc, "string", "Base branch or commit ref", "main"));
		yy::yyjson_mut_obj_add_val(doc, props, "to_branch",
		                           BuildPropSpec(doc, "string", "Target branch or commit ref"));
		yy::yyjson_mut_obj_add_val(doc, props, "table_name", BuildPropSpec(doc, "string", "Optional table filter"));
		yy::yyjson_mut_arr_append(tools,
		                          BuildToolEntry(doc, "graft_export_patch",
		                                         "Export an auditable, OCC-guarded SQL patch between two branches.",
		                                         props, {"from_branch", "to_branch"}));
	}

	// 9. graft_merge
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "target_branch",
		                           BuildPropSpec(doc, "string", "Target branch receiving the merge"));
		yy::yyjson_mut_obj_add_val(doc, props, "source_branch",
		                           BuildPropSpec(doc, "string", "Source branch to merge from"));
		auto *strat = BuildPropSpec(doc, "string", "Conflict resolution strategy", "abort");
		auto *enum_arr = yy::yyjson_mut_arr(doc);
		yy::yyjson_mut_arr_add_str(doc, enum_arr, "abort");
		yy::yyjson_mut_arr_add_str(doc, enum_arr, "ours");
		yy::yyjson_mut_arr_add_str(doc, enum_arr, "theirs");
		yy::yyjson_mut_obj_add_val(doc, strat, "enum", enum_arr);
		yy::yyjson_mut_obj_add_val(doc, props, "strategy", strat);
		yy::yyjson_mut_arr_append(tools,
		                          BuildToolEntry(doc, "graft_merge",
		                                         "Run an LCA-based 3-way PK merge of source_branch into target_branch.",
		                                         props, {"target_branch", "source_branch"}));
	}

	// 10. graft_merge_conflicts
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_merge_conflicts",
		                          "Inspect unresolved or auto-resolved 3-way merge conflicts recorded by the last "
		                          "graft_merge in this MCP session.",
		                          props, {}));
	}

	// 11. graft_dry_run_push
	{
		auto *props = yy::yyjson_mut_obj(doc);
		yy::yyjson_mut_obj_add_val(doc, props, "branch",
		                           BuildPropSpec(doc, "string", "Branch or commit ref to preflight against upstream"));
		yy::yyjson_mut_obj_add_val(doc, props, "table_name", BuildPropSpec(doc, "string", "Optional table filter"));
		yy::yyjson_mut_obj_add_val(
		    doc, props, "target_uri",
		    BuildPropSpec(doc, "string", "Optional upstream URI override (disabled in --sandbox mode)"));
		yy::yyjson_mut_arr_append(
		    tools, BuildToolEntry(doc, "graft_dry_run_push",
		                          "Run a read-only OCC drift preflight check against the live upstream database or "
		                          "Iceberg warehouse (0 upstream writes) to preview planned DDL/DML and conflicts.",
		                          props, {"branch"}));
	}

	yy::yyjson_mut_obj_add_val(doc, result, "tools", tools);
	return result;
}

static string FormatRedactedUriSafe(const string &raw_uri) {
	if (raw_uri.empty()) {
		return "";
	}
	try {
		return UpstreamConnectionParams::Parse(raw_uri).ToRedactedString();
	} catch (const std::exception &) {
		return raw_uri;
	}
}

static McpToolCallResult ExecuteSchemaTool(GraftSessionRunner &runner, GraftSessionState &session,
                                           yy::yyjson_val *args) {
	string branch_arg;
	string table_filter;
	OptionalStringParam(args, "branch", branch_arg);
	OptionalStringParam(args, "table_name", table_filter);

	auto start = std::chrono::steady_clock::now();
	string resolved_branch;
	struct ColSchemaInfo {
		string name;
		string type;
		bool nullable = true;
		bool has_default = false;
		string default_expr;
		bool is_pk = false;
	};
	struct TableSchemaInfo {
		string table_name;
		string table_kind;
		string source_engine;
		string source_schema;
		string source_table;
		string source_uri;
		bool is_frozen = false;
		vector<string> pk_columns;
		vector<ColSchemaInfo> columns;
	};
	vector<TableSchemaInfo> tables_out;

	try {
		runner.ExecuteReadCallback(session, [&](ClientContext &ctx) {
			ctx.RunFunctionInTransaction([&]() {
				auto &db_mgr = DatabaseManager::Get(ctx);
				auto db_name = db_mgr.GetDefaultDatabase(ctx);
				auto attached = db_mgr.GetDatabase(ctx, db_name);
				if (!attached || !attached->GetCatalog().IsDuckCatalog()) {
					throw InvalidInputException("Default database \"%s\" is not a DuckDB catalog",
					                            db_name.GetIdentifierName());
				}

				shared_ptr<DuckCatalog> snapshot_owner;
				optional_ptr<DuckCatalog> target_catalog = &attached->GetCatalog().Cast<DuckCatalog>();
				optional_ptr<ClientContext> scan_ctx = &ctx;

				bool is_persistent = attached->HasStorageManager() && !attached->GetStorageManager().InMemory();
				if (is_persistent) {
					auto &sf = attached->GetStorageManager().Cast<SingleFileStorageManager>();
					if (sf.IsBranched()) {
						auto &bm = sf.GetBranchManager();
						string active_branch = bm.GetActiveBranch();
						string effective_branch =
						    !branch_arg.empty()
						        ? branch_arg
						        : (!session.session_branch.empty() ? session.session_branch : active_branch);
						resolved_branch = effective_branch;
						if (effective_branch != active_branch) {
							branch_commit_id_t cid = INVALID_BRANCH_COMMIT_ID;
							if (!bm.TryResolveRef(ctx, effective_branch, cid)) {
								throw InvalidInputException("Branch or commit ref \"%s\" does not exist",
								                            effective_branch);
							}
							snapshot_owner = bm.GetSnapshotCatalog(cid);
							target_catalog = snapshot_owner.get();
							scan_ctx = nullptr;
						}
					} else {
						resolved_branch = !branch_arg.empty() ? branch_arg : "main";
						if (resolved_branch != "main") {
							throw InvalidInputException("Branch \"%s\" does not exist", resolved_branch);
						}
					}
				} else {
					resolved_branch = !branch_arg.empty() ? branch_arg : "main";
				}

				CatalogTransaction tx = scan_ctx
				                            ? target_catalog->GetCatalogTransaction(*scan_ctx)
				                            : CatalogTransaction::GetSystemTransaction(target_catalog->GetDatabase());
				auto main_schema =
				    target_catalog->GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
				if (!main_schema) {
					return;
				}

				std::map<string, optional_ptr<DuckTableEntry>> sorted_tables;
				auto collect = [&](CatalogEntry &entry) {
					if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
						return;
					}
					auto &tbl = entry.Cast<DuckTableEntry>();
					sorted_tables[tbl.name.GetIdentifierName()] = &tbl;
				};
				if (scan_ctx) {
					main_schema->Scan(*scan_ctx, CatalogType::TABLE_ENTRY, collect);
				} else {
					main_schema->Scan(CatalogType::TABLE_ENTRY, collect);
				}

				for (auto &kv : sorted_tables) {
					const auto &tname = kv.first;
					if (!table_filter.empty() && !StringUtil::CIEquals(tname, table_filter)) {
						continue;
					}
					auto &tbl = *kv.second;
					auto &col_list = tbl.GetColumns();

					TableSchemaInfo info;
					info.table_name = tname;

					unordered_set<idx_t> not_null_logical_idxs;
					vector<string> native_pk_cols;
					for (auto &constraint : tbl.GetConstraints()) {
						if (constraint->type == ConstraintType::NOT_NULL) {
							auto &nn = constraint->Cast<NotNullConstraint>();
							not_null_logical_idxs.insert(nn.index.index);
						} else if (constraint->type == ConstraintType::UNIQUE) {
							auto &uc = constraint->Cast<UniqueConstraint>();
							if (uc.IsPrimaryKey() && native_pk_cols.empty()) {
								for (auto lidx : uc.GetLogicalIndexes(col_list)) {
									native_pk_cols.push_back(col_list.GetColumn(lidx).Name().GetIdentifierName());
								}
							}
						}
					}

					if (PgOverlayHelpers::IsPgOverlayTable(tbl)) {
						auto cfg = PgOverlayHelpers::ParseConfig(tbl);
						info.is_frozen = cfg.is_frozen;
						info.table_kind = cfg.is_frozen ? "frozen" : "overlay";
						info.source_engine = UpstreamEngineTypeToString(cfg.engine);
						info.source_schema = cfg.pg_schema;
						info.source_table = cfg.pg_table;
						info.source_uri = FormatRedactedUriSafe(cfg.conn_str);
						info.pk_columns = !cfg.pk_columns.empty() ? cfg.pk_columns : native_pk_cols;
					} else {
						info.is_frozen = false;
						info.table_kind = "native";
						info.pk_columns = native_pk_cols;
					}

					unordered_set<string> pk_set;
					for (auto &pk : info.pk_columns) {
						pk_set.insert(StringUtil::Lower(pk));
					}

					for (auto &col : col_list.Physical()) {
						ColSchemaInfo ci;
						ci.name = col.Name().GetIdentifierName();
						ci.type = col.Type().ToString();
						ci.is_pk = pk_set.count(StringUtil::Lower(ci.name)) > 0;
						ci.nullable = !ci.is_pk && (not_null_logical_idxs.count(col.Logical().index) == 0);
						if (col.HasDefaultValue()) {
							ci.has_default = true;
							ci.default_expr = col.DefaultValue().ToString();
						}
						info.columns.push_back(std::move(ci));
					}

					tables_out.push_back(std::move(info));
				}
			});
		});
	} catch (const std::exception &ex) {
		return {true, ex.what()};
	}

	if (!table_filter.empty() && tables_out.empty()) {
		return {true, StringUtil::Format("Table \"%s\" not found on branch \"%s\"", table_filter, resolved_branch)};
	}

	auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
	YyMutDocGuard doc;
	auto *root = yy::yyjson_mut_obj(doc.doc);
	yy::yyjson_mut_doc_set_root(doc.doc, root);
	yy::yyjson_mut_obj_add_bool(doc.doc, root, "ok", true);
	yy::yyjson_mut_obj_add_real(doc.doc, root, "elapsed_sec", elapsed);
	yy::yyjson_mut_obj_add_strncpy(doc.doc, root, "branch", resolved_branch.data(), resolved_branch.size());
	yy::yyjson_mut_obj_add_uint(doc.doc, root, "table_count", tables_out.size());

	auto *tbl_arr = yy::yyjson_mut_arr(doc.doc);
	for (auto &t : tables_out) {
		auto *tobj = yy::yyjson_mut_obj(doc.doc);
		yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "table_name", t.table_name.data(), t.table_name.size());
		yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "table_kind", t.table_kind.data(), t.table_kind.size());
		if (!t.source_engine.empty()) {
			yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "source_engine", t.source_engine.data(),
			                               t.source_engine.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "source_schema", t.source_schema.data(),
			                               t.source_schema.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "source_table", t.source_table.data(), t.source_table.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "source_uri", t.source_uri.data(), t.source_uri.size());
		} else {
			yy::yyjson_mut_obj_add_null(doc.doc, tobj, "source_engine");
			yy::yyjson_mut_obj_add_null(doc.doc, tobj, "source_schema");
			yy::yyjson_mut_obj_add_null(doc.doc, tobj, "source_table");
			yy::yyjson_mut_obj_add_null(doc.doc, tobj, "source_uri");
		}
		yy::yyjson_mut_obj_add_bool(doc.doc, tobj, "is_frozen", t.is_frozen);

		auto *pks = yy::yyjson_mut_arr(doc.doc);
		for (auto &pk : t.pk_columns) {
			yy::yyjson_mut_arr_add_strncpy(doc.doc, pks, pk.data(), pk.size());
		}
		yy::yyjson_mut_obj_add_val(doc.doc, tobj, "pk_columns", pks);

		auto *cols = yy::yyjson_mut_arr(doc.doc);
		for (auto &c : t.columns) {
			auto *cobj = yy::yyjson_mut_obj(doc.doc);
			yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "name", c.name.data(), c.name.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "type", c.type.data(), c.type.size());
			yy::yyjson_mut_obj_add_bool(doc.doc, cobj, "nullable", c.nullable);
			if (c.has_default) {
				yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "default", c.default_expr.data(), c.default_expr.size());
			} else {
				yy::yyjson_mut_obj_add_null(doc.doc, cobj, "default");
			}
			yy::yyjson_mut_obj_add_bool(doc.doc, cobj, "is_pk", c.is_pk);
			yy::yyjson_mut_arr_append(cols, cobj);
		}
		yy::yyjson_mut_obj_add_val(doc.doc, tobj, "columns", cols);
		yy::yyjson_mut_arr_append(tbl_arr, tobj);
	}
	yy::yyjson_mut_obj_add_val(doc.doc, root, "tables", tbl_arr);
	return {false, doc.WriteString()};
}

static McpToolCallResult ExecuteDryRunPushTool(GraftSessionRunner &runner, GraftSessionState &session,
                                               yy::yyjson_val *args) {
	string branch = RequireStringParam(args, "branch");
	string table_name;
	string target_uri;
	OptionalStringParam(args, "table_name", table_name);
	OptionalStringParam(args, "target_uri", target_uri);

	auto start = std::chrono::steady_clock::now();
	vector<BranchDryRunPushResult> results;
	try {
		runner.ExecuteReadCallback(session, [&](ClientContext &ctx) {
			ctx.RunFunctionInTransaction(
			    [&]() { results = BranchDiffMergeManager::DryRunPushBranch(ctx, branch, target_uri, table_name); });
		});
	} catch (const std::exception &ex) {
		return {true, ex.what()};
	}
	auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	idx_t total_conflicts = 0;
	for (auto &r : results) {
		total_conflicts += r.conflict_count;
	}

	YyMutDocGuard doc;
	auto *root = yy::yyjson_mut_obj(doc.doc);
	yy::yyjson_mut_doc_set_root(doc.doc, root);
	yy::yyjson_mut_obj_add_bool(doc.doc, root, "ok", true);
	yy::yyjson_mut_obj_add_real(doc.doc, root, "elapsed_sec", elapsed);
	yy::yyjson_mut_obj_add_strncpy(doc.doc, root, "branch", branch.data(), branch.size());
	yy::yyjson_mut_obj_add_bool(doc.doc, root, "dry_run", true);
	yy::yyjson_mut_obj_add_uint(doc.doc, root, "upstream_writes", 0);
	yy::yyjson_mut_obj_add_bool(doc.doc, root, "can_push", total_conflicts == 0);
	yy::yyjson_mut_obj_add_uint(doc.doc, root, "total_conflicts", total_conflicts);

	auto *tbl_arr = yy::yyjson_mut_arr(doc.doc);
	for (auto &r : results) {
		auto *tobj = yy::yyjson_mut_obj(doc.doc);
		yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "table_name", r.table_name.data(), r.table_name.size());
		yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "engine", r.engine.data(), r.engine.size());
		yy::yyjson_mut_obj_add_uint(doc.doc, tobj, "inserted_rows", r.inserted_rows);
		yy::yyjson_mut_obj_add_uint(doc.doc, tobj, "updated_rows", r.updated_rows);
		yy::yyjson_mut_obj_add_uint(doc.doc, tobj, "deleted_rows", r.deleted_rows);
		yy::yyjson_mut_obj_add_uint(doc.doc, tobj, "ddl_statements", r.ddl_statements);
		yy::yyjson_mut_obj_add_uint(doc.doc, tobj, "conflict_count", r.conflict_count);
		yy::yyjson_mut_obj_add_strncpy(doc.doc, tobj, "status", r.status.data(), r.status.size());

		auto *carr = yy::yyjson_mut_arr(doc.doc);
		for (auto &c : r.conflicts) {
			auto *cobj = yy::yyjson_mut_obj(doc.doc);
			yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "op", c.op.data(), c.op.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "pk_key", c.pk_key.data(), c.pk_key.size());
			yy::yyjson_mut_obj_add_strncpy(doc.doc, cobj, "reason", c.reason.data(), c.reason.size());
			yy::yyjson_mut_arr_append(carr, cobj);
		}
		yy::yyjson_mut_obj_add_val(doc.doc, tobj, "conflicts", carr);
		yy::yyjson_mut_arr_append(tbl_arr, tobj);
	}
	yy::yyjson_mut_obj_add_val(doc.doc, root, "tables", tbl_arr);
	return {false, doc.WriteString()};
}

static McpToolCallResult DispatchToolCall(GraftSessionRunner &runner, GraftSessionState &session, const string &name,
                                          yy::yyjson_val *args, bool verbose) {
	if (!args || !yy::yyjson_is_obj(args)) {
		throw McpInvalidParamsError("Tool 'arguments' must be an object");
	}
	if (verbose) {
		std::cerr << "[graft mcp session=" << session.session_id << "] tools/call " << name << std::endl;
	}

	if (name == "graft_list_branches") {
		return RunSqlAndSerialize(runner, session, "SHOW BRANCHES;");
	}

	if (name == "graft_create_branch") {
		string branch_name = RequireStringParam(args, "branch_name");
		string from_branch;
		string sql = "CREATE BRANCH " + QuoteSqlIdent(branch_name);
		if (OptionalStringParam(args, "from_branch", from_branch)) {
			sql += " FROM " + QuoteSqlIdent(from_branch);
		}
		sql += ";";
		return RunSqlAndSerialize(runner, session, sql);
	}

	if (name == "graft_query") {
		string branch = RequireStringParam(args, "branch");
		string sql_body = RequireStringParam(args, "sql");
		string commit_msg;
		bool has_commit = OptionalStringParam(args, "commit_message", commit_msg);

		string sw_err = runner.SwitchBranch(session, branch);
		if (!sw_err.empty()) {
			return {true, sw_err};
		}

		auto start = std::chrono::steady_clock::now();
		auto res = runner.ExecuteQuery(session, sql_body, false);
		optional_ptr<QueryResult> last_res;
		for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
			if (cur->HasError()) {
				return {true, cur->GetError()};
			}
			last_res = cur;
		}

		unique_ptr<QueryResult> commit_res;
		if (has_commit) {
			commit_res = runner.ExecuteQuery(session, "COMMIT BRANCH " + QuoteSqlLiteral(commit_msg) + ";", false);
			if (commit_res->HasError()) {
				return {true, commit_res->GetError()};
			}
			last_res = commit_res.get();
		}

		auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
		return {false, SerializeQueryResultPayload(last_res, elapsed)};
	}

	if (name == "graft_schema") {
		return ExecuteSchemaTool(runner, session, args);
	}

	if (name == "graft_branch_log") {
		string branch;
		uint64_t limit = 0;
		bool has_branch = OptionalStringParam(args, "branch", branch);
		bool has_limit = OptionalPositiveUintParam(args, "limit", limit);
		if (!has_branch && !session.session_branch.empty()) {
			branch = session.session_branch;
			has_branch = true;
		}
		string sql =
		    has_branch ? ("SELECT * FROM branch_log(" + QuoteSqlLiteral(branch) + ")") : "SELECT * FROM branch_log()";
		if (has_limit) {
			sql += " LIMIT " + to_string(limit);
		}
		sql += ";";
		return RunSqlAndSerialize(runner, session, sql);
	}

	if (name == "graft_reset_branch") {
		string branch_name = RequireStringParam(args, "branch_name");
		uint64_t commit_id = RequirePositiveUintParam(args, "commit_id");
		string sql = "RESET BRANCH " + QuoteSqlIdent(branch_name) + " TO COMMIT " + to_string(commit_id) + ";";
		return RunSqlAndSerialize(runner, session, sql);
	}

	if (name == "graft_diff") {
		string from_branch = RequireStringParam(args, "from_branch");
		string to_branch = RequireStringParam(args, "to_branch");
		string table_name;
		string call =
		    OptionalStringParam(args, "table_name", table_name)
		        ? StringUtil::Format("DIFF(%s, %s, %s)", QuoteSqlLiteral(from_branch), QuoteSqlLiteral(to_branch),
		                             QuoteSqlLiteral(table_name))
		        : StringUtil::Format("DIFF(%s, %s)", QuoteSqlLiteral(from_branch), QuoteSqlLiteral(to_branch));
		return RunSqlAndSerialize(runner, session, "SELECT * FROM " + call + " ORDER BY table_name, pk_key;");
	}

	if (name == "graft_export_patch") {
		string from_branch = RequireStringParam(args, "from_branch");
		string to_branch = RequireStringParam(args, "to_branch");
		string table_name;
		string call =
		    OptionalStringParam(args, "table_name", table_name)
		        ? StringUtil::Format("export_patch(%s, %s, %s)", QuoteSqlLiteral(from_branch),
		                             QuoteSqlLiteral(to_branch), QuoteSqlLiteral(table_name))
		        : StringUtil::Format("export_patch(%s, %s)", QuoteSqlLiteral(from_branch), QuoteSqlLiteral(to_branch));
		return RunSqlAndSerialize(runner, session, "SELECT * FROM " + call + ";");
	}

	if (name == "graft_merge") {
		string target_branch = RequireStringParam(args, "target_branch");
		string source_branch = RequireStringParam(args, "source_branch");
		string strategy;
		if (!OptionalStringParam(args, "strategy", strategy)) {
			strategy = "abort";
		}
		if (strategy != "abort" && strategy != "ours" && strategy != "theirs") {
			throw McpInvalidParamsError(StringUtil::Format("Invalid merge strategy: '%s'", strategy));
		}
		string sw_err = runner.SwitchBranch(session, target_branch);
		if (!sw_err.empty()) {
			return {true, sw_err};
		}
		string sql =
		    "MERGE BRANCH " + QuoteSqlIdent(source_branch) + " WITH STRATEGY " + QuoteSqlLiteral(strategy) + ";";
		return RunSqlAndSerialize(runner, session, sql);
	}

	if (name == "graft_merge_conflicts") {
		return RunSqlAndSerialize(runner, session, "SELECT * FROM merge_conflicts();");
	}

	if (name == "graft_dry_run_push") {
		return ExecuteDryRunPushTool(runner, session, args);
	}

	return {true, "Unknown tool: " + name};
}

static yy::yyjson_mut_val *CopyJsonId(yy::yyjson_mut_doc *doc, yy::yyjson_val *req_id) {
	if (!req_id || yy::yyjson_is_null(req_id)) {
		return yy::yyjson_mut_null(doc);
	}
	return yy::yyjson_val_mut_copy(doc, req_id);
}

static yy::yyjson_mut_val *BuildErrorResponseObj(yy::yyjson_mut_doc *doc, yy::yyjson_val *req_id, int64_t code,
                                                 const string &message) {
	auto *resp = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_str(doc, resp, "jsonrpc", "2.0");
	yy::yyjson_mut_obj_add_val(doc, resp, "id", CopyJsonId(doc, req_id));
	auto *err = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_sint(doc, err, "code", code);
	yy::yyjson_mut_obj_add_strncpy(doc, err, "message", message.data(), message.size());
	yy::yyjson_mut_obj_add_val(doc, resp, "error", err);
	return resp;
}

static yy::yyjson_mut_val *BuildResultResponseObj(yy::yyjson_mut_doc *doc, yy::yyjson_val *req_id,
                                                  yy::yyjson_mut_val *result_val) {
	auto *resp = yy::yyjson_mut_obj(doc);
	yy::yyjson_mut_obj_add_str(doc, resp, "jsonrpc", "2.0");
	yy::yyjson_mut_obj_add_val(doc, resp, "id", CopyJsonId(doc, req_id));
	yy::yyjson_mut_obj_add_val(doc, resp, "result", result_val);
	return resp;
}

static yy::yyjson_mut_val *HandleSingleRequest(GraftSessionRunner &runner, GraftSessionState &session,
                                               const GraftMcpConfig &config, yy::yyjson_mut_doc *out_doc,
                                               yy::yyjson_val *req, bool &out_is_initialize) {
	if (!req || !yy::yyjson_is_obj(req)) {
		return BuildErrorResponseObj(out_doc, nullptr, -32600, "Invalid Request: expected JSON object");
	}

	yy::yyjson_val *req_id = yy::yyjson_obj_get(req, "id");
	bool has_id = (req_id != nullptr);

	yy::yyjson_val *ver_val = yy::yyjson_obj_get(req, "jsonrpc");
	if (ver_val) {
		if (!yy::yyjson_is_str(ver_val) || string(yy::yyjson_get_str(ver_val), yy::yyjson_get_len(ver_val)) != "2.0") {
			return BuildErrorResponseObj(out_doc, req_id, -32600, "Invalid Request: unsupported jsonrpc version");
		}
	}

	yy::yyjson_val *method_val = yy::yyjson_obj_get(req, "method");
	if (!method_val || !yy::yyjson_is_str(method_val) || yy::yyjson_get_len(method_val) == 0) {
		return BuildErrorResponseObj(out_doc, req_id, -32600, "Invalid Request: missing method");
	}
	string method(yy::yyjson_get_str(method_val), yy::yyjson_get_len(method_val));

	yy::yyjson_val *params = yy::yyjson_obj_get(req, "params");
	if (params && !yy::yyjson_is_null(params) && !yy::yyjson_is_obj(params)) {
		if (!has_id) {
			return nullptr;
		}
		return BuildErrorResponseObj(out_doc, req_id, -32602, "Invalid params: expected object");
	}

	if (method == "initialize") {
		out_is_initialize = true;
		if (!has_id) {
			return nullptr;
		}
		string negotiated_version = "2025-03-26";
		if (params && yy::yyjson_is_obj(params)) {
			yy::yyjson_val *pv = yy::yyjson_obj_get(params, "protocolVersion");
			if (pv && yy::yyjson_is_str(pv)) {
				string client_ver(yy::yyjson_get_str(pv), yy::yyjson_get_len(pv));
				if (client_ver == "2024-11-05" || client_ver == "2025-03-26") {
					negotiated_version = client_ver;
				}
			}
		}

		auto *res = yy::yyjson_mut_obj(out_doc);
		yy::yyjson_mut_obj_add_strncpy(out_doc, res, "protocolVersion", negotiated_version.data(),
		                               negotiated_version.size());
		auto *caps = yy::yyjson_mut_obj(out_doc);
		yy::yyjson_mut_obj_add_val(out_doc, caps, "tools", yy::yyjson_mut_obj(out_doc));
		yy::yyjson_mut_obj_add_val(out_doc, res, "capabilities", caps);
		auto *info = yy::yyjson_mut_obj(out_doc);
		yy::yyjson_mut_obj_add_str(out_doc, info, "name", "graft-mcp");
		yy::yyjson_mut_obj_add_strncpy(out_doc, info, "version", config.server_version.data(),
		                               config.server_version.size());
		yy::yyjson_mut_obj_add_val(out_doc, res, "serverInfo", info);
		return BuildResultResponseObj(out_doc, req_id, res);
	}

	if (method == "notifications/initialized" || method == "notifications/cancelled") {
		return nullptr;
	}

	if (method == "ping") {
		if (!has_id) {
			return nullptr;
		}
		return BuildResultResponseObj(out_doc, req_id, yy::yyjson_mut_obj(out_doc));
	}

	if (method == "tools/list") {
		if (!has_id) {
			return nullptr;
		}
		return BuildResultResponseObj(out_doc, req_id, BuildToolsListResult(out_doc));
	}

	if (method == "tools/call") {
		yy::yyjson_val *name_val = (params && yy::yyjson_is_obj(params)) ? yy::yyjson_obj_get(params, "name") : nullptr;
		if (!name_val || !yy::yyjson_is_str(name_val) || yy::yyjson_get_len(name_val) == 0) {
			if (!has_id) {
				return nullptr;
			}
			return BuildErrorResponseObj(out_doc, req_id, -32602, "Invalid params: missing tool 'name'");
		}
		string tool_name(yy::yyjson_get_str(name_val), yy::yyjson_get_len(name_val));

		yy::yyjson_val *tool_args = yy::yyjson_obj_get(params, "arguments");
		YyDocGuard empty_obj_guard(nullptr);
		if (!tool_args || yy::yyjson_is_null(tool_args)) {
			empty_obj_guard.doc = yy::yyjson_read("{}", 2, 0);
			tool_args = yy::yyjson_doc_get_root(empty_obj_guard.doc);
		}

		McpToolCallResult call_res;
		try {
			call_res = DispatchToolCall(runner, session, tool_name, tool_args, config.verbose);
		} catch (const McpInvalidParamsError &ex) {
			if (!has_id) {
				return nullptr;
			}
			return BuildErrorResponseObj(out_doc, req_id, -32602, string("Invalid params: ") + ex.what());
		} catch (const std::exception &ex) {
			call_res.is_error = true;
			call_res.text = ex.what();
		}

		if (!has_id) {
			return nullptr;
		}
		auto *res = yy::yyjson_mut_obj(out_doc);
		yy::yyjson_mut_obj_add_bool(out_doc, res, "isError", call_res.is_error);
		auto *content = yy::yyjson_mut_arr(out_doc);
		auto *item = yy::yyjson_mut_obj(out_doc);
		yy::yyjson_mut_obj_add_str(out_doc, item, "type", "text");
		yy::yyjson_mut_obj_add_strncpy(out_doc, item, "text", call_res.text.data(), call_res.text.size());
		yy::yyjson_mut_arr_append(content, item);
		yy::yyjson_mut_obj_add_val(out_doc, res, "content", content);
		return BuildResultResponseObj(out_doc, req_id, res);
	}

	if (!has_id) {
		return nullptr;
	}
	return BuildErrorResponseObj(out_doc, req_id, -32601, "Unknown method: " + method);
}

} // namespace mcp_detail

//===--------------------------------------------------------------------===//
// GraftMcpEngine
//===--------------------------------------------------------------------===//
GraftMcpEngine::GraftMcpEngine(DuckDB &db_p, GraftSessionRunner &runner_p, GraftMcpConfig config_p)
    : db(db_p), runner(runner_p), config(std::move(config_p)) {
	runner.SetSandboxMode(config.sandbox);
}

unique_ptr<GraftSessionState> GraftMcpEngine::CreateSession(uint32_t session_id, string &out_err) {
	auto session = make_uniq<GraftSessionState>(db, session_id);
	out_err = runner.InitSession(*session, config.default_branch);
	if (!out_err.empty()) {
		return nullptr;
	}
	return session;
}

McpHandleOutcome GraftMcpEngine::HandlePayload(GraftSessionState &session, const string &json_payload) {
	McpHandleOutcome outcome;
	mcp_detail::YyDocGuard in_doc(
	    mcp_detail::yy::yyjson_read(json_payload.data(), json_payload.size(), YYJSON_READ_NOFLAG));
	if (!in_doc.doc) {
		mcp_detail::YyMutDocGuard out_doc;
		auto *err_obj = mcp_detail::BuildErrorResponseObj(out_doc.doc, nullptr, -32700, "Parse error: invalid JSON");
		mcp_detail::yy::yyjson_mut_doc_set_root(out_doc.doc, err_obj);
		outcome.has_response = true;
		outcome.response_json = out_doc.WriteString();
		return outcome;
	}

	auto *root = mcp_detail::yy::yyjson_doc_get_root(in_doc.doc);
	if (mcp_detail::yy::yyjson_is_arr(root)) {
		idx_t arr_len = mcp_detail::yy::yyjson_arr_size(root);
		mcp_detail::YyMutDocGuard out_doc;
		if (arr_len == 0) {
			auto *err_obj = mcp_detail::BuildErrorResponseObj(out_doc.doc, nullptr, -32600,
			                                                  "Invalid Request: empty JSON-RPC batch");
			mcp_detail::yy::yyjson_mut_doc_set_root(out_doc.doc, err_obj);
			outcome.has_response = true;
			outcome.response_json = out_doc.WriteString();
			return outcome;
		}
		auto *resp_arr = mcp_detail::yy::yyjson_mut_arr(out_doc.doc);
		idx_t idx = 0;
		idx_t max = 0;
		mcp_detail::yy::yyjson_val *elem = nullptr;
		yyjson_arr_foreach(root, idx, max, elem) {
			bool item_init = false;
			auto *resp_obj = mcp_detail::HandleSingleRequest(runner, session, config, out_doc.doc, elem, item_init);
			if (item_init) {
				outcome.is_initialize = true;
			}
			if (resp_obj) {
				mcp_detail::yy::yyjson_mut_arr_append(resp_arr, resp_obj);
			}
		}
		if (mcp_detail::yy::yyjson_mut_arr_size(resp_arr) > 0) {
			mcp_detail::yy::yyjson_mut_doc_set_root(out_doc.doc, resp_arr);
			outcome.has_response = true;
			outcome.response_json = out_doc.WriteString();
		}
		return outcome;
	}

	mcp_detail::YyMutDocGuard out_doc;
	auto *resp_obj = mcp_detail::HandleSingleRequest(runner, session, config, out_doc.doc, root, outcome.is_initialize);
	if (resp_obj) {
		mcp_detail::yy::yyjson_mut_doc_set_root(out_doc.doc, resp_obj);
		outcome.has_response = true;
		outcome.response_json = out_doc.WriteString();
	}
	return outcome;
}

void GraftMcpEngine::ServeStdio(std::istream &in, std::ostream &out, const atomic<bool> *stop_flag) {
	string init_err;
	auto session = CreateSession(1, init_err);
	if (!session) {
		throw InvalidInputException("Failed to initialize Graft MCP stdio session: %s", init_err);
	}

	string line;
	while ((!stop_flag || !stop_flag->load()) && std::getline(in, line)) {
		if (!line.empty() && line.back() == '\r') {
			line.pop_back();
		}
		string trimmed = line;
		StringUtil::Trim(trimmed);
		if (trimmed.empty()) {
			continue;
		}
		if (config.max_message_bytes > 0 && trimmed.size() > config.max_message_bytes) {
			mcp_detail::YyMutDocGuard err_doc;
			auto *err_obj = mcp_detail::BuildErrorResponseObj(err_doc.doc, nullptr, -32600,
			                                                  "Invalid Request: message exceeds maximum size");
			mcp_detail::yy::yyjson_mut_doc_set_root(err_doc.doc, err_obj);
			out << err_doc.WriteString() << "\n" << std::flush;
			continue;
		}

		auto outcome = HandlePayload(*session, trimmed);
		if (outcome.has_response) {
			out << outcome.response_json << "\n" << std::flush;
		}
	}
}

} // namespace duckdb
