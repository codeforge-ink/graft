#include "duckdb/branch/branch_functions.hpp"

#include "duckdb/branch/branch_diff_merge.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"

namespace duckdb {

namespace {

SingleFileStorageManager &GetTargetBranchStorage(ClientContext &context, const string &db_name_opt = "") {
	auto &db_manager = DatabaseManager::Get(context);
	Identifier db_name = db_name_opt.empty() ? db_manager.GetDefaultDatabase(context) : Identifier(db_name_opt);
	auto db = db_manager.GetDatabase(context, db_name);
	if (!db) {
		throw InvalidInputException("Database \"%s\" not found", db_name.GetIdentifierName());
	}
	if (!db->HasStorageManager() || db->GetStorageManager().InMemory()) {
		throw InvalidInputException(
		    "Database \"%s\" is in-memory or has no DuckDB storage; attach or open a persistent file to use branches",
		    db_name.GetIdentifierName());
	}
	return db->GetStorageManager().Cast<SingleFileStorageManager>();
}

struct SingleRowResultState : public GlobalTableFunctionState {
	bool emitted = false;
};

//===--------------------------------------------------------------------===//
// create_branch(branch_name [, from_ref])
//===--------------------------------------------------------------------===//
struct CreateBranchBindData : public TableFunctionData {
	string branch_name;
	string from_ref;
};

static unique_ptr<FunctionData> CreateBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<CreateBranchBindData>();
	data->branch_name = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->from_ref = input.inputs[1].GetValue<string>();
	}
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("head_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("created_at");
	return_types.emplace_back(LogicalType::TIMESTAMP);
	return std::move(data);
}

static void CreateBranchFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<CreateBranchBindData>();
	auto &storage = GetTargetBranchStorage(context);
	auto ref = storage.GetBranchManager().CreateBranch(context, bind.branch_name, bind.from_ref);

	output.SetValue(0, 0, Value(ref.name));
	output.SetValue(1, 0, Value::UBIGINT(ref.head_commit_id));
	output.SetValue(2, 0, Value::TIMESTAMP(ref.created_at));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// use_branch(branch_name)
//===--------------------------------------------------------------------===//
struct BranchNameBindData : public TableFunctionData {
	string branch_name;
};

static unique_ptr<FunctionData> UseBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<BranchNameBindData>();
	data->branch_name = input.inputs[0].GetValue<string>();
	names.emplace_back("active_branch");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("head_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	return std::move(data);
}

static void UseBranchFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<BranchNameBindData>();
	auto &storage = GetTargetBranchStorage(context);
	auto ref = storage.GetBranchManager().SwitchBranch(context, bind.branch_name);

	output.SetValue(0, 0, Value(ref.name));
	output.SetValue(1, 0, Value::UBIGINT(ref.head_commit_id));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// commit_branch([message [, author]])
//===--------------------------------------------------------------------===//
struct CommitBranchBindData : public TableFunctionData {
	string message;
	string author;
};

static unique_ptr<FunctionData> CommitBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<CommitBranchBindData>();
	if (input.inputs.size() >= 1 && !input.inputs[0].IsNull()) {
		data->message = input.inputs[0].GetValue<string>();
	}
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->author = input.inputs[1].GetValue<string>();
	}
	names.emplace_back("commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("message");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("timestamp");
	return_types.emplace_back(LogicalType::TIMESTAMP);
	return std::move(data);
}

static void CommitBranchFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<CommitBranchBindData>();
	auto &storage = GetTargetBranchStorage(context);
	auto &bm = storage.GetBranchManager();
	auto commit = bm.CommitBranch(context, bind.message, bind.author);

	output.SetValue(0, 0, Value::UBIGINT(commit.commit_id));
	output.SetValue(1, 0, Value(bm.GetActiveBranch()));
	output.SetValue(2, 0, Value(commit.message));
	output.SetValue(3, 0, Value::TIMESTAMP(commit.timestamp));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// drop_branch(branch_name)
//===--------------------------------------------------------------------===//
static unique_ptr<FunctionData> DropBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<BranchNameBindData>();
	data->branch_name = input.inputs[0].GetValue<string>();
	names.emplace_back("dropped_branch");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static void DropBranchFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<BranchNameBindData>();
	auto &storage = GetTargetBranchStorage(context);
	storage.GetBranchManager().DropBranch(context, bind.branch_name);

	output.SetValue(0, 0, Value(bind.branch_name));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// reset_branch(branch_name, commit_id)
//===--------------------------------------------------------------------===//
struct ResetBranchBindData : public TableFunctionData {
	string branch_name;
	branch_commit_id_t commit_id = INVALID_BRANCH_COMMIT_ID;
};

static unique_ptr<FunctionData> ResetBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<ResetBranchBindData>();
	data->branch_name = input.inputs[0].GetValue<string>();
	data->commit_id = input.inputs[1].DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("head_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	return std::move(data);
}

static void ResetBranchFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<ResetBranchBindData>();
	auto &storage = GetTargetBranchStorage(context);
	auto ref = storage.GetBranchManager().ResetBranch(context, bind.branch_name, bind.commit_id);

	output.SetValue(0, 0, Value(ref.name));
	output.SetValue(1, 0, Value::UBIGINT(ref.head_commit_id));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// branch_gc([prune_unreachable])
//===--------------------------------------------------------------------===//
struct BranchGCBindData : public TableFunctionData {
	bool prune_unreachable = true;
};

static unique_ptr<FunctionData> BranchGCBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<BranchGCBindData>();
	if (!input.inputs.empty() && !input.inputs[0].IsNull()) {
		data->prune_unreachable = input.inputs[0].GetValue<bool>();
	}
	names.emplace_back("total_blocks_before");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("total_blocks_after");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("live_blocks");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("reclaimed_blocks");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("reachable_commits");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pruned_commits");
	return_types.emplace_back(LogicalType::UBIGINT);
	return std::move(data);
}

static void BranchGCFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<SingleRowResultState>();
	if (state.emitted) {
		return;
	}
	state.emitted = true;
	auto &bind = data_p.bind_data->Cast<BranchGCBindData>();
	auto &storage = GetTargetBranchStorage(context);
	auto stats = storage.GetBranchManager().GarbageCollect(context, bind.prune_unreachable);

	output.SetValue(0, 0, Value::UBIGINT(stats.total_blocks_before));
	output.SetValue(1, 0, Value::UBIGINT(stats.total_blocks_after));
	output.SetValue(2, 0, Value::UBIGINT(stats.live_blocks));
	output.SetValue(3, 0, Value::UBIGINT(stats.reclaimed_blocks));
	output.SetValue(4, 0, Value::UBIGINT(stats.reachable_commits));
	output.SetValue(5, 0, Value::UBIGINT(stats.pruned_commits));
	output.SetChildCardinality(1);
}

//===--------------------------------------------------------------------===//
// branches()
//===--------------------------------------------------------------------===//
struct ListBranchesState : public GlobalTableFunctionState {
	vector<BranchRef> branches;
	string active_branch;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> ListBranchesBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("is_active");
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("head_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("created_at");
	return_types.emplace_back(LogicalType::TIMESTAMP);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> ListBranchesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<ListBranchesState>();
	auto &storage = GetTargetBranchStorage(context);
	auto &bm = storage.GetBranchManager();
	state->branches = bm.ListBranches();
	state->active_branch = bm.GetActiveBranch();
	return std::move(state);
}

static void ListBranchesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<ListBranchesState>();
	idx_t count = 0;
	while (state.offset < state.branches.size() && count < STANDARD_VECTOR_SIZE) {
		auto &ref = state.branches[state.offset++];
		output.SetValue(0, count, Value(ref.name));
		output.SetValue(1, count, Value::BOOLEAN(ref.name == state.active_branch));
		output.SetValue(2, count, Value::UBIGINT(ref.head_commit_id));
		output.SetValue(3, count, Value::TIMESTAMP(ref.created_at));
		count++;
	}
	output.SetChildCardinality(count);
}

//===--------------------------------------------------------------------===//
// branch_log([branch_name])
//===--------------------------------------------------------------------===//
struct BranchLogBindData : public TableFunctionData {
	string branch_name;
};

struct BranchLogState : public GlobalTableFunctionState {
	vector<CommitEntry> commits;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> BranchLogBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<BranchLogBindData>();
	if (!input.inputs.empty() && !input.inputs[0].IsNull()) {
		data->branch_name = input.inputs[0].GetValue<string>();
	}
	names.emplace_back("commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("parent_ids");
	return_types.emplace_back(LogicalType::LIST(LogicalType::UBIGINT));
	names.emplace_back("author");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("message");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("timestamp");
	return_types.emplace_back(LogicalType::TIMESTAMP);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> BranchLogInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<BranchLogState>();
	auto &bind = input.bind_data->Cast<BranchLogBindData>();
	auto &storage = GetTargetBranchStorage(context);
	state->commits = storage.GetBranchManager().GetCommitLog(bind.branch_name);
	return std::move(state);
}

static void BranchLogFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<BranchLogState>();
	idx_t count = 0;
	while (state.offset < state.commits.size() && count < STANDARD_VECTOR_SIZE) {
		auto &commit = state.commits[state.offset++];
		vector<Value> parents;
		parents.reserve(commit.parent_ids.size());
		for (auto pid : commit.parent_ids) {
			parents.push_back(Value::UBIGINT(pid));
		}
		output.SetValue(0, count, Value::UBIGINT(commit.commit_id));
		output.SetValue(1, count, Value::LIST(LogicalType::UBIGINT, std::move(parents)));
		output.SetValue(2, count, Value(commit.author));
		output.SetValue(3, count, Value(commit.message));
		output.SetValue(4, count, Value::TIMESTAMP(commit.timestamp));
		count++;
	}
	output.SetChildCardinality(count);
}

static unique_ptr<GlobalTableFunctionState> SingleRowInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<SingleRowResultState>();
}

} // namespace

void BranchFunctions::RegisterFunctions(BuiltinFunctions &set) {
	TableFunctionSet create_branch_set("create_branch");
	create_branch_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR}, CreateBranchFunction, CreateBranchBind, SingleRowInit));
	create_branch_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, CreateBranchFunction,
	                                            CreateBranchBind, SingleRowInit));
	set.AddFunction(create_branch_set);

	TableFunction use_branch("use_branch", {LogicalType::VARCHAR}, UseBranchFunction, UseBranchBind, SingleRowInit);
	set.AddFunction(use_branch);

	TableFunctionSet commit_branch_set("commit_branch");
	commit_branch_set.AddFunction(TableFunction({}, CommitBranchFunction, CommitBranchBind, SingleRowInit));
	commit_branch_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR}, CommitBranchFunction, CommitBranchBind, SingleRowInit));
	commit_branch_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, CommitBranchFunction,
	                                            CommitBranchBind, SingleRowInit));
	set.AddFunction(commit_branch_set);

	TableFunction drop_branch("drop_branch", {LogicalType::VARCHAR}, DropBranchFunction, DropBranchBind, SingleRowInit);
	set.AddFunction(drop_branch);

	TableFunction reset_branch("reset_branch", {LogicalType::VARCHAR, LogicalType::BIGINT}, ResetBranchFunction,
	                           ResetBranchBind, SingleRowInit);
	set.AddFunction(reset_branch);

	TableFunctionSet gc_set("branch_gc");
	gc_set.AddFunction(TableFunction({}, BranchGCFunction, BranchGCBind, SingleRowInit));
	gc_set.AddFunction(TableFunction({LogicalType::BOOLEAN}, BranchGCFunction, BranchGCBind, SingleRowInit));
	set.AddFunction(gc_set);

	TableFunction branches("branches", {}, ListBranchesFunction, ListBranchesBind, ListBranchesInit);
	set.AddFunction(branches);

	TableFunctionSet branch_log_set("branch_log");
	branch_log_set.AddFunction(TableFunction({}, BranchLogFunction, BranchLogBind, BranchLogInit));
	branch_log_set.AddFunction(TableFunction({LogicalType::VARCHAR}, BranchLogFunction, BranchLogBind, BranchLogInit));
	set.AddFunction(branch_log_set);

	PgOverlayManager::RegisterFunctions(set);
	BranchDiffMergeManager::RegisterFunctions(set);
}

} // namespace duckdb
