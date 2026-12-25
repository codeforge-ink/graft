#include "duckdb/branch/branch_manager.hpp"

#include "duckdb/branch/index/prolly_index.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/queue.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/storage/checkpoint_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/metadata/metadata_writer.hpp"
#include "duckdb/storage/single_file_block_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/transaction/transaction.hpp"

#include <algorithm>

namespace duckdb {

static void ValidateBranchName(const string &name) {
	if (name.empty()) {
		throw InvalidInputException("Branch name cannot be empty");
	}
	if (name.size() > 128) {
		throw InvalidInputException("Branch name \"%s\" exceeds maximum length of 128 characters", name);
	}
	bool all_digits = true;
	for (unsigned char c : name) {
		if (c <= 0x1F || c == 0x7F || c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f') {
			throw InvalidInputException("Branch name \"%s\" cannot contain whitespace or control characters", name);
		}
		if (c == '\'' || c == '"' || c == '`' || c == ';') {
			throw InvalidInputException("Branch name \"%s\" cannot contain quotes or semicolons", name);
		}
		if (c < '0' || c > '9') {
			all_digits = false;
		}
	}
	if (StringUtil::CIEquals(name, "HEAD")) {
		throw InvalidInputException("Branch name \"%s\" is reserved", name);
	}
	if (all_digits) {
		throw InvalidInputException("Branch name \"%s\" cannot be purely numeric", name);
	}
}

static void EnsureNoActiveTransactionOnDB(ClientContext &context, AttachedDatabase &db, const char *op_name) {
	if (!context.transaction.IsAutoCommit()) {
		throw TransactionException("Cannot %s inside an explicit transaction", op_name);
	}
	auto current = context.transaction.HasActiveTransaction() ? Transaction::TryGet(context, db) : nullptr;
	if (current) {
		auto &duck_tx = current->Cast<DuckTransaction>();
		if (duck_tx.ChangesMade()) {
			throw TransactionException("Cannot %s: active transaction has uncommitted changes on database \"%s\"",
			                           op_name, db.GetName());
		}
	}
	auto connections = db.GetDatabase().GetConnectionManager().GetConnectionList();
	for (auto &other_ctx : connections) {
		if (!other_ctx || other_ctx.get() == &context) {
			continue;
		}
		if (!other_ctx->transaction.IsAutoCommit() ||
		    (other_ctx->transaction.HasActiveTransaction() && Transaction::TryGet(*other_ctx, db) != nullptr)) {
			throw TransactionException(
			    "Cannot %s: another session has an active or uncommitted transaction on database \"%s\"", op_name,
			    db.GetName());
		}
	}
	if (DuckTransactionManager::Get(db).HasActiveTransactions(&context)) {
		throw TransactionException(
		    "Cannot %s: another session has an active or uncommitted transaction on database \"%s\"", op_name,
		    db.GetName());
	}
}

BranchManager::BranchManager(SingleFileStorageManager &storage_manager_p)
    : storage_manager(storage_manager_p), snapshot_catalog_cache(MAX_SNAPSHOT_CACHE_ENTRIES) {
}

BranchManager::~BranchManager() {
	ClearSnapshotCache();
}

bool BranchManager::IsBranched() const {
	return branched.load();
}

string BranchManager::GetActiveBranch() const {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		return "main";
	}
	return superblock.active_branch;
}

branch_commit_id_t BranchManager::GetActiveHeadCommitId() const {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		return INVALID_BRANCH_COMMIT_ID;
	}
	auto it = superblock.branches.find(superblock.active_branch);
	if (it == superblock.branches.end()) {
		return INVALID_BRANCH_COMMIT_ID;
	}
	return it->second.head_commit_id;
}

SingleFileBlockManager &BranchManager::GetSingleFileBlockManager() const {
	if (storage_manager.InMemory() || !storage_manager.block_manager) {
		throw InvalidInputException("Branching is only supported on persistent DuckDB database files");
	}
	return storage_manager.block_manager->Cast<SingleFileBlockManager>();
}

void BranchManager::LoadFromStorage(QueryContext context) {
	lock_guard<mutex> guard(branch_lock);
	auto &block_manager = GetSingleFileBlockManager();
	if (!block_manager.HasBranchRoot()) {
		branched = false;
		return;
	}
	MetaBlockPointer root_ptr(block_manager.GetBranchRootMetaBlock(), 0);
	current_superblock_pointers.clear();
	MetadataReader reader(block_manager.GetMetadataManager(), root_ptr, &current_superblock_pointers);
	superblock = BranchSuperblock::Read(reader);
	branched = true;
	block_manager.SetCoWMode(true);
}

void BranchManager::InitializeBranching(ClientContext &context) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
}

void BranchManager::InitializeBranchingLocked(ClientContext &context) {
	if (storage_manager.InMemory()) {
		throw InvalidInputException("Branching requires a persistent database file (in-memory DB is not supported)");
	}
	if (IsBranched()) {
		return;
	}

	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "initialize branching");

	auto &block_manager = GetSingleFileBlockManager();

	// Upgrade any existing local/frozen main-schema tables to GraftProllyIndex so Commit #1 and all derived
	// branches use Prolly Trees natively (converting existing ART PKs and attaching CONTENT_MULTISET to keyless
	// tables).
	bool upgraded_any_prolly = false;
	{
		auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
		auto tx = CatalogTransaction::GetSystemTransaction(catalog.GetDatabase());
		auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
		if (main_schema) {
			vector<optional_ptr<DuckTableEntry>> tables_to_upgrade;
			main_schema->Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
				if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
					return;
				}
				auto &tbl = entry.Cast<DuckTableEntry>();
				if (PgOverlayHelpers::IsLivePgOverlay(tbl)) {
					return;
				}
				if (!GraftProllyIndex::FindBranchProllyEntry(tbl.GetStorage())) {
					tables_to_upgrade.push_back(&tbl);
				}
			});
			for (auto &tbl : tables_to_upgrade) {
				GraftProllyIndex::EnsureTableHasProllyIndex(*tbl, nullptr, false);
				upgraded_any_prolly = true;
			}
		}
	}

	// Ensure current state is checkpointed before enabling CoW branching so Commit #1 has a valid catalog root.
	bool need_initial_checkpoint = upgraded_any_prolly || storage_manager.GetWALSize() > 0 ||
	                               !MetaBlockPointer(block_manager.GetMetaBlock(), 0).IsValid();
	if (need_initial_checkpoint) {
		CheckpointOptions opts;
		opts.action = CheckpointAction::ALWAYS_CHECKPOINT;
		storage_manager.CreateCheckpoint(QueryContext(context), opts);
	}

	lock_guard<mutex> guard(branch_lock);
	if (branched) {
		return;
	}

	MetaBlockPointer initial_catalog_ptr(block_manager.GetMetaBlock(), 0);
	auto now = Timestamp::GetCurrentTimestamp();

	CommitEntry root_commit;
	root_commit.commit_id = 1;
	root_commit.catalog_meta_block = initial_catalog_ptr;
	root_commit.timestamp = now;
	root_commit.author = "system";
	root_commit.message = "Initial commit";

	BranchRef main_ref;
	main_ref.name = "main";
	main_ref.head_commit_id = root_commit.commit_id;
	main_ref.created_at = now;

	superblock = BranchSuperblock();
	superblock.active_branch = "main";
	superblock.next_commit_id = 2;
	superblock.branches["main"] = main_ref;
	superblock.commits[root_commit.commit_id] = root_commit;
	branched = true;

	block_manager.SetCoWMode(true);
	PersistSuperblockLocked(QueryContext(context), initial_catalog_ptr);
}

void BranchManager::PersistSuperblockLocked(QueryContext context, MetaBlockPointer catalog_meta_block) {
	auto &block_manager = GetSingleFileBlockManager();
	auto &metadata_manager = block_manager.GetMetadataManager();

	current_superblock_pointers.clear();
	MetadataWriter sb_writer(metadata_manager, &current_superblock_pointers);
	auto sb_root = sb_writer.GetMetaBlockPointer();
	superblock.Write(sb_writer);
	sb_writer.Flush();

	DatabaseHeader header;
	header.meta_block = catalog_meta_block.block_pointer;
	header.block_alloc_size = block_manager.GetBlockAllocSize();
	header.vector_size = STANDARD_VECTOR_SIZE;
	header.branch_magic = DatabaseHeader::GRAFT_BRANCH_MAGIC;
	header.branch_root_meta_block = sb_root.block_pointer;

	block_manager.SetBranchRootMetaBlock(sb_root.block_pointer);
	block_manager.WriteHeader(context, header);
}

void BranchManager::OnCheckpointWriteHeader(QueryContext context, DatabaseHeader &header,
                                            MetaBlockPointer catalog_meta_block) {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		return;
	}

	auto active_it = superblock.branches.find(superblock.active_branch);
	if (active_it == superblock.branches.end()) {
		throw InternalException("Active branch \"%s\" missing from branch superblock", superblock.active_branch);
	}

	auto prev_head = active_it->second.head_commit_id;
	CommitEntry new_commit;
	new_commit.commit_id = superblock.next_commit_id++;
	if (prev_head != INVALID_BRANCH_COMMIT_ID) {
		new_commit.parent_ids.push_back(prev_head);
	}
	new_commit.catalog_meta_block = catalog_meta_block;
	new_commit.timestamp = Timestamp::GetCurrentTimestamp();
	if (has_pending_commit_meta) {
		new_commit.message = pending_commit_message;
		new_commit.author = pending_commit_author;
		for (auto extra_parent : pending_extra_parents) {
			if (extra_parent != INVALID_BRANCH_COMMIT_ID && extra_parent != prev_head) {
				new_commit.parent_ids.push_back(extra_parent);
			}
		}
		has_pending_commit_meta = false;
		pending_commit_message.clear();
		pending_commit_author.clear();
		pending_extra_parents.clear();
	} else {
		new_commit.message = "Auto-checkpoint";
		new_commit.author = "system";
	}

	superblock.commits[new_commit.commit_id] = new_commit;
	active_it->second.head_commit_id = new_commit.commit_id;

	auto &block_manager = GetSingleFileBlockManager();
	auto &metadata_manager = block_manager.GetMetadataManager();
	current_superblock_pointers.clear();
	MetadataWriter sb_writer(metadata_manager, &current_superblock_pointers);
	auto sb_root = sb_writer.GetMetaBlockPointer();
	superblock.Write(sb_writer);
	sb_writer.Flush();

	header.branch_magic = DatabaseHeader::GRAFT_BRANCH_MAGIC;
	header.branch_root_meta_block = sb_root.block_pointer;
	block_manager.SetBranchRootMetaBlock(sb_root.block_pointer);
}

void BranchManager::CheckpointCurrentBranchLocked(ClientContext &context, const string &message, const string &author) {
	{
		lock_guard<mutex> guard(branch_lock);
		pending_commit_message = message;
		pending_commit_author = author;
		has_pending_commit_meta = true;
	}
	try {
		CheckpointOptions opts;
		opts.action = CheckpointAction::ALWAYS_CHECKPOINT;
		storage_manager.CreateCheckpoint(QueryContext(context), opts);
	} catch (...) {
		lock_guard<mutex> guard(branch_lock);
		has_pending_commit_meta = false;
		pending_commit_message.clear();
		pending_commit_author.clear();
		pending_extra_parents.clear();
		throw;
	}
}

CommitEntry BranchManager::CommitMerge(ClientContext &context, const string &message,
                                       branch_commit_id_t second_parent_id, const string &author) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "commit merge");

	string msg = message.empty() ? "Merge branch" : message;
	string auth = author.empty() ? "merge" : author;
	{
		lock_guard<mutex> guard(branch_lock);
		pending_extra_parents.clear();
		if (second_parent_id != INVALID_BRANCH_COMMIT_ID) {
			pending_extra_parents.push_back(second_parent_id);
		}
	}
	CheckpointCurrentBranchLocked(context, msg, auth);

	lock_guard<mutex> guard(branch_lock);
	auto head_id = superblock.branches[superblock.active_branch].head_commit_id;
	return superblock.commits.at(head_id);
}

CommitEntry BranchManager::CommitBranch(ClientContext &context, const string &message, const string &author) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "commit branch");

	string msg = message.empty() ? "Manual commit" : message;
	string auth = author.empty() ? "user" : author;
	CheckpointCurrentBranchLocked(context, msg, auth);

	lock_guard<mutex> guard(branch_lock);
	auto head_id = superblock.branches.at(superblock.active_branch).head_commit_id;
	return superblock.commits.at(head_id);
}

BranchRef BranchManager::CreateBranch(ClientContext &context, const string &new_branch, const string &from_ref) {
	ValidateBranchName(new_branch);
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);

	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "create branch");

	// Flush pending WAL on active branch when branching from current HEAD so the new branch sees latest committed data.
	bool branching_from_active = from_ref.empty() || from_ref == GetActiveBranch();
	if (branching_from_active && storage_manager.GetWALSize() > 0) {
		CheckpointCurrentBranchLocked(context, "Auto-commit before branch '" + new_branch + "'", "system");
	}

	lock_guard<mutex> guard(branch_lock);
	if (superblock.branches.find(new_branch) != superblock.branches.end()) {
		throw InvalidInputException("Branch \"%s\" already exists", new_branch);
	}

	branch_commit_id_t base_commit_id = INVALID_BRANCH_COMMIT_ID;
	if (from_ref.empty()) {
		base_commit_id = superblock.branches.at(superblock.active_branch).head_commit_id;
	} else {
		auto branch_it = superblock.branches.find(from_ref);
		if (branch_it != superblock.branches.end()) {
			base_commit_id = branch_it->second.head_commit_id;
		} else {
			// Allow creating a branch from a numeric commit id.
			idx_t parsed_id = 0;
			if (TryCast::Operation<string_t, idx_t>(string_t(from_ref), parsed_id)) {
				auto commit_it = superblock.commits.find(parsed_id);
				if (commit_it != superblock.commits.end()) {
					base_commit_id = commit_it->first;
				}
			}
			if (base_commit_id == INVALID_BRANCH_COMMIT_ID) {
				throw InvalidInputException("Source branch or commit \"%s\" not found", from_ref);
			}
		}
	}

	BranchRef ref;
	ref.name = new_branch;
	ref.head_commit_id = base_commit_id;
	ref.created_at = Timestamp::GetCurrentTimestamp();
	superblock.branches[new_branch] = ref;

	auto active_commit = superblock.commits.at(superblock.branches.at(superblock.active_branch).head_commit_id);
	PersistSuperblockLocked(QueryContext(context), active_commit.catalog_meta_block);
	return ref;
}

void BranchManager::ReloadActiveBranchCatalogLocked(ClientContext &context, const CommitEntry &target_commit) {
	auto &db = storage_manager.GetAttached();
	auto &block_manager = GetSingleFileBlockManager();

	// Release existing tables & cached snapshots before replacing the active catalog.
	snapshot_catalog_cache.Clear();
	storage_manager.Destroy();
	db.ResetCatalogForBranch();
	block_manager.SetMetaBlock(target_commit.catalog_meta_block.block_pointer);

	SingleFileCheckpointReader reader(storage_manager);
	reader.LoadFromMetaBlock(target_commit.catalog_meta_block);
}

BranchRef BranchManager::SwitchBranch(ClientContext &context, const string &target_branch) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "switch branch");

	// Save any uncheckpointed writes on the current branch before leaving it.
	if (GetActiveBranch() != target_branch && storage_manager.GetWALSize() > 0) {
		CheckpointCurrentBranchLocked(context, "Auto-commit before switching to '" + target_branch + "'", "system");
	}

	lock_guard<mutex> guard(branch_lock);
	auto it = superblock.branches.find(target_branch);
	if (it == superblock.branches.end()) {
		throw InvalidInputException("Branch \"%s\" does not exist", target_branch);
	}
	if (superblock.active_branch == target_branch) {
		return it->second;
	}

	auto target_commit = superblock.commits.at(it->second.head_commit_id);
	ReloadActiveBranchCatalogLocked(context, target_commit);
	superblock.active_branch = target_branch;
	PersistSuperblockLocked(QueryContext(context), target_commit.catalog_meta_block);
	return it->second;
}

void BranchManager::DropBranch(ClientContext &context, const string &branch_name) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "drop branch");

	lock_guard<mutex> guard(branch_lock);
	auto it = superblock.branches.find(branch_name);
	if (it == superblock.branches.end()) {
		throw InvalidInputException("Branch \"%s\" does not exist", branch_name);
	}
	if (superblock.active_branch == branch_name) {
		throw InvalidInputException("Cannot drop the currently active branch \"%s\"; switch to another branch first",
		                            branch_name);
	}
	if (superblock.branches.size() <= 1) {
		throw InvalidInputException("Cannot drop the last remaining branch \"%s\"", branch_name);
	}

	superblock.branches.erase(it);
	auto active_commit = superblock.commits.at(superblock.branches.at(superblock.active_branch).head_commit_id);
	PersistSuperblockLocked(QueryContext(context), active_commit.catalog_meta_block);
}

BranchRef BranchManager::ResetBranch(ClientContext &context, const string &branch_name,
                                     branch_commit_id_t target_commit_id) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "reset branch");

	bool resetting_active = (GetActiveBranch() == branch_name);
	if (resetting_active && storage_manager.GetWALSize() > 0) {
		CheckpointCurrentBranchLocked(context, "Auto-commit before reset", "system");
	}

	lock_guard<mutex> guard(branch_lock);
	auto branch_it = superblock.branches.find(branch_name);
	if (branch_it == superblock.branches.end()) {
		throw InvalidInputException("Branch \"%s\" does not exist", branch_name);
	}
	auto commit_it = superblock.commits.find(target_commit_id);
	if (commit_it == superblock.commits.end()) {
		throw InvalidInputException("Commit %llu does not exist", target_commit_id);
	}

	branch_it->second.head_commit_id = target_commit_id;
	if (superblock.active_branch == branch_name) {
		ReloadActiveBranchCatalogLocked(context, commit_it->second);
	}
	auto active_commit = superblock.commits.at(superblock.branches.at(superblock.active_branch).head_commit_id);
	PersistSuperblockLocked(QueryContext(context), active_commit.catalog_meta_block);
	return branch_it->second;
}

vector<BranchRef> BranchManager::ListBranches() const {
	lock_guard<mutex> guard(branch_lock);
	vector<BranchRef> result;
	if (!branched) {
		BranchRef main_ref;
		main_ref.name = "main";
		main_ref.head_commit_id = INVALID_BRANCH_COMMIT_ID;
		result.push_back(std::move(main_ref));
		return result;
	}
	result.reserve(superblock.branches.size());
	for (auto &kv : superblock.branches) {
		result.push_back(kv.second);
	}
	std::sort(result.begin(), result.end(), [](const BranchRef &a, const BranchRef &b) { return a.name < b.name; });
	return result;
}

vector<CommitEntry> BranchManager::GetCommitLog(const string &branch_name) const {
	lock_guard<mutex> guard(branch_lock);
	vector<CommitEntry> result;
	if (!branched) {
		return result;
	}
	string target = branch_name.empty() ? superblock.active_branch : branch_name;
	auto it = superblock.branches.find(target);
	if (it == superblock.branches.end()) {
		throw InvalidInputException("Branch \"%s\" does not exist", target);
	}

	unordered_set<branch_commit_id_t> visited;
	queue<branch_commit_id_t> q;
	q.push(it->second.head_commit_id);
	visited.insert(it->second.head_commit_id);

	while (!q.empty()) {
		auto cid = q.front();
		q.pop();
		auto cit = superblock.commits.find(cid);
		if (cit == superblock.commits.end()) {
			continue;
		}
		result.push_back(cit->second);
		for (auto pid : cit->second.parent_ids) {
			if (visited.insert(pid).second) {
				q.push(pid);
			}
		}
	}
	std::sort(result.begin(), result.end(),
	          [](const CommitEntry &a, const CommitEntry &b) { return a.commit_id > b.commit_id; });
	return result;
}

bool BranchManager::TryGetCommit(branch_commit_id_t commit_id, CommitEntry &out_commit) const {
	lock_guard<mutex> guard(branch_lock);
	auto it = superblock.commits.find(commit_id);
	if (it == superblock.commits.end()) {
		return false;
	}
	out_commit = it->second;
	return true;
}

bool BranchManager::TryResolveRef(const string &ref_name, branch_commit_id_t &out_commit_id) const {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		return false;
	}
	if (StringUtil::CIEquals(ref_name, "HEAD")) {
		auto active_it = superblock.branches.find(superblock.active_branch);
		if (active_it != superblock.branches.end()) {
			out_commit_id = active_it->second.head_commit_id;
			return true;
		}
		return false;
	}
	auto it = superblock.branches.find(ref_name);
	if (it != superblock.branches.end()) {
		out_commit_id = it->second.head_commit_id;
		return true;
	}
	uint64_t parsed_id = 0;
	if (TryCast::Operation<string_t, uint64_t>(string_t(ref_name), parsed_id)) {
		if (superblock.commits.find(parsed_id) != superblock.commits.end()) {
			out_commit_id = parsed_id;
			return true;
		}
	}
	return false;
}

bool BranchManager::TryResolveRef(ClientContext &context, const string &ref_name,
                                  branch_commit_id_t &out_commit_id) const {
	if (StringUtil::CIEquals(ref_name, "HEAD") && context.client_data && !context.client_data->session_branch.empty()) {
		lock_guard<mutex> guard(branch_lock);
		if (!branched) {
			return false;
		}
		auto pin_it = superblock.branches.find(context.client_data->session_branch);
		if (pin_it != superblock.branches.end()) {
			out_commit_id = pin_it->second.head_commit_id;
			return true;
		}
	}
	return TryResolveRef(ref_name, out_commit_id);
}

branch_commit_id_t BranchManager::FindLCA(branch_commit_id_t commit_a, branch_commit_id_t commit_b) const {
	lock_guard<mutex> guard(branch_lock);
	if (!branched || commit_a == INVALID_BRANCH_COMMIT_ID || commit_b == INVALID_BRANCH_COMMIT_ID) {
		return INVALID_BRANCH_COMMIT_ID;
	}
	if (commit_a == commit_b) {
		return commit_a;
	}

	// BFS from commit_a to compute shortest distance to every ancestor.
	unordered_map<branch_commit_id_t, idx_t> dist_a;
	queue<pair<branch_commit_id_t, idx_t>> qa;
	qa.push({commit_a, 0});
	dist_a[commit_a] = 0;
	while (!qa.empty()) {
		auto cur = qa.front();
		qa.pop();
		auto cit = superblock.commits.find(cur.first);
		if (cit == superblock.commits.end()) {
			continue;
		}
		for (auto pid : cit->second.parent_ids) {
			if (dist_a.find(pid) == dist_a.end()) {
				dist_a[pid] = cur.second + 1;
				qa.push({pid, cur.second + 1});
			}
		}
	}

	// BFS from commit_b and pick the common ancestor minimizing dist_a + dist_b.
	unordered_map<branch_commit_id_t, idx_t> dist_b;
	queue<pair<branch_commit_id_t, idx_t>> qb;
	qb.push({commit_b, 0});
	dist_b[commit_b] = 0;

	branch_commit_id_t best_lca = INVALID_BRANCH_COMMIT_ID;
	idx_t best_score = NumericLimits<idx_t>::Maximum();
	while (!qb.empty()) {
		auto cur = qb.front();
		qb.pop();
		auto ait = dist_a.find(cur.first);
		if (ait != dist_a.end()) {
			idx_t score = ait->second + cur.second;
			if (score < best_score || (score == best_score && cur.first > best_lca)) {
				best_score = score;
				best_lca = cur.first;
			}
		}
		auto cit = superblock.commits.find(cur.first);
		if (cit == superblock.commits.end()) {
			continue;
		}
		for (auto pid : cit->second.parent_ids) {
			if (dist_b.find(pid) == dist_b.end()) {
				dist_b[pid] = cur.second + 1;
				qb.push({pid, cur.second + 1});
			}
		}
	}
	return best_lca;
}

shared_ptr<DuckCatalog> BranchManager::GetSnapshotCatalog(branch_commit_id_t commit_id) {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		throw BinderException("Database is not initialized for branching");
	}
	return GetOrLoadSnapshotCatalogLocked(commit_id);
}

shared_ptr<DuckCatalog> BranchManager::GetOrLoadSnapshotCatalogLocked(branch_commit_id_t commit_id) {
	auto cached = snapshot_catalog_cache.Get(commit_id);
	if (cached) {
		return cached;
	}
	auto cit = superblock.commits.find(commit_id);
	if (cit == superblock.commits.end()) {
		throw BinderException("Commit %llu does not exist in branch history", commit_id);
	}

	auto snapshot_catalog = make_shared_ptr<DuckCatalog>(storage_manager.GetAttached());
	snapshot_catalog->SetSnapshotOwner(snapshot_catalog);
	snapshot_catalog->Initialize(false);
	SingleFileCheckpointReader reader(storage_manager, *snapshot_catalog);
	reader.LoadFromMetaBlock(cit->second.catalog_meta_block);

	snapshot_catalog_cache.Put(commit_id, snapshot_catalog);
	return snapshot_catalog;
}

shared_ptr<DuckCatalog> BranchManager::ResolveBranchCatalog(const string &branch_name) {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		throw BinderException("Database is not initialized for branching");
	}
	auto it = superblock.branches.find(branch_name);
	if (it == superblock.branches.end()) {
		throw BinderException("Branch \"%s\" does not exist", branch_name);
	}
	return GetOrLoadSnapshotCatalogLocked(it->second.head_commit_id);
}

shared_ptr<DuckCatalog> BranchManager::ResolveAtClauseCatalog(const BoundAtClause &at_clause) {
	lock_guard<mutex> guard(branch_lock);
	if (!branched) {
		throw BinderException("Database is not initialized for branching");
	}
	auto unit = StringUtil::Lower(at_clause.Unit().GetIdentifierName());
	auto &val = at_clause.GetValue();
	branch_commit_id_t commit_id = INVALID_BRANCH_COMMIT_ID;

	if (unit == "branch") {
		auto branch_name = val.DefaultCastAs(LogicalType::VARCHAR).GetValue<string>();
		auto it = superblock.branches.find(branch_name);
		if (it == superblock.branches.end()) {
			throw BinderException("Branch \"%s\" does not exist", branch_name);
		}
		commit_id = it->second.head_commit_id;
	} else if (unit == "commit" || unit == "version") {
		commit_id = val.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
		if (superblock.commits.find(commit_id) == superblock.commits.end()) {
			throw BinderException("Commit %llu does not exist", commit_id);
		}
	} else {
		throw BinderException("Unsupported AT specifier \"%s\"; expected BRANCH, COMMIT, or VERSION",
		                      at_clause.Unit().GetIdentifierName());
	}

	return GetOrLoadSnapshotCatalogLocked(commit_id);
}

void BranchManager::CollectCommitReachableBlocks(
    const CommitEntry &commit, unordered_set<block_id_t> &live_blocks, unordered_set<block_id_t> &live_meta_blocks,
    unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_prolly_nodes) {
	if (!commit.catalog_meta_block.IsValid()) {
		return;
	}

	auto tmp_catalog = make_uniq<DuckCatalog>(storage_manager.GetAttached());
	tmp_catalog->Initialize(false);

	vector<MetaBlockPointer> catalog_meta_ptrs;
	SingleFileCheckpointReader checkpoint_reader(storage_manager, *tmp_catalog);
	checkpoint_reader.LoadFromMetaBlock(commit.catalog_meta_block, &catalog_meta_ptrs);

	for (auto &ptr : catalog_meta_ptrs) {
		if (ptr.IsValid()) {
			auto bid = ptr.GetBlockId();
			live_blocks.insert(bid);
			live_meta_blocks.insert(bid);
		}
	}

	auto &block_manager = GetSingleFileBlockManager();

	tmp_catalog->ScanSchemas([&](SchemaCatalogEntry &schema) {
		schema.Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
				return;
			}
			auto &table = entry.Cast<DuckTableEntry>();
			auto &dt = table.GetStorage();

			// Table metadata blocks and RowGroup metadata pointers
			auto rg_collection = dt.GetRowGroupCollection();
			if (rg_collection) {
				for (auto &ptr : rg_collection->GetMetadataPointers()) {
					if (ptr.IsValid()) {
						auto bid = ptr.GetBlockId();
						live_blocks.insert(bid);
						live_meta_blocks.insert(bid);
					}
				}
				auto rgs = rg_collection->GetRowGroups();
				if (rgs) {
					for (auto &rg : rgs->Segments()) {
						for (auto &ptr : rg.GetColumnStartPointers()) {
							if (ptr.IsValid()) {
								auto bid = ptr.GetBlockId();
								live_blocks.insert(bid);
								live_meta_blocks.insert(bid);
							}
						}
						for (auto &ptr : rg.GetExtraMetadataBlockPointers()) {
							if (ptr.IsValid()) {
								auto bid = ptr.GetBlockId();
								live_blocks.insert(bid);
								live_meta_blocks.insert(bid);
							}
						}
					}
				}
			}

			// Column data blocks and overflow string blocks
			auto segment_info = dt.GetColumnSegmentInfo(QueryContext());
			for (auto &segment : segment_info) {
				if (segment.block_id != INVALID_BLOCK) {
					live_blocks.insert(segment.block_id);
				}
				if (StringUtil::Contains(segment.segment_info, "Overflow String Block Ids: ")) {
					auto overflow_blocks = StringUtil::Replace(segment.segment_info, "Overflow String Block Ids: ", "");
					auto splits = StringUtil::Split(overflow_blocks, ", ");
					for (auto &split : splits) {
						if (!split.empty()) {
							live_blocks.insert(SafeParseInt64(split, "overflow block id"));
						}
					}
				}
			}

			// Index blocks: traverse PROLLY trees read-only with cross-commit memoization, and collect ART blocks.
			auto &indexes = dt.GetDataTableInfo()->GetIndexes();
			bool has_non_prolly = false;
			for (auto idx_entry : indexes.IndexEntries()) {
				if (idx_entry->GetIndexType() == GraftProllyIndex::TYPE_NAME) {
					if (idx_entry->GetBindState() == IndexBindState::BOUND) {
						auto rh = idx_entry->GetReadHandle<GraftProllyIndex>();
						rh->CollectReachableBlocks(visited_prolly_nodes, live_blocks);
					} else {
						auto storage_info = idx_entry->SerializeToDisk(QueryContext(), case_insensitive_map_t<Value>());
						GraftProllyIndex::CollectReachableBlocksFromStorageInfo(block_manager, storage_info,
						                                                        visited_prolly_nodes, live_blocks);
					}
				} else {
					has_non_prolly = true;
				}
			}
			if (has_non_prolly) {
				IndexSerializationInfo ser_info;
				auto index_infos = indexes.SerializeToDisk(QueryContext(), ser_info);
				for (auto &idx_entry : index_infos.ordered_infos) {
					if (GraftProllyIndex::IsProllyStorageInfo(idx_entry.get())) {
						GraftProllyIndex::CollectReachableBlocksFromStorageInfo(block_manager, idx_entry.get(),
						                                                        visited_prolly_nodes, live_blocks);
						continue;
					}
					for (auto &allocator : idx_entry.get().allocator_infos) {
						for (auto &bp : allocator.block_pointers) {
							if (bp.block_id != INVALID_BLOCK) {
								live_blocks.insert(bp.block_id);
							}
						}
					}
				}
			}
		});
	});

	// Destroy temporary DataTables before releasing catalog.
	tmp_catalog->ScanSchemas([&](SchemaCatalogEntry &schema) {
		schema.Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (!entry.internal && entry.type == CatalogType::TABLE_ENTRY) {
				entry.Cast<DuckTableEntry>().GetStorage().Destroy();
			}
		});
	});
}

BranchGCStats BranchManager::GarbageCollect(ClientContext &context, bool prune_unreachable_commits) {
	lock_guard<mutex> op_guard(branch_op_lock);
	InitializeBranchingLocked(context);
	auto &db = storage_manager.GetAttached();
	EnsureNoActiveTransactionOnDB(context, db, "garbage collect branches");

	if (storage_manager.GetWALSize() > 0) {
		CheckpointCurrentBranchLocked(context, "Auto-commit before GC", "system");
	}

	lock_guard<mutex> guard(branch_lock);
	auto &block_manager = GetSingleFileBlockManager();
	auto &metadata_manager = block_manager.GetMetadataManager();

	BranchGCStats stats;
	stats.total_blocks_before = block_manager.TotalBlocks();

	// 1. Mark all commits reachable from live branch heads.
	unordered_set<branch_commit_id_t> reachable_commits;
	queue<branch_commit_id_t> q;
	for (auto &kv : superblock.branches) {
		auto head_id = kv.second.head_commit_id;
		if (reachable_commits.insert(head_id).second) {
			q.push(head_id);
		}
	}
	while (!q.empty()) {
		auto cid = q.front();
		q.pop();
		auto it = superblock.commits.find(cid);
		if (it == superblock.commits.end()) {
			continue;
		}
		for (auto pid : it->second.parent_ids) {
			if (reachable_commits.insert(pid).second) {
				q.push(pid);
			}
		}
	}

	// Optionally prune unreachable commits from the superblock DAG.
	if (prune_unreachable_commits) {
		for (auto it = superblock.commits.begin(); it != superblock.commits.end();) {
			if (reachable_commits.find(it->first) == reachable_commits.end()) {
				it = superblock.commits.erase(it);
				stats.pruned_commits++;
			} else {
				++it;
			}
		}
	}
	stats.reachable_commits = reachable_commits.size();

	// Evict cached read-only snapshot catalogs so evicted blocks can be reclaimed safely.
	snapshot_catalog_cache.Clear();

	// 2. Mark all blocks reachable from every retained commit + current superblock.
	unordered_set<block_id_t> live_blocks;
	unordered_set<block_id_t> live_meta_blocks;
	unordered_set<ProllyNodePtr, ProllyNodePtrHash> visited_prolly_nodes;
	for (auto cid : reachable_commits) {
		auto it = superblock.commits.find(cid);
		if (it != superblock.commits.end()) {
			CollectCommitReachableBlocks(it->second, live_blocks, live_meta_blocks, visited_prolly_nodes);
		}
	}
	for (auto &ptr : current_superblock_pointers) {
		if (ptr.IsValid()) {
			auto bid = ptr.GetBlockId();
			live_blocks.insert(bid);
			live_meta_blocks.insert(bid);
		}
	}

	// 3. Sweep dead metadata blocks and reclaim unreachable disk blocks.
	metadata_manager.PruneUnreachableMetadataBlocks(live_meta_blocks);
	stats.live_blocks = live_blocks.size();
	stats.reclaimed_blocks = block_manager.ReclaimUnreachableBlocks(QueryContext(context), live_blocks);

	// 4. Persist updated superblock and free_list atomically.
	auto active_commit = superblock.commits.at(superblock.branches.at(superblock.active_branch).head_commit_id);
	PersistSuperblockLocked(QueryContext(context), active_commit.catalog_meta_block);
	stats.total_blocks_after = block_manager.TotalBlocks();
	return stats;
}

void BranchManager::ClearSnapshotCache() {
	lock_guard<mutex> guard(branch_lock);
	snapshot_catalog_cache.Clear();
}

} // namespace duckdb
