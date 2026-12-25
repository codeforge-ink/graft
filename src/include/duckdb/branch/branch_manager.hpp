//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/branch_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/index/prolly_types.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/lru_cache.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/query_context.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/storage/storage_info.hpp"

namespace duckdb {

class AttachedDatabase;
class BoundAtClause;
class ClientContext;
class DuckCatalog;
class SingleFileBlockManager;
class SingleFileStorageManager;

//! Manages Copy-on-Write branches, Commit DAG, read-only snapshot catalogs, and Mark-and-Sweep GC.
class BranchManager {
public:
	explicit BranchManager(SingleFileStorageManager &storage_manager);
	~BranchManager();

public:
	bool IsBranched() const;
	string GetActiveBranch() const;
	branch_commit_id_t GetActiveHeadCommitId() const;

	//! Loads the BranchSuperblock from storage during database open.
	void LoadFromStorage(QueryContext context);

	//! Ensures branching is initialized on this persistent database (creates "main" and Commit #1 if needed).
	void InitializeBranching(ClientContext &context);

	//! Hook invoked by SingleFileCheckpointWriter right before WriteHeader.
	void OnCheckpointWriteHeader(QueryContext context, DatabaseHeader &header, MetaBlockPointer catalog_meta_block);

	//! Branch lifecycle operations.
	BranchRef CreateBranch(ClientContext &context, const string &new_branch, const string &from_ref = "");
	BranchRef SwitchBranch(ClientContext &context, const string &target_branch);
	CommitEntry CommitBranch(ClientContext &context, const string &message, const string &author = "");
	CommitEntry CommitMerge(ClientContext &context, const string &message, branch_commit_id_t second_parent_id,
	                        const string &author = "merge");
	void DropBranch(ClientContext &context, const string &branch_name);
	BranchRef ResetBranch(ClientContext &context, const string &branch_name, branch_commit_id_t target_commit_id);

	//! Introspection & DAG helpers.
	vector<BranchRef> ListBranches() const;
	vector<CommitEntry> GetCommitLog(const string &branch_name = "") const;
	bool TryGetCommit(branch_commit_id_t commit_id, CommitEntry &out_commit) const;
	bool TryResolveRef(const string &ref_name, branch_commit_id_t &out_commit_id) const;
	bool TryResolveRef(ClientContext &context, const string &ref_name, branch_commit_id_t &out_commit_id) const;
	branch_commit_id_t FindLCA(branch_commit_id_t commit_a, branch_commit_id_t commit_b) const;
	shared_ptr<DuckCatalog> GetSnapshotCatalog(branch_commit_id_t commit_id);

	//! Resolves a branch name to a cached read-only snapshot DuckCatalog.
	shared_ptr<DuckCatalog> ResolveBranchCatalog(const string &branch_name);

	//! Resolves AT (BRANCH => '...') or AT (COMMIT => id) to a cached read-only snapshot DuckCatalog.
	shared_ptr<DuckCatalog> ResolveAtClauseCatalog(const BoundAtClause &at_clause);

	//! Runs Mark-and-Sweep GC across all commits reachable from live branches.
	BranchGCStats GarbageCollect(ClientContext &context, bool prune_unreachable_commits = true);

	//! Clears cached read-only snapshot catalogs (e.g., before GC or close).
	void ClearSnapshotCache();

private:
	static constexpr idx_t MAX_SNAPSHOT_CACHE_ENTRIES = 32;

	SingleFileBlockManager &GetSingleFileBlockManager() const;
	void InitializeBranchingLocked(ClientContext &context);
	void PersistSuperblockLocked(QueryContext context, MetaBlockPointer catalog_meta_block);
	void CheckpointCurrentBranchLocked(ClientContext &context, const string &message, const string &author);
	void ReloadActiveBranchCatalogLocked(ClientContext &context, const CommitEntry &target_commit);
	shared_ptr<DuckCatalog> GetOrLoadSnapshotCatalogLocked(branch_commit_id_t commit_id);
	void CollectCommitReachableBlocks(const CommitEntry &commit, unordered_set<block_id_t> &live_blocks,
	                                  unordered_set<block_id_t> &live_meta_blocks,
	                                  unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_prolly_nodes);

private:
	SingleFileStorageManager &storage_manager;
	mutable mutex branch_op_lock;
	mutable mutex branch_lock;
	atomic<bool> branched {false};
	BranchSuperblock superblock;
	vector<MetaBlockPointer> current_superblock_pointers;

	//! Pending commit metadata passed through CreateCheckpoint -> OnCheckpointWriteHeader.
	string pending_commit_message;
	string pending_commit_author;
	vector<branch_commit_id_t> pending_extra_parents;
	bool has_pending_commit_meta = false;

	//! Bounded LRU cache of read-only snapshot catalogs keyed by commit_id.
	SharedLruCache<branch_commit_id_t, DuckCatalog> snapshot_catalog_cache;
};

} // namespace duckdb
