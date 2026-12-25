//===----------------------------------------------------------------------===//
//                         Graft (DuckDB Branching Engine)
//
// duckdb/branch/index/prolly_index.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/index/prolly_key_codec.hpp"
#include "duckdb/branch/index/prolly_tree.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/execution/index/index_type.hpp"

namespace duckdb {

class ConflictManager;
class DataTable;
class DuckTableEntry;
class DuckTransaction;
class RowGroupCollection;
struct IndexScanState;

//! Read-through hybrid node store: reads existing immutable nodes from `base_store`
//! and writes transient overlay mutations to in-memory storage without touching disk.
class HybridProllyNodeStore : public IProllyNodeStore {
public:
	explicit HybridProllyNodeStore(const IProllyNodeStore &base_store_p) : base_store(base_store_p) {
	}

	ProllyNodePtr WriteNode(const string &serialized_bytes) override;
	ProllyLeafNode ReadLeaf(const ProllyNodePtr &ptr) const override;
	ProllyInternalNode ReadInternal(const ProllyNodePtr &ptr) const override;
	ProllyNodeHeader ReadHeader(const ProllyNodePtr &ptr) const override;
	const void *StoreIdentity() const override {
		return base_store.StoreIdentity();
	}

private:
	static bool IsTransientBlock(block_id_t bid) {
		return bid <= -2;
	}
	static idx_t TransientIndex(block_id_t bid) {
		return static_cast<idx_t>(-(bid + 2));
	}

	const IProllyNodeStore &base_store;
	mutable mutex lock;
	vector<string> transient_nodes;
};

//! Branch-native Prolly Tree BoundIndex for Graft local & frozen tables.
//! Supports:
//!  - ProllyMode::PK (ordered by PK / indexed columns, stores row_hash + row_id)
//!  - ProllyMode::CONTENT_MULTISET (keyless tables, ordered by 128-bit row_hash, stores multiplicity + row_id(s))
//!  - O(1) branching, O(|Δ| log N) CoW checkpoint flush, O(|Δ| log N) DIFF/MERGE, point & range scans.
class GraftProllyIndex : public BoundIndex {
public:
	static constexpr const char *TYPE_NAME = "PROLLY";
	static constexpr const char *AUTO_INDEX_PREFIX = "__graft_prolly_";

	struct PkOverlayRecord {
		bool is_deleted = false;
		bool hash_pending = false;
		ProllyLeafEntry entry;
	};

	struct MultisetOverlayRecord {
		int64_t count_delta = 0;
		vector<row_t> added_row_ids;
		unordered_set<row_t> removed_row_ids;
	};

public:
	GraftProllyIndex(const Identifier &name, IndexConstraintType constraint_type, const vector<column_t> &column_ids,
	                 TableIOManager &table_io_manager, const vector<unique_ptr<Expression>> &unbound_expressions,
	                 AttachedDatabase &db, ProllyMode mode_p = ProllyMode::PK,
	                 const IndexStorageInfo &info = IndexStorageInfo(), bool force_in_memory = false);

	static unique_ptr<BoundIndex> Create(CreateIndexInput &input);
	static IndexType GetProllyIndexType();

	static bool IsProllyStorageInfo(const IndexStorageInfo &info);
	static bool ParseRootInfo(const IndexStorageInfo &info, ProllyRootInfo &out_root);
	static void WriteRootInfo(const ProllyRootInfo &root, IndexStorageInfo &info);
	static string AutoIndexName(const string &table_name);

public:
	//===--------------------------------------------------------------------===//
	// BoundIndex overrides
	//===--------------------------------------------------------------------===//
	ErrorData Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) override DUCKDB_REQUIRES(l);
	ErrorData Append(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) override
	    DUCKDB_REQUIRES(l);

	ErrorData Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids) override DUCKDB_REQUIRES(l);
	ErrorData Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) override
	    DUCKDB_REQUIRES(l);

	void VerifyAppend(DataChunk &chunk, IndexAppendInfo &info, optional_ptr<ConflictManager> manager) override
	    DUCKDB_EXCLUDES(lock);
	void VerifyConstraint(DataChunk &chunk, IndexAppendInfo &info, ConflictManager &manager) override
	    DUCKDB_EXCLUDES(lock);

	idx_t TryDelete(IndexLock &state, DataChunk &entries, Vector &row_identifiers,
	                optional_ptr<SelectionVector> deleted_sel = nullptr,
	                optional_ptr<SelectionVector> non_deleted_sel = nullptr) override DUCKDB_REQUIRES(state);

	bool MergeIndexes(IndexLock &state, BoundIndex &other_index) override DUCKDB_REQUIRES(state);
	void Vacuum(IndexLock &l) override DUCKDB_REQUIRES(l);
	void ResetStorage(IndexLock &index_lock) override DUCKDB_REQUIRES(index_lock);
	void DisownStorage(IndexLock &index_lock) override DUCKDB_REQUIRES(index_lock);

	bool SupportsDeltaIndexes() const override {
		return true;
	}
	idx_t GetInMemorySize(IndexLock &state) const override DUCKDB_REQUIRES(state);
	void Verify(IndexLock &l) override DUCKDB_REQUIRES(l);
	void VerifyAllocations(IndexLock &l) override DUCKDB_REQUIRES(l);
	string ToString(IndexLock &l, bool display_ascii = false) override DUCKDB_REQUIRES(l);

	IndexStorageInfo SerializeToDisk(QueryContext context, const case_insensitive_map_t<Value> &options) override
	    DUCKDB_EXCLUDES(lock);
	IndexStorageInfo SerializeToWAL(const case_insensitive_map_t<Value> &options) override;

	string GetConstraintViolationMessage(VerifyExistenceType verify_type, idx_t failed_index,
	                                     DataChunk &input) const override DUCKDB_EXCLUDES(lock);

public:
	//===--------------------------------------------------------------------===//
	// Point / Range Index Scan (for DuckDB TableScan index pushdown)
	//===--------------------------------------------------------------------===//
	unique_ptr<IndexScanState> TryInitializeScan(const Expression &expr, const Expression &filter_expr) const;
	bool Scan(IndexScanState &state, idx_t max_count, set<row_t> &row_ids) const DUCKDB_EXCLUDES(lock);

	//! Point lookup in effective view (overlay + base).
	bool LookupKey(const string &encoded_key, ProllyLeafEntry &out_entry) const DUCKDB_EXCLUDES(lock);

public:
	//===--------------------------------------------------------------------===//
	// Branch / DML / Diff / GC hooks
	//===--------------------------------------------------------------------===//
	ProllyMode GetMode() const {
		return mode;
	}
	bool IsAutoManaged() const {
		return is_auto_managed;
	}
	void SetAutoManaged(bool val) {
		is_auto_managed = val;
	}

	//! Notify the Prolly index that committed rows were updated (non-PK UPDATE or keyless UPDATE).
	void MarkRowsUpdated(const vector<row_t> &row_ids);
	//! Notify CONTENT_MULTISET index of newly committed appended row range [row_start, row_start + count).
	void MarkRowsAppended(row_t row_start, idx_t count);
	//! Notify CONTENT_MULTISET index that rows are being deleted (captures old row hashes before deletion).
	void RecordMultisetDeletes(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids);
	//! Notify CONTENT_MULTISET index that rows were updated (old hashes captured before update, new hashes fetched).
	void RecordMultisetPreUpdate(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids);
	void CommitMultisetUpdatedRows(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids);

	//! Mark index as requiring full rebuild from table data (e.g., after ALTER TABLE DROP/TYPE/non-NULL ADD).
	void MarkNeedsFullRebuild();

	//! Resolve all pending dirty row_ids (or full rebuild) from `table` into `overlay` so the index is 100% up-to-date.
	void SyncPendingRows(DuckTableEntry &table, optional_ptr<ClientContext> context);
	void SyncPendingRowsWithTx(DuckTableEntry &table, DuckTransaction &tx);

	//! Build/replace the entire Prolly Tree directly from a full scan of `table` in O(N) sorted streaming time.
	void RebuildFromTable(DuckTableEntry &table, optional_ptr<ClientContext> context, bool flush_to_disk = false);
	void RebuildFromTableWithTx(DuckTableEntry &table, DuckTransaction &tx, bool flush_to_disk = false);

	//! Build an effective read-only snapshot (splicing any in-memory overlay onto a transient HybridProllyNodeStore)
	//! without modifying disk, ready for O(|Δ| log N) ProllyTree::Diff!
	struct EffectiveSnapshot {
		unique_ptr<HybridProllyNodeStore> transient_store;
		const IProllyNodeStore *store = nullptr;
		ProllyRootInfo root;
	};
	EffectiveSnapshot GetEffectiveSnapshot() const DUCKDB_EXCLUDES(lock);

	ProllyRootInfo GetBaseRoot() const DUCKDB_EXCLUDES(lock);
	const IProllyNodeStore &GetNodeStore() const;

	//! Collect all reachable disk blocks from this index (memoized via `visited_nodes`).
	void CollectReachableBlocks(unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
	                            unordered_set<block_id_t> &live_blocks) const DUCKDB_EXCLUDES(lock);

	//! Static GC helper for unbound IndexStorageInfo (avoids binding/serializing during VACUUM BRANCHES).
	static void CollectReachableBlocksFromStorageInfo(BlockManager &block_manager, const IndexStorageInfo &info,
	                                                  unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
	                                                  unordered_set<block_id_t> &live_blocks);

	//! Locate the primary/auto branch Prolly IndexEntry on a table (returns nullptr if none).
	static shared_ptr<IndexEntry> FindBranchProllyEntry(DataTable &dt);

	//! Ensure a local or frozen table has a branch-native GraftProllyIndex:
	//!  - Upgrades an existing ART PRIMARY KEY index to GraftProllyIndex (PK mode, same OID)
	//!  - Attaches a PK-mode Prolly index on `graft_pk` for frozen tables
	//!  - Attaches a CONTENT_MULTISET Prolly index for keyless tables
	static void EnsureTableHasProllyIndex(DuckTableEntry &table, optional_ptr<ClientContext> context,
	                                      bool force_rebuild = false);

	//! Flush pending dirty row hashes on all bound GraftProllyIndexes of a table before checkpointing.
	static void SyncTableProllyIndexes(DuckTableEntry &table, optional_ptr<ClientContext> context);

protected:
	unique_ptr<BoundIndex> CreateEmptyCopy(IndexConstraintType constraint_type) const override;
	ErrorData MergeCheckpointDelta(IndexDeltaType type, BoundIndex &delta_index) override;

private:
	ProllyMode mode = ProllyMode::PK;
	bool is_auto_managed = false;
	bool is_in_memory_only = false;
	ProllyRootInfo base_root;

	unique_ptr<DuckDBProllyBlockStore> disk_store;
	unique_ptr<InMemoryProllyNodeStore> mem_store;

	//! Layer 1 in-memory overlays (flushed into Layer 2 CoW Prolly Tree on SerializeToDisk).
	map<string, PkOverlayRecord> pk_overlay;
	map<string, MultisetOverlayRecord> multiset_overlay;

	//! Row IDs whose full-row content hash needs to be fetched via DataTable::Fetch before DIFF/CHECKPOINT.
	unordered_set<row_t> pending_hash_row_ids;
	unordered_set<row_t> pending_multiset_insert_row_ids;
	//! Old row_hashes captured right before in-place UPDATE on CONTENT_MULTISET tables.
	unordered_map<row_t, ProllyHash> multiset_pre_update_hashes;
	bool needs_full_rebuild = false;

	IProllyNodeStore &GetMutableNodeStore();
	bool LookupEffectiveLocked(const string &encoded_key, ProllyLeafEntry &out_entry) const;
	bool KeyExistsEffectiveLocked(const string &encoded_key, const IndexAppendInfo &info) const;
	bool KeyExistsInIndex(const string &encoded_key) const;

	vector<ProllyMutation> BuildSortedMutationsLocked() const;
	void FlushOverlayToStoreLocked(QueryContext context);
	void FetchAndHashRowsLocked(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids,
	                            bool is_multiset_insert);
	void BuildFromEntriesLocked(vector<ProllyLeafEntry> &entries, uint64_t schema_fp, bool flush_to_disk);
	string FormatKeyError(DataChunk &input, idx_t row_idx) const;
	string FormatConstraintErrorMessage(VerifyExistenceType verify_type, const string &key_str) const;
};

} // namespace duckdb
