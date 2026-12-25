//===----------------------------------------------------------------------===//
//                         Graft (DuckDB Branching Engine)
//
// duckdb/branch/index/prolly_tree.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/index/prolly_node.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/query_context.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/partial_block_manager.hpp"

#include <functional>

namespace duckdb {

//! Abstract storage backend for immutable Prolly Tree nodes.
class IProllyNodeStore {
public:
	virtual ~IProllyNodeStore() = default;

	virtual ProllyNodePtr WriteNode(const string &serialized_bytes) = 0;
	virtual ProllyLeafNode ReadLeaf(const ProllyNodePtr &ptr) const = 0;
	virtual ProllyInternalNode ReadInternal(const ProllyNodePtr &ptr) const = 0;
	virtual ProllyNodeHeader ReadHeader(const ProllyNodePtr &ptr) const = 0;
	virtual void Flush() {
	}
	//! Unique identity for pointer-equality short-circuiting across two stores.
	virtual const void *StoreIdentity() const = 0;
};

//! In-memory node store for :memory: databases, transient WAL/delta trees, and unit tests.
class InMemoryProllyNodeStore : public IProllyNodeStore {
public:
	ProllyNodePtr WriteNode(const string &serialized_bytes) override;
	ProllyLeafNode ReadLeaf(const ProllyNodePtr &ptr) const override;
	ProllyInternalNode ReadInternal(const ProllyNodePtr &ptr) const override;
	ProllyNodeHeader ReadHeader(const ProllyNodePtr &ptr) const override;
	const void *StoreIdentity() const override {
		return this;
	}

	idx_t NodeCount() const;
	idx_t TotalBytes() const;
	void Clear();

private:
	mutable mutex lock;
	vector<string> nodes;
	idx_t total_bytes = 0;
};

//! Persistent node store backed by DuckDB's SingleFileBlockManager + PartialBlockManager.
//! Packs immutable ~4KB Prolly nodes contiguously into 256KB blocks with zero in-place mutation.
class DuckDBProllyBlockStore : public IProllyNodeStore {
public:
	explicit DuckDBProllyBlockStore(BlockManager &block_manager_p);
	~DuckDBProllyBlockStore() override;

	//! Start a batched write session (e.g. during CHECKPOINT / SerializeToDisk).
	void BeginWriteSession(QueryContext context);
	void Flush() override;

	ProllyNodePtr WriteNode(const string &serialized_bytes) override;
	ProllyLeafNode ReadLeaf(const ProllyNodePtr &ptr) const override;
	ProllyInternalNode ReadInternal(const ProllyNodePtr &ptr) const override;
	ProllyNodeHeader ReadHeader(const ProllyNodePtr &ptr) const override;
	const void *StoreIdentity() const override {
		return &block_manager;
	}

	BlockManager &GetBlockManager() const {
		return block_manager;
	}

private:
	BlockManager &block_manager;
	unique_ptr<PartialBlockManager> active_pbm;
	QueryContext write_context;
};

//! Operations on immutable Prolly Trees: Build, CoW Splice, Point/Range Query, Diff, and GC.
class ProllyTree {
public:
	//! Linear O(N) bottom-up build from strictly sorted, deduplicated entries.
	static ProllyRootInfo BuildFromSorted(IProllyNodeStore &store, ProllyMode mode,
	                                      const vector<ProllyLeafEntry> &sorted_entries,
	                                      uint64_t schema_fingerprint = 0);

	//! History-independent O(|M| log N) Copy-on-Write batch splice of sorted mutations.
	//! Produces the bit-for-bit identical Merkle tree as rebuilding from scratch.
	static ProllyRootInfo ApplySortedMutations(IProllyNodeStore &store, const ProllyRootInfo &old_root, ProllyMode mode,
	                                           const vector<ProllyMutation> &sorted_mutations,
	                                           uint64_t schema_fingerprint = 0);

	//! Point lookup by encoded key. Returns true and populates `out_entry` if found.
	static bool Lookup(const IProllyNodeStore &store, const ProllyRootInfo &root, const string &encoded_key,
	                   ProllyLeafEntry &out_entry);

	//! Ordered range scan over [lower_bound, upper_bound] (empty string = unbounded).
	//! Callback returns false to stop early.
	static void RangeScan(const IProllyNodeStore &store, const ProllyRootInfo &root, const string &lower_bound,
	                      bool lower_inclusive, const string &upper_bound, bool upper_inclusive,
	                      const std::function<bool(const ProllyLeafEntry &)> &callback);

	//! Full ordered scan of all leaf entries.
	static void FullScan(const IProllyNodeStore &store, const ProllyRootInfo &root,
	                     const std::function<bool(const ProllyLeafEntry &)> &callback);

	//! O(|Δ| log N) 2-way diff between two Prolly Tree snapshots (skips matching ptrs & Merkle hashes).
	//! Optionally tracks diagnostics counters (nodes_read, subtrees_skipped) for observability/tests.
	struct DiffStats {
		idx_t nodes_read = 0;
		idx_t subtrees_skipped = 0;
	};
	static vector<ProllyDiffItem> Diff(const IProllyNodeStore &store_a, const ProllyRootInfo &root_a,
	                                   const IProllyNodeStore &store_b, const ProllyRootInfo &root_b,
	                                   DiffStats *stats = nullptr);

	//! Collect all reachable disk block IDs for Mark-and-Sweep GC (VACUUM BRANCHES).
	//! Shares `visited_nodes` across commits so unchanged subtrees are skipped in O(1).
	static void CollectReachableBlocks(const IProllyNodeStore &store, const ProllyRootInfo &root,
	                                   unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
	                                   unordered_set<block_id_t> &live_blocks);

	//! Walk all nodes of a single tree (e.g. for non-CoW block reclamation on DROP TABLE).
	static void CollectAllTreeNodeBlocks(const IProllyNodeStore &store, const ProllyRootInfo &root,
	                                     vector<block_id_t> &out_block_ids);
};

} // namespace duckdb
