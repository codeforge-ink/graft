#include "duckdb/branch/index/prolly_tree.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/index/fixed_size_buffer.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <cstring>

namespace duckdb {

//===--------------------------------------------------------------------===//
// InMemoryProllyNodeStore
//===--------------------------------------------------------------------===//
ProllyNodePtr InMemoryProllyNodeStore::WriteNode(const string &serialized_bytes) {
	lock_guard<mutex> guard(lock);
	block_id_t id = static_cast<block_id_t>(nodes.size());
	nodes.push_back(serialized_bytes);
	total_bytes += serialized_bytes.size();
	return ProllyNodePtr(id, 0, static_cast<uint32_t>(serialized_bytes.size()));
}

ProllyLeafNode InMemoryProllyNodeStore::ReadLeaf(const ProllyNodePtr &ptr) const {
	lock_guard<mutex> guard(lock);
	if (!ptr.IsValid() || static_cast<idx_t>(ptr.block_id) >= nodes.size()) {
		throw DataCorruptionException("Invalid in-memory Prolly leaf pointer %lld", ptr.block_id);
	}
	const auto &s = nodes[static_cast<idx_t>(ptr.block_id)];
	return ProllyNodeCodec::DeserializeLeaf(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
}

ProllyInternalNode InMemoryProllyNodeStore::ReadInternal(const ProllyNodePtr &ptr) const {
	lock_guard<mutex> guard(lock);
	if (!ptr.IsValid() || static_cast<idx_t>(ptr.block_id) >= nodes.size()) {
		throw DataCorruptionException("Invalid in-memory Prolly internal pointer %lld", ptr.block_id);
	}
	const auto &s = nodes[static_cast<idx_t>(ptr.block_id)];
	return ProllyNodeCodec::DeserializeInternal(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
}

ProllyNodeHeader InMemoryProllyNodeStore::ReadHeader(const ProllyNodePtr &ptr) const {
	lock_guard<mutex> guard(lock);
	if (!ptr.IsValid() || static_cast<idx_t>(ptr.block_id) >= nodes.size()) {
		throw DataCorruptionException("Invalid in-memory Prolly header pointer %lld", ptr.block_id);
	}
	const auto &s = nodes[static_cast<idx_t>(ptr.block_id)];
	return ProllyNodeCodec::ReadHeader(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
}

idx_t InMemoryProllyNodeStore::NodeCount() const {
	lock_guard<mutex> guard(lock);
	return nodes.size();
}

idx_t InMemoryProllyNodeStore::TotalBytes() const {
	lock_guard<mutex> guard(lock);
	return total_bytes;
}

void InMemoryProllyNodeStore::Clear() {
	lock_guard<mutex> guard(lock);
	nodes.clear();
	total_bytes = 0;
}

//===--------------------------------------------------------------------===//
// DuckDBProllyBlockStore
//===--------------------------------------------------------------------===//
DuckDBProllyBlockStore::DuckDBProllyBlockStore(BlockManager &block_manager_p) : block_manager(block_manager_p) {
}

DuckDBProllyBlockStore::~DuckDBProllyBlockStore() {
	if (active_pbm) {
		active_pbm->FlushPartialBlocks();
		active_pbm.reset();
	}
}

void DuckDBProllyBlockStore::BeginWriteSession(QueryContext context) {
	if (active_pbm) {
		active_pbm->FlushPartialBlocks();
		active_pbm.reset();
	}
	write_context = context;
	active_pbm = make_uniq<PartialBlockManager>(context, block_manager, PartialBlockType::FULL_CHECKPOINT);
}

void DuckDBProllyBlockStore::Flush() {
	if (active_pbm) {
		active_pbm->FlushPartialBlocks();
		active_pbm.reset();
	}
}

ProllyNodePtr DuckDBProllyBlockStore::WriteNode(const string &serialized_bytes) {
	auto block_size = block_manager.GetBlockSize();
	if (serialized_bytes.empty() || serialized_bytes.size() > block_size) {
		throw InvalidInputException("Prolly node size %llu exceeds DuckDB block size %llu", serialized_bytes.size(),
		                            block_size);
	}
	if (!active_pbm) {
		BeginWriteSession(QueryContext());
	}

	uint32_t alloc_size = NumericCast<uint32_t>(serialized_bytes.size());
	PartialBlockAllocation alloc = active_pbm->GetBlockAllocation(alloc_size);
	ProllyNodePtr result(alloc.state.block_id, alloc.state.offset, alloc_size);

	auto &buffer_manager = block_manager.buffer_manager;
	if (alloc.partial_block) {
		D_ASSERT(alloc.state.offset > 0);
		auto &p_block = alloc.partial_block->Cast<PartialBlockForIndex>();
		auto dst_handle = buffer_manager.Pin(p_block.block_handle);
		memcpy(dst_handle.GetDataMutable() + alloc.state.offset, serialized_bytes.data(), alloc_size);
	} else {
		D_ASSERT(alloc.state.offset == 0);
		auto new_buf = buffer_manager.Allocate(MemoryTag::ART_INDEX, &block_manager, false);
		auto block_handle = new_buf.GetBlockHandle();
		memcpy(new_buf.GetDataMutable(), serialized_bytes.data(), alloc_size);
		new_buf.Destroy();
		alloc.partial_block = make_uniq<PartialBlockForIndex>(alloc.state, block_manager, std::move(block_handle));
	}

	active_pbm->RegisterPartialBlock(std::move(alloc));
	return result;
}

template <class FN>
static auto ReadFromDuckDBBlock(BlockManager &block_manager, const ProllyNodePtr &ptr, FN &&fn) {
	if (!ptr.IsValid()) {
		throw DataCorruptionException("Invalid ProllyNodePtr (block_id=%lld, offset=%u, len=%u)", ptr.block_id,
		                              ptr.offset, ptr.byte_len);
	}
	auto block_size = block_manager.GetBlockSize();
	if (ptr.byte_len > block_size || ptr.offset > block_size - ptr.byte_len) {
		throw DataCorruptionException("Corrupted Prolly node slice: offset %u + len %u exceeds block size %llu",
		                              ptr.offset, ptr.byte_len, block_size);
	}
	auto block_handle = block_manager.RegisterBlock(ptr.block_id);
	auto pinned = block_manager.buffer_manager.Pin(block_handle);
	return fn(pinned.Ptr() + ptr.offset, ptr.byte_len);
}

ProllyLeafNode DuckDBProllyBlockStore::ReadLeaf(const ProllyNodePtr &ptr) const {
	return ReadFromDuckDBBlock(block_manager, ptr, [](const_data_ptr_t data, idx_t len) {
		return ProllyNodeCodec::DeserializeLeaf(data, len);
	});
}

ProllyInternalNode DuckDBProllyBlockStore::ReadInternal(const ProllyNodePtr &ptr) const {
	return ReadFromDuckDBBlock(block_manager, ptr, [](const_data_ptr_t data, idx_t len) {
		return ProllyNodeCodec::DeserializeInternal(data, len);
	});
}

ProllyNodeHeader DuckDBProllyBlockStore::ReadHeader(const ProllyNodePtr &ptr) const {
	return ReadFromDuckDBBlock(block_manager, ptr,
	                           [](const_data_ptr_t data, idx_t len) { return ProllyNodeCodec::ReadHeader(data, len); });
}

//===--------------------------------------------------------------------===//
// Multi-Level Streaming Prolly Chunker (shared by BuildFromSorted & ApplySortedMutations)
//===--------------------------------------------------------------------===//
namespace {

class ProllyStreamBuilder {
public:
	ProllyStreamBuilder(IProllyNodeStore &store_p, ProllyMode mode_p) : store(store_p), mode(mode_p) {
	}

	void PushLeafEntry(ProllyLeafEntry entry) {
		leaf_logical_bytes += ProllyChunker::EstimateLeafEntryBytes(entry);
		string last_key = entry.key;
		pending_leaf.push_back(std::move(entry));
		if (ProllyChunker::ShouldSplit(last_key, 0, pending_leaf.size(), leaf_logical_bytes)) {
			FlushLeaf();
		}
	}

	void PushInternalEntry(uint8_t level, ProllyInternalEntry entry) {
		D_ASSERT(level >= 1);
		EnsureInternalLevel(level);
		auto &lvl = internal_levels[level - 1];
		lvl.logical_bytes += ProllyChunker::EstimateInternalEntryBytes(entry);
		string last_key = entry.max_key;
		lvl.entries.push_back(std::move(entry));
		if (ProllyChunker::ShouldSplit(last_key, level, lvl.entries.size(), lvl.logical_bytes)) {
			FlushInternalLevel(level);
		}
	}

	bool IsLevelEmpty(uint8_t level) const {
		if (level == 0) {
			return pending_leaf.empty();
		}
		if (level - 1 >= internal_levels.size()) {
			return true;
		}
		return internal_levels[level - 1].entries.empty();
	}

	bool AreLevelsEmptyBelow(uint8_t level) const {
		for (uint8_t l = 0; l < level; l++) {
			if (!IsLevelEmpty(l)) {
				return false;
			}
		}
		return true;
	}

	ProllyRootInfo Finish(uint64_t schema_fingerprint) {
		if (!pending_leaf.empty()) {
			FlushLeaf();
		}
		if (internal_levels.empty()) {
			ProllyRootInfo empty_root;
			empty_root.mode = mode;
			empty_root.schema_fingerprint = schema_fingerprint;
			return empty_root;
		}

		// Flush all levels bottom-up until the highest non-empty level has exactly 1 entry (the root).
		for (idx_t idx = 0; idx < internal_levels.size(); idx++) {
			uint8_t level = static_cast<uint8_t>(idx + 1);
			auto &lvl = internal_levels[idx];
			if (lvl.entries.empty()) {
				continue;
			}
			// If this is the highest populated level and has exactly 1 entry, that entry IS the root!
			bool is_highest = true;
			for (idx_t j = idx + 1; j < internal_levels.size(); j++) {
				if (!internal_levels[j].entries.empty()) {
					is_highest = false;
					break;
				}
			}
			if (is_highest && lvl.entries.size() == 1) {
				const auto &root_entry = lvl.entries[0];
				ProllyRootInfo root;
				root.root_ptr = root_entry.child_ptr;
				root.root_merkle_hash = root_entry.child_merkle_hash;
				root.row_count = root_entry.child_row_count;
				root.root_level = static_cast<uint8_t>(level - 1);
				root.mode = mode;
				root.schema_fingerprint = schema_fingerprint;
				store.Flush();
				return root;
			}
			FlushInternalLevel(level);
		}

		throw InternalException("ProllyStreamBuilder::Finish ended without producing a single root");
	}

private:
	struct InternalLevelBuf {
		vector<ProllyInternalEntry> entries;
		idx_t logical_bytes = 0;
	};

	void EnsureInternalLevel(uint8_t level) {
		while (internal_levels.size() < level) {
			internal_levels.emplace_back();
		}
	}

	void FlushLeaf() {
		if (pending_leaf.empty()) {
			return;
		}
		ProllyHash hash;
		uint64_t row_count = 0;
		string bytes = ProllyNodeCodec::SerializeLeaf(pending_leaf, mode, hash, row_count);
		ProllyNodePtr ptr = store.WriteNode(bytes);

		ProllyInternalEntry parent_entry;
		parent_entry.max_key = pending_leaf.back().key;
		parent_entry.child_ptr = ptr;
		parent_entry.child_merkle_hash = hash;
		parent_entry.child_row_count = row_count;

		pending_leaf.clear();
		leaf_logical_bytes = 0;
		PushInternalEntry(1, std::move(parent_entry));
	}

	void FlushInternalLevel(uint8_t level) {
		auto &lvl = internal_levels[level - 1];
		if (lvl.entries.empty()) {
			return;
		}
		ProllyHash hash;
		uint64_t row_count = 0;
		string bytes = ProllyNodeCodec::SerializeInternal(level, mode, lvl.entries, hash, row_count);
		ProllyNodePtr ptr = store.WriteNode(bytes);

		ProllyInternalEntry parent_entry;
		parent_entry.max_key = lvl.entries.back().max_key;
		parent_entry.child_ptr = ptr;
		parent_entry.child_merkle_hash = hash;
		parent_entry.child_row_count = row_count;

		lvl.entries.clear();
		lvl.logical_bytes = 0;
		PushInternalEntry(static_cast<uint8_t>(level + 1), std::move(parent_entry));
	}

	IProllyNodeStore &store;
	ProllyMode mode;
	vector<ProllyLeafEntry> pending_leaf;
	idx_t leaf_logical_bytes = 0;
	vector<InternalLevelBuf> internal_levels;
};

//! Lazy-descending cursor over an immutable Prolly Tree.
//! Maintains a stack of frames where frame[0] is the synthetic root wrapper (level = root_level + 1)
//! and each subsequent frame descends one level down toward level 0 (leaf).
class LazyProllyCursor {
public:
	struct Frame {
		uint8_t level = 0; // 0 = leaf, >= 1 = internal (root wrapper = root_level + 1)
		idx_t idx = 0;
		ProllyLeafNode leaf;
		ProllyInternalNode internal;
		ProllyNodePtr node_ptr;
		ProllyHash node_hash;
	};

	LazyProllyCursor(const IProllyNodeStore &store_p, const ProllyRootInfo &root_p,
	                 ProllyTree::DiffStats *stats_p = nullptr)
	    : store(store_p), stats(stats_p) {
		if (root_p.IsEmpty()) {
			return;
		}
		// Wrap root in a 1-entry synthetic internal frame at level (root_level + 1).
		Frame wrapper;
		wrapper.level = static_cast<uint8_t>(root_p.root_level + 1);
		wrapper.idx = 0;
		ProllyInternalEntry root_entry;
		root_entry.child_ptr = root_p.root_ptr;
		root_entry.child_merkle_hash = root_p.root_merkle_hash;
		root_entry.child_row_count = root_p.row_count;
		wrapper.internal.level = wrapper.level;
		wrapper.internal.mode = root_p.mode;
		wrapper.internal.entries.push_back(std::move(root_entry));
		stack.push_back(std::move(wrapper));
	}

	bool AtEnd() const {
		return stack.empty();
	}

	uint8_t CurrentLevel() const {
		D_ASSERT(!stack.empty());
		return stack.back().level;
	}

	//! Child level represented by CurrentInternalEntry() (valid when CurrentLevel() >= 1).
	uint8_t ChildLevel() const {
		D_ASSERT(!stack.empty() && stack.back().level >= 1);
		return static_cast<uint8_t>(stack.back().level - 1);
	}

	bool IsAtLeaf() const {
		return !stack.empty() && stack.back().level == 0;
	}

	const ProllyInternalEntry &CurrentInternalEntry() const {
		D_ASSERT(!stack.empty() && stack.back().level >= 1);
		return stack.back().internal.entries[stack.back().idx];
	}

	const ProllyLeafEntry &CurrentLeafEntry() const {
		D_ASSERT(IsAtLeaf());
		return stack.back().leaf.entries[stack.back().idx];
	}

	const Frame &TopFrame() const {
		D_ASSERT(!stack.empty());
		return stack.back();
	}

	//! Descend one level into the current internal entry.
	void DescendOne() {
		D_ASSERT(!stack.empty() && stack.back().level >= 1);
		const auto &child_entry = CurrentInternalEntry();
		uint8_t child_level = ChildLevel();
		Frame child;
		child.level = child_level;
		child.idx = 0;
		child.node_ptr = child_entry.child_ptr;
		child.node_hash = child_entry.child_merkle_hash;
		if (stats) {
			stats->nodes_read++;
		}
		if (child_level == 0) {
			child.leaf = store.ReadLeaf(child_entry.child_ptr);
		} else {
			child.internal = store.ReadInternal(child_entry.child_ptr);
		}
		stack.push_back(std::move(child));
	}

	void DescendToLeaf() {
		while (!stack.empty() && stack.back().level > 0) {
			DescendOne();
		}
	}

	//! Advance by 1 entry at the current top frame, popping exhausted frames back up the tree.
	void AdvanceCurrent() {
		while (!stack.empty()) {
			auto &f = stack.back();
			f.idx++;
			idx_t count = (f.level == 0) ? f.leaf.entries.size() : f.internal.entries.size();
			if (f.idx < count) {
				return;
			}
			stack.pop_back();
		}
	}

	//! Pop stack back up to a specific frame index (used after TrySkipMatchingAncestor confirms a match).
	void PopToFrameIndex(idx_t frame_idx) {
		D_ASSERT(frame_idx < stack.size());
		stack.resize(frame_idx + 1);
	}

	const vector<Frame> &GetStack() const {
		return stack;
	}

	//! True if every frame on the stack is at its last entry (i.e., the rightmost EOF-flushed spine).
	bool IsOnRightmostSpine() const {
		for (const auto &f : stack) {
			idx_t count = (f.level == 0) ? f.leaf.entries.size() : f.internal.entries.size();
			if (f.idx + 1 < count) {
				return false;
			}
		}
		return true;
	}

private:
	const IProllyNodeStore &store;
	ProllyTree::DiffStats *stats;
	vector<Frame> stack;
};

//! Peek upward through zero-aligned frames of both cursors without mutating them.
//! If both cursors sit at the start of an identical subtree (same ptr or merkle_hash),
//! pop both to the highest matching level and advance past the entire subtree in O(1).
static bool TrySkipMatchingSubtree(LazyProllyCursor &cur_a, LazyProllyCursor &cur_b, bool same_store,
                                   ProllyTree::DiffStats *stats) {
	const auto &sa = cur_a.GetStack();
	const auto &sb = cur_b.GetStack();
	if (sa.empty() || sb.empty()) {
		return false;
	}

	// Find the lowest frame index (highest level in tree) in each stack that has all frames below it at idx == 0.
	idx_t min_aligned_a = sa.size() - 1;
	while (min_aligned_a > 0 && sa[min_aligned_a].idx == 0) {
		min_aligned_a--;
	}
	idx_t min_aligned_b = sb.size() - 1;
	while (min_aligned_b > 0 && sb[min_aligned_b].idx == 0) {
		min_aligned_b--;
	}

	// Search from highest tree level down to level 1 (internal entries representing whole child subtrees).
	for (idx_t ia = min_aligned_a; ia < sa.size(); ia++) {
		if (sa[ia].level == 0) {
			continue;
		}
		uint8_t child_lvl = static_cast<uint8_t>(sa[ia].level - 1);
		for (idx_t ib = min_aligned_b; ib < sb.size(); ib++) {
			if (sb[ib].level == 0) {
				continue;
			}
			if (static_cast<uint8_t>(sb[ib].level - 1) != child_lvl) {
				continue;
			}
			const auto &ea = sa[ia].internal.entries[sa[ia].idx];
			const auto &eb = sb[ib].internal.entries[sb[ib].idx];
			if ((same_store && ea.child_ptr == eb.child_ptr) || ea.child_merkle_hash == eb.child_merkle_hash) {
				if (stats) {
					stats->subtrees_skipped++;
				}
				cur_a.PopToFrameIndex(ia);
				cur_b.PopToFrameIndex(ib);
				cur_a.AdvanceCurrent();
				cur_b.AdvanceCurrent();
				return true;
			}
		}
	}
	return false;
}

static void EmitAddedEntry(const ProllyLeafEntry &e, ProllyMode mode, vector<ProllyDiffItem> &out) {
	ProllyDiffItem item;
	item.kind = ProllyDiffKind::ADDED;
	item.key = e.key;
	item.to_row_id = e.row_id;
	item.count = (mode == ProllyMode::CONTENT_MULTISET) ? e.multiplicity : 1;
	out.push_back(std::move(item));
}

static void EmitDeletedEntry(const ProllyLeafEntry &e, ProllyMode mode, vector<ProllyDiffItem> &out) {
	ProllyDiffItem item;
	item.kind = ProllyDiffKind::DELETED;
	item.key = e.key;
	item.from_row_id = e.row_id;
	item.count = (mode == ProllyMode::CONTENT_MULTISET) ? e.multiplicity : 1;
	out.push_back(std::move(item));
}

} // namespace

//===--------------------------------------------------------------------===//
// ProllyTree::BuildFromSorted
//===--------------------------------------------------------------------===//
ProllyRootInfo ProllyTree::BuildFromSorted(IProllyNodeStore &store, ProllyMode mode,
                                           const vector<ProllyLeafEntry> &sorted_entries, uint64_t schema_fingerprint) {
	if (sorted_entries.empty()) {
		ProllyRootInfo empty_root;
		empty_root.mode = mode;
		empty_root.schema_fingerprint = schema_fingerprint;
		return empty_root;
	}
	ProllyStreamBuilder builder(store, mode);
	for (const auto &e : sorted_entries) {
		builder.PushLeafEntry(e);
	}
	return builder.Finish(schema_fingerprint);
}

//===--------------------------------------------------------------------===//
// ProllyTree::ApplySortedMutations (History-Independent O(|M| log N) CoW Splice)
//===--------------------------------------------------------------------===//
ProllyRootInfo ProllyTree::ApplySortedMutations(IProllyNodeStore &store, const ProllyRootInfo &old_root,
                                                ProllyMode mode, const vector<ProllyMutation> &sorted_mutations,
                                                uint64_t schema_fingerprint) {
	if (sorted_mutations.empty()) {
		ProllyRootInfo copy = old_root;
		copy.schema_fingerprint = schema_fingerprint;
		return copy;
	}
	if (old_root.IsEmpty()) {
		ProllyStreamBuilder builder(store, mode);
		for (const auto &m : sorted_mutations) {
			if (m.op == ProllyMutationOp::UPSERT) {
				builder.PushLeafEntry(m.entry);
			}
		}
		return builder.Finish(schema_fingerprint);
	}

	ProllyStreamBuilder builder(store, mode);
	LazyProllyCursor cursor(store, old_root);
	// Descend past the synthetic wrapper so real nodes (which carry max_key) are on the stack.
	if (!cursor.AtEnd()) {
		cursor.DescendOne();
	}

	idx_t mut_idx = 0;
	while (mut_idx < sorted_mutations.size() || !cursor.AtEnd()) {
		// Fast-copy untouched subtrees whenever lower builder levels are cleanly synced at a chunk boundary.
		// Never fast-copy an EOF-flushed rightmost spine while trailing mutations remain after it.
		if (!cursor.AtEnd() && cursor.CurrentLevel() >= 1) {
			uint8_t cur_level = cursor.CurrentLevel();
			if (builder.AreLevelsEmptyBelow(cur_level)) {
				const auto &entry = cursor.CurrentInternalEntry();
				bool no_more_muts = (mut_idx >= sorted_mutations.size());
				bool can_fast_copy = no_more_muts || (!cursor.IsOnRightmostSpine() &&
				                                      entry.max_key < sorted_mutations[mut_idx].entry.key);
				if (can_fast_copy) {
					builder.PushInternalEntry(cur_level, entry);
					cursor.AdvanceCurrent();
					continue;
				}
			}
			// Either a mutation falls inside/after this subtree, or a lower builder chunk needs syncing.
			cursor.DescendOne();
			continue;
		}

		// Now either cursor is at a leaf (level == 0) or cursor.AtEnd().
		if (cursor.AtEnd()) {
			const auto &m = sorted_mutations[mut_idx++];
			if (m.op == ProllyMutationOp::UPSERT) {
				builder.PushLeafEntry(m.entry);
			}
			continue;
		}

		// Cursor is at level 0 (leaf).
		const auto &old_entry = cursor.CurrentLeafEntry();
		if (mut_idx < sorted_mutations.size()) {
			const auto &mut = sorted_mutations[mut_idx];
			if (mut.entry.key < old_entry.key) {
				if (mut.op == ProllyMutationOp::UPSERT) {
					builder.PushLeafEntry(mut.entry);
				}
				mut_idx++;
				continue;
			}
			if (mut.entry.key == old_entry.key) {
				if (mut.op == ProllyMutationOp::UPSERT) {
					builder.PushLeafEntry(mut.entry);
				}
				mut_idx++;
				cursor.AdvanceCurrent();
				continue;
			}
		}

		// old_entry.key < next_mut.key (or no mutations left): stream old entry through chunker until resynced!
		builder.PushLeafEntry(old_entry);
		cursor.AdvanceCurrent();
	}

	return builder.Finish(schema_fingerprint);
}

//===--------------------------------------------------------------------===//
// ProllyTree::Lookup / RangeScan / FullScan
//===--------------------------------------------------------------------===//
bool ProllyTree::Lookup(const IProllyNodeStore &store, const ProllyRootInfo &root, const string &encoded_key,
                        ProllyLeafEntry &out_entry) {
	if (root.IsEmpty()) {
		return false;
	}
	ProllyNodePtr cur_ptr = root.root_ptr;
	uint8_t cur_level = root.root_level;
	while (cur_level > 0) {
		auto internal = store.ReadInternal(cur_ptr);
		idx_t idx = internal.LowerBound(encoded_key);
		if (idx >= internal.entries.size()) {
			return false;
		}
		cur_ptr = internal.entries[idx].child_ptr;
		cur_level--;
	}
	auto leaf = store.ReadLeaf(cur_ptr);
	idx_t idx = leaf.LowerBound(encoded_key);
	if (idx < leaf.entries.size() && leaf.entries[idx].key == encoded_key) {
		out_entry = std::move(leaf.entries[idx]);
		return true;
	}
	return false;
}

static bool RangeScanNode(const IProllyNodeStore &store, const ProllyNodePtr &ptr, uint8_t level,
                          const string &lower_bound, bool lower_inclusive, const string &upper_bound,
                          bool upper_inclusive, const std::function<bool(const ProllyLeafEntry &)> &callback) {
	if (level == 0) {
		auto leaf = store.ReadLeaf(ptr);
		idx_t start = lower_bound.empty() ? 0 : leaf.LowerBound(lower_bound);
		for (idx_t i = start; i < leaf.entries.size(); i++) {
			const auto &e = leaf.entries[i];
			if (!lower_bound.empty() && !lower_inclusive && e.key == lower_bound) {
				continue;
			}
			if (!upper_bound.empty()) {
				if (upper_inclusive ? (e.key > upper_bound) : (e.key >= upper_bound)) {
					return false;
				}
			}
			if (!callback(e)) {
				return false;
			}
		}
		return true;
	}

	auto internal = store.ReadInternal(ptr);
	idx_t start = lower_bound.empty() ? 0 : internal.LowerBound(lower_bound);
	for (idx_t i = start; i < internal.entries.size(); i++) {
		const auto &child = internal.entries[i];
		if (!RangeScanNode(store, child.child_ptr, static_cast<uint8_t>(level - 1), lower_bound, lower_inclusive,
		                   upper_bound, upper_inclusive, callback)) {
			return false;
		}
		if (!upper_bound.empty() && child.max_key >= upper_bound) {
			return false;
		}
	}
	return true;
}

void ProllyTree::RangeScan(const IProllyNodeStore &store, const ProllyRootInfo &root, const string &lower_bound,
                           bool lower_inclusive, const string &upper_bound, bool upper_inclusive,
                           const std::function<bool(const ProllyLeafEntry &)> &callback) {
	if (root.IsEmpty()) {
		return;
	}
	RangeScanNode(store, root.root_ptr, root.root_level, lower_bound, lower_inclusive, upper_bound, upper_inclusive,
	              callback);
}

void ProllyTree::FullScan(const IProllyNodeStore &store, const ProllyRootInfo &root,
                          const std::function<bool(const ProllyLeafEntry &)> &callback) {
	RangeScan(store, root, "", true, "", true, callback);
}

//===--------------------------------------------------------------------===//
// ProllyTree::Diff (O(|Δ| log N) Parallel Cursor Diff with Subtree Pruning)
//===--------------------------------------------------------------------===//
vector<ProllyDiffItem> ProllyTree::Diff(const IProllyNodeStore &store_a, const ProllyRootInfo &root_a,
                                        const IProllyNodeStore &store_b, const ProllyRootInfo &root_b,
                                        DiffStats *stats) {
	vector<ProllyDiffItem> diffs;
	ProllyMode mode = root_a.IsEmpty() ? root_b.mode : root_a.mode;
	bool same_store = (store_a.StoreIdentity() == store_b.StoreIdentity());

	// O(1) whole-tree short-circuit.
	if (root_a.IsEmpty() && root_b.IsEmpty()) {
		return diffs;
	}
	if (!root_a.IsEmpty() && !root_b.IsEmpty()) {
		if ((same_store && root_a.root_ptr == root_b.root_ptr) || root_a.root_merkle_hash == root_b.root_merkle_hash) {
			if (stats) {
				stats->subtrees_skipped++;
			}
			return diffs;
		}
	}

	LazyProllyCursor cur_a(store_a, root_a, stats);
	LazyProllyCursor cur_b(store_b, root_b, stats);

	while (!cur_a.AtEnd() || !cur_b.AtEnd()) {
		if (cur_a.AtEnd()) {
			cur_b.DescendToLeaf();
			EmitAddedEntry(cur_b.CurrentLeafEntry(), mode, diffs);
			cur_b.AdvanceCurrent();
			continue;
		}
		if (cur_b.AtEnd()) {
			cur_a.DescendToLeaf();
			EmitDeletedEntry(cur_a.CurrentLeafEntry(), mode, diffs);
			cur_a.AdvanceCurrent();
			continue;
		}

		// Peek-first O(1) skip across any zero-aligned ancestor level with matching ptr or Merkle hash.
		if (TrySkipMatchingSubtree(cur_a, cur_b, same_store, stats)) {
			continue;
		}

		// Descend whichever cursor is higher (or both if equal and > 0).
		if (cur_a.CurrentLevel() >= 1 && cur_b.CurrentLevel() >= 1) {
			if (cur_a.ChildLevel() > cur_b.ChildLevel()) {
				cur_a.DescendOne();
			} else if (cur_b.ChildLevel() > cur_a.ChildLevel()) {
				cur_b.DescendOne();
			} else {
				cur_a.DescendOne();
				cur_b.DescendOne();
			}
			continue;
		}
		if (cur_a.CurrentLevel() >= 1) {
			cur_a.DescendOne();
			continue;
		}
		if (cur_b.CurrentLevel() >= 1) {
			cur_b.DescendOne();
			continue;
		}

		// Both cursors are at level 0 (leaf): compare leaf entries in sorted order.
		const auto &ea = cur_a.CurrentLeafEntry();
		const auto &eb = cur_b.CurrentLeafEntry();
		if (ea.key < eb.key) {
			EmitDeletedEntry(ea, mode, diffs);
			cur_a.AdvanceCurrent();
		} else if (eb.key < ea.key) {
			EmitAddedEntry(eb, mode, diffs);
			cur_b.AdvanceCurrent();
		} else {
			if (!ea.LogicalEquals(eb, mode)) {
				if (mode == ProllyMode::CONTENT_MULTISET) {
					if (eb.multiplicity > ea.multiplicity) {
						ProllyDiffItem item;
						item.kind = ProllyDiffKind::ADDED;
						item.key = eb.key;
						item.to_row_id = eb.row_id;
						item.count = eb.multiplicity - ea.multiplicity;
						diffs.push_back(std::move(item));
					} else if (ea.multiplicity > eb.multiplicity) {
						ProllyDiffItem item;
						item.kind = ProllyDiffKind::DELETED;
						item.key = ea.key;
						item.from_row_id = ea.row_id;
						item.count = ea.multiplicity - eb.multiplicity;
						diffs.push_back(std::move(item));
					}
				} else {
					ProllyDiffItem item;
					item.kind = ProllyDiffKind::MODIFIED;
					item.key = ea.key;
					item.from_row_id = ea.row_id;
					item.to_row_id = eb.row_id;
					item.count = 1;
					diffs.push_back(std::move(item));
				}
			}
			cur_a.AdvanceCurrent();
			cur_b.AdvanceCurrent();
		}
	}

	return diffs;
}

//===--------------------------------------------------------------------===//
// GC Reachability Collection (Memoized Across Commits)
//===--------------------------------------------------------------------===//
static void CollectReachableNode(const IProllyNodeStore &store, const ProllyNodePtr &ptr, uint8_t level,
                                 unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
                                 unordered_set<block_id_t> &live_blocks) {
	if (!ptr.IsValid()) {
		return;
	}
	if (!visited_nodes.insert(ptr).second) {
		// Subtree already traversed by an earlier commit! O(1) skip.
		return;
	}
	live_blocks.insert(ptr.block_id);
	if (level == 0) {
		return;
	}
	auto internal = store.ReadInternal(ptr);
	for (const auto &child : internal.entries) {
		CollectReachableNode(store, child.child_ptr, static_cast<uint8_t>(level - 1), visited_nodes, live_blocks);
	}
}

void ProllyTree::CollectReachableBlocks(const IProllyNodeStore &store, const ProllyRootInfo &root,
                                        unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
                                        unordered_set<block_id_t> &live_blocks) {
	if (root.IsEmpty()) {
		return;
	}
	CollectReachableNode(store, root.root_ptr, root.root_level, visited_nodes, live_blocks);
}

static void CollectAllBlocksNode(const IProllyNodeStore &store, const ProllyNodePtr &ptr, uint8_t level,
                                 vector<block_id_t> &out_block_ids) {
	if (!ptr.IsValid()) {
		return;
	}
	out_block_ids.push_back(ptr.block_id);
	if (level == 0) {
		return;
	}
	auto internal = store.ReadInternal(ptr);
	for (const auto &child : internal.entries) {
		CollectAllBlocksNode(store, child.child_ptr, static_cast<uint8_t>(level - 1), out_block_ids);
	}
}

void ProllyTree::CollectAllTreeNodeBlocks(const IProllyNodeStore &store, const ProllyRootInfo &root,
                                          vector<block_id_t> &out_block_ids) {
	if (root.IsEmpty()) {
		return;
	}
	CollectAllBlocksNode(store, root.root_ptr, root.root_level, out_block_ids);
}

} // namespace duckdb
