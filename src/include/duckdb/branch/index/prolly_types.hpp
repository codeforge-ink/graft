//===----------------------------------------------------------------------===//
//                         Graft (DuckDB Branching Engine)
//
// duckdb/branch/index/prolly_types.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/block.hpp"
#include "duckdb/storage/storage_info.hpp"

#include <cstring>

namespace duckdb {

//! 128-bit collision-resistant digest (SipHash-2-4-128) for Prolly Tree rows and Merkle nodes.
struct ProllyHash {
	uint64_t lo = 0;
	uint64_t hi = 0;

	ProllyHash() = default;
	ProllyHash(uint64_t lo_p, uint64_t hi_p) : lo(lo_p), hi(hi_p) {
	}

	bool operator==(const ProllyHash &other) const {
		return lo == other.lo && hi == other.hi;
	}
	bool operator!=(const ProllyHash &other) const {
		return !(*this == other);
	}
	bool operator<(const ProllyHash &other) const {
		if (hi != other.hi) {
			return hi < other.hi;
		}
		return lo < other.lo;
	}
	bool IsZero() const {
		return lo == 0 && hi == 0;
	}

	//! Encode as 16-byte big-endian order-preserving key (used in CONTENT_MULTISET mode).
	string ToKeyBytes() const;
	static ProllyHash FromKeyBytes(const string &bytes);
	string ToHex() const;
};

//! Immutable disk address of a serialized Prolly Tree node inside SingleFileBlockManager.
struct ProllyNodePtr {
	block_id_t block_id = INVALID_BLOCK;
	uint32_t offset = 0;
	uint32_t byte_len = 0;

	ProllyNodePtr() = default;
	ProllyNodePtr(block_id_t bid, uint32_t off, uint32_t len) : block_id(bid), offset(off), byte_len(len) {
	}

	bool IsValid() const {
		return block_id != INVALID_BLOCK && byte_len > 0;
	}
	bool operator==(const ProllyNodePtr &other) const {
		return block_id == other.block_id && offset == other.offset && byte_len == other.byte_len;
	}
	bool operator!=(const ProllyNodePtr &other) const {
		return !(*this == other);
	}
};

struct ProllyNodePtrHash {
	size_t operator()(const ProllyNodePtr &p) const {
		uint64_t h = static_cast<uint64_t>(p.block_id) * 0x9E3779B97F4A7C15ULL;
		h ^= (static_cast<uint64_t>(p.offset) << 32) | static_cast<uint64_t>(p.byte_len);
		h ^= h >> 30;
		h *= 0xBF58476D1CE4E5B9ULL;
		h ^= h >> 27;
		return static_cast<size_t>(h);
	}
};

enum class ProllyMode : uint8_t {
	//! Ordered by canonical encoded primary key / indexed columns; leaf carries (row_hash, row_id).
	PK = 0,
	//! Keyless table mode: ordered by 16-byte row_hash; leaf carries (multiplicity, row_id(s)).
	CONTENT_MULTISET = 1
};

//! Leaf entry in a Prolly Tree.
//! CRITICAL INVARIANT: merkle_hash hashes ONLY logical identity (key + row_hash/multiplicity),
//! NEVER physical row_id(s).
struct ProllyLeafEntry {
	string key;
	//! In PK mode: 128-bit content hash of the full row.
	//! In CONTENT_MULTISET mode: equals ProllyHash::FromKeyBytes(key).
	ProllyHash row_hash;
	//! Primary physical DuckDB row_id for O(1) DataTable::Fetch.
	row_t row_id = 0;
	//! In PK mode: always 1 (or count of duplicate row_ids for non-unique secondary indexes).
	//! In CONTENT_MULTISET mode: number of live identical rows with this row_hash.
	uint32_t multiplicity = 1;
	//! Extra physical row_ids when multiplicity > 1 (excluded from merkle_hash).
	vector<row_t> extra_row_ids;

	bool LogicalEquals(const ProllyLeafEntry &other, ProllyMode mode) const {
		if (key != other.key) {
			return false;
		}
		if (mode == ProllyMode::CONTENT_MULTISET) {
			return multiplicity == other.multiplicity;
		}
		return row_hash == other.row_hash;
	}
};

//! Internal node entry pointing to a child Prolly node.
struct ProllyInternalEntry {
	string max_key;
	ProllyNodePtr child_ptr;
	ProllyHash child_merkle_hash;
	uint64_t child_row_count = 0;
};

//! Root metadata persisted in IndexStorageInfo::options.
struct ProllyRootInfo {
	ProllyNodePtr root_ptr;
	ProllyHash root_merkle_hash;
	uint64_t row_count = 0;
	uint8_t root_level = 0;
	ProllyMode mode = ProllyMode::PK;
	uint64_t schema_fingerprint = 0;

	bool IsEmpty() const {
		return !root_ptr.IsValid() || row_count == 0;
	}
};

//! Mutation applied to a Prolly Tree during sorted batch CoW splice.
enum class ProllyMutationOp : uint8_t { UPSERT = 0, DELETE_KEY = 1 };

struct ProllyMutation {
	ProllyMutationOp op = ProllyMutationOp::UPSERT;
	ProllyLeafEntry entry;
};

//! Row-level difference emitted by 2-way ProllyDiffer.
enum class ProllyDiffKind : uint8_t { ADDED = 0, DELETED = 1, MODIFIED = 2 };

struct ProllyDiffItem {
	ProllyDiffKind kind;
	string key;
	row_t from_row_id = -1;
	row_t to_row_id = -1;
	//! Used in CONTENT_MULTISET mode when identical rows are added/removed multiple times.
	uint32_t count = 1;
};

//! Streaming 128-bit SipHash-2-4 hasher (fast, portable, collision-resistant).
class ProllyHasher {
public:
	explicit ProllyHasher(uint64_t k0 = 0x736f6d6570736575ULL, uint64_t k1 = 0x646f72616e646f6dULL);

	void Update(const void *data, idx_t len);
	void UpdateBytes(const string &s);
	void UpdateU8(uint8_t v);
	void UpdateU32(uint32_t v);
	void UpdateU64(uint64_t v);
	void UpdateHash(const ProllyHash &h);

	ProllyHash Finalize() const;

	static ProllyHash HashBytes(const void *data, idx_t len, uint64_t seed = 0);
	static uint64_t HashKey64(const string &key, uint8_t level);

private:
	uint64_t v0, v1, v2, v3;
	uint8_t tail[8];
	idx_t tail_len = 0;
	uint64_t total_len = 0;

	void CompressBlock(uint64_t m);
};

} // namespace duckdb
