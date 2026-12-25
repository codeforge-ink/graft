//===----------------------------------------------------------------------===//
//                         Graft (DuckDB Branching Engine)
//
// duckdb/branch/index/prolly_node.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/index/prolly_types.hpp"

namespace duckdb {

//! Key-Only Content-Defined Chunker (two-threshold FastCDC-style rule).
//! Boundary decisions depend ONLY on key bytes and logical chunk counters — never on
//! row_hash or row_id — so non-PK UPDATEs never shift chunk boundaries.
class ProllyChunker {
public:
	static constexpr idx_t MIN_ENTRIES = 8;
	static constexpr idx_t MAX_ENTRIES = 256;
	static constexpr idx_t MIN_BYTES = 512;
	static constexpr idx_t TARGET_BYTES = 4096;
	static constexpr idx_t MAX_BYTES = 16384;

	static idx_t EstimateLeafEntryBytes(const ProllyLeafEntry &entry) {
		return 4 + entry.key.size() + 28;
	}

	static idx_t EstimateInternalEntryBytes(const ProllyInternalEntry &entry) {
		return 4 + entry.max_key.size() + 40;
	}

	static bool ShouldSplit(const string &key, uint8_t level, idx_t entry_count, idx_t logical_bytes);
};

//! Deserialized immutable leaf node.
struct ProllyLeafNode {
	ProllyMode mode = ProllyMode::PK;
	ProllyHash merkle_hash;
	vector<ProllyLeafEntry> entries;

	//! Binary search for first entry with key >= target.
	idx_t LowerBound(const string &target) const;
	uint64_t TotalRows() const;
};

//! Deserialized immutable internal node.
struct ProllyInternalNode {
	uint8_t level = 1;
	ProllyMode mode = ProllyMode::PK;
	ProllyHash merkle_hash;
	vector<ProllyInternalEntry> entries;

	//! Binary search for first child with max_key >= target.
	idx_t LowerBound(const string &target) const;
	uint64_t TotalRows() const;
};

struct ProllyNodeHeader {
	static constexpr uint32_t MAGIC = 0x50524C59U; // "PRLY"
	static constexpr uint8_t FORMAT_VERSION = 1;
	static constexpr idx_t SERIALIZED_SIZE = 32;

	uint8_t version = FORMAT_VERSION;
	uint8_t level = 0;
	ProllyMode mode = ProllyMode::PK;
	uint32_t entry_count = 0;
	ProllyHash merkle_hash;
};

//! Binary serializer/deserializer and logical Merkle hash calculator for Prolly nodes.
class ProllyNodeCodec {
public:
	static ProllyHash ComputeLeafMerkleHash(const vector<ProllyLeafEntry> &entries, ProllyMode mode);
	static ProllyHash ComputeInternalMerkleHash(uint8_t level, ProllyMode mode,
	                                            const vector<ProllyInternalEntry> &entries);

	static string SerializeLeaf(const vector<ProllyLeafEntry> &entries, ProllyMode mode, ProllyHash &out_merkle_hash,
	                            uint64_t &out_row_count);
	static string SerializeInternal(uint8_t level, ProllyMode mode, const vector<ProllyInternalEntry> &entries,
	                                ProllyHash &out_merkle_hash, uint64_t &out_row_count);

	static ProllyNodeHeader ReadHeader(const_data_ptr_t data, idx_t len);
	static ProllyLeafNode DeserializeLeaf(const_data_ptr_t data, idx_t len);
	static ProllyInternalNode DeserializeInternal(const_data_ptr_t data, idx_t len);
};

} // namespace duckdb
