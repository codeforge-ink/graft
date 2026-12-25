#include "duckdb/branch/index/prolly_node.hpp"

#include "duckdb/common/exception.hpp"

#include <algorithm>
#include <cstring>

namespace duckdb {

namespace {

static inline void WriteU8(string &buf, uint8_t v) {
	buf.push_back(static_cast<char>(v));
}

static inline void WriteU32(string &buf, uint32_t v) {
	char tmp[4];
	tmp[0] = static_cast<char>(v & 0xFF);
	tmp[1] = static_cast<char>((v >> 8) & 0xFF);
	tmp[2] = static_cast<char>((v >> 16) & 0xFF);
	tmp[3] = static_cast<char>((v >> 24) & 0xFF);
	buf.append(tmp, 4);
}

static inline void WriteU64(string &buf, uint64_t v) {
	char tmp[8];
	for (int i = 0; i < 8; i++) {
		tmp[i] = static_cast<char>((v >> (i * 8)) & 0xFF);
	}
	buf.append(tmp, 8);
}

static inline void WriteI64(string &buf, int64_t v) {
	WriteU64(buf, static_cast<uint64_t>(v));
}

static inline uint32_t ReadU32(const_data_ptr_t p) {
	return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) | (static_cast<uint32_t>(p[2]) << 16) |
	       (static_cast<uint32_t>(p[3]) << 24);
}

static inline uint64_t ReadU64(const_data_ptr_t p) {
	uint64_t v = 0;
	for (int i = 0; i < 8; i++) {
		v |= static_cast<uint64_t>(p[i]) << (i * 8);
	}
	return v;
}

static inline int64_t ReadI64(const_data_ptr_t p) {
	return static_cast<int64_t>(ReadU64(p));
}

static void EnsureBytes(idx_t pos, idx_t need, idx_t len, const char *ctx) {
	if (need > len || pos > len - need) {
		throw DataCorruptionException("Corrupted Prolly node (%s): truncated at offset %llu (need %llu, len %llu)", ctx,
		                              pos, need, len);
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// ProllyChunker
//===--------------------------------------------------------------------===//
bool ProllyChunker::ShouldSplit(const string &key, uint8_t level, idx_t entry_count, idx_t logical_bytes) {
	if (entry_count >= MAX_ENTRIES || logical_bytes >= MAX_BYTES) {
		return true;
	}
	if (entry_count < MIN_ENTRIES && logical_bytes < MIN_BYTES) {
		return false;
	}
	uint64_t h = ProllyHasher::HashKey64(key, level);
	if (logical_bytes < TARGET_BYTES) {
		return (h & 63ULL) == 0;
	}
	return (h & 15ULL) == 0;
}

//===--------------------------------------------------------------------===//
// ProllyLeafNode / ProllyInternalNode
//===--------------------------------------------------------------------===//
idx_t ProllyLeafNode::LowerBound(const string &target) const {
	auto it = std::lower_bound(entries.begin(), entries.end(), target,
	                           [](const ProllyLeafEntry &e, const string &k) { return e.key < k; });
	return static_cast<idx_t>(it - entries.begin());
}

uint64_t ProllyLeafNode::TotalRows() const {
	uint64_t total = 0;
	for (const auto &e : entries) {
		total += e.multiplicity;
	}
	return total;
}

idx_t ProllyInternalNode::LowerBound(const string &target) const {
	auto it = std::lower_bound(entries.begin(), entries.end(), target,
	                           [](const ProllyInternalEntry &e, const string &k) { return e.max_key < k; });
	return static_cast<idx_t>(it - entries.begin());
}

uint64_t ProllyInternalNode::TotalRows() const {
	uint64_t total = 0;
	for (const auto &e : entries) {
		total += e.child_row_count;
	}
	return total;
}

//===--------------------------------------------------------------------===//
// ProllyNodeCodec
//===--------------------------------------------------------------------===//
ProllyHash ProllyNodeCodec::ComputeLeafMerkleHash(const vector<ProllyLeafEntry> &entries, ProllyMode mode) {
	// Strictly hashes logical identity ONLY — physical row_id(s) are excluded!
	ProllyHasher hasher(0x4C45414648415348ULL, 0x475241465450524CULL);
	hasher.UpdateU8(static_cast<uint8_t>(mode));
	hasher.UpdateU32(static_cast<uint32_t>(entries.size()));
	for (const auto &e : entries) {
		hasher.UpdateBytes(e.key);
		if (mode == ProllyMode::CONTENT_MULTISET) {
			hasher.UpdateU32(e.multiplicity);
		} else {
			hasher.UpdateHash(e.row_hash);
		}
	}
	return hasher.Finalize();
}

ProllyHash ProllyNodeCodec::ComputeInternalMerkleHash(uint8_t level, ProllyMode mode,
                                                      const vector<ProllyInternalEntry> &entries) {
	// Strictly hashes logical child summaries ONLY — physical child_ptr is excluded!
	ProllyHasher hasher(0x494E5445524E414CULL, 0x475241465450524CULL);
	hasher.UpdateU8(level);
	hasher.UpdateU8(static_cast<uint8_t>(mode));
	hasher.UpdateU32(static_cast<uint32_t>(entries.size()));
	for (const auto &e : entries) {
		hasher.UpdateBytes(e.max_key);
		hasher.UpdateHash(e.child_merkle_hash);
		hasher.UpdateU64(e.child_row_count);
	}
	return hasher.Finalize();
}

string ProllyNodeCodec::SerializeLeaf(const vector<ProllyLeafEntry> &entries, ProllyMode mode,
                                      ProllyHash &out_merkle_hash, uint64_t &out_row_count) {
	out_merkle_hash = ComputeLeafMerkleHash(entries, mode);
	out_row_count = 0;

	idx_t total_key_bytes = 0;
	idx_t total_extra_rids = 0;
	for (const auto &e : entries) {
		total_key_bytes += e.key.size();
		out_row_count += e.multiplicity;
		total_extra_rids += e.extra_row_ids.size();
	}

	string buf;
	buf.reserve(ProllyNodeHeader::SERIALIZED_SIZE + (entries.size() + 1) * 4 + total_key_bytes + entries.size() * 32 +
	            total_extra_rids * 8 + 16);

	// Header (32 bytes)
	WriteU32(buf, ProllyNodeHeader::MAGIC);
	WriteU8(buf, ProllyNodeHeader::FORMAT_VERSION);
	WriteU8(buf, 0); // level = 0 (leaf)
	WriteU8(buf, static_cast<uint8_t>(mode));
	WriteU8(buf, 0); // flags
	WriteU32(buf, static_cast<uint32_t>(entries.size()));
	WriteU32(buf, static_cast<uint32_t>(total_key_bytes));
	WriteU64(buf, out_merkle_hash.lo);
	WriteU64(buf, out_merkle_hash.hi);

	// Key offsets array (entry_count + 1)
	uint32_t cur_off = 0;
	for (const auto &e : entries) {
		WriteU32(buf, cur_off);
		cur_off += static_cast<uint32_t>(e.key.size());
	}
	WriteU32(buf, cur_off);

	// Concatenated sorted keys
	for (const auto &e : entries) {
		buf.append(e.key.data(), e.key.size());
	}

	// Fixed-width per-entry metadata
	for (const auto &e : entries) {
		WriteU64(buf, e.row_hash.lo);
		WriteU64(buf, e.row_hash.hi);
		WriteI64(buf, e.row_id);
		WriteU32(buf, e.multiplicity);
		WriteU32(buf, static_cast<uint32_t>(e.extra_row_ids.size()));
	}

	// Tail extra row_ids for duplicate entries (multiplicity > 1)
	for (const auto &e : entries) {
		for (row_t rid : e.extra_row_ids) {
			WriteI64(buf, rid);
		}
	}

	return buf;
}

string ProllyNodeCodec::SerializeInternal(uint8_t level, ProllyMode mode, const vector<ProllyInternalEntry> &entries,
                                          ProllyHash &out_merkle_hash, uint64_t &out_row_count) {
	D_ASSERT(level >= 1);
	out_merkle_hash = ComputeInternalMerkleHash(level, mode, entries);
	out_row_count = 0;

	idx_t total_key_bytes = 0;
	for (const auto &e : entries) {
		total_key_bytes += e.max_key.size();
		out_row_count += e.child_row_count;
	}

	string buf;
	buf.reserve(ProllyNodeHeader::SERIALIZED_SIZE + (entries.size() + 1) * 4 + total_key_bytes + entries.size() * 40);

	// Header (32 bytes)
	WriteU32(buf, ProllyNodeHeader::MAGIC);
	WriteU8(buf, ProllyNodeHeader::FORMAT_VERSION);
	WriteU8(buf, level);
	WriteU8(buf, static_cast<uint8_t>(mode));
	WriteU8(buf, 0);
	WriteU32(buf, static_cast<uint32_t>(entries.size()));
	WriteU32(buf, static_cast<uint32_t>(total_key_bytes));
	WriteU64(buf, out_merkle_hash.lo);
	WriteU64(buf, out_merkle_hash.hi);

	// Key offsets array
	uint32_t cur_off = 0;
	for (const auto &e : entries) {
		WriteU32(buf, cur_off);
		cur_off += static_cast<uint32_t>(e.max_key.size());
	}
	WriteU32(buf, cur_off);

	// Concatenated sorted max_keys
	for (const auto &e : entries) {
		buf.append(e.max_key.data(), e.max_key.size());
	}

	// Fixed-width child descriptors (40 bytes each)
	for (const auto &e : entries) {
		WriteI64(buf, e.child_ptr.block_id);
		WriteU32(buf, e.child_ptr.offset);
		WriteU32(buf, e.child_ptr.byte_len);
		WriteU64(buf, e.child_merkle_hash.lo);
		WriteU64(buf, e.child_merkle_hash.hi);
		WriteU64(buf, e.child_row_count);
	}

	return buf;
}

ProllyNodeHeader ProllyNodeCodec::ReadHeader(const_data_ptr_t data, idx_t len) {
	EnsureBytes(0, ProllyNodeHeader::SERIALIZED_SIZE, len, "header");
	uint32_t magic = ReadU32(data);
	if (magic != ProllyNodeHeader::MAGIC) {
		throw DataCorruptionException("Corrupted Prolly node: invalid magic 0x%x", magic);
	}
	ProllyNodeHeader hdr;
	hdr.version = data[4];
	if (hdr.version != ProllyNodeHeader::FORMAT_VERSION) {
		throw DataCorruptionException("Unsupported Prolly node format version %u", hdr.version);
	}
	hdr.level = data[5];
	hdr.mode = static_cast<ProllyMode>(data[6]);
	hdr.entry_count = ReadU32(data + 8);
	hdr.merkle_hash.lo = ReadU64(data + 16);
	hdr.merkle_hash.hi = ReadU64(data + 24);
	return hdr;
}

ProllyLeafNode ProllyNodeCodec::DeserializeLeaf(const_data_ptr_t data, idx_t len) {
	auto hdr = ReadHeader(data, len);
	if (hdr.level != 0) {
		throw DataCorruptionException("Expected Prolly leaf node (level 0), got level %u", hdr.level);
	}
	uint32_t total_key_bytes = ReadU32(data + 12);
	idx_t pos = ProllyNodeHeader::SERIALIZED_SIZE;
	idx_t offsets_bytes = (static_cast<idx_t>(hdr.entry_count) + 1) * 4;
	EnsureBytes(pos, offsets_bytes, len, "leaf_offsets");
	const_data_ptr_t offsets_ptr = data + pos;
	pos += offsets_bytes;

	EnsureBytes(pos, total_key_bytes, len, "leaf_keys");
	const_data_ptr_t keys_ptr = data + pos;
	pos += total_key_bytes;

	idx_t meta_bytes = static_cast<idx_t>(hdr.entry_count) * 32;
	EnsureBytes(pos, meta_bytes, len, "leaf_meta");
	const_data_ptr_t meta_ptr = data + pos;
	pos += meta_bytes;

	ProllyLeafNode node;
	node.mode = hdr.mode;
	node.merkle_hash = hdr.merkle_hash;
	node.entries.resize(hdr.entry_count);

	vector<uint32_t> extra_counts(hdr.entry_count, 0);
	for (idx_t i = 0; i < hdr.entry_count; i++) {
		uint32_t kstart = ReadU32(offsets_ptr + i * 4);
		uint32_t kend = ReadU32(offsets_ptr + (i + 1) * 4);
		if (kend < kstart || kend > total_key_bytes) {
			throw DataCorruptionException("Corrupted Prolly leaf key offsets");
		}
		auto &e = node.entries[i];
		e.key.assign(reinterpret_cast<const char *>(keys_ptr + kstart), kend - kstart);
		const_data_ptr_t mp = meta_ptr + i * 32;
		e.row_hash.lo = ReadU64(mp);
		e.row_hash.hi = ReadU64(mp + 8);
		e.row_id = ReadI64(mp + 16);
		e.multiplicity = ReadU32(mp + 24);
		extra_counts[i] = ReadU32(mp + 28);
	}

	for (idx_t i = 0; i < hdr.entry_count; i++) {
		uint32_t ec = extra_counts[i];
		if (ec == 0) {
			continue;
		}
		EnsureBytes(pos, static_cast<idx_t>(ec) * 8, len, "leaf_extra_rids");
		node.entries[i].extra_row_ids.reserve(ec);
		for (uint32_t j = 0; j < ec; j++) {
			node.entries[i].extra_row_ids.push_back(ReadI64(data + pos));
			pos += 8;
		}
	}

	return node;
}

ProllyInternalNode ProllyNodeCodec::DeserializeInternal(const_data_ptr_t data, idx_t len) {
	auto hdr = ReadHeader(data, len);
	if (hdr.level == 0) {
		throw DataCorruptionException("Expected Prolly internal node (level >= 1), got leaf");
	}
	uint32_t total_key_bytes = ReadU32(data + 12);
	idx_t pos = ProllyNodeHeader::SERIALIZED_SIZE;
	idx_t offsets_bytes = (static_cast<idx_t>(hdr.entry_count) + 1) * 4;
	EnsureBytes(pos, offsets_bytes, len, "internal_offsets");
	const_data_ptr_t offsets_ptr = data + pos;
	pos += offsets_bytes;

	EnsureBytes(pos, total_key_bytes, len, "internal_keys");
	const_data_ptr_t keys_ptr = data + pos;
	pos += total_key_bytes;

	idx_t desc_bytes = static_cast<idx_t>(hdr.entry_count) * 40;
	EnsureBytes(pos, desc_bytes, len, "internal_desc");
	const_data_ptr_t desc_ptr = data + pos;

	ProllyInternalNode node;
	node.level = hdr.level;
	node.mode = hdr.mode;
	node.merkle_hash = hdr.merkle_hash;
	node.entries.resize(hdr.entry_count);

	for (idx_t i = 0; i < hdr.entry_count; i++) {
		uint32_t kstart = ReadU32(offsets_ptr + i * 4);
		uint32_t kend = ReadU32(offsets_ptr + (i + 1) * 4);
		if (kend < kstart || kend > total_key_bytes) {
			throw DataCorruptionException("Corrupted Prolly internal key offsets");
		}
		auto &e = node.entries[i];
		e.max_key.assign(reinterpret_cast<const char *>(keys_ptr + kstart), kend - kstart);
		const_data_ptr_t dp = desc_ptr + i * 40;
		e.child_ptr.block_id = ReadI64(dp);
		e.child_ptr.offset = ReadU32(dp + 8);
		e.child_ptr.byte_len = ReadU32(dp + 12);
		e.child_merkle_hash.lo = ReadU64(dp + 16);
		e.child_merkle_hash.hi = ReadU64(dp + 24);
		e.child_row_count = ReadU64(dp + 32);
	}

	return node;
}

} // namespace duckdb
