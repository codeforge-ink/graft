#include "duckdb/branch/index/prolly_types.hpp"

#include "duckdb/common/string_util.hpp"

namespace duckdb {

static inline uint64_t Rotl64(uint64_t x, int b) {
	return (x << b) | (x >> (64 - b));
}

static inline uint64_t LoadLE64(const uint8_t *p) {
	return static_cast<uint64_t>(p[0]) | (static_cast<uint64_t>(p[1]) << 8) | (static_cast<uint64_t>(p[2]) << 16) |
	       (static_cast<uint64_t>(p[3]) << 24) | (static_cast<uint64_t>(p[4]) << 32) |
	       (static_cast<uint64_t>(p[5]) << 40) | (static_cast<uint64_t>(p[6]) << 48) |
	       (static_cast<uint64_t>(p[7]) << 56);
}

static inline void SipRound(uint64_t &v0, uint64_t &v1, uint64_t &v2, uint64_t &v3) {
	v0 += v1;
	v1 = Rotl64(v1, 13);
	v1 ^= v0;
	v0 = Rotl64(v0, 32);
	v2 += v3;
	v3 = Rotl64(v3, 16);
	v3 ^= v2;
	v0 += v3;
	v3 = Rotl64(v3, 21);
	v3 ^= v0;
	v2 += v1;
	v1 = Rotl64(v1, 17);
	v1 ^= v2;
	v2 = Rotl64(v2, 32);
}

string ProllyHash::ToKeyBytes() const {
	string out(16, '\0');
	for (int i = 0; i < 8; i++) {
		out[i] = static_cast<char>((hi >> (56 - i * 8)) & 0xFF);
		out[8 + i] = static_cast<char>((lo >> (56 - i * 8)) & 0xFF);
	}
	return out;
}

ProllyHash ProllyHash::FromKeyBytes(const string &bytes) {
	ProllyHash h;
	if (bytes.size() < 16) {
		return h;
	}
	for (int i = 0; i < 8; i++) {
		h.hi = (h.hi << 8) | static_cast<uint8_t>(bytes[i]);
		h.lo = (h.lo << 8) | static_cast<uint8_t>(bytes[8 + i]);
	}
	return h;
}

string ProllyHash::ToHex() const {
	return StringUtil::Format("%016llx%016llx", static_cast<unsigned long long>(hi),
	                          static_cast<unsigned long long>(lo));
}

ProllyHasher::ProllyHasher(uint64_t k0, uint64_t k1) {
	v0 = 0x736f6d6570736575ULL ^ k0;
	v1 = 0x646f72616e646f6dULL ^ k1;
	v2 = 0x6c7967656e657261ULL ^ k0;
	v3 = 0x7465646279746573ULL ^ k1;
	// Standard SipHash-2-4 128-bit domain separation.
	v1 ^= 0xeeULL;
	memset(tail, 0, sizeof(tail));
}

void ProllyHasher::CompressBlock(uint64_t m) {
	v3 ^= m;
	SipRound(v0, v1, v2, v3);
	SipRound(v0, v1, v2, v3);
	v0 ^= m;
}

void ProllyHasher::Update(const void *data, idx_t len) {
	if (len == 0) {
		return;
	}
	const auto *ptr = static_cast<const uint8_t *>(data);
	total_len += len;

	if (tail_len > 0) {
		idx_t take = (8 - tail_len < len) ? (8 - tail_len) : len;
		memcpy(tail + tail_len, ptr, take);
		tail_len += take;
		ptr += take;
		len -= take;
		if (tail_len == 8) {
			CompressBlock(LoadLE64(tail));
			tail_len = 0;
		}
	}

	while (len >= 8) {
		CompressBlock(LoadLE64(ptr));
		ptr += 8;
		len -= 8;
	}

	if (len > 0) {
		memcpy(tail, ptr, len);
		tail_len = len;
	}
}

void ProllyHasher::UpdateBytes(const string &s) {
	UpdateU32(static_cast<uint32_t>(s.size()));
	if (!s.empty()) {
		Update(s.data(), s.size());
	}
}

void ProllyHasher::UpdateU8(uint8_t v) {
	Update(&v, 1);
}

void ProllyHasher::UpdateU32(uint32_t v) {
	uint8_t buf[4];
	buf[0] = static_cast<uint8_t>(v & 0xFF);
	buf[1] = static_cast<uint8_t>((v >> 8) & 0xFF);
	buf[2] = static_cast<uint8_t>((v >> 16) & 0xFF);
	buf[3] = static_cast<uint8_t>((v >> 24) & 0xFF);
	Update(buf, 4);
}

void ProllyHasher::UpdateU64(uint64_t v) {
	uint8_t buf[8];
	for (int i = 0; i < 8; i++) {
		buf[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFF);
	}
	Update(buf, 8);
}

void ProllyHasher::UpdateHash(const ProllyHash &h) {
	UpdateU64(h.lo);
	UpdateU64(h.hi);
}

ProllyHash ProllyHasher::Finalize() const {
	uint64_t s0 = v0, s1 = v1, s2 = v2, s3 = v3;
	uint64_t b = (total_len & 0xFFULL) << 56;
	for (idx_t i = 0; i < tail_len; i++) {
		b |= static_cast<uint64_t>(tail[i]) << (i * 8);
	}
	s3 ^= b;
	SipRound(s0, s1, s2, s3);
	SipRound(s0, s1, s2, s3);
	s0 ^= b;

	s2 ^= 0xeeULL;
	for (int i = 0; i < 4; i++) {
		SipRound(s0, s1, s2, s3);
	}
	uint64_t lo = s0 ^ s1 ^ s2 ^ s3;

	s1 ^= 0xddULL;
	for (int i = 0; i < 4; i++) {
		SipRound(s0, s1, s2, s3);
	}
	uint64_t hi = s0 ^ s1 ^ s2 ^ s3;
	return ProllyHash(lo, hi);
}

ProllyHash ProllyHasher::HashBytes(const void *data, idx_t len, uint64_t seed) {
	ProllyHasher hasher(0x736f6d6570736575ULL ^ seed, 0x646f72616e646f6dULL ^ (seed * 0x9E3779B97F4A7C15ULL));
	hasher.Update(data, len);
	return hasher.Finalize();
}

uint64_t ProllyHasher::HashKey64(const string &key, uint8_t level) {
	uint64_t seed = 0x50524C5900000000ULL | static_cast<uint64_t>(level);
	return HashBytes(key.data(), key.size(), seed).lo;
}

} // namespace duckdb
