#include "duckdb/branch/branch_types.hpp"

#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/metadata/metadata_writer.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "mbedtls_wrapper.hpp"
#include "yyjson.hpp"

#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>
#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

namespace duckdb {

using namespace duckdb_yyjson;

namespace {

string TrimAscii(const string &text) {
	idx_t start = 0;
	while (start < text.size()) {
		unsigned char c = static_cast<unsigned char>(text[start]);
		if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' || c == '\f') {
			start++;
		} else {
			break;
		}
	}
	idx_t end = text.size();
	while (end > start) {
		unsigned char c = static_cast<unsigned char>(text[end - 1]);
		if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' || c == '\f') {
			end--;
		} else {
			break;
		}
	}
	return text.substr(start, end - start);
}

template <typename T>
T SafeParseSignedInt(const string &text, const char *type_label, const char *field_name) {
	string trimmed = TrimAscii(text);
	const char *ctx = field_name ? field_name : type_label;
	if (trimmed.empty()) {
		throw InvalidInputException("Invalid %s: empty string", ctx);
	}
	const char *begin = trimmed.data();
	const char *end = begin + trimmed.size();
	if (*begin == '+') {
		begin++;
		if (begin == end || *begin < '0' || *begin > '9') {
			throw InvalidInputException("Invalid %s \"%s\"", ctx, text);
		}
	}
	T val = 0;
	auto res = std::from_chars(begin, end, val);
	if (res.ec != std::errc() || res.ptr != end) {
		throw InvalidInputException("Invalid %s \"%s\"", ctx, text);
	}
	return val;
}

template <typename T>
T SafeParseUnsignedInt(const string &text, const char *type_label, const char *field_name) {
	string trimmed = TrimAscii(text);
	const char *ctx = field_name ? field_name : type_label;
	if (trimmed.empty()) {
		throw InvalidInputException("Invalid %s: empty string", ctx);
	}
	const char *begin = trimmed.data();
	const char *end = begin + trimmed.size();
	if (*begin == '-') {
		throw InvalidInputException("Invalid %s \"%s\": negative value not allowed", ctx, text);
	}
	if (*begin == '+') {
		begin++;
		if (begin == end || *begin < '0' || *begin > '9') {
			throw InvalidInputException("Invalid %s \"%s\"", ctx, text);
		}
	}
	T val = 0;
	auto res = std::from_chars(begin, end, val);
	if (res.ec != std::errc() || res.ptr != end) {
		throw InvalidInputException("Invalid %s \"%s\"", ctx, text);
	}
	return val;
}

static constexpr char CRED_SIDECAR_MAGIC[8] = {'G', 'C', 'R', 'E', 'D', '0', '1', '\0'};
static constexpr idx_t CRED_NONCE_LEN = 12;
static constexpr idx_t CRED_TAG_LEN = 16;

void DeriveSidecarKey(const string &sidecar_path, data_t out_key[32]) {
	// Derive a deterministic machine/file-name key so separate CLI invocations against the same store decrypt cleanly.
	idx_t slash = sidecar_path.find_last_of("/\\");
	string basename = (slash == string::npos) ? sidecar_path : sidecar_path.substr(slash + 1);
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	sha.AddString("graft-cred-sidecar-v1:");
	sha.AddString(basename);
	sha.FinalizeDerivedKey(out_key);
}

bool ReadFileBytes(const string &path, string &out) {
#ifdef _WIN32
	int fd = _open(path.c_str(), _O_RDONLY | _O_BINARY);
#else
	int fd = open(path.c_str(), O_RDONLY);
#endif
	if (fd < 0) {
		return false;
	}
	out.clear();
	char buf[4096];
	while (true) {
#ifdef _WIN32
		int n = _read(fd, buf, sizeof(buf));
#else
		ssize_t n = read(fd, buf, sizeof(buf));
#endif
		if (n <= 0) {
			break;
		}
		out.append(buf, static_cast<size_t>(n));
	}
#ifdef _WIN32
	_close(fd);
#else
	close(fd);
#endif
	return true;
}

void WriteFileBytes0600(const string &path, const string &data) {
#ifdef _WIN32
	int fd = _open(path.c_str(), _O_WRONLY | _O_CREAT | _O_TRUNC | _O_BINARY, _S_IREAD | _S_IWRITE);
#else
	int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
#endif
	if (fd < 0) {
		return;
	}
	idx_t off = 0;
	while (off < data.size()) {
		size_t chunk = static_cast<size_t>(data.size() - off);
#ifdef _WIN32
		int n = _write(fd, data.data() + off, static_cast<unsigned int>(chunk));
#else
		ssize_t n = write(fd, data.data() + off, chunk);
#endif
		if (n <= 0) {
			break;
		}
		off += static_cast<idx_t>(n);
	}
#ifdef _WIN32
	_close(fd);
	_chmod(path.c_str(), _S_IREAD | _S_IWRITE);
#else
	close(fd);
	chmod(path.c_str(), 0600);
#endif
}

} // namespace

int64_t SafeParseInt64(const string &text, const char *field_name) {
	return SafeParseSignedInt<int64_t>(text, "int64", field_name);
}

int32_t SafeParseInt32(const string &text, const char *field_name) {
	return SafeParseSignedInt<int32_t>(text, "int32", field_name);
}

uint32_t SafeParseUint32(const string &text, const char *field_name) {
	return SafeParseUnsignedInt<uint32_t>(text, "uint32", field_name);
}

uint16_t SafeParseUint16(const string &text, const char *field_name) {
	return SafeParseUnsignedInt<uint16_t>(text, "uint16", field_name);
}

double SafeParseDouble(const string &text, const char *field_name) {
	string trimmed = TrimAscii(text);
	const char *ctx = field_name ? field_name : "double";
	if (trimmed.empty()) {
		throw InvalidInputException("Invalid %s: empty string", ctx);
	}
	errno = 0;
	char *endptr = nullptr;
	double val = std::strtod(trimmed.c_str(), &endptr);
	if (endptr != trimmed.c_str() + trimmed.size()) {
		throw InvalidInputException("Invalid %s \"%s\"", ctx, text);
	}
	if (errno == ERANGE && (val == HUGE_VAL || val == -HUGE_VAL)) {
		throw InvalidInputException("Value out of range for %s \"%s\"", ctx, text);
	}
	return val;
}

GraftContextDiagnosticsState &GraftContextDiagnosticsState::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<GraftContextDiagnosticsState>(STATE_KEY);
}

GraftCredentialCache::GraftCredentialCache(string sidecar_path_p) : sidecar_path(std::move(sidecar_path_p)) {
	if (!sidecar_path.empty()) {
		LoadSidecarLocked();
	}
}

shared_ptr<GraftCredentialCache> GraftCredentialCache::GetOrCreate(DatabaseInstance &db, const string &db_path) {
	string sidecar = db_path.empty() ? string() : (db_path + ".graft_creds");
	auto entry = db.GetObjectCache().GetOrCreate<GraftCredentialCache>(CACHE_KEY, sidecar);
	if (entry && !sidecar.empty()) {
		entry->SetSidecarPath(sidecar);
	}
	return entry;
}

shared_ptr<GraftCredentialCache> GraftCredentialCache::GetOrCreate(ClientContext &context) {
	string db_path;
	auto &db_mgr = DatabaseManager::Get(context);
	auto db_name = DatabaseManager::TryGetDefaultDatabase(context);
	if (db_name.GetIdentifierName().empty()) {
		db_name = db_mgr.GetDefaultDatabase();
	}
	auto attached = db_name.GetIdentifierName().empty() ? nullptr : db_mgr.GetDatabase(db_name);
	if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
		db_path = attached->GetStorageManager().GetDBPath();
	}
	return GetOrCreate(*context.db, db_path);
}

void GraftCredentialCache::SetSidecarPath(const string &path) {
	lock_guard<mutex> guard(lock);
	if (sidecar_path.empty() && !path.empty()) {
		sidecar_path = path;
		LoadSidecarLocked();
	}
}

void GraftCredentialCache::Store(const string &redacted_uri, const string &full_uri) {
	if (redacted_uri.empty() || full_uri.empty() || redacted_uri == full_uri) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto it = uri_map.find(redacted_uri);
	if (it != uri_map.end() && it->second == full_uri) {
		return;
	}
	uri_map[redacted_uri] = full_uri;
	if (!sidecar_path.empty()) {
		SaveSidecarLocked();
	}
}

bool GraftCredentialCache::TryResolve(const string &maybe_redacted_uri, string &out_full_uri) const {
	if (maybe_redacted_uri.empty()) {
		return false;
	}
	lock_guard<mutex> guard(lock);
	auto it = uri_map.find(maybe_redacted_uri);
	if (it != uri_map.end()) {
		out_full_uri = it->second;
		return true;
	}
	if (!sidecar_path.empty()) {
		LoadSidecarLocked();
		it = uri_map.find(maybe_redacted_uri);
		if (it != uri_map.end()) {
			out_full_uri = it->second;
			return true;
		}
	}
	return false;
}

string GraftCredentialCache::Resolve(const string &maybe_redacted_uri) const {
	string resolved;
	if (TryResolve(maybe_redacted_uri, resolved)) {
		return resolved;
	}
	return maybe_redacted_uri;
}

void GraftCredentialCache::LoadSidecarLocked() const {
	if (sidecar_path.empty()) {
		return;
	}
	string raw;
	if (!ReadFileBytes(sidecar_path, raw)) {
		return;
	}
	if (raw.size() < sizeof(CRED_SIDECAR_MAGIC) + CRED_NONCE_LEN + CRED_TAG_LEN) {
		return;
	}
	if (memcmp(raw.data(), CRED_SIDECAR_MAGIC, sizeof(CRED_SIDECAR_MAGIC)) != 0) {
		return;
	}

	data_t key[32];
	DeriveSidecarKey(sidecar_path, key);

	EncryptionNonce nonce(EncryptionTypes::GCM, EncryptionTypes::V0_1);
	memcpy(nonce.data(), raw.data() + sizeof(CRED_SIDECAR_MAGIC), CRED_NONCE_LEN);

	data_t tag[CRED_TAG_LEN];
	memcpy(tag, raw.data() + sizeof(CRED_SIDECAR_MAGIC) + CRED_NONCE_LEN, CRED_TAG_LEN);
	idx_t cipher_off = sizeof(CRED_SIDECAR_MAGIC) + CRED_NONCE_LEN + CRED_TAG_LEN;
	idx_t cipher_len = raw.size() - cipher_off;

	string plaintext;
	plaintext.resize(cipher_len);
	try {
		auto meta = make_uniq<EncryptionStateMetadata>(EncryptionTypes::GCM, 32, EncryptionTypes::V0_1);
		duckdb_mbedtls::MbedTlsWrapper::AESStateMBEDTLS aes(std::move(meta));
		aes.InitializeDecryption(nonce, key, nullptr, 0);
		if (cipher_len > 0) {
			aes.Process(reinterpret_cast<const_data_ptr_t>(raw.data() + cipher_off), cipher_len,
			            reinterpret_cast<data_ptr_t>(&plaintext[0]), cipher_len);
		}
		aes.Finalize(reinterpret_cast<data_ptr_t>(&plaintext[0]), cipher_len, tag, CRED_TAG_LEN);
	} catch (...) {
		return;
	}

	yyjson_doc *doc = yyjson_read(plaintext.data(), plaintext.size(), 0);
	if (!doc) {
		return;
	}
	yyjson_val *root = yyjson_doc_get_root(doc);
	if (root && yyjson_is_obj(root)) {
		size_t idx = 0;
		size_t max = 0;
		yyjson_val *k = nullptr;
		yyjson_val *v = nullptr;
		yyjson_obj_foreach(root, idx, max, k, v) {
			if (yyjson_is_str(k) && yyjson_is_str(v)) {
				string k_str(yyjson_get_str(k), yyjson_get_len(k));
				string v_str(yyjson_get_str(v), yyjson_get_len(v));
				if (uri_map.find(k_str) == uri_map.end()) {
					uri_map.emplace(std::move(k_str), std::move(v_str));
				}
			}
		}
	}
	yyjson_doc_free(doc);
}

void GraftCredentialCache::SaveSidecarLocked() const {
	if (sidecar_path.empty() || uri_map.empty()) {
		return;
	}
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *obj = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, obj);
	for (auto &kv : uri_map) {
		yyjson_mut_obj_add_strcpy(doc, obj, kv.first.c_str(), kv.second.c_str());
	}
	char *raw_json = yyjson_mut_write(doc, 0, nullptr);
	string plaintext = raw_json ? string(raw_json) : string("{}");
	if (raw_json) {
		free(raw_json);
	}
	yyjson_mut_doc_free(doc);

	data_t key[32];
	DeriveSidecarKey(sidecar_path, key);

	EncryptionNonce nonce(EncryptionTypes::GCM, EncryptionTypes::V0_1);
	RandomEngine rng;
	rng.RandomData(nonce.data(), nonce.total_size());

	string ciphertext;
	ciphertext.resize(plaintext.size());
	data_t tag[CRED_TAG_LEN];

	auto meta = make_uniq<EncryptionStateMetadata>(EncryptionTypes::GCM, 32, EncryptionTypes::V0_1);
	duckdb_mbedtls::MbedTlsWrapper::AESStateMBEDTLS aes(std::move(meta));
	aes.InitializeEncryption(nonce, key, nullptr, 0);
	if (!plaintext.empty()) {
		aes.Process(reinterpret_cast<const_data_ptr_t>(plaintext.data()), plaintext.size(),
		            reinterpret_cast<data_ptr_t>(&ciphertext[0]), plaintext.size());
	}
	aes.Finalize(reinterpret_cast<data_ptr_t>(&ciphertext[0]), ciphertext.size(), tag, CRED_TAG_LEN);

	string out;
	out.reserve(sizeof(CRED_SIDECAR_MAGIC) + CRED_NONCE_LEN + CRED_TAG_LEN + ciphertext.size());
	out.append(CRED_SIDECAR_MAGIC, sizeof(CRED_SIDECAR_MAGIC));
	out.append(reinterpret_cast<const char *>(nonce.data()), CRED_NONCE_LEN);
	out.append(reinterpret_cast<const char *>(tag), CRED_TAG_LEN);
	out.append(ciphertext);

	WriteFileBytes0600(sidecar_path, out);
}

static void WriteString(MetadataWriter &writer, const string &str) {
	writer.Write<uint64_t>(str.size());
	if (!str.empty()) {
		writer.WriteData(const_data_ptr_cast(str.data()), str.size());
	}
}

static string ReadString(MetadataReader &reader) {
	auto len = reader.Read<uint64_t>();
	string result;
	result.resize(len);
	if (len > 0) {
		reader.ReadData(data_ptr_cast(&result[0]), len);
	}
	return result;
}

void CommitEntry::Write(MetadataWriter &writer) const {
	writer.Write<branch_commit_id_t>(commit_id);
	writer.Write<uint64_t>(parent_ids.size());
	for (auto parent_id : parent_ids) {
		writer.Write<branch_commit_id_t>(parent_id);
	}
	writer.Write<idx_t>(catalog_meta_block.block_pointer);
	writer.Write<uint32_t>(catalog_meta_block.offset);
	writer.Write<int64_t>(timestamp.value);
	WriteString(writer, author);
	WriteString(writer, message);
}

CommitEntry CommitEntry::Read(MetadataReader &reader) {
	CommitEntry entry;
	entry.commit_id = reader.Read<branch_commit_id_t>();
	auto parent_count = reader.Read<uint64_t>();
	entry.parent_ids.reserve(parent_count);
	for (idx_t i = 0; i < parent_count; i++) {
		entry.parent_ids.push_back(reader.Read<branch_commit_id_t>());
	}
	auto block_ptr = reader.Read<idx_t>();
	auto offset = reader.Read<uint32_t>();
	entry.catalog_meta_block = MetaBlockPointer(block_ptr, offset);
	entry.timestamp = timestamp_t(reader.Read<int64_t>());
	entry.author = ReadString(reader);
	entry.message = ReadString(reader);
	return entry;
}

void BranchRef::Write(MetadataWriter &writer) const {
	WriteString(writer, name);
	writer.Write<branch_commit_id_t>(head_commit_id);
	writer.Write<int64_t>(created_at.value);
}

BranchRef BranchRef::Read(MetadataReader &reader) {
	BranchRef ref;
	ref.name = ReadString(reader);
	ref.head_commit_id = reader.Read<branch_commit_id_t>();
	ref.created_at = timestamp_t(reader.Read<int64_t>());
	return ref;
}

void BranchSuperblock::Write(MetadataWriter &writer) const {
	writer.Write<uint32_t>(format_version);
	WriteString(writer, active_branch);
	writer.Write<branch_commit_id_t>(next_commit_id);

	writer.Write<uint64_t>(branches.size());
	for (auto &kv : branches) {
		kv.second.Write(writer);
	}

	writer.Write<uint64_t>(commits.size());
	for (auto &kv : commits) {
		kv.second.Write(writer);
	}
}

BranchSuperblock BranchSuperblock::Read(MetadataReader &reader) {
	BranchSuperblock sb;
	sb.format_version = reader.Read<uint32_t>();
	if (sb.format_version != FORMAT_VERSION) {
		throw DataCorruptionException("Unsupported branch superblock format version: %u", sb.format_version);
	}
	sb.active_branch = ReadString(reader);
	sb.next_commit_id = reader.Read<branch_commit_id_t>();

	auto branch_count = reader.Read<uint64_t>();
	for (idx_t i = 0; i < branch_count; i++) {
		auto ref = BranchRef::Read(reader);
		auto name = ref.name;
		sb.branches.emplace(std::move(name), std::move(ref));
	}

	auto commit_count = reader.Read<uint64_t>();
	for (idx_t i = 0; i < commit_count; i++) {
		auto commit = CommitEntry::Read(reader);
		auto cid = commit.commit_id;
		sb.commits.emplace(cid, std::move(commit));
	}
	return sb;
}

} // namespace duckdb
