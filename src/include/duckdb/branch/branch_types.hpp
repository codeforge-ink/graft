//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/branch_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/block.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;
class MetadataReader;
class MetadataWriter;

using branch_commit_id_t = uint64_t;
static constexpr branch_commit_id_t INVALID_BRANCH_COMMIT_ID = 0;

//! Strict numeric parsers throwing InvalidInputException on malformed or out-of-range input.
int64_t SafeParseInt64(const string &text, const char *field_name = nullptr);
int32_t SafeParseInt32(const string &text, const char *field_name = nullptr);
uint32_t SafeParseUint32(const string &text, const char *field_name = nullptr);
uint16_t SafeParseUint16(const string &text, const char *field_name = nullptr);
double SafeParseDouble(const string &text, const char *field_name = nullptr);

struct BranchMergeConflict {
	string table_name;
	string pk_key;
	string base_row;
	string ours_row;
	string theirs_row;
	string resolution; // "UNRESOLVED", "OURS", "THEIRS"
};

//! Per-ClientContext diagnostics state (persists across QueryEnd so follow-up diagnostic queries can inspect it).
class GraftContextDiagnosticsState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "graft_diagnostics_state";

	vector<BranchMergeConflict> last_merge_conflicts;
	IcebergScanStats last_iceberg_scan_stats;
	ParquetScanStats last_parquet_scan_stats;

	static GraftContextDiagnosticsState &Get(ClientContext &context);
};

//! Per-DatabaseInstance credential cache mapping redacted URIs to full URIs, with 0600 encrypted sidecar file.
class GraftCredentialCache : public ObjectCacheEntry {
public:
	static constexpr const char *CACHE_KEY = "graft_credential_cache";

	explicit GraftCredentialCache(string sidecar_path_p = "");

	static string ObjectType() {
		return "graft_credential_cache";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

	static shared_ptr<GraftCredentialCache> GetOrCreate(DatabaseInstance &db, const string &db_path = "");
	static shared_ptr<GraftCredentialCache> GetOrCreate(ClientContext &context);

	void SetSidecarPath(const string &path);
	void Store(const string &redacted_uri, const string &full_uri);
	bool TryResolve(const string &maybe_redacted_uri, string &out_full_uri) const;
	string Resolve(const string &maybe_redacted_uri) const;

private:
	void LoadSidecarLocked() const;
	void SaveSidecarLocked() const;

private:
	mutable mutex lock;
	string sidecar_path;
	mutable unordered_map<string, string> uri_map;
};

struct CommitEntry {
	branch_commit_id_t commit_id = INVALID_BRANCH_COMMIT_ID;
	vector<branch_commit_id_t> parent_ids;
	MetaBlockPointer catalog_meta_block;
	timestamp_t timestamp = timestamp_t(0);
	string author;
	string message;

	void Write(MetadataWriter &writer) const;
	static CommitEntry Read(MetadataReader &reader);
};

struct BranchRef {
	string name;
	branch_commit_id_t head_commit_id = INVALID_BRANCH_COMMIT_ID;
	timestamp_t created_at = timestamp_t(0);

	void Write(MetadataWriter &writer) const;
	static BranchRef Read(MetadataReader &reader);
};

struct BranchSuperblock {
	static constexpr uint32_t FORMAT_VERSION = 1;

	uint32_t format_version = FORMAT_VERSION;
	string active_branch = "main";
	branch_commit_id_t next_commit_id = 1;
	unordered_map<string, BranchRef> branches;
	unordered_map<branch_commit_id_t, CommitEntry> commits;

	void Write(MetadataWriter &writer) const;
	static BranchSuperblock Read(MetadataReader &reader);
};

struct BranchGCStats {
	idx_t total_blocks_before = 0;
	idx_t total_blocks_after = 0;
	idx_t live_blocks = 0;
	idx_t reclaimed_blocks = 0;
	idx_t reachable_commits = 0;
	idx_t pruned_commits = 0;
};

} // namespace duckdb
