//===----------------------------------------------------------------------===//
//                         DuckDB / PGBranch
//
// duckdb/branch/branch_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/block.hpp"

namespace duckdb {

class MetadataReader;
class MetadataWriter;

using branch_commit_id_t = uint64_t;
static constexpr branch_commit_id_t INVALID_BRANCH_COMMIT_ID = 0;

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
