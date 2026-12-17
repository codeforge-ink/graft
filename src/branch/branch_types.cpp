#include "duckdb/branch/branch_types.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/metadata/metadata_writer.hpp"

namespace duckdb {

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
