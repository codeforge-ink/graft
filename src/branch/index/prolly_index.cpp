#include "duckdb/branch/index/prolly_index.hpp"

#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/conflict_manager.hpp"
#include "duckdb/execution/index/index_lock.hpp"
#include "duckdb/execution/index/index_type.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/optimizer/matcher/expression_matcher.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/single_file_block_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/storage/table/index_entry.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table_io_manager.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

#include <algorithm>
#include <sstream>

namespace duckdb {

//===--------------------------------------------------------------------===//
// HybridProllyNodeStore
//===--------------------------------------------------------------------===//
ProllyNodePtr HybridProllyNodeStore::WriteNode(const string &serialized_bytes) {
	lock_guard<mutex> guard(lock);
	idx_t idx = transient_nodes.size();
	transient_nodes.push_back(serialized_bytes);
	block_id_t bid = -static_cast<block_id_t>(idx) - 2;
	return ProllyNodePtr(bid, 0, static_cast<uint32_t>(serialized_bytes.size()));
}

ProllyLeafNode HybridProllyNodeStore::ReadLeaf(const ProllyNodePtr &ptr) const {
	if (IsTransientBlock(ptr.block_id)) {
		lock_guard<mutex> guard(lock);
		const auto &s = transient_nodes[TransientIndex(ptr.block_id)];
		return ProllyNodeCodec::DeserializeLeaf(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
	}
	return base_store.ReadLeaf(ptr);
}

ProllyInternalNode HybridProllyNodeStore::ReadInternal(const ProllyNodePtr &ptr) const {
	if (IsTransientBlock(ptr.block_id)) {
		lock_guard<mutex> guard(lock);
		const auto &s = transient_nodes[TransientIndex(ptr.block_id)];
		return ProllyNodeCodec::DeserializeInternal(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
	}
	return base_store.ReadInternal(ptr);
}

ProllyNodeHeader HybridProllyNodeStore::ReadHeader(const ProllyNodePtr &ptr) const {
	if (IsTransientBlock(ptr.block_id)) {
		lock_guard<mutex> guard(lock);
		const auto &s = transient_nodes[TransientIndex(ptr.block_id)];
		return ProllyNodeCodec::ReadHeader(reinterpret_cast<const_data_ptr_t>(s.data()), s.size());
	}
	return base_store.ReadHeader(ptr);
}

//===--------------------------------------------------------------------===//
// ProllyIndexScanState
//===--------------------------------------------------------------------===//
struct ProllyIndexScanState : public IndexScanState {
	bool is_equal = false;
	string lower_key;
	bool lower_inclusive = true;
	string upper_key;
	bool upper_inclusive = true;
};

namespace {

static bool HasNullKey(DataChunk &expr_chunk, idx_t row_idx) {
	for (idx_t c = 0; c < expr_chunk.ColumnCount(); c++) {
		if (expr_chunk.GetValue(c, row_idx).IsNull()) {
			return true;
		}
	}
	return false;
}

static void RemoveRowIdFromLeafEntry(ProllyLeafEntry &entry, row_t rid) {
	if (entry.row_id == rid) {
		if (!entry.extra_row_ids.empty()) {
			entry.row_id = entry.extra_row_ids.back();
			entry.extra_row_ids.pop_back();
			if (entry.multiplicity > 1) {
				entry.multiplicity--;
			}
		} else {
			entry.multiplicity = 0;
		}
		return;
	}
	auto it = std::find(entry.extra_row_ids.begin(), entry.extra_row_ids.end(), rid);
	if (it != entry.extra_row_ids.end()) {
		entry.extra_row_ids.erase(it);
		if (entry.multiplicity > 1) {
			entry.multiplicity--;
		}
	}
}

static void AddRowIdToLeafEntry(ProllyLeafEntry &entry, row_t rid) {
	if (entry.multiplicity == 0) {
		entry.row_id = rid;
		entry.multiplicity = 1;
		return;
	}
	if (entry.row_id == rid) {
		return;
	}
	if (std::find(entry.extra_row_ids.begin(), entry.extra_row_ids.end(), rid) == entry.extra_row_ids.end()) {
		entry.extra_row_ids.push_back(rid);
		entry.multiplicity++;
	}
}

static bool CollectLeafRowIds(const ProllyLeafEntry &entry, idx_t max_count, set<row_t> &row_ids) {
	if (entry.multiplicity == 0) {
		return true;
	}
	row_ids.insert(entry.row_id);
	if (row_ids.size() > max_count) {
		return false;
	}
	for (row_t rid : entry.extra_row_ids) {
		row_ids.insert(rid);
		if (row_ids.size() > max_count) {
			return false;
		}
	}
	return true;
}

} // namespace

//===--------------------------------------------------------------------===//
// IndexStorageInfo helpers
//===--------------------------------------------------------------------===//
bool GraftProllyIndex::IsProllyStorageInfo(const IndexStorageInfo &info) {
	auto it = info.options.find("index_type");
	if (it == info.options.end()) {
		return false;
	}
	return StringUtil::CIEquals(it->second.ToString(), TYPE_NAME);
}

bool GraftProllyIndex::ParseRootInfo(const IndexStorageInfo &info, ProllyRootInfo &out_root) {
	if (!IsProllyStorageInfo(info)) {
		return false;
	}
	out_root = ProllyRootInfo();
	auto get_u64 = [&](const char *key, uint64_t def) -> uint64_t {
		auto it = info.options.find(key);
		if (it == info.options.end() || it->second.IsNull()) {
			return def;
		}
		return it->second.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
	};
	auto get_i64 = [&](const char *key, int64_t def) -> int64_t {
		auto it = info.options.find(key);
		if (it == info.options.end() || it->second.IsNull()) {
			return def;
		}
		return it->second.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
	};

	out_root.root_ptr.block_id = static_cast<block_id_t>(get_i64("prolly_root_block_id", INVALID_BLOCK));
	out_root.root_ptr.offset = static_cast<uint32_t>(get_u64("prolly_root_offset", 0));
	out_root.root_ptr.byte_len = static_cast<uint32_t>(get_u64("prolly_root_length", 0));
	out_root.root_level = static_cast<uint8_t>(get_u64("prolly_root_level", 0));
	out_root.root_merkle_hash.lo = get_u64("prolly_root_hash_lo", 0);
	out_root.root_merkle_hash.hi = get_u64("prolly_root_hash_hi", 0);
	out_root.row_count = get_u64("prolly_row_count", 0);
	out_root.mode = static_cast<ProllyMode>(get_u64("prolly_mode", 0));
	out_root.schema_fingerprint = get_u64("prolly_schema_fingerprint", 0);
	return true;
}

void GraftProllyIndex::WriteRootInfo(const ProllyRootInfo &root, IndexStorageInfo &info) {
	info.options["index_type"] = Value(TYPE_NAME);
	info.options["prolly_version"] = Value::UINTEGER(1);
	info.options["prolly_mode"] = Value::UTINYINT(static_cast<uint8_t>(root.mode));
	info.options["prolly_root_block_id"] = Value::BIGINT(static_cast<int64_t>(root.root_ptr.block_id));
	info.options["prolly_root_offset"] = Value::UINTEGER(root.root_ptr.offset);
	info.options["prolly_root_length"] = Value::UINTEGER(root.root_ptr.byte_len);
	info.options["prolly_root_level"] = Value::UTINYINT(root.root_level);
	info.options["prolly_root_hash_lo"] = Value::UBIGINT(root.root_merkle_hash.lo);
	info.options["prolly_root_hash_hi"] = Value::UBIGINT(root.root_merkle_hash.hi);
	info.options["prolly_row_count"] = Value::UBIGINT(root.row_count);
	info.options["prolly_schema_fingerprint"] = Value::UBIGINT(root.schema_fingerprint);
}

string GraftProllyIndex::AutoIndexName(const string &table_name) {
	return string(AUTO_INDEX_PREFIX) + table_name;
}

//===--------------------------------------------------------------------===//
// Constructor & Factory
//===--------------------------------------------------------------------===//
GraftProllyIndex::GraftProllyIndex(const Identifier &name, IndexConstraintType constraint_type,
                                   const vector<column_t> &column_ids, TableIOManager &table_io_manager,
                                   const vector<unique_ptr<Expression>> &unbound_expressions, AttachedDatabase &db,
                                   ProllyMode mode_p, const IndexStorageInfo &info, bool force_in_memory)
    : BoundIndex(name, TYPE_NAME, constraint_type, column_ids, table_io_manager, unbound_expressions, db),
      mode(mode_p) {
	auto &bm = table_io_manager.GetIndexBlockManager();
	is_in_memory_only = force_in_memory || bm.InMemory();
	if (is_in_memory_only) {
		mem_store = make_uniq<InMemoryProllyNodeStore>();
	} else {
		disk_store = make_uniq<DuckDBProllyBlockStore>(bm);
	}

	base_root.mode = mode;
	if (IsProllyStorageInfo(info)) {
		ParseRootInfo(info, base_root);
		mode = base_root.mode;
		auto auto_it = info.options.find("prolly_auto");
		if (auto_it != info.options.end() && !auto_it->second.IsNull()) {
			is_auto_managed = auto_it->second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		}
	}
}

unique_ptr<BoundIndex> GraftProllyIndex::Create(CreateIndexInput &input) {
	ProllyMode m = input.column_ids.empty() ? ProllyMode::CONTENT_MULTISET : ProllyMode::PK;
	auto idx = make_uniq<GraftProllyIndex>(input.name, input.constraint_type, input.column_ids, input.table_io_manager,
	                                       input.unbound_expressions, input.db, m, input.storage_info);
	return std::move(idx);
}

IProllyNodeStore &GraftProllyIndex::GetMutableNodeStore() {
	if (is_in_memory_only) {
		D_ASSERT(mem_store);
		return *mem_store;
	}
	D_ASSERT(disk_store);
	return *disk_store;
}

const IProllyNodeStore &GraftProllyIndex::GetNodeStore() const {
	if (is_in_memory_only) {
		D_ASSERT(mem_store);
		return *mem_store;
	}
	D_ASSERT(disk_store);
	return *disk_store;
}

//===--------------------------------------------------------------------===//
// Effective Lookup & Existence Helpers
//===--------------------------------------------------------------------===//
bool GraftProllyIndex::LookupEffectiveLocked(const string &encoded_key, ProllyLeafEntry &out_entry) const {
	if (mode == ProllyMode::CONTENT_MULTISET) {
		ProllyLeafEntry base_e;
		bool has_base = ProllyTree::Lookup(GetNodeStore(), base_root, encoded_key, base_e);
		auto it = multiset_overlay.find(encoded_key);
		if (it == multiset_overlay.end()) {
			if (has_base) {
				out_entry = std::move(base_e);
			}
			return has_base;
		}
		int64_t base_cnt = has_base ? static_cast<int64_t>(base_e.multiplicity) : 0;
		int64_t final_cnt = base_cnt + it->second.count_delta;
		if (final_cnt <= 0) {
			return false;
		}
		out_entry.key = encoded_key;
		out_entry.row_hash = ProllyHash::FromKeyBytes(encoded_key);
		out_entry.multiplicity = static_cast<uint32_t>(final_cnt);
		out_entry.extra_row_ids.clear();
		bool picked_primary = false;
		auto try_add = [&](row_t rid) {
			if (it->second.removed_row_ids.count(rid)) {
				return;
			}
			if (!picked_primary) {
				out_entry.row_id = rid;
				picked_primary = true;
			} else {
				out_entry.extra_row_ids.push_back(rid);
			}
		};
		if (has_base) {
			try_add(base_e.row_id);
			for (row_t r : base_e.extra_row_ids) {
				try_add(r);
			}
		}
		for (row_t r : it->second.added_row_ids) {
			try_add(r);
		}
		return true;
	}

	auto it = pk_overlay.find(encoded_key);
	if (it != pk_overlay.end()) {
		if (it->second.is_deleted || it->second.entry.multiplicity == 0) {
			return false;
		}
		out_entry = it->second.entry;
		return true;
	}
	return ProllyTree::Lookup(GetNodeStore(), base_root, encoded_key, out_entry);
}

bool GraftProllyIndex::KeyExistsInIndex(const string &encoded_key) const {
	IndexLock l(*this);
	ProllyLeafEntry dummy;
	return LookupEffectiveLocked(encoded_key, dummy);
}

bool GraftProllyIndex::KeyExistsEffectiveLocked(const string &encoded_key, const IndexAppendInfo &info) const {
	ProllyLeafEntry found;
	if (!LookupEffectiveLocked(encoded_key, found)) {
		return false;
	}
	// Check if every instance in `found` was deleted in a transaction-local delete index.
	for (const auto &del_ref : info.delete_indexes) {
		const auto &del_idx = del_ref.get();
		if (del_idx.GetIndexType() == TYPE_NAME) {
			const auto &del_prolly = del_idx.Cast<GraftProllyIndex>();
			if (del_prolly.KeyExistsInIndex(encoded_key)) {
				return false;
			}
		}
	}
	return true;
}

bool GraftProllyIndex::LookupKey(const string &encoded_key, ProllyLeafEntry &out_entry) const {
	IndexLock l(*this);
	return LookupEffectiveLocked(encoded_key, out_entry);
}

//===--------------------------------------------------------------------===//
// BoundIndex: Append / Insert / Delete / Verify
//===--------------------------------------------------------------------===//
string GraftProllyIndex::FormatKeyError(DataChunk &input, idx_t row_idx) const {
	DataChunk expr_chunk;
	expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(input, expr_chunk);

	string result;
	for (idx_t i = 0; i < expr_chunk.ColumnCount(); i++) {
		if (i > 0) {
			result += ", ";
		}
		if (i < unbound_expressions.size()) {
			result += unbound_expressions[i]->GetName() + ": ";
		}
		result += expr_chunk.GetValue(i, row_idx).ToString();
	}
	return result;
}

string GraftProllyIndex::FormatConstraintErrorMessage(VerifyExistenceType verify_type, const string &key_str) const {
	switch (verify_type) {
	case VerifyExistenceType::APPEND:
		return StringUtil::Format("Duplicate key \"%s\" violates %s constraint.", key_str,
		                          IsPrimary() ? "primary key" : "unique");
	case VerifyExistenceType::APPEND_FK:
		return StringUtil::Format("Violates foreign key constraint because key \"%s\" does not exist in the "
		                          "referenced table",
		                          key_str);
	case VerifyExistenceType::DELETE_FK:
		return StringUtil::Format("Violates foreign key constraint because key \"%s\" is still referenced by a "
		                          "foreign key in a different table",
		                          key_str);
	}
	return StringUtil::Format("Constraint violation on key \"%s\"", key_str);
}

string GraftProllyIndex::GetConstraintViolationMessage(VerifyExistenceType verify_type, idx_t failed_index,
                                                       DataChunk &input) const {
	IndexLock l(*this);
	string key_str = FormatKeyError(input, failed_index);
	return FormatConstraintErrorMessage(verify_type, key_str);
}

ErrorData GraftProllyIndex::Append(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	IndexAppendInfo info;
	return Insert(l, chunk, row_ids, info);
}

ErrorData GraftProllyIndex::Append(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) {
	return Insert(l, chunk, row_ids, info);
}

ErrorData GraftProllyIndex::Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids) {
	IndexAppendInfo info;
	return Insert(l, chunk, row_ids, info);
}

ErrorData GraftProllyIndex::Insert(IndexLock &l, DataChunk &chunk, Vector &row_ids, IndexAppendInfo &info) {
	if (chunk.size() == 0) {
		return ErrorData();
	}
	auto rid_values = row_ids.Values<row_t>();

	if (mode == ProllyMode::CONTENT_MULTISET) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			auto rid_entry = rid_values[i];
			if (rid_entry.IsValid()) {
				pending_multiset_insert_row_ids.insert(rid_entry.GetValue());
			}
		}
		return ErrorData();
	}

	DataChunk expr_chunk;
	expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(chunk, expr_chunk);

	vector<pair<string, row_t>> inserted_entries;
	inserted_entries.reserve(chunk.size());

	for (idx_t i = 0; i < chunk.size(); i++) {
		if (HasNullKey(expr_chunk, i)) {
			continue;
		}
		auto rid_entry = rid_values[i];
		if (!rid_entry.IsValid()) {
			continue;
		}
		row_t rid = rid_entry.GetValue();
		string key = ProllyKeyCodec::EncodeKeyFromChunk(expr_chunk, i);

		if (IsUnique() && info.append_mode != IndexAppendMode::INSERT_DUPLICATES) {
			if (KeyExistsEffectiveLocked(key, info)) {
				if (info.append_mode == IndexAppendMode::IGNORE_DUPLICATES) {
					continue;
				}
				// Revert earlier rows from this same chunk on constraint failure.
				for (const auto &rev : inserted_entries) {
					auto it = pk_overlay.find(rev.first);
					if (it != pk_overlay.end()) {
						RemoveRowIdFromLeafEntry(it->second.entry, rev.second);
						if (it->second.entry.multiplicity == 0) {
							ProllyLeafEntry dummy;
							if (ProllyTree::Lookup(GetNodeStore(), base_root, rev.first, dummy)) {
								it->second.is_deleted = true;
								it->second.hash_pending = false;
							} else {
								pk_overlay.erase(it);
							}
						}
					}
					pending_hash_row_ids.erase(rev.second);
				}
				return ErrorData(ExceptionType::CONSTRAINT,
				                 FormatConstraintErrorMessage(VerifyExistenceType::APPEND, FormatKeyError(chunk, i)));
			}
		}

		auto it = pk_overlay.find(key);
		if (it == pk_overlay.end()) {
			ProllyLeafEntry base_entry;
			bool has_base = ProllyTree::Lookup(GetNodeStore(), base_root, key, base_entry);
			PkOverlayRecord rec;
			rec.is_deleted = false;
			rec.hash_pending = true;
			if (has_base && !IsUnique()) {
				rec.entry = std::move(base_entry);
				AddRowIdToLeafEntry(rec.entry, rid);
			} else {
				rec.entry.key = key;
				rec.entry.row_id = rid;
				rec.entry.multiplicity = 1;
			}
			pk_overlay.emplace(key, std::move(rec));
		} else {
			if (it->second.is_deleted || IsUnique()) {
				it->second.is_deleted = false;
				it->second.hash_pending = true;
				it->second.entry.key = key;
				it->second.entry.row_id = rid;
				it->second.entry.multiplicity = 1;
				it->second.entry.extra_row_ids.clear();
			} else {
				it->second.hash_pending = true;
				AddRowIdToLeafEntry(it->second.entry, rid);
			}
		}
		pending_hash_row_ids.insert(rid);
		inserted_entries.emplace_back(std::move(key), rid);
	}

	return ErrorData();
}

void GraftProllyIndex::VerifyAppend(DataChunk &chunk, IndexAppendInfo &info, optional_ptr<ConflictManager> manager) {
	if (manager) {
		VerifyConstraint(chunk, info, *manager);
		return;
	}
	ConflictManager local_manager(VerifyExistenceType::APPEND, chunk.size());
	VerifyConstraint(chunk, info, local_manager);
}

void GraftProllyIndex::VerifyConstraint(DataChunk &chunk, IndexAppendInfo &info, ConflictManager &manager) {
	if (mode == ProllyMode::CONTENT_MULTISET || chunk.size() == 0) {
		manager.FinishLookup();
		return;
	}
	IndexLock l(*this);
	DataChunk expr_chunk;
	expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(chunk, expr_chunk);

	optional_idx conflict_idx;
	for (idx_t i = 0; !conflict_idx.IsValid() && i < chunk.size(); i++) {
		if (HasNullKey(expr_chunk, i)) {
			if (manager.AddNull(i)) {
				conflict_idx = i;
			}
			continue;
		}
		string key = ProllyKeyCodec::EncodeKeyFromChunk(expr_chunk, i);
		ProllyLeafEntry found;
		if (!LookupEffectiveLocked(key, found)) {
			continue;
		}
		// Skip hits that exist in delete_indexes (deleted within the same statement/tx).
		bool in_delete = false;
		for (const auto &del_ref : info.delete_indexes) {
			const auto &del_idx = del_ref.get();
			if (del_idx.GetIndexType() == TYPE_NAME && del_idx.Cast<GraftProllyIndex>().KeyExistsInIndex(key)) {
				in_delete = true;
				break;
			}
		}
		if (in_delete) {
			continue;
		}
		if (manager.AddHit(i, found.row_id)) {
			conflict_idx = i;
		}
		if (!found.extra_row_ids.empty()) {
			manager.AddSecondHit(i, found.extra_row_ids[0]);
		}
	}
	manager.FinishLookup();
	if (conflict_idx.IsValid()) {
		string key_str = FormatKeyError(chunk, conflict_idx.GetIndex());
		throw ConstraintException(FormatConstraintErrorMessage(manager.GetVerifyExistenceType(), key_str));
	}
}

idx_t GraftProllyIndex::TryDelete(IndexLock &state, DataChunk &entries, Vector &row_identifiers,
                                  optional_ptr<SelectionVector> deleted_sel,
                                  optional_ptr<SelectionVector> non_deleted_sel) {
	if (entries.size() == 0) {
		return 0;
	}
	auto rid_values = row_identifiers.Values<row_t>();
	idx_t deleted_count = 0;
	idx_t non_deleted_count = 0;

	if (mode == ProllyMode::CONTENT_MULTISET) {
		for (idx_t i = 0; i < entries.size(); i++) {
			auto rid_entry = rid_values[i];
			if (rid_entry.IsValid()) {
				pending_multiset_insert_row_ids.erase(rid_entry.GetValue());
			}
			if (deleted_sel) {
				deleted_sel->set_index(deleted_count, i);
			}
			deleted_count++;
		}
		return deleted_count;
	}

	DataChunk expr_chunk;
	expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	ExecuteExpressions(entries, expr_chunk);

	for (idx_t i = 0; i < entries.size(); i++) {
		if (HasNullKey(expr_chunk, i)) {
			if (deleted_sel) {
				deleted_sel->set_index(deleted_count, i);
			}
			deleted_count++;
			continue;
		}
		auto rid_entry = rid_values[i];
		if (!rid_entry.IsValid()) {
			continue;
		}
		row_t rid = rid_entry.GetValue();
		pending_hash_row_ids.erase(rid);
		string key = ProllyKeyCodec::EncodeKeyFromChunk(expr_chunk, i);

		bool existed = false;
		auto it = pk_overlay.find(key);
		if (it != pk_overlay.end()) {
			if (!it->second.is_deleted && it->second.entry.multiplicity > 0) {
				if (IsUnique()) {
					if (it->second.entry.row_id == rid) {
						existed = true;
						it->second.is_deleted = true;
						it->second.hash_pending = false;
						it->second.entry.multiplicity = 0;
						it->second.entry.extra_row_ids.clear();
					}
				} else {
					idx_t before = it->second.entry.multiplicity;
					RemoveRowIdFromLeafEntry(it->second.entry, rid);
					existed = (it->second.entry.multiplicity < before);
					if (it->second.entry.multiplicity == 0) {
						it->second.is_deleted = true;
					}
				}
			}
		} else {
			ProllyLeafEntry base_e;
			if (ProllyTree::Lookup(GetNodeStore(), base_root, key, base_e)) {
				if (IsUnique()) {
					if (base_e.row_id == rid) {
						existed = true;
						PkOverlayRecord del_rec;
						del_rec.is_deleted = true;
						del_rec.entry.key = key;
						del_rec.entry.multiplicity = 0;
						pk_overlay.emplace(key, std::move(del_rec));
					}
				} else {
					idx_t before = base_e.multiplicity;
					RemoveRowIdFromLeafEntry(base_e, rid);
					if (base_e.multiplicity < before) {
						existed = true;
						PkOverlayRecord rec;
						rec.is_deleted = (base_e.multiplicity == 0);
						rec.entry = std::move(base_e);
						pk_overlay.emplace(key, std::move(rec));
					}
				}
			}
		}

		if (existed) {
			if (deleted_sel) {
				deleted_sel->set_index(deleted_count, i);
			}
			deleted_count++;
		} else {
			if (non_deleted_sel) {
				non_deleted_sel->set_index(non_deleted_count, i);
			}
			non_deleted_count++;
		}
	}
	return deleted_count;
}

bool GraftProllyIndex::MergeIndexes(IndexLock &state, BoundIndex &other_index) {
	auto &other = other_index.Cast<GraftProllyIndex>();
	IndexLock other_lock(other);

	if (mode == ProllyMode::CONTENT_MULTISET) {
		for (const auto &kv : other.multiset_overlay) {
			auto &dst = multiset_overlay[kv.first];
			dst.count_delta += kv.second.count_delta;
			for (row_t r : kv.second.added_row_ids) {
				dst.added_row_ids.push_back(r);
			}
			for (row_t r : kv.second.removed_row_ids) {
				dst.removed_row_ids.insert(r);
			}
		}
		for (row_t r : other.pending_multiset_insert_row_ids) {
			pending_multiset_insert_row_ids.insert(r);
		}
		return true;
	}

	auto merge_leaf_entry = [&](const ProllyLeafEntry &src) -> bool {
		ProllyLeafEntry existing;
		if (IsUnique() && LookupEffectiveLocked(src.key, existing)) {
			return false;
		}
		auto it = pk_overlay.find(src.key);
		if (it == pk_overlay.end()) {
			PkOverlayRecord rec;
			rec.is_deleted = false;
			rec.hash_pending = src.row_hash.IsZero();
			rec.entry = src;
			pk_overlay.emplace(src.key, std::move(rec));
		} else {
			if (it->second.is_deleted) {
				it->second.is_deleted = false;
				it->second.entry = src;
			} else {
				AddRowIdToLeafEntry(it->second.entry, src.row_id);
				for (row_t r : src.extra_row_ids) {
					AddRowIdToLeafEntry(it->second.entry, r);
				}
			}
		}
		return true;
	};

	bool ok = true;
	ProllyTree::FullScan(other.GetNodeStore(), other.base_root, [&](const ProllyLeafEntry &e) {
		if (other.pk_overlay.find(e.key) != other.pk_overlay.end()) {
			return true;
		}
		if (!merge_leaf_entry(e)) {
			ok = false;
			return false;
		}
		return true;
	});
	if (!ok) {
		return false;
	}
	for (const auto &kv : other.pk_overlay) {
		if (kv.second.is_deleted) {
			continue;
		}
		if (!merge_leaf_entry(kv.second.entry)) {
			return false;
		}
	}
	for (row_t r : other.pending_hash_row_ids) {
		pending_hash_row_ids.insert(r);
	}
	return true;
}

void GraftProllyIndex::Vacuum(IndexLock &l) {
	// Immutable CoW Prolly nodes do not suffer slab fragmentation; nothing to vacuum in-place.
}

void GraftProllyIndex::ResetStorage(IndexLock &index_lock) {
	if (!is_in_memory_only && !base_root.IsEmpty()) {
		// In non-CoW mode, inform block manager that old tree blocks are no longer referenced.
		// In CoW mode, MarkBlockAsModified is a safe no-op (VACUUM BRANCHES GC reclaims unreachable blocks).
		auto &bm = table_io_manager.GetIndexBlockManager();
		vector<block_id_t> blocks;
		ProllyTree::CollectAllTreeNodeBlocks(GetNodeStore(), base_root, blocks);
		for (auto bid : blocks) {
			bm.MarkBlockAsModified(bid);
		}
	}
	base_root = ProllyRootInfo();
	base_root.mode = mode;
	pk_overlay.clear();
	multiset_overlay.clear();
	pending_hash_row_ids.clear();
	pending_multiset_insert_row_ids.clear();
	multiset_pre_update_hashes.clear();
	needs_full_rebuild = false;
	if (mem_store) {
		mem_store->Clear();
	}
}

void GraftProllyIndex::DisownStorage(IndexLock &index_lock) {
	base_root = ProllyRootInfo();
	base_root.mode = mode;
	pk_overlay.clear();
	multiset_overlay.clear();
	pending_hash_row_ids.clear();
	pending_multiset_insert_row_ids.clear();
	multiset_pre_update_hashes.clear();
	needs_full_rebuild = false;
	if (mem_store) {
		mem_store->Clear();
	}
}

unique_ptr<BoundIndex> GraftProllyIndex::CreateEmptyCopy(IndexConstraintType constraint_type) const {
	vector<unique_ptr<Expression>> copied_exprs;
	copied_exprs.reserve(unbound_expressions.size());
	for (const auto &expr : unbound_expressions) {
		copied_exprs.push_back(expr->Copy());
	}
	return make_uniq<GraftProllyIndex>(name, constraint_type, column_ids, table_io_manager, copied_exprs, db, mode,
	                                   IndexStorageInfo(), /*force_in_memory=*/true);
}

ErrorData GraftProllyIndex::MergeCheckpointDelta(IndexDeltaType type, BoundIndex &delta_index) {
	auto &delta = delta_index.Cast<GraftProllyIndex>();
	IndexLock l(*this);
	IndexLock dl(delta);
	if (type == IndexDeltaType::ADDED_DATA_DURING_CHECKPOINT) {
		for (const auto &kv : delta.pk_overlay) {
			if (kv.second.is_deleted) {
				continue;
			}
			pk_overlay[kv.first] = kv.second;
		}
		for (row_t r : delta.pending_hash_row_ids) {
			pending_hash_row_ids.insert(r);
		}
		for (row_t r : delta.pending_multiset_insert_row_ids) {
			pending_multiset_insert_row_ids.insert(r);
		}
		return ErrorData();
	}
	if (type == IndexDeltaType::REMOVED_DATA_DURING_CHECKPOINT) {
		for (const auto &kv : delta.pk_overlay) {
			if (kv.second.is_deleted) {
				continue;
			}
			PkOverlayRecord del_rec;
			del_rec.is_deleted = true;
			del_rec.entry.key = kv.first;
			del_rec.entry.multiplicity = 0;
			pk_overlay[kv.first] = std::move(del_rec);
		}
		return ErrorData();
	}
	return ErrorData();
}

idx_t GraftProllyIndex::GetInMemorySize(IndexLock &state) const {
	idx_t sz = pk_overlay.size() * 96 + multiset_overlay.size() * 64 + pending_hash_row_ids.size() * 8 +
	           pending_multiset_insert_row_ids.size() * 8;
	if (mem_store) {
		sz += mem_store->TotalBytes();
	}
	return sz;
}

void GraftProllyIndex::Verify(IndexLock &l) {
	string prev_key;
	bool first = true;
	ProllyTree::FullScan(GetNodeStore(), base_root, [&](const ProllyLeafEntry &e) {
		if (!first && e.key <= prev_key) {
			throw InternalException("Prolly index key order violated");
		}
		prev_key = e.key;
		first = false;
		return true;
	});
}

void GraftProllyIndex::VerifyAllocations(IndexLock &l) {
	// Immutable node store requires no slab allocation verification.
}

string GraftProllyIndex::ToString(IndexLock &l, bool display_ascii) {
	return StringUtil::Format("GraftProllyIndex(name=%s, mode=%s, rows=%llu, level=%u, hash=%s, overlay=%llu)",
	                          name.GetIdentifierName(), mode == ProllyMode::PK ? "PK" : "MULTISET",
	                          static_cast<unsigned long long>(base_root.row_count), base_root.root_level,
	                          base_root.root_merkle_hash.ToHex(),
	                          static_cast<unsigned long long>(pk_overlay.size() + multiset_overlay.size()));
}

//===--------------------------------------------------------------------===//
// Index Scans (=, IN, >, >=, <, <=, BETWEEN)
//===--------------------------------------------------------------------===//
unique_ptr<IndexScanState> GraftProllyIndex::TryInitializeScan(const Expression &expr,
                                                               const Expression &filter_expr) const {
	if (mode == ProllyMode::CONTENT_MULTISET || UnboundExpressionCount() != 1) {
		return nullptr;
	}

	auto cmp_type = filter_expr.GetExpressionType();
	bool is_simple_cmp =
	    cmp_type == ExpressionType::COMPARE_EQUAL || cmp_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
	    cmp_type == ExpressionType::COMPARE_GREATERTHAN || cmp_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
	    cmp_type == ExpressionType::COMPARE_LESSTHAN || cmp_type == ExpressionType::COMPARE_LESSTHANOREQUALTO;
	if (is_simple_cmp && filter_expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &comparison = filter_expr.Cast<BoundFunctionExpression>();
		const auto &left = BoundComparisonExpression::Left(comparison);
		const auto &right = BoundComparisonExpression::Right(comparison);

		const Expression *const_side = nullptr;
		if (left.Equals(expr) && right.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
			const_side = &right;
		} else if (right.Equals(expr) && left.GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
			const_side = &left;
			cmp_type = FlipComparisonExpression(cmp_type);
		}
		if (!const_side) {
			return nullptr;
		}

		auto constant_value = const_side->Cast<BoundConstantExpression>().GetValue();
		if (constant_value.IsNull()) {
			return nullptr;
		}
		auto casted = constant_value.DefaultCastAs(logical_types[0]);
		string encoded = ProllyKeyCodec::EncodeSingleValue(casted);

		auto state = make_uniq<ProllyIndexScanState>();
		if (cmp_type == ExpressionType::COMPARE_EQUAL || cmp_type == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			state->is_equal = true;
			state->lower_key = encoded;
			state->upper_key = encoded;
			state->lower_inclusive = true;
			state->upper_inclusive = true;
			return std::move(state);
		}
		if (cmp_type == ExpressionType::COMPARE_GREATERTHAN ||
		    cmp_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
			state->lower_key = encoded;
			state->lower_inclusive = (cmp_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO);
			return std::move(state);
		}
		if (cmp_type == ExpressionType::COMPARE_LESSTHAN || cmp_type == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
			state->upper_key = encoded;
			state->upper_inclusive = (cmp_type == ExpressionType::COMPARE_LESSTHANOREQUALTO);
			return std::move(state);
		}
		return nullptr;
	}

	if (filter_expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
		auto &between = filter_expr.Cast<BoundFunctionExpression>();
		if (!BoundBetweenExpression::Input(between).Equals(expr)) {
			return nullptr;
		}
		auto &lb = BoundBetweenExpression::LowerBound(between);
		auto &ub = BoundBetweenExpression::UpperBound(between);
		if (lb.GetExpressionType() != ExpressionType::VALUE_CONSTANT ||
		    ub.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			return nullptr;
		}
		auto lv = lb.Cast<BoundConstantExpression>().GetValue();
		auto uv = ub.Cast<BoundConstantExpression>().GetValue();
		if (lv.IsNull() || uv.IsNull()) {
			return nullptr;
		}
		auto state = make_uniq<ProllyIndexScanState>();
		state->lower_key = ProllyKeyCodec::EncodeSingleValue(lv.DefaultCastAs(logical_types[0]));
		state->upper_key = ProllyKeyCodec::EncodeSingleValue(uv.DefaultCastAs(logical_types[0]));
		state->lower_inclusive = BoundBetweenExpression::LowerInclusive(between);
		state->upper_inclusive = BoundBetweenExpression::UpperInclusive(between);
		return std::move(state);
	}

	return nullptr;
}

bool GraftProllyIndex::Scan(IndexScanState &state_p, idx_t max_count, set<row_t> &row_ids) const {
	auto &state = state_p.Cast<ProllyIndexScanState>();
	IndexLock l(*this);

	if (state.is_equal) {
		ProllyLeafEntry found;
		if (LookupEffectiveLocked(state.lower_key, found)) {
			return CollectLeafRowIds(found, max_count, row_ids);
		}
		return true;
	}

	// Range scan across base tree (skipping keys overridden in pk_overlay) + pk_overlay entries in range.
	bool within_limit = true;
	ProllyTree::RangeScan(GetNodeStore(), base_root, state.lower_key, state.lower_inclusive, state.upper_key,
	                      state.upper_inclusive, [&](const ProllyLeafEntry &e) {
		                      if (pk_overlay.find(e.key) != pk_overlay.end()) {
			                      return true;
		                      }
		                      if (!CollectLeafRowIds(e, max_count, row_ids)) {
			                      within_limit = false;
			                      return false;
		                      }
		                      return true;
	                      });
	if (!within_limit) {
		return false;
	}

	auto it = state.lower_key.empty() ? pk_overlay.begin() : pk_overlay.lower_bound(state.lower_key);
	for (; it != pk_overlay.end(); ++it) {
		const auto &k = it->first;
		if (!state.lower_key.empty() && !state.lower_inclusive && k == state.lower_key) {
			continue;
		}
		if (!state.upper_key.empty()) {
			if (state.upper_inclusive ? (k > state.upper_key) : (k >= state.upper_key)) {
				break;
			}
		}
		if (it->second.is_deleted) {
			continue;
		}
		if (!CollectLeafRowIds(it->second.entry, max_count, row_ids)) {
			return false;
		}
	}
	return true;
}

//===--------------------------------------------------------------------===//
// DML / Update / Multiset / Rebuild / Sync Hooks
//===--------------------------------------------------------------------===//
void GraftProllyIndex::MarkRowsUpdated(const vector<row_t> &row_ids) {
	if (row_ids.empty()) {
		return;
	}
	IndexLock l(*this);
	for (row_t r : row_ids) {
		pending_hash_row_ids.insert(r);
	}
}

void GraftProllyIndex::MarkRowsAppended(row_t row_start, idx_t count) {
	if (count == 0 || mode != ProllyMode::CONTENT_MULTISET) {
		return;
	}
	IndexLock l(*this);
	for (idx_t i = 0; i < count; i++) {
		pending_multiset_insert_row_ids.insert(row_start + static_cast<row_t>(i));
	}
}

void GraftProllyIndex::MarkNeedsFullRebuild() {
	IndexLock l(*this);
	needs_full_rebuild = true;
}

static void FetchRowsByIds(DuckTableEntry &table, optional_ptr<DuckTransaction> tx, const vector<row_t> &row_ids,
                           const vector<StorageIndex> &col_ids, const vector<LogicalType> &fetch_types,
                           const std::function<void(DataChunk &, idx_t)> &on_chunk) {
	if (row_ids.empty()) {
		return;
	}
	vector<row_t> sorted_rids = row_ids;
	std::sort(sorted_rids.begin(), sorted_rids.end());
	sorted_rids.erase(std::unique(sorted_rids.begin(), sorted_rids.end()), sorted_rids.end());

	auto &dt = table.GetStorage();
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), fetch_types);

	idx_t pos = 0;
	while (pos < sorted_rids.size()) {
		idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, sorted_rids.size() - pos);
		Vector rid_vec(LogicalType::ROW_TYPE);
		auto rid_data = FlatVector::GetDataMutable<row_t>(rid_vec);
		for (idx_t i = 0; i < batch; i++) {
			rid_data[i] = sorted_rids[pos + i];
		}
		chunk.Reset();
		ColumnFetchState fetch_state;
		if (tx) {
			dt.Fetch(*tx, chunk, col_ids, rid_vec, batch, fetch_state);
		} else {
			dt.FetchCommitted(chunk, col_ids, rid_vec, batch, fetch_state);
		}
		if (chunk.size() > 0) {
			on_chunk(chunk, chunk.size());
		}
		pos += batch;
	}
}

void GraftProllyIndex::RecordMultisetDeletes(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids) {
	if (mode != ProllyMode::CONTENT_MULTISET || row_ids.empty()) {
		return;
	}
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	if (phys_count == 0) {
		return;
	}
	vector<string> sorted_names;
	vector<idx_t> sorted_phys;
	ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

	vector<StorageIndex> col_ids;
	vector<LogicalType> fetch_types;
	col_ids.reserve(phys_count + 1);
	fetch_types.reserve(phys_count + 1);
	for (idx_t c = 0; c < phys_count; c++) {
		col_ids.emplace_back(c);
		fetch_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
	}
	col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	fetch_types.push_back(LogicalType::ROW_TYPE);

	IndexLock l(*this);
	// Force-fetch old values since DeleteInfo has already marked them deleted for this tx.
	vector<row_t> sorted_rids = row_ids;
	std::sort(sorted_rids.begin(), sorted_rids.end());
	sorted_rids.erase(std::unique(sorted_rids.begin(), sorted_rids.end()), sorted_rids.end());

	auto &dt = table.GetStorage();
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), fetch_types);

	idx_t pos = 0;
	while (pos < sorted_rids.size()) {
		idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, sorted_rids.size() - pos);
		Vector rid_vec(LogicalType::ROW_TYPE);
		auto rid_data = FlatVector::GetDataMutable<row_t>(rid_vec);
		for (idx_t i = 0; i < batch; i++) {
			rid_data[i] = sorted_rids[pos + i];
		}
		chunk.Reset();
		ColumnFetchState fetch_state;
		fetch_state.fetch_type = FetchType::FORCE_FETCH;
		dt.Fetch(tx, chunk, col_ids, rid_vec, batch, fetch_state);
		for (idx_t r = 0; r < chunk.size(); r++) {
			row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
			if (pending_multiset_insert_row_ids.erase(rid) > 0) {
				// Inserted and deleted before ever being hashed into overlay: net zero.
				continue;
			}
			ProllyHash h = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
			string key = h.ToKeyBytes();
			auto &rec = multiset_overlay[key];
			rec.count_delta -= 1;
			rec.removed_row_ids.insert(rid);
		}
		pos += batch;
	}
}

void GraftProllyIndex::RecordMultisetPreUpdate(DuckTableEntry &table, DuckTransaction &tx,
                                               const vector<row_t> &row_ids) {
	if (mode != ProllyMode::CONTENT_MULTISET || row_ids.empty()) {
		return;
	}
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	if (phys_count == 0) {
		return;
	}
	vector<string> sorted_names;
	vector<idx_t> sorted_phys;
	ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

	vector<StorageIndex> col_ids;
	vector<LogicalType> fetch_types;
	col_ids.reserve(phys_count + 1);
	fetch_types.reserve(phys_count + 1);
	for (idx_t c = 0; c < phys_count; c++) {
		col_ids.emplace_back(c);
		fetch_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
	}
	col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	fetch_types.push_back(LogicalType::ROW_TYPE);

	IndexLock l(*this);
	FetchRowsByIds(table, tx, row_ids, col_ids, fetch_types, [&](DataChunk &chunk, idx_t count) {
		for (idx_t r = 0; r < count; r++) {
			row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
			if (pending_multiset_insert_row_ids.count(rid)) {
				continue;
			}
			if (multiset_pre_update_hashes.find(rid) == multiset_pre_update_hashes.end()) {
				multiset_pre_update_hashes.emplace(
				    rid, ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys));
			}
		}
	});
}

void GraftProllyIndex::CommitMultisetUpdatedRows(DuckTableEntry &table, DuckTransaction &tx,
                                                 const vector<row_t> &row_ids) {
	if (mode != ProllyMode::CONTENT_MULTISET || row_ids.empty()) {
		return;
	}
	IndexLock l(*this);
	for (row_t rid : row_ids) {
		auto pre_it = multiset_pre_update_hashes.find(rid);
		if (pre_it != multiset_pre_update_hashes.end()) {
			string old_key = pre_it->second.ToKeyBytes();
			auto &rec = multiset_overlay[old_key];
			rec.count_delta -= 1;
			rec.removed_row_ids.insert(rid);
			multiset_pre_update_hashes.erase(pre_it);
			pending_multiset_insert_row_ids.insert(rid);
		}
	}
}

void GraftProllyIndex::FetchAndHashRowsLocked(DuckTableEntry &table, DuckTransaction &tx, const vector<row_t> &row_ids,
                                              bool is_multiset_insert) {
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	if (phys_count == 0 || row_ids.empty()) {
		return;
	}

	vector<string> sorted_names;
	vector<idx_t> sorted_phys;
	ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

	vector<StorageIndex> col_ids;
	vector<LogicalType> fetch_types;
	col_ids.reserve(phys_count + 1);
	fetch_types.reserve(phys_count + 1);
	for (idx_t c = 0; c < phys_count; c++) {
		col_ids.emplace_back(c);
		fetch_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
	}
	col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	fetch_types.push_back(LogicalType::ROW_TYPE);

	DataChunk key_expr_chunk;
	if (!is_multiset_insert && !logical_types.empty()) {
		key_expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
	}

	FetchRowsByIds(table, tx, row_ids, col_ids, fetch_types, [&](DataChunk &chunk, idx_t count) {
		if (!is_multiset_insert) {
			DataChunk table_only;
			table_only.InitializeEmpty(table.GetTypes());
			for (idx_t c = 0; c < phys_count; c++) {
				table_only.data[c].Reference(chunk.data[c]);
			}
			table_only.CheckCardinality(count);
			key_expr_chunk.Reset();
			ExecuteExpressions(table_only, key_expr_chunk);

			for (idx_t r = 0; r < count; r++) {
				if (HasNullKey(key_expr_chunk, r)) {
					continue;
				}
				row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
				string key = ProllyKeyCodec::EncodeKeyFromChunk(key_expr_chunk, r);
				ProllyHash rhash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);

				auto it = pk_overlay.find(key);
				if (it == pk_overlay.end()) {
					PkOverlayRecord rec;
					rec.is_deleted = false;
					rec.hash_pending = false;
					rec.entry.key = key;
					rec.entry.row_hash = rhash;
					rec.entry.row_id = rid;
					rec.entry.multiplicity = 1;
					pk_overlay.emplace(key, std::move(rec));
				} else if (!it->second.is_deleted) {
					it->second.hash_pending = false;
					it->second.entry.row_hash = rhash;
					it->second.entry.row_id = rid;
				}
			}
		} else {
			for (idx_t r = 0; r < count; r++) {
				row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
				ProllyHash rhash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
				string key = rhash.ToKeyBytes();
				auto &rec = multiset_overlay[key];
				rec.count_delta += 1;
				rec.added_row_ids.push_back(rid);
			}
		}
	});
}

void GraftProllyIndex::SyncPendingRowsWithTx(DuckTableEntry &table, DuckTransaction &tx) {
	{
		IndexLock l(*this);
		if (needs_full_rebuild) {
			// Release lock before full table scan + rebuild.
		} else {
			uint64_t current_fp = ProllyKeyCodec::ComputeSchemaFingerprint(table.GetColumns());
			base_root.schema_fingerprint = current_fp;

			if (mode == ProllyMode::PK) {
				if (pending_hash_row_ids.empty()) {
					return;
				}
				vector<row_t> rids(pending_hash_row_ids.begin(), pending_hash_row_ids.end());
				pending_hash_row_ids.clear();
				FetchAndHashRowsLocked(table, tx, rids, false);
			} else {
				if (pending_multiset_insert_row_ids.empty()) {
					return;
				}
				vector<row_t> rids(pending_multiset_insert_row_ids.begin(), pending_multiset_insert_row_ids.end());
				pending_multiset_insert_row_ids.clear();
				FetchAndHashRowsLocked(table, tx, rids, true);
			}
			return;
		}
	}
	RebuildFromTableWithTx(table, tx, false);
}

void GraftProllyIndex::SyncPendingRows(DuckTableEntry &table, optional_ptr<ClientContext> context) {
	{
		IndexLock l(*this);
		if (!needs_full_rebuild && pending_hash_row_ids.empty() && pending_multiset_insert_row_ids.empty()) {
			return;
		}
	}
	if (context && context->transaction.HasActiveTransaction()) {
		auto &tx = DuckTransaction::Get(*context, table.ParentCatalog().GetAttached());
		SyncPendingRowsWithTx(table, tx);
		return;
	}

	// No active transaction (e.g., post-commit autocheckpoint or explicit checkpoint):
	// read committed rows directly via FetchCommitted / TABLE_SCAN_COMMITTED_ROWS with zero transaction locks!
	{
		IndexLock l(*this);
		if (needs_full_rebuild) {
			// Release lock before committed scan + rebuild below.
		} else {
			auto &columns = table.GetColumns();
			idx_t phys_count = columns.PhysicalColumnCount();
			base_root.schema_fingerprint = ProllyKeyCodec::ComputeSchemaFingerprint(columns);

			bool is_multiset = (mode == ProllyMode::CONTENT_MULTISET);
			vector<row_t> rids;
			if (!is_multiset) {
				if (pending_hash_row_ids.empty()) {
					return;
				}
				rids.assign(pending_hash_row_ids.begin(), pending_hash_row_ids.end());
				pending_hash_row_ids.clear();
			} else {
				if (pending_multiset_insert_row_ids.empty()) {
					return;
				}
				rids.assign(pending_multiset_insert_row_ids.begin(), pending_multiset_insert_row_ids.end());
				pending_multiset_insert_row_ids.clear();
			}
			if (phys_count == 0 || rids.empty()) {
				return;
			}

			vector<string> sorted_names;
			vector<idx_t> sorted_phys;
			ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

			vector<StorageIndex> col_ids;
			vector<LogicalType> fetch_types;
			col_ids.reserve(phys_count + 1);
			fetch_types.reserve(phys_count + 1);
			for (idx_t c = 0; c < phys_count; c++) {
				col_ids.emplace_back(c);
				fetch_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
			}
			col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
			fetch_types.push_back(LogicalType::ROW_TYPE);

			DataChunk key_expr_chunk;
			if (!is_multiset && !logical_types.empty()) {
				key_expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
			}

			FetchRowsByIds(table, nullptr, rids, col_ids, fetch_types, [&](DataChunk &chunk, idx_t count) {
				if (!is_multiset) {
					DataChunk table_only;
					table_only.InitializeEmpty(table.GetTypes());
					for (idx_t c = 0; c < phys_count; c++) {
						table_only.data[c].Reference(chunk.data[c]);
					}
					table_only.CheckCardinality(count);
					key_expr_chunk.Reset();
					ExecuteExpressions(table_only, key_expr_chunk);

					for (idx_t r = 0; r < count; r++) {
						if (HasNullKey(key_expr_chunk, r)) {
							continue;
						}
						row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
						string key = ProllyKeyCodec::EncodeKeyFromChunk(key_expr_chunk, r);
						ProllyHash rhash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);

						auto it = pk_overlay.find(key);
						if (it == pk_overlay.end()) {
							PkOverlayRecord rec;
							rec.is_deleted = false;
							rec.hash_pending = false;
							rec.entry.key = key;
							rec.entry.row_hash = rhash;
							rec.entry.row_id = rid;
							rec.entry.multiplicity = 1;
							pk_overlay.emplace(key, std::move(rec));
						} else if (!it->second.is_deleted) {
							it->second.hash_pending = false;
							it->second.entry.row_hash = rhash;
							it->second.entry.row_id = rid;
						}
					}
				} else {
					for (idx_t r = 0; r < count; r++) {
						row_t rid = chunk.GetValue(phys_count, r).GetValue<row_t>();
						ProllyHash rhash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
						string key = rhash.ToKeyBytes();
						auto &rec = multiset_overlay[key];
						rec.count_delta += 1;
						rec.added_row_ids.push_back(rid);
					}
				}
			});
			return;
		}
	}
	RebuildFromTable(table, nullptr, false);
}

void GraftProllyIndex::BuildFromEntriesLocked(vector<ProllyLeafEntry> &entries, uint64_t schema_fp,
                                              bool flush_to_disk) {
	std::sort(entries.begin(), entries.end(),
	          [](const ProllyLeafEntry &a, const ProllyLeafEntry &b) { return a.key < b.key; });

	vector<ProllyLeafEntry> merged;
	merged.reserve(entries.size());
	for (auto &e : entries) {
		if (!merged.empty() && merged.back().key == e.key) {
			if (mode == ProllyMode::CONTENT_MULTISET || !IsUnique()) {
				AddRowIdToLeafEntry(merged.back(), e.row_id);
			} else {
				merged.back() = std::move(e);
			}
		} else {
			merged.push_back(std::move(e));
		}
	}

	pk_overlay.clear();
	multiset_overlay.clear();
	pending_hash_row_ids.clear();
	pending_multiset_insert_row_ids.clear();
	multiset_pre_update_hashes.clear();
	needs_full_rebuild = false;

	if (flush_to_disk || is_in_memory_only) {
		if (!is_in_memory_only && disk_store) {
			disk_store->BeginWriteSession(QueryContext());
		}
		base_root = ProllyTree::BuildFromSorted(GetMutableNodeStore(), mode, merged, schema_fp);
		GetMutableNodeStore().Flush();
	} else {
		// Stage in overlay (will be flushed on next SerializeToDisk / checkpoint).
		base_root = ProllyRootInfo();
		base_root.mode = mode;
		base_root.schema_fingerprint = schema_fp;
		if (mode == ProllyMode::PK) {
			for (auto &e : merged) {
				PkOverlayRecord rec;
				rec.is_deleted = false;
				rec.hash_pending = false;
				string k = e.key;
				rec.entry = std::move(e);
				pk_overlay.emplace(std::move(k), std::move(rec));
			}
		} else {
			for (auto &e : merged) {
				MultisetOverlayRecord rec;
				rec.count_delta = static_cast<int64_t>(e.multiplicity);
				rec.added_row_ids.push_back(e.row_id);
				for (row_t r : e.extra_row_ids) {
					rec.added_row_ids.push_back(r);
				}
				multiset_overlay.emplace(e.key, std::move(rec));
			}
		}
	}
}

void GraftProllyIndex::RebuildFromTableWithTx(DuckTableEntry &table, DuckTransaction &tx, bool flush_to_disk) {
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	uint64_t schema_fp = ProllyKeyCodec::ComputeSchemaFingerprint(columns);

	vector<ProllyLeafEntry> entries;
	if (phys_count > 0) {
		vector<string> sorted_names;
		vector<idx_t> sorted_phys;
		ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

		vector<StorageIndex> col_ids;
		vector<LogicalType> scan_types;
		col_ids.reserve(phys_count + 1);
		scan_types.reserve(phys_count + 1);
		for (idx_t c = 0; c < phys_count; c++) {
			col_ids.emplace_back(c);
			scan_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
		}
		col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		scan_types.push_back(LogicalType::ROW_TYPE);

		auto &dt = table.GetStorage();
		TableScanState scan_state;
		auto locked_ctx = tx.context.lock();
		unique_ptr<Connection> fallback_conn;
		ClientContext *scan_ctx = locked_ctx.get();
		if (!scan_ctx) {
			fallback_conn = make_uniq<Connection>(Connection::CreateInternal(table.ParentCatalog().GetDatabase()));
			scan_ctx = fallback_conn->context.get();
		}
		dt.InitializeScan(*scan_ctx, tx, scan_state, col_ids);

		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), scan_types);

		DataChunk key_expr_chunk;
		if (mode == ProllyMode::PK && !logical_types.empty()) {
			key_expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
		}

		while (true) {
			chunk.Reset();
			dt.Scan(tx, chunk, scan_state);
			if (chunk.size() == 0) {
				break;
			}
			if (mode == ProllyMode::PK) {
				DataChunk table_only;
				table_only.InitializeEmpty(table.GetTypes());
				for (idx_t c = 0; c < phys_count; c++) {
					table_only.data[c].Reference(chunk.data[c]);
				}
				table_only.CheckCardinality(chunk.size());
				key_expr_chunk.Reset();
				ExecuteExpressions(table_only, key_expr_chunk);

				for (idx_t r = 0; r < chunk.size(); r++) {
					if (HasNullKey(key_expr_chunk, r)) {
						continue;
					}
					ProllyLeafEntry e;
					e.key = ProllyKeyCodec::EncodeKeyFromChunk(key_expr_chunk, r);
					e.row_hash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
					e.row_id = chunk.GetValue(phys_count, r).GetValue<row_t>();
					e.multiplicity = 1;
					entries.push_back(std::move(e));
				}
			} else {
				for (idx_t r = 0; r < chunk.size(); r++) {
					ProllyLeafEntry e;
					e.row_hash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
					e.key = e.row_hash.ToKeyBytes();
					e.row_id = chunk.GetValue(phys_count, r).GetValue<row_t>();
					e.multiplicity = 1;
					entries.push_back(std::move(e));
				}
			}
		}
	}

	IndexLock l(*this);
	BuildFromEntriesLocked(entries, schema_fp, flush_to_disk);
}

void GraftProllyIndex::RebuildFromTable(DuckTableEntry &table, optional_ptr<ClientContext> context,
                                        bool flush_to_disk) {
	if (context && context->transaction.HasActiveTransaction()) {
		auto &tx = DuckTransaction::Get(*context, table.ParentCatalog().GetAttached());
		RebuildFromTableWithTx(table, tx, flush_to_disk);
		return;
	}

	// Lock-free committed row scan (safe during post-commit autocheckpoint and checkpoint).
	auto &columns = table.GetColumns();
	idx_t phys_count = columns.PhysicalColumnCount();
	uint64_t schema_fp = ProllyKeyCodec::ComputeSchemaFingerprint(columns);

	vector<ProllyLeafEntry> entries;
	if (phys_count > 0) {
		vector<string> sorted_names;
		vector<idx_t> sorted_phys;
		ProllyKeyCodec::BuildCanonicalColumnOrder(columns, sorted_names, sorted_phys);

		vector<StorageIndex> col_ids;
		vector<LogicalType> scan_types;
		col_ids.reserve(phys_count + 1);
		scan_types.reserve(phys_count + 1);
		for (idx_t c = 0; c < phys_count; c++) {
			col_ids.emplace_back(c);
			scan_types.push_back(columns.GetColumn(PhysicalIndex(c)).Type());
		}
		col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		scan_types.push_back(LogicalType::ROW_TYPE);

		auto &dt = table.GetStorage();
		const auto &row_groups = dt.GetRowGroupCollection();
		CreateIndexScanState scan_state;
		scan_state.Initialize(col_ids, nullptr);
		QueryContext qctx;
		row_groups->InitializeScan(qctx, scan_state.table_state, col_ids, nullptr);
		row_groups->InitializeCreateIndexScan(scan_state);

		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), scan_types);

		DataChunk key_expr_chunk;
		if (mode == ProllyMode::PK && !logical_types.empty()) {
			key_expr_chunk.Initialize(Allocator::DefaultAllocator(), logical_types);
		}

		while (true) {
			chunk.Reset();
			scan_state.table_state.Scan(chunk, TableScanType::TABLE_SCAN_COMMITTED_ROWS, scan_state.segment_lock);
			if (chunk.size() == 0) {
				break;
			}
			if (mode == ProllyMode::PK) {
				DataChunk table_only;
				table_only.InitializeEmpty(table.GetTypes());
				for (idx_t c = 0; c < phys_count; c++) {
					table_only.data[c].Reference(chunk.data[c]);
				}
				table_only.CheckCardinality(chunk.size());
				key_expr_chunk.Reset();
				ExecuteExpressions(table_only, key_expr_chunk);

				for (idx_t r = 0; r < chunk.size(); r++) {
					if (HasNullKey(key_expr_chunk, r)) {
						continue;
					}
					ProllyLeafEntry e;
					e.key = ProllyKeyCodec::EncodeKeyFromChunk(key_expr_chunk, r);
					e.row_hash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
					e.row_id = chunk.GetValue(phys_count, r).GetValue<row_t>();
					e.multiplicity = 1;
					entries.push_back(std::move(e));
				}
			} else {
				for (idx_t r = 0; r < chunk.size(); r++) {
					ProllyLeafEntry e;
					e.row_hash = ProllyKeyCodec::ComputeRowHashFromChunk(chunk, r, sorted_names, sorted_phys);
					e.key = e.row_hash.ToKeyBytes();
					e.row_id = chunk.GetValue(phys_count, r).GetValue<row_t>();
					e.multiplicity = 1;
					entries.push_back(std::move(e));
				}
			}
		}
	}

	IndexLock l(*this);
	BuildFromEntriesLocked(entries, schema_fp, flush_to_disk);
}

//===--------------------------------------------------------------------===//
// Overlay Materialization, Effective Snapshot, Serialization & GC
//===--------------------------------------------------------------------===//
vector<ProllyMutation> GraftProllyIndex::BuildSortedMutationsLocked() const {
	vector<ProllyMutation> muts;
	if (mode == ProllyMode::PK) {
		muts.reserve(pk_overlay.size());
		for (const auto &kv : pk_overlay) {
			ProllyMutation m;
			if (kv.second.is_deleted || kv.second.entry.multiplicity == 0) {
				m.op = ProllyMutationOp::DELETE_KEY;
				m.entry.key = kv.first;
			} else {
				m.op = ProllyMutationOp::UPSERT;
				m.entry = kv.second.entry;
			}
			muts.push_back(std::move(m));
		}
		return muts;
	}

	muts.reserve(multiset_overlay.size());
	for (const auto &kv : multiset_overlay) {
		ProllyLeafEntry resolved;
		if (!LookupEffectiveLocked(kv.first, resolved)) {
			ProllyMutation m;
			m.op = ProllyMutationOp::DELETE_KEY;
			m.entry.key = kv.first;
			muts.push_back(std::move(m));
		} else {
			ProllyMutation m;
			m.op = ProllyMutationOp::UPSERT;
			m.entry = std::move(resolved);
			muts.push_back(std::move(m));
		}
	}
	return muts;
}

void GraftProllyIndex::FlushOverlayToStoreLocked(QueryContext context) {
	auto muts = BuildSortedMutationsLocked();
	if (muts.empty()) {
		return;
	}
	if (!is_in_memory_only && disk_store) {
		disk_store->BeginWriteSession(context);
	}
	base_root =
	    ProllyTree::ApplySortedMutations(GetMutableNodeStore(), base_root, mode, muts, base_root.schema_fingerprint);
	GetMutableNodeStore().Flush();
	pk_overlay.clear();
	multiset_overlay.clear();
}

GraftProllyIndex::EffectiveSnapshot GraftProllyIndex::GetEffectiveSnapshot() const {
	IndexLock l(*this);
	EffectiveSnapshot snap;
	bool has_overlay = (mode == ProllyMode::PK) ? !pk_overlay.empty() : !multiset_overlay.empty();
	if (!has_overlay) {
		snap.store = &GetNodeStore();
		snap.root = base_root;
		return snap;
	}

	// Splice in-memory overlay onto a transient HybridProllyNodeStore (zero disk writes!).
	snap.transient_store = make_uniq<HybridProllyNodeStore>(GetNodeStore());
	auto muts = BuildSortedMutationsLocked();
	snap.root =
	    ProllyTree::ApplySortedMutations(*snap.transient_store, base_root, mode, muts, base_root.schema_fingerprint);
	snap.store = snap.transient_store.get();
	return snap;
}

ProllyRootInfo GraftProllyIndex::GetBaseRoot() const {
	IndexLock l(*this);
	return base_root;
}

IndexStorageInfo GraftProllyIndex::SerializeToDisk(QueryContext context, const case_insensitive_map_t<Value> &options) {
	IndexLock l(*this);
	FlushOverlayToStoreLocked(context);
	IndexStorageInfo info(name);
	WriteRootInfo(base_root, info);
	if (is_auto_managed) {
		info.options["prolly_auto"] = Value::BOOLEAN(true);
	}
	return info;
}

IndexStorageInfo GraftProllyIndex::SerializeToWAL(const case_insensitive_map_t<Value> &options) {
	IndexLock l(*this);
	IndexStorageInfo info(name);
	WriteRootInfo(base_root, info);
	if (is_auto_managed) {
		info.options["prolly_auto"] = Value::BOOLEAN(true);
	}
	return info;
}

void GraftProllyIndex::CollectReachableBlocks(unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes,
                                              unordered_set<block_id_t> &live_blocks) const {
	IndexLock l(*this);
	if (is_in_memory_only || base_root.IsEmpty()) {
		return;
	}
	ProllyTree::CollectReachableBlocks(GetNodeStore(), base_root, visited_nodes, live_blocks);
}

void GraftProllyIndex::CollectReachableBlocksFromStorageInfo(
    BlockManager &block_manager, const IndexStorageInfo &info,
    unordered_set<ProllyNodePtr, ProllyNodePtrHash> &visited_nodes, unordered_set<block_id_t> &live_blocks) {
	ProllyRootInfo root;
	if (!ParseRootInfo(info, root) || root.IsEmpty()) {
		return;
	}
	DuckDBProllyBlockStore store(block_manager);
	ProllyTree::CollectReachableBlocks(store, root, visited_nodes, live_blocks);
}

//===--------------------------------------------------------------------===//
// DuckDB IndexType Registration (CREATE INDEX ... USING PROLLY)
//===--------------------------------------------------------------------===//
namespace {

class ProllyBuildBindData : public IndexBuildBindData {
public:
	bool sorted = true;
};

class ProllyBuildGlobalState : public IndexBuildGlobalState {
public:
	ProllyBuildGlobalState(ClientContext &context_p, DuckTableEntry &table_p) : context(context_p), table(table_p) {
	}

	ClientContext &context;
	DuckTableEntry &table;
	unique_ptr<GraftProllyIndex> global_index;
	vector<ProllyLeafEntry> entries;
	mutex lock;
};

class ProllyBuildLocalState : public IndexBuildLocalState {
public:
	vector<ProllyLeafEntry> local_entries;
};

unique_ptr<IndexBuildBindData> ProllyBuildBind(IndexBuildBindInput &input) {
	return make_uniq<ProllyBuildBindData>();
}

bool ProllyBuildSort(IndexBuildSortInput &input) {
	return true;
}

unique_ptr<IndexBuildGlobalState> ProllyBuildGlobalInit(IndexBuildInitGlobalStateInput &input) {
	auto state = make_uniq<ProllyBuildGlobalState>(input.context, input.table);
	auto &storage = input.table.GetStorage();
	state->global_index =
	    make_uniq<GraftProllyIndex>(input.info.GetIndexName(), input.info.constraint_type, input.storage_ids,
	                                TableIOManager::Get(storage), input.expressions, storage.db, ProllyMode::PK);
	return std::move(state);
}

unique_ptr<IndexBuildLocalState> ProllyBuildLocalInit(IndexBuildInitLocalStateInput &input) {
	return make_uniq<ProllyBuildLocalState>();
}

void ProllyBuildSink(IndexBuildSinkInput &input, DataChunk &key_chunk, DataChunk &row_chunk) {
	auto &lstate = input.local_state.Cast<ProllyBuildLocalState>();
	auto rid_vals = row_chunk.data[0].Values<row_t>();
	for (idx_t i = 0; i < key_chunk.size(); i++) {
		if (HasNullKey(key_chunk, i)) {
			continue;
		}
		auto rid_e = rid_vals[i];
		if (!rid_e.IsValid()) {
			continue;
		}
		ProllyLeafEntry e;
		e.key = ProllyKeyCodec::EncodeKeyFromChunk(key_chunk, i);
		e.row_id = rid_e.GetValue();
		e.multiplicity = 1;
		lstate.local_entries.push_back(std::move(e));
	}
}

void ProllyBuildCombine(IndexBuildCombineInput &input) {
	auto &gstate = input.global_state.Cast<ProllyBuildGlobalState>();
	auto &lstate = input.local_state.Cast<ProllyBuildLocalState>();
	lock_guard<mutex> guard(gstate.lock);
	gstate.entries.insert(gstate.entries.end(), std::make_move_iterator(lstate.local_entries.begin()),
	                      std::make_move_iterator(lstate.local_entries.end()));
	lstate.local_entries.clear();
}

unique_ptr<BoundIndex> ProllyBuildFinalize(IndexBuildFinalizeInput &input) {
	auto &gstate = input.global_state.Cast<ProllyBuildGlobalState>();
	auto &idx = *gstate.global_index;

	// Sort and enforce uniqueness if constraint requires it.
	std::sort(gstate.entries.begin(), gstate.entries.end(),
	          [](const ProllyLeafEntry &a, const ProllyLeafEntry &b) { return a.key < b.key; });
	if (idx.IsUnique()) {
		for (idx_t i = 1; i < gstate.entries.size(); i++) {
			if (gstate.entries[i].key == gstate.entries[i - 1].key) {
				throw ConstraintException("Data contains duplicates on indexed column(s)");
			}
		}
	}

	idx.RebuildFromTable(gstate.table, &gstate.context, false);
	return std::move(gstate.global_index);
}

} // namespace

IndexType GraftProllyIndex::GetProllyIndexType() {
	IndexType prolly_type;
	prolly_type.name = TYPE_NAME;
	prolly_type.create_instance = GraftProllyIndex::Create;
	prolly_type.build_bind = ProllyBuildBind;
	prolly_type.build_sort = ProllyBuildSort;
	prolly_type.build_global_init = ProllyBuildGlobalInit;
	prolly_type.build_local_init = ProllyBuildLocalInit;
	prolly_type.build_sink = ProllyBuildSink;
	prolly_type.build_combine = ProllyBuildCombine;
	prolly_type.build_finalize = ProllyBuildFinalize;
	return prolly_type;
}

shared_ptr<IndexEntry> GraftProllyIndex::FindBranchProllyEntry(DataTable &dt) {
	auto table_info = dt.GetDataTableInfo();
	if (!table_info) {
		return nullptr;
	}
	auto &indexes = table_info->GetIndexes();
	shared_ptr<IndexEntry> fallback_auto;
	for (auto entry : indexes.IndexEntries()) {
		if (entry->GetBindState() != IndexBindState::BOUND || entry->GetIndexType() != TYPE_NAME) {
			continue;
		}
		auto handle = entry->GetReadHandle<GraftProllyIndex>();
		if (handle->IsPrimary()) {
			return entry;
		}
		if (handle->IsAutoManaged() && !fallback_auto) {
			fallback_auto = entry;
		}
	}
	return fallback_auto;
}

void GraftProllyIndex::SyncTableProllyIndexes(DuckTableEntry &table, optional_ptr<ClientContext> context) {
	auto &dt = table.GetStorage();
	auto table_info = dt.GetDataTableInfo();
	if (!table_info) {
		return;
	}
	vector<shared_ptr<IndexEntry>> to_sync;
	for (auto entry : table_info->GetIndexes().IndexEntries()) {
		if (entry->GetBindState() != IndexBindState::BOUND || entry->GetIndexType() != TYPE_NAME) {
			continue;
		}
		to_sync.push_back(std::move(entry));
	}
	for (auto &entry : to_sync) {
		auto handle = entry->GetWriteHandle<GraftProllyIndex>();
		handle->SyncPendingRows(table, context);
	}
}

void GraftProllyIndex::EnsureTableHasProllyIndex(DuckTableEntry &table, optional_ptr<ClientContext> context,
                                                 bool force_rebuild) {
	auto &dt = table.GetStorage();
	auto table_info = dt.GetDataTableInfo();
	if (!table_info) {
		return;
	}
	auto &columns = table.GetColumns();
	auto &indexes = table_info->GetIndexes();

	// Determine desired key columns: native PRIMARY KEY first, then frozen overlay `graft_pk` tag.
	vector<LogicalIndex> pk_logical;
	idx_t native_pk_oid = 0;
	bool has_native_pk = false;
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::UNIQUE) {
			auto &uc = constraint->Cast<UniqueConstraint>();
			if (uc.IsPrimaryKey()) {
				has_native_pk = true;
				pk_logical = uc.GetLogicalIndexes(columns);
				native_pk_oid = constraint->GetBackingIndexOid();
				break;
			}
		}
	}

	if (!has_native_pk && PgOverlayHelpers::IsPgOverlayTable(table)) {
		auto cfg = PgOverlayHelpers::ParseConfig(table);
		for (const auto &col_name : cfg.pk_columns) {
			if (!col_name.empty() && columns.ColumnExists(Identifier(col_name))) {
				pk_logical.push_back(columns.GetColumn(Identifier(col_name)).Logical());
			}
		}
	}

	ProllyMode desired_mode = pk_logical.empty() ? ProllyMode::CONTENT_MULTISET : ProllyMode::PK;
	vector<column_t> desired_phys_ids;
	vector<unique_ptr<Expression>> desired_exprs;
	for (auto lidx : pk_logical) {
		auto &col = columns.GetColumn(lidx);
		ColumnBinding binding(TableIndex(0), ProjectionIndex(desired_phys_ids.size()));
		desired_exprs.push_back(make_uniq<BoundColumnRefExpression>(col.Name(), col.Type(), binding));
		desired_phys_ids.push_back(col.Physical().index);
	}

	// Check if a matching GraftProllyIndex already exists.
	auto existing_entry = FindBranchProllyEntry(dt);
	if (existing_entry) {
		auto handle = existing_entry->GetWriteHandle<GraftProllyIndex>();
		if (handle->GetMode() == desired_mode && handle->GetColumnIds() == desired_phys_ids) {
			if (force_rebuild) {
				handle->RebuildFromTable(table, context, false);
			} else {
				handle->SyncPendingRows(table, context);
			}
			return;
		}
	}

	// Remove any mismatched auto-managed Prolly index (e.g., after set_table_key() changed PK columns),
	// and check if we are upgrading an existing native PRIMARY KEY index in-place.
	vector<idx_t> oids_to_remove;
	Identifier native_pk_name("PRIMARY_" + table.name.GetIdentifierName());
	bool replace_native_pk_in_place = false;
	for (auto entry : indexes.IndexEntries()) {
		if (entry->GetBindState() == IndexBindState::BOUND && entry->GetIndexType() == TYPE_NAME) {
			auto handle = entry->GetReadHandle<GraftProllyIndex>();
			if (handle->IsAutoManaged()) {
				oids_to_remove.push_back(entry->GetIndexOid());
			}
		}
		// Upgrade native ART PRIMARY KEY index to GraftProllyIndex (keeping the exact same OID, name, and slot order!).
		if (has_native_pk && entry->GetIndexOid() == native_pk_oid && entry->GetIndexType() != TYPE_NAME) {
			native_pk_name = entry->GetName();
			replace_native_pk_in_place = true;
		}
	}
	for (auto oid : oids_to_remove) {
		indexes.RemoveIndex(oid);
	}

	Identifier idx_name = has_native_pk ? native_pk_name : Identifier(AutoIndexName(table.name.GetIdentifierName()));
	IndexConstraintType ctype = has_native_pk ? IndexConstraintType::PRIMARY : IndexConstraintType::NONE;
	idx_t idx_oid = has_native_pk ? native_pk_oid : DatabaseManager::Get(table.ParentCatalog().GetDatabase()).NextOid();

	auto prolly = make_uniq<GraftProllyIndex>(idx_name, ctype, desired_phys_ids, TableIOManager::Get(dt), desired_exprs,
	                                          dt.db, desired_mode);
	prolly->SetAutoManaged(!has_native_pk);
	prolly->RebuildFromTable(table, context, false);
	if (replace_native_pk_in_place) {
		indexes.ReplaceIndex(std::move(prolly), idx_oid);
	} else {
		dt.AddIndex(std::move(prolly), idx_oid);
	}
}

} // namespace duckdb
