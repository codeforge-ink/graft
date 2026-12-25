#include "catch.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/index/prolly_index.hpp"
#include "duckdb/branch/index/prolly_key_codec.hpp"
#include "duckdb/branch/index/prolly_node.hpp"
#include "duckdb/branch/index/prolly_tree.hpp"
#include "duckdb/branch/index/prolly_types.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "test_helpers.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <random>

using namespace duckdb;

namespace {

static ProllyHash MakeRowHash(uint64_t seed) {
	return ProllyHasher::HashBytes(&seed, sizeof(seed), 0xCAFEBABEULL);
}

static ProllyLeafEntry MakePkEntry(int64_t k, uint64_t val_ver, row_t rid) {
	ProllyLeafEntry e;
	e.key = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(k));
	e.row_hash = MakeRowHash(static_cast<uint64_t>(k) * 1315423911ULL ^ val_ver);
	e.row_id = rid;
	e.multiplicity = 1;
	return e;
}

static vector<ProllyLeafEntry> MapToSortedEntries(const std::map<int64_t, std::pair<uint64_t, row_t>> &ref) {
	vector<ProllyLeafEntry> out;
	out.reserve(ref.size());
	for (const auto &kv : ref) {
		out.push_back(MakePkEntry(kv.first, kv.second.first, kv.second.second));
	}
	return out;
}

} // namespace

TEST_CASE("ProllyKeyCodec: order-preserving encoding across scalar and composite types", "[prolly]") {
	// 1. Signed BIGINT ordering
	vector<int64_t> ints = {std::numeric_limits<int64_t>::min(), -1000000, -1, 0, 1, 1000000,
	                        std::numeric_limits<int64_t>::max()};
	for (idx_t i = 1; i < ints.size(); i++) {
		string a = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(ints[i - 1]));
		string b = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(ints[i]));
		REQUIRE(a < b);
	}

	// 2. Unsigned UBIGINT ordering
	vector<uint64_t> uints = {
	    0, 1, 255, 65536, std::numeric_limits<uint64_t>::max() - 1, std::numeric_limits<uint64_t>::max()};
	for (idx_t i = 1; i < uints.size(); i++) {
		string a = ProllyKeyCodec::EncodeSingleValue(Value::UBIGINT(uints[i - 1]));
		string b = ProllyKeyCodec::EncodeSingleValue(Value::UBIGINT(uints[i]));
		REQUIRE(a < b);
	}

	// 3. DOUBLE ordering including -inf, -0.0 == +0.0, +inf, NaN
	double neg_inf = -std::numeric_limits<double>::infinity();
	double pos_inf = std::numeric_limits<double>::infinity();
	double nan_v = std::numeric_limits<double>::quiet_NaN();
	string k_ninf = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(neg_inf));
	string k_neg = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(-1.5));
	string k_nzero = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(-0.0));
	string k_pzero = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(0.0));
	string k_pos = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(1.5));
	string k_pinf = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(pos_inf));
	string k_nan = ProllyKeyCodec::EncodeSingleValue(Value::DOUBLE(nan_v));
	REQUIRE(k_ninf < k_neg);
	REQUIRE(k_neg < k_nzero);
	REQUIRE(k_nzero == k_pzero);
	REQUIRE(k_pzero < k_pos);
	REQUIRE(k_pos < k_pinf);
	REQUIRE(k_pinf < k_nan);

	// 4. VARCHAR ordering including empty, embedded NUL, and prefix strings
	vector<string> strs = {"",  string("\0", 1),   string("\0a", 2),     "a", string("a\0", 2), "aa", "ab",
	                       "b", string("\xff", 1), string("\xff\xff", 2)};
	for (idx_t i = 1; i < strs.size(); i++) {
		string a = ProllyKeyCodec::EncodeSingleValue(Value::BLOB_RAW(strs[i - 1]));
		string b = ProllyKeyCodec::EncodeSingleValue(Value::BLOB_RAW(strs[i]));
		REQUIRE(a < b);
	}

	// 5. DECIMAL ordering
	vector<int64_t> decs = {-999999, -1, 0, 1, 12345, 999999};
	for (idx_t i = 1; i < decs.size(); i++) {
		string a = ProllyKeyCodec::EncodeSingleValue(Value::DECIMAL(decs[i - 1], 18, 4));
		string b = ProllyKeyCodec::EncodeSingleValue(Value::DECIMAL(decs[i], 18, 4));
		REQUIRE(a < b);
	}

	// 6. Composite keys & NULL-last ordering
	string c1 = ProllyKeyCodec::EncodeKey({Value::INTEGER(1), Value("a")});
	string c2 = ProllyKeyCodec::EncodeKey({Value::INTEGER(1), Value("b")});
	string c3 = ProllyKeyCodec::EncodeKey({Value::INTEGER(1), Value(LogicalType::VARCHAR)});
	string c4 = ProllyKeyCodec::EncodeKey({Value::INTEGER(2), Value("a")});
	REQUIRE(c1 < c2);
	REQUIRE(c2 < c3);
	REQUIRE(c3 < c4);

	// 7. Canonical row hash: omits NULL columns (O(1) ADD COLUMN ... DEFAULT NULL)
	vector<string> cols_ab = {"a", "b"};
	vector<Value> vals_ab = {Value::INTEGER(42), Value("hello")};
	vector<string> cols_abc_null = {"a", "b", "extra_null_col"};
	vector<Value> vals_abc_null = {Value::INTEGER(42), Value("hello"), Value(LogicalType::VARCHAR)};
	ProllyHash h1 = ProllyKeyCodec::ComputeRowHashFromValues(cols_ab, vals_ab);
	ProllyHash h2 = ProllyKeyCodec::ComputeRowHashFromValues(cols_abc_null, vals_abc_null);
	REQUIRE(h1 == h2);

	// Non-NULL added column changes canonical row hash
	vector<Value> vals_abc_nonnull = {Value::INTEGER(42), Value("hello"), Value("nonnull")};
	ProllyHash h3 = ProllyKeyCodec::ComputeRowHashFromValues(cols_abc_null, vals_abc_nonnull);
	REQUIRE(h1 != h3);
}

TEST_CASE("ProllyTree: randomized history-independence fuzz test", "[prolly]") {
	InMemoryProllyNodeStore store;
	ProllyRootInfo root;
	root.mode = ProllyMode::PK;

	std::map<int64_t, std::pair<uint64_t, row_t>> ref;
	std::mt19937_64 rng(20261225ULL);
	row_t next_rid = 1;

	// Run 300 random mutation batches (inserts, updates, deletes, rightmost appends, bulk deletes).
	for (int round = 0; round < 300; round++) {
		std::map<int64_t, ProllyMutation> batch_map;
		int ops = (round % 40 == 39) ? 80 : static_cast<int>(1 + (rng() % 25));

		if (round == 150) {
			// Delete every existing entry to verify full-tree empty transition.
			for (const auto &kv : ref) {
				ProllyMutation m;
				m.op = ProllyMutationOp::DELETE_KEY;
				m.entry.key = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(kv.first));
				batch_map[kv.first] = std::move(m);
			}
			ref.clear();
		} else {
			for (int i = 0; i < ops; i++) {
				int action = static_cast<int>(rng() % 10);
				if (action < 4) {
					// Insert / upsert in bounded keyspace [0, 1200)
					int64_t k = static_cast<int64_t>(rng() % 1200);
					uint64_t ver = rng();
					row_t rid = next_rid++;
					ref[k] = {ver, rid};
					ProllyMutation m;
					m.op = ProllyMutationOp::UPSERT;
					m.entry = MakePkEntry(k, ver, rid);
					batch_map[k] = std::move(m);
				} else if (action < 7) {
					// Rightmost-spine append (tests EOF-flushed rightmost boundary guard!)
					int64_t k = ref.empty() ? 100 : (ref.rbegin()->first + 1 + static_cast<int64_t>(rng() % 5));
					uint64_t ver = rng();
					row_t rid = next_rid++;
					ref[k] = {ver, rid};
					ProllyMutation m;
					m.op = ProllyMutationOp::UPSERT;
					m.entry = MakePkEntry(k, ver, rid);
					batch_map[k] = std::move(m);
				} else if (!ref.empty()) {
					// Delete an existing key
					auto it = ref.lower_bound(static_cast<int64_t>(rng() % (ref.rbegin()->first + 1)));
					if (it == ref.end()) {
						it = std::prev(ref.end());
					}
					int64_t k = it->first;
					ref.erase(it);
					ProllyMutation m;
					m.op = ProllyMutationOp::DELETE_KEY;
					m.entry.key = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(k));
					batch_map[k] = std::move(m);
				}
			}
		}

		vector<ProllyMutation> sorted_muts;
		sorted_muts.reserve(batch_map.size());
		for (auto &kv : batch_map) {
			sorted_muts.push_back(std::move(kv.second));
		}

		root = ProllyTree::ApplySortedMutations(store, root, ProllyMode::PK, sorted_muts, 0x1234ULL);

		// Build a fresh reference tree from scratch via BuildFromSorted (different physical row_ids!).
		InMemoryProllyNodeStore fresh_store;
		auto sorted_ref = MapToSortedEntries(ref);
		for (auto &e : sorted_ref) {
			e.row_id += 1000000; // Deliberately different physical row_ids: merkle hash must ignore row_id!
		}
		auto fresh_root = ProllyTree::BuildFromSorted(fresh_store, ProllyMode::PK, sorted_ref, 0x1234ULL);

		// Exact history independence: root_merkle_hash, row_count, and root_level MUST match bit-for-bit!
		REQUIRE(root.row_count == fresh_root.row_count);
		REQUIRE(root.root_level == fresh_root.root_level);
		REQUIRE(root.root_merkle_hash == fresh_root.root_merkle_hash);

		// FullScan order and entries must match ground truth.
		vector<ProllyLeafEntry> scanned;
		ProllyTree::FullScan(store, root, [&](const ProllyLeafEntry &e) {
			scanned.push_back(e);
			return true;
		});
		REQUIRE(scanned.size() == ref.size());
		idx_t idx = 0;
		for (const auto &kv : ref) {
			auto expected = MakePkEntry(kv.first, kv.second.first, kv.second.second);
			REQUIRE(scanned[idx].key == expected.key);
			REQUIRE(scanned[idx].row_hash == expected.row_hash);
			REQUIRE(scanned[idx].row_id == expected.row_id);
			idx++;
		}
	}
}

TEST_CASE("ProllyTree: O(|Delta| log N) Diff skips untouched subtrees and supports CONTENT_MULTISET", "[prolly]") {
	InMemoryProllyNodeStore store;
	constexpr int64_t N = 25000;

	vector<ProllyLeafEntry> base_entries;
	base_entries.reserve(N);
	for (int64_t i = 0; i < N; i++) {
		base_entries.push_back(MakePkEntry(i * 2, 1, static_cast<row_t>(i)));
	}
	auto root_a = ProllyTree::BuildFromSorted(store, ProllyMode::PK, base_entries, 42);
	REQUIRE(root_a.row_count == N);
	REQUIRE(root_a.root_level >= 1);

	// 1. O(1) identical-root short-circuit
	ProllyTree::DiffStats eq_stats;
	auto eq_diffs = ProllyTree::Diff(store, root_a, store, root_a, &eq_stats);
	REQUIRE(eq_diffs.empty());
	REQUIRE(eq_stats.nodes_read == 0);
	REQUIRE(eq_stats.subtrees_skipped == 1);

	// 2. Apply 5 sparse mutations across the 25,000-row tree (2 inserts, 2 updates, 1 delete)
	vector<ProllyMutation> muts;
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry = MakePkEntry(101, 2, 50001); // insert between 100 and 102
		muts.push_back(std::move(m));
	}
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry = MakePkEntry(10000, 99, 50002); // update key 10000
		muts.push_back(std::move(m));
	}
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::DELETE_KEY;
		m.entry.key = ProllyKeyCodec::EncodeSingleValue(Value::BIGINT(25000)); // delete key 25000
		muts.push_back(std::move(m));
	}
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry = MakePkEntry(40000, 77, 50003); // update key 40000
		muts.push_back(std::move(m));
	}
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry = MakePkEntry(60000, 5, 50004); // rightmost append
		muts.push_back(std::move(m));
	}
	auto root_b = ProllyTree::ApplySortedMutations(store, root_a, ProllyMode::PK, muts, 42);
	REQUIRE(root_b.row_count == N + 1);

	ProllyTree::DiffStats stats;
	auto diffs = ProllyTree::Diff(store, root_a, store, root_b, &stats);
	REQUIRE(diffs.size() == 5);
	REQUIRE(diffs[0].kind == ProllyDiffKind::ADDED);
	REQUIRE(diffs[0].to_row_id == 50001);
	REQUIRE(diffs[1].kind == ProllyDiffKind::MODIFIED);
	REQUIRE(diffs[1].from_row_id == 5000);
	REQUIRE(diffs[1].to_row_id == 50002);
	REQUIRE(diffs[2].kind == ProllyDiffKind::DELETED);
	REQUIRE(diffs[2].from_row_id == 12500);
	REQUIRE(diffs[3].kind == ProllyDiffKind::MODIFIED);
	REQUIRE(diffs[3].from_row_id == 20000);
	REQUIRE(diffs[3].to_row_id == 50003);
	REQUIRE(diffs[4].kind == ProllyDiffKind::ADDED);
	REQUIRE(diffs[4].to_row_id == 50004);

	// Subtree pruning proof: out of hundreds of tree nodes, only O(|Delta| log N) nodes are touched!
	REQUIRE(stats.subtrees_skipped > 10);
	REQUIRE(stats.nodes_read < 120);

	// 3. CONTENT_MULTISET mode: multiplicity changes and row_id invariance
	InMemoryProllyNodeStore ms_store;
	vector<ProllyLeafEntry> ms_a;
	for (uint64_t i = 0; i < 50; i++) {
		ProllyLeafEntry e;
		e.row_hash = MakeRowHash(i + 1);
		e.key = e.row_hash.ToKeyBytes();
		e.row_id = static_cast<row_t>(i * 10);
		e.multiplicity = (i == 5) ? 3 : 1;
		if (i == 5) {
			e.extra_row_ids = {51, 52};
		}
		ms_a.push_back(std::move(e));
	}
	std::sort(ms_a.begin(), ms_a.end(),
	          [](const ProllyLeafEntry &a, const ProllyLeafEntry &b) { return a.key < b.key; });
	auto ms_root_a = ProllyTree::BuildFromSorted(ms_store, ProllyMode::CONTENT_MULTISET, ms_a, 7);

	// Decrease multiplicity of hash(6) from 3 -> 1, and increase hash(11) from 1 -> 4
	vector<ProllyMutation> ms_muts;
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry.row_hash = MakeRowHash(6);
		m.entry.key = m.entry.row_hash.ToKeyBytes();
		m.entry.row_id = 50;
		m.entry.multiplicity = 1;
		ms_muts.push_back(std::move(m));
	}
	{
		ProllyMutation m;
		m.op = ProllyMutationOp::UPSERT;
		m.entry.row_hash = MakeRowHash(11);
		m.entry.key = m.entry.row_hash.ToKeyBytes();
		m.entry.row_id = 100;
		m.entry.multiplicity = 4;
		m.entry.extra_row_ids = {901, 902, 903};
		ms_muts.push_back(std::move(m));
	}
	std::sort(ms_muts.begin(), ms_muts.end(),
	          [](const ProllyMutation &a, const ProllyMutation &b) { return a.entry.key < b.entry.key; });
	auto ms_root_b = ProllyTree::ApplySortedMutations(ms_store, ms_root_a, ProllyMode::CONTENT_MULTISET, ms_muts, 7);

	auto ms_diffs = ProllyTree::Diff(ms_store, ms_root_a, ms_store, ms_root_b);
	REQUIRE(ms_diffs.size() == 2);
	uint32_t added_cnt = 0;
	uint32_t deleted_cnt = 0;
	for (const auto &d : ms_diffs) {
		if (d.kind == ProllyDiffKind::ADDED) {
			added_cnt += d.count;
		} else if (d.kind == ProllyDiffKind::DELETED) {
			deleted_cnt += d.count;
		}
	}
	REQUIRE(deleted_cnt == 2); // 3 -> 1
	REQUIRE(added_cnt == 3);   // 1 -> 4
}

TEST_CASE("GraftProllyIndex: persistent CoW branching, O(|Delta| log N) DIFF/MERGE, keyless multiset, and VACUUM GC",
          "[prolly]") {
	auto db_path = TestCreatePath("prolly_branch_e2e.db");
	DeleteDatabase(db_path);

	{
		DuckDB db(db_path);
		Connection con(db);

		// 1. Seed 4,000-row PK table + keyless table on main, then initialize branching via COMMIT BRANCH.
		REQUIRE_NO_FAIL(*con.Query("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val VARCHAR);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO items SELECT i, i % 10, 'v_' || i::VARCHAR FROM range(4000) t(i);"));
		REQUIRE_NO_FAIL(*con.Query("CREATE TABLE logs (tag VARCHAR, payload INT);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO logs VALUES ('a', 1), ('a', 1), ('b', 2), ('c', 3);"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'seed 4000 items and logs';"));

		// Verify both tables now carry GraftProllyIndex (PK mode for items, CONTENT_MULTISET for logs).
		con.BeginTransaction();
		{
			auto &ctx = *con.context;
			auto &db_mgr = DatabaseManager::Get(ctx);
			auto attached = db_mgr.GetDatabase(ctx, db_mgr.GetDefaultDatabase(ctx));
			auto &cat = attached->GetCatalog().Cast<DuckCatalog>();
			auto tx = cat.GetCatalogTransaction(ctx);
			auto main_schema = cat.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);

			auto items_tbl = main_schema->GetEntry(tx, CatalogType::TABLE_ENTRY, Identifier("items"));
			REQUIRE(items_tbl != nullptr);
			auto items_prolly = GraftProllyIndex::FindBranchProllyEntry(items_tbl->Cast<DuckTableEntry>().GetStorage());
			REQUIRE(items_prolly != nullptr);
			{
				auto rh = items_prolly->GetReadHandle<GraftProllyIndex>();
				REQUIRE(rh->GetMode() == ProllyMode::PK);
				REQUIRE(rh->GetBaseRoot().row_count == 4000);
			}

			auto logs_tbl = main_schema->GetEntry(tx, CatalogType::TABLE_ENTRY, Identifier("logs"));
			REQUIRE(logs_tbl != nullptr);
			auto logs_prolly = GraftProllyIndex::FindBranchProllyEntry(logs_tbl->Cast<DuckTableEntry>().GetStorage());
			REQUIRE(logs_prolly != nullptr);
			{
				auto rh = logs_prolly->GetReadHandle<GraftProllyIndex>();
				REQUIRE(rh->GetMode() == ProllyMode::CONTENT_MULTISET);
				REQUIRE(rh->GetBaseRoot().row_count == 4);
			}
		}
		con.Rollback();

		// 2. O(1) branch creation + sparse edits on feat_a (including uncommitted DIFF('main', 'HEAD')!)
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH feat_a;"));
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH feat_b;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH feat_a;"));

		REQUIRE_NO_FAIL(*con.Query("UPDATE items SET val = 'updated_10' WHERE id = 10;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM items WHERE id = 2000;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO items VALUES (9999, 9, 'brand_new');"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO logs VALUES ('a', 1);"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM logs WHERE tag = 'b';"));

		// Uncommitted DIFF must immediately reflect all 3 item diffs and 2 log multiset diffs.
		auto uncomm_items = con.Query("SELECT diff_type, pk_key FROM DIFF('main', 'HEAD', 'items') ORDER BY pk_key;");
		REQUIRE_NO_FAIL(*uncomm_items);
		REQUIRE(uncomm_items->RowCount() == 3);
		REQUIRE(uncomm_items->Collection().GetValue(0, 0).ToString() == "MODIFIED");
		REQUIRE(uncomm_items->Collection().GetValue(1, 0).ToString() == "[\"10\"]");
		REQUIRE(uncomm_items->Collection().GetValue(0, 1).ToString() == "DELETED");
		REQUIRE(uncomm_items->Collection().GetValue(1, 1).ToString() == "[\"2000\"]");
		REQUIRE(uncomm_items->Collection().GetValue(0, 2).ToString() == "ADDED");
		REQUIRE(uncomm_items->Collection().GetValue(1, 2).ToString() == "[\"9999\"]");

		auto uncomm_logs = con.Query(
		    "SELECT diff_type, count(*) FROM DIFF('main', 'HEAD', 'logs') GROUP BY diff_type ORDER BY diff_type;");
		REQUIRE_NO_FAIL(*uncomm_logs);
		REQUIRE(uncomm_logs->RowCount() == 2);
		REQUIRE(uncomm_logs->Collection().GetValue(0, 0).ToString() == "ADDED");
		REQUIRE(uncomm_logs->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);
		REQUIRE(uncomm_logs->Collection().GetValue(0, 1).ToString() == "DELETED");
		REQUIRE(uncomm_logs->Collection().GetValue(1, 1).GetValue<int64_t>() == 1);

		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'feat_a sparse edits';"));

		// Verify persisted Prolly Tree diff skips untouched subtrees on disk!
		con.BeginTransaction();
		{
			auto &ctx = *con.context;
			auto &db_mgr = DatabaseManager::Get(ctx);
			auto attached = db_mgr.GetDatabase(ctx, db_mgr.GetDefaultDatabase(ctx));
			auto &bm = attached->GetStorageManager().Cast<SingleFileStorageManager>().GetBranchManager();
			branch_commit_id_t main_cid = INVALID_BRANCH_COMMIT_ID;
			branch_commit_id_t feata_cid = INVALID_BRANCH_COMMIT_ID;
			REQUIRE(bm.TryResolveRef(ctx, "main", main_cid));
			REQUIRE(bm.TryResolveRef(ctx, "feat_a", feata_cid));

			auto main_cat = bm.GetSnapshotCatalog(main_cid);
			auto feata_cat = bm.GetSnapshotCatalog(feata_cid);
			auto sys_tx_m = CatalogTransaction::GetSystemTransaction(main_cat->GetDatabase());
			auto sys_tx_f = CatalogTransaction::GetSystemTransaction(feata_cat->GetDatabase());
			auto &m_tbl = main_cat->GetSchema(sys_tx_m, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION)
			                  ->GetEntry(sys_tx_m, CatalogType::TABLE_ENTRY, Identifier("items"))
			                  ->Cast<DuckTableEntry>();
			auto &f_tbl = feata_cat->GetSchema(sys_tx_f, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION)
			                  ->GetEntry(sys_tx_f, CatalogType::TABLE_ENTRY, Identifier("items"))
			                  ->Cast<DuckTableEntry>();

			auto m_prolly = GraftProllyIndex::FindBranchProllyEntry(m_tbl.GetStorage());
			auto f_prolly = GraftProllyIndex::FindBranchProllyEntry(f_tbl.GetStorage());
			REQUIRE(m_prolly != nullptr);
			REQUIRE(f_prolly != nullptr);
			auto m_rh = m_prolly->GetReadHandle<GraftProllyIndex>();
			auto f_rh = f_prolly->GetReadHandle<GraftProllyIndex>();
			auto m_snap = m_rh->GetEffectiveSnapshot();
			auto f_snap = f_rh->GetEffectiveSnapshot();

			ProllyTree::DiffStats disk_stats;
			auto disk_diffs = ProllyTree::Diff(*m_snap.store, m_snap.root, *f_snap.store, f_snap.root, &disk_stats);
			REQUIRE(disk_diffs.size() == 3);
			REQUIRE(disk_stats.subtrees_skipped > 0);
		}
		con.Rollback();

		// 3. Disjoint edits on feat_b -> 3-way Prolly-accelerated MERGE BRANCH feat_a (drop logs first so PK merge runs
		// on items)
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH feat_b;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE items SET val = 'feat_b_3000' WHERE id = 3000;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO items VALUES (8888, 8, 'from_b');"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'feat_b edits';"));

		// Verify DIFF('main', 'feat_b', 'items')
		auto b_diff = con.Query("SELECT count(*) FROM DIFF('main', 'feat_b', 'items');");
		REQUIRE_NO_FAIL(*b_diff);
		REQUIRE(b_diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);

		// Create a second PK-only branch pair to exercise 3-way MERGE BRANCH with Prolly fast path
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH main;"));
		REQUIRE_NO_FAIL(*con.Query("DROP TABLE logs;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'drop keyless logs for PK merge test';"));
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH m_left;"));
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH m_right;"));

		REQUIRE_NO_FAIL(*con.Query("USE BRANCH m_left;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE items SET val = 'left_5' WHERE id = 5;"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO items VALUES (7001, 1, 'left_new');"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'm_left';"));

		REQUIRE_NO_FAIL(*con.Query("USE BRANCH m_right;"));
		REQUIRE_NO_FAIL(*con.Query("UPDATE items SET val = 'right_3500' WHERE id = 3500;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM items WHERE id = 1500;"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'm_right';"));

		auto mres = con.Query("MERGE BRANCH m_left;");
		REQUIRE_NO_FAIL(*mres);
		REQUIRE(mres->Collection().GetValue(6, 0).ToString() == "MERGED");
		REQUIRE(mres->Collection().GetValue(5, 0).GetValue<int64_t>() == 0);

		// Point & range queries via Prolly index scan
		auto q_pt = con.Query("SELECT val FROM items WHERE id = 5;");
		REQUIRE_NO_FAIL(*q_pt);
		REQUIRE(q_pt->Collection().GetValue(0, 0).ToString() == "left_5");

		auto q_rng = con.Query("SELECT count(*) FROM items WHERE id BETWEEN 3498 AND 3502;");
		REQUIRE_NO_FAIL(*q_rng);
		REQUIRE(q_rng->Collection().GetValue(0, 0).GetValue<int64_t>() == 5);

		auto q_cnt = con.Query("SELECT count(*) FROM items;");
		REQUIRE_NO_FAIL(*q_cnt);
		REQUIRE(q_cnt->Collection().GetValue(0, 0).GetValue<int64_t>() == 4000); // +1 left_new, -1 deleted 1500

		// 4. Drop dead branches and run VACUUM BRANCHES (tests memoized Prolly GC!)
		REQUIRE_NO_FAIL(*con.Query("DROP BRANCH feat_a;"));
		REQUIRE_NO_FAIL(*con.Query("DROP BRANCH feat_b;"));
		REQUIRE_NO_FAIL(*con.Query("DROP BRANCH m_left;"));
		REQUIRE_NO_FAIL(*con.Query("VACUUM BRANCHES;"));
	}

	// 5. Reopen database and verify persistence of Prolly indexes and branches after VACUUM GC!
	{
		DuckDB db(db_path);
		Connection con(db);
		auto q1 = con.Query("SELECT val FROM items WHERE id = 5;");
		REQUIRE_NO_FAIL(*q1);
		REQUIRE(q1->Collection().GetValue(0, 0).ToString() == "left_5");

		auto q2 = con.Query("SELECT val FROM items WHERE id = 7001;");
		REQUIRE_NO_FAIL(*q2);
		REQUIRE(q2->Collection().GetValue(0, 0).ToString() == "left_new");

		auto q3 = con.Query("SELECT count(*) FROM items WHERE id = 1500;");
		REQUIRE_NO_FAIL(*q3);
		REQUIRE(q3->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);

		auto q_diff = con.Query("SELECT count(*) FROM DIFF('main', 'm_right', 'items');");
		REQUIRE_NO_FAIL(*q_diff);
		REQUIRE(q_diff->Collection().GetValue(0, 0).GetValue<int64_t>() == 4);
	}

	DeleteDatabase(db_path);
}
