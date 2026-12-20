#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/server/session_runner.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <thread>
#include <vector>

using namespace duckdb;

namespace {

static string MakeTempDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

static IcebergSchema MakeSimplePkSchema() {
	IcebergSchema s;
	s.schema_id = 0;
	int32_t next_id = 1;
	s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, next_id, true));
	s.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, next_id, false));
	s.fields.push_back(IcebergField::FromDuckType("val", LogicalType::BIGINT, next_id, false));
	s.identifier_field_ids = {1};
	return s;
}

} // namespace

TEST_CASE("Graft Concurrency: cross-session SwitchBranch tx guard and session_branch isolation",
          "[graft_concurrency]") {
	string db_path = TestCreatePath("test_graft_concurrency_isolation.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection init_con(db);
		REQUIRE_NO_FAIL(*init_con.Query("CREATE TABLE t (id INTEGER PRIMARY KEY, val VARCHAR);"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO t VALUES (1, 'main_v1'), (2, 'main_v2');"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'seed main';"));

		REQUIRE_NO_FAIL(*init_con.Query("CREATE BRANCH b1;"));
		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH b1;"));
		REQUIRE_NO_FAIL(*init_con.Query("UPDATE t SET val = 'b1_v1' WHERE id = 1;"));
		REQUIRE_NO_FAIL(*init_con.Query("INSERT INTO t VALUES (3, 'b1_v3');"));
		REQUIRE_NO_FAIL(*init_con.Query("COMMIT BRANCH 'b1 changes';"));

		REQUIRE_NO_FAIL(*init_con.Query("USE BRANCH main;"));

		// 1. Session 1 holds an active/uncommitted transaction on 'main'.
		//    Session 2 calling USE BRANCH b1 (BranchManager::SwitchBranch) must fail cleanly with TransactionException,
		//    leaving database valid and allowing Session 1 to commit!
		Connection s1(db);
		Connection s2(db);
		REQUIRE_NO_FAIL(*s1.Query("BEGIN TRANSACTION;"));
		REQUIRE_NO_FAIL(*s1.Query("UPDATE t SET val = 'main_uncommitted' WHERE id = 2;"));

		auto sw_err = s2.Query("USE BRANCH b1;");
		REQUIRE(sw_err->HasError());
		INFO("sw_err=" << sw_err->GetError());
		REQUIRE(sw_err->GetErrorType() == ExceptionType::TRANSACTION);

		// 2. Per-session branch isolation via GraftSessionRunner + session_branch while Session 1 tx is open!
		GraftSessionRunner runner;
		GraftSessionState st2(db, 2);
		REQUIRE(runner.InitSession(st2, "b1").empty());

		auto prep_b1 = runner.Prepare(st2, "SELECT val FROM t WHERE id = $1;");
		REQUIRE(prep_b1);
		REQUIRE(!prep_b1->HasError());

		// Concurrent read-only queries + ExecutePrepared on 'b1' while Session 1 holds uncommitted tx on 'main'.
		std::atomic<bool> failed {false};
		std::thread reader_thread([&]() {
			for (int iter = 0; iter < 15; iter++) {
				auto r_sql = runner.ExecuteQuery(st2, "SELECT count(*), max(id) FROM t;");
				if (!r_sql || r_sql->HasError() || r_sql->Collection().GetValue(0, 0).GetValue<int64_t>() != 3 ||
				    r_sql->Collection().GetValue(1, 0).GetValue<int64_t>() != 3) {
					failed.store(true);
					break;
				}
				vector<Value> args {Value::INTEGER(1)};
				auto r_prep = runner.ExecutePrepared(st2, *prep_b1, args);
				if (!r_prep || r_prep->HasError() || r_prep->Collection().GetValue(0, 0).ToString() != "b1_v1") {
					failed.store(true);
					break;
				}
			}
		});
		reader_thread.join();
		REQUIRE(!failed.load());

		// Mutating query on 'b1' while Session 1 still holds open tx on 'main' must return a recoverable error
		// without corrupting Session 1.
		auto mut_err = runner.ExecuteQuery(st2, "INSERT INTO t VALUES (99, 'blocked');");
		REQUIRE(mut_err->HasError());

		// Session 1 still sees its uncommitted edit and commits cleanly!
		auto s1_check = s1.Query("SELECT val FROM t WHERE id = 2;");
		REQUIRE_NO_FAIL(*s1_check);
		REQUIRE(s1_check->Collection().GetValue(0, 0).ToString() == "main_uncommitted");
		REQUIRE_NO_FAIL(*s1.Query("COMMIT;"));

		auto after_commit = s1.Query("SELECT val FROM t WHERE id = 2;");
		REQUIRE_NO_FAIL(*after_commit);
		REQUIRE(after_commit->Collection().GetValue(0, 0).ToString() == "main_uncommitted");

		// PreparedStatement rebind check: switching st2 to 'main' causes subsequent ExecutePrepared to read 'main'.
		REQUIRE(runner.SwitchBranch(st2, "main").empty());
		vector<Value> args {Value::INTEGER(1)};
		auto r_main_prep = runner.ExecutePrepared(st2, *prep_b1, args);
		REQUIRE_NO_FAIL(*r_main_prep);
		REQUIRE(r_main_prep->Collection().GetValue(0, 0).ToString() == "main_v1");
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}

TEST_CASE("Graft Concurrency: AT (BRANCH) and session_branch snapshot catalog pinned across >32 LRU evictions",
          "[graft_concurrency]") {
	string db_path = TestCreatePath("test_graft_concurrency_lru.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");

	{
		DuckDB db(db_path);
		Connection con(db);
		REQUIRE_NO_FAIL(*con.Query("CREATE TABLE big_s (id INTEGER PRIMARY KEY, tag VARCHAR);"));
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO big_s SELECT i, 'target' FROM range(5000) t(i);"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'base';"));
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH pinned_br;"));

		// Create 36 distinct branches/commits (> MAX_SNAPSHOT_CACHE_ENTRIES = 32) to force LRU eviction.
		for (int i = 0; i < 36; i++) {
			string bname = StringUtil::Format("evict_%d", i);
			REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH " + bname + ";"));
			REQUIRE_NO_FAIL(*con.Query("USE BRANCH " + bname + ";"));
			REQUIRE_NO_FAIL(*con.Query(StringUtil::Format("UPDATE big_s SET tag = 'ev_%d' WHERE id = 0;", i)));
			REQUIRE_NO_FAIL(*con.Query(StringUtil::Format("COMMIT BRANCH 'commit %d';", i)));
			REQUIRE_NO_FAIL(*con.Query("USE BRANCH main;"));
		}

		// Open a streaming scan against AT (BRANCH => 'pinned_br'), pull first chunk, then evict pinned_br's cache
		// entry by reading all 36 evict_* branches before draining the rest of the streaming scan!
		auto handle1 = con.Submit("SELECT id, tag FROM big_s AT (BRANCH => 'pinned_br') ORDER BY id;");
		REQUIRE(!handle1->HasError());
		QueryResultStream<> stream1(std::move(handle1));
		auto chunk1 = stream1.Fetch();
		REQUIRE(chunk1);
		REQUIRE(chunk1->size() > 0);

		Connection evict_con(db);
		for (int i = 0; i < 36; i++) {
			auto er =
			    evict_con.Query(StringUtil::Format("SELECT tag FROM big_s AT (BRANCH => 'evict_%d') WHERE id = 0;", i));
			REQUIRE_NO_FAIL(*er);
			REQUIRE(er->Collection().GetValue(0, 0).ToString() == StringUtil::Format("ev_%d", i));
		}

		idx_t total_rows = chunk1->size();
		while (true) {
			auto next = stream1.Fetch();
			if (!next || next->size() == 0) {
				break;
			}
			total_rows += next->size();
		}
		REQUIRE(total_rows == 5000);

		// Same eviction resilience for session_branch pinned Connection!
		Connection pinned_con(db);
		pinned_con.context->client_data->session_branch = "pinned_br";
		auto handle2 = pinned_con.Submit("SELECT id, tag FROM big_s ORDER BY id;");
		REQUIRE(!handle2->HasError());
		QueryResultStream<> stream2(std::move(handle2));
		auto c2 = stream2.Fetch();
		REQUIRE(c2);
		REQUIRE(c2->size() > 0);

		for (int i = 0; i < 36; i++) {
			auto er =
			    evict_con.Query(StringUtil::Format("SELECT tag FROM big_s AT (BRANCH => 'evict_%d') WHERE id = 0;", i));
			REQUIRE_NO_FAIL(*er);
		}
		idx_t total_rows2 = c2->size();
		while (true) {
			auto next = stream2.Fetch();
			if (!next || next->size() == 0) {
				break;
			}
			total_rows2 += next->size();
		}
		REQUIRE(total_rows2 == 5000);
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
}

TEST_CASE("Graft Concurrency: diagnostics, parallel scan, and frozen merge", "[graft_concurrency]") {
	string db_path = TestCreatePath("test_graft_conc_diag.db");
	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
	string ice_dir = MakeTempDir("ice");

	{
		// Seed a local partitioned Iceberg v2 table with 6000 rows (> STANDARD_VECTOR_SIZE * 2).
		auto schema = MakeSimplePkSchema();
		IcebergPartitionSpec part_spec;
		part_spec.spec_id = 0;
		IcebergPartitionField pf;
		pf.source_id = 1;
		pf.field_id = 1000;
		pf.name = "id_part";
		pf.transform = "void";
		part_spec.fields.push_back(pf);

		// Write two separate commits/files so manifest pruning can prune one file cleanly.
		vector<unordered_map<string, Value>> batch1;
		batch1.reserve(3000);
		for (int32_t i = 1; i <= 3000; i++) {
			batch1.push_back(
			    {{"id", Value::INTEGER(i)}, {"name", Value("n_" + to_string(i))}, {"val", Value::BIGINT(i * 10)}});
		}
		IcebergCatalogClient::CreateLocalTable(ice_dir, schema, batch1, IcebergPartitionSpec(), 2);

		IcebergUri ice_uri = IcebergUri::Parse("iceberg://" + ice_dir);
		IcebergCatalogClient ice_cli(ice_uri);
		auto loaded_init = ice_cli.LoadTable("default", "tbl");
		IcebergCommitRequest req;
		req.table_name = "tbl";
		req.table_location = loaded_init.table_location;
		req.base_snapshot_id = loaded_init.metadata.current_snapshot_id;
		req.base_schema_id = loaded_init.metadata.current_schema_id;
		req.pk_columns = {"id"};
		req.orig_upstream_columns = {"id", "name", "val"};
		for (int32_t i = 3001; i <= 6000; i++) {
			IcebergCommitRowChange ch;
			ch.kind = IcebergCommitRowChange::Kind::INSERT;
			ch.pk_key = "[\"" + to_string(i) + "\"]";
			ch.new_row_vals = {
			    {"id", Value::INTEGER(i)}, {"name", Value("n_" + to_string(i))}, {"val", Value::BIGINT(i * 10)}};
			req.row_changes.push_back(std::move(ch));
		}
		ice_cli.CommitChanges(req);

		DuckDB db(db_path);
		Connection c1(db);
		Connection c2(db);

		string tbl_name = IcebergPathUtil::BaseName(ice_dir);
		REQUIRE_NO_FAIL(*c1.Query("MOUNT 'iceberg://" + ice_dir + "';"));
		REQUIRE_NO_FAIL(*c1.Query("COMMIT BRANCH 'mount 6k iceberg';"));

		// 1. PgOverlayContextState DML + parallel scan (>5000 rows).
		REQUIRE_NO_FAIL(*c1.Query("SET threads = 4;"));
		REQUIRE_NO_FAIL(*c1.Query("UPDATE \"" + tbl_name + "\" SET val = -5 WHERE id BETWEEN 1 AND 100;"));
		REQUIRE_NO_FAIL(*c1.Query("DELETE FROM \"" + tbl_name + "\" WHERE id BETWEEN 5901 AND 6000;"));
		REQUIRE_NO_FAIL(*c1.Query("INSERT INTO \"" + tbl_name + "\" VALUES (6001, 'extra', 100);"));

		auto parallel_res =
		    c1.Query("SELECT count(*), sum(CASE WHEN val = -5 THEN 1 ELSE 0 END) FROM \"" + tbl_name + "\";");
		REQUIRE_NO_FAIL(*parallel_res);
		REQUIRE(parallel_res->Collection().GetValue(0, 0).GetValue<int64_t>() == 5901);
		REQUIRE(parallel_res->Collection().GetValue(1, 0).GetValue<int64_t>() == 100);

		// Verify GraftContextDiagnosticsState isolation for graft_iceberg_scan_stats() between c1 and c2.
		auto pruned_q = c1.Query("SELECT count(*) FROM \"" + tbl_name + "\" WHERE id >= 5000;");
		REQUIRE_NO_FAIL(*pruned_q);
		auto st1 = c1.Query("SELECT total_data_files, pruned_data_files FROM graft_iceberg_scan_stats();");
		REQUIRE_NO_FAIL(*st1);
		REQUIRE(st1->Collection().GetValue(0, 0).GetValue<uint64_t>() >= 2);
		REQUIRE(st1->Collection().GetValue(1, 0).GetValue<uint64_t>() >= 1);

		auto st2 = c2.Query("SELECT total_data_files, pruned_data_files FROM graft_iceberg_scan_stats();");
		REQUIRE_NO_FAIL(*st2);
		REQUIRE(st2->Collection().GetValue(0, 0).GetValue<uint64_t>() == 0);

		// 2. Frozen table MERGE BRANCH (with ADD COLUMN, conflict abort, WITH STRATEGY) and EXPORT PATCH,
		//    plus merge_conflicts() ClientContext isolation between c1 and c2!
		REQUIRE_NO_FAIL(*c1.Query("FREEZE TABLE \"" + tbl_name + "\";"));
		REQUIRE_NO_FAIL(*c1.Query("COMMIT BRANCH 'freeze 6k';"));

		REQUIRE_NO_FAIL(*c1.Query("CREATE BRANCH f_ours;"));
		REQUIRE_NO_FAIL(*c1.Query("CREATE BRANCH f_theirs;"));

		REQUIRE_NO_FAIL(*c1.Query("USE BRANCH f_theirs;"));
		REQUIRE_NO_FAIL(*c1.Query("ALTER TABLE \"" + tbl_name + "\" ADD COLUMN flag VARCHAR DEFAULT 'ok';"));
		REQUIRE_NO_FAIL(*c1.Query("UPDATE \"" + tbl_name + "\" SET val = 99999, flag = 'theirs' WHERE id = 101;"));
		REQUIRE_NO_FAIL(*c1.Query("COMMIT BRANCH 'theirs frozen';"));

		REQUIRE_NO_FAIL(*c1.Query("USE BRANCH f_ours;"));
		REQUIRE_NO_FAIL(*c1.Query("UPDATE \"" + tbl_name + "\" SET val = 88888 WHERE id = 101;"));
		REQUIRE_NO_FAIL(*c1.Query("COMMIT BRANCH 'ours frozen';"));

		// Export patch on frozen table produces DDL + UPDATE.
		auto patch = c1.Query("EXPORT PATCH FROM f_ours TO f_theirs TABLE \"" + tbl_name + "\";");
		REQUIRE_NO_FAIL(*patch);
		REQUIRE(patch->RowCount() >= 2);

		// Merge with abort -> CONFLICT on c1; c2's merge_conflicts() must remain empty!
		auto m_abort = c1.Query("MERGE BRANCH f_theirs;");
		REQUIRE_NO_FAIL(*m_abort);
		REQUIRE(m_abort->Collection().GetValue(6, 0).ToString() == "CONFLICT");
		REQUIRE(m_abort->Collection().GetValue(5, 0).GetValue<uint64_t>() == 1);

		auto mc1 = c1.Query("SELECT pk_key, resolution FROM merge_conflicts();");
		REQUIRE_NO_FAIL(*mc1);
		REQUIRE(mc1->RowCount() == 1);
		REQUIRE(mc1->Collection().GetValue(1, 0).ToString() == "UNRESOLVED");

		auto mc2 = c2.Query("SELECT count(*) FROM merge_conflicts();");
		REQUIRE_NO_FAIL(*mc2);
		REQUIRE(mc2->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);

		// Resolve with strategy 'theirs' on frozen table.
		auto m_theirs = c1.Query("MERGE BRANCH f_theirs WITH STRATEGY theirs;");
		REQUIRE_NO_FAIL(*m_theirs);
		REQUIRE(m_theirs->Collection().GetValue(6, 0).ToString() == "MERGED");

		auto resolved_row = c1.Query("SELECT val, flag FROM \"" + tbl_name + "\" WHERE id = 101;");
		REQUIRE_NO_FAIL(*resolved_row);
		REQUIRE(resolved_row->Collection().GetValue(0, 0).GetValue<int64_t>() == 99999);
		REQUIRE(resolved_row->Collection().GetValue(1, 0).ToString() == "theirs");
	}

	TestDeleteFile(db_path);
	TestDeleteFile(db_path + ".wal");
	auto fs = FileSystem::CreateLocal();
	if (fs->DirectoryExists(ice_dir)) {
		fs->RemoveDirectory(ice_dir);
	}
}
