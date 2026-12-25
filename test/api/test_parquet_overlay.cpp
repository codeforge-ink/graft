#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/server/session_runner.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "test_helpers.hpp"

#include <map>
#include <vector>

namespace duckdb {
namespace {

string MakeTempParquetDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

string SqlQuoteLiteral(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

void ExecOk(Connection &con, const string &sql) {
	auto res = con.Query(sql);
	if (res->HasError()) {
		FAIL("SQL failed:\n" << sql << "\nError: " << res->GetError());
	}
}

void ExecErrorContains(Connection &con, const string &sql, const string &expected_substr) {
	auto res = con.Query(sql);
	REQUIRE(res->HasError());
	if (!expected_substr.empty()) {
		INFO("Actual error: " << res->GetError());
		REQUIRE(StringUtil::Contains(StringUtil::Lower(res->GetError()), StringUtil::Lower(expected_substr)));
	}
}

void WriteRawFile(const string &path, const string &bytes) {
	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
	string buf = bytes;
	if (!buf.empty()) {
		fs->Write(*handle, &buf[0], static_cast<int64_t>(buf.size()), 0);
	}
	handle->Sync();
}

string ReadRawFile(const string &path) {
	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(path, FileOpenFlags::FILE_FLAGS_READ);
	auto size = fs->GetFileSize(*handle);
	string out(static_cast<size_t>(size), '\0');
	if (size > 0) {
		fs->Read(*handle, &out[0], size, 0);
	}
	return out;
}

void SnapshotDirRecursive(FileSystem &fs, const string &dir, std::map<string, string> &out) {
	fs.ListFiles(dir, [&](const string &name, bool is_dir) {
		string full = fs.JoinPath(dir, name);
		if (is_dir) {
			SnapshotDirRecursive(fs, full, out);
		} else {
			out[full] = ReadRawFile(full);
		}
	});
}

std::map<string, string> SnapshotDirectoryBytes(const string &dir) {
	auto fs = FileSystem::CreateLocal();
	std::map<string, string> out;
	SnapshotDirRecursive(*fs, dir, out);
	return out;
}

//! Creates a 4-file Hive-partitioned quant dataset:
//!   <root>/year=2025/symbol=AAPL/part-0.parquet  (2 rows, close 150..160)
//!   <root>/year=2025/symbol=MSFT/part-0.parquet  (2 rows, close 400..410)
//!   <root>/year=2026/symbol=AAPL/part-0.parquet  (2 rows, close 200..210)
//!   <root>/year=2026/symbol=MSFT/part-0.parquet  (2 rows, close 600..610)
void CreateHiveBarsDataset(const string &root_dir) {
	auto fs = FileSystem::CreateLocal();
	DuckDB helper_db(nullptr);
	Connection con(helper_db);

	struct PartSpec {
		string rel_dir;
		string sql_rows;
	};
	vector<PartSpec> specs = {
	    {"year=2025/symbol=AAPL",
	     "SELECT DATE '2025-01-01' AS dt, 150.0::DOUBLE AS close, 1000::BIGINT AS volume, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_aapl_2025_1' AS note "
	     "UNION ALL "
	     "SELECT DATE '2025-01-02', 160.0::DOUBLE, 1100::BIGINT, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_aapl_2025_2'"},
	    {"year=2025/symbol=MSFT",
	     "SELECT DATE '2025-01-01' AS dt, 400.0::DOUBLE AS close, 2000::BIGINT AS volume, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_msft_2025_1' AS note "
	     "UNION ALL "
	     "SELECT DATE '2025-01-02', 410.0::DOUBLE, 2100::BIGINT, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_msft_2025_2'"},
	    {"year=2026/symbol=AAPL",
	     "SELECT DATE '2026-01-01' AS dt, 200.0::DOUBLE AS close, 1200::BIGINT AS volume, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_aapl_2026_1' AS note "
	     "UNION ALL "
	     "SELECT DATE '2026-01-02', 210.0::DOUBLE, 1300::BIGINT, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_aapl_2026_2'"},
	    {"year=2026/symbol=MSFT",
	     "SELECT DATE '2026-01-01' AS dt, 600.0::DOUBLE AS close, 3000::BIGINT AS volume, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_msft_2026_1' AS note "
	     "UNION ALL "
	     "SELECT DATE '2026-01-02', 610.0::DOUBLE, 3100::BIGINT, "
	     "'prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_msft_2026_2'"},
	};

	for (const auto &sp : specs) {
		string part_dir = fs->JoinPath(root_dir, sp.rel_dir);
		fs->CreateDirectoriesRecursive(part_dir);
		string out_file = fs->JoinPath(part_dir, "part-0.parquet");
		ExecOk(con, "COPY (" + sp.sql_rows + ") TO " + SqlQuoteLiteral(out_file) + " (FORMAT PARQUET);");
	}
}

} // namespace

TEST_CASE("Parquet URI parsing and multi-mode mounting", "[parquet_overlay]") {
	// 1. URI parser unit checks
	{
		auto u =
		    ParquetUri::Parse("parquet://./bars/year=2025/"
		                      "*.parquet?key=symbol,dt&hive_types=symbol:VARCHAR,p:DECIMAL(18,4)&union_by_name=false");
		REQUIRE(u.is_glob);
		REQUIRE(u.key_columns == vector<string>({"symbol", "dt"}));
		REQUIRE(u.hive_types.at("symbol") == "VARCHAR");
		REQUIRE(u.hive_types.at("p") == "DECIMAL(18,4)");
		REQUIRE_FALSE(u.union_by_name);
		REQUIRE(StringUtil::EndsWith(u.root_dir, "/bars"));
	}
	{
		// Single-char glob wildcard '?' in path without query string vs with query string
		auto u = ParquetUri::Parse("parquet:///tmp/bars_202?/part.parquet?key=dt");
		REQUIRE(u.is_glob);
		REQUIRE(u.raw_path == "/tmp/bars_202?/part.parquet");
		REQUIRE(u.key_columns == vector<string>({"dt"}));
	}

	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_modes");

	// Helper DB to synthesize sample parquet datasets
	{
		DuckDB gen_db(nullptr);
		Connection gcon(gen_db);
		string single_file = fs->JoinPath(root, "single_bars.parquet");
		ExecOk(gcon, "COPY (SELECT 'AAPL' AS symbol, DATE '2025-01-01' AS dt, 100.5::DOUBLE AS close) TO " +
		                 SqlQuoteLiteral(single_file) + " (FORMAT PARQUET);");

		string flat_dir = fs->JoinPath(root, "flat_bars");
		fs->CreateDirectoriesRecursive(flat_dir);
		ExecOk(gcon, "COPY (SELECT 1::INT AS id, 10.0::DOUBLE AS px) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(flat_dir, "a.parquet")) + " (FORMAT PARQUET);");
		ExecOk(gcon, "COPY (SELECT 2::INT AS id, 20.0::DOUBLE AS px) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(flat_dir, "b.parquet")) + " (FORMAT PARQUET);");

		string multi_dir = fs->JoinPath(root, "warehouse");
		fs->CreateDirectoriesRecursive(fs->JoinPath(multi_dir, "bars"));
		fs->CreateDirectoriesRecursive(fs->JoinPath(multi_dir, "trades"));
		ExecOk(gcon, "COPY (SELECT 'AAPL' AS symbol, 150.0::DOUBLE AS close) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(multi_dir, "bars"), "part.parquet")) +
		                 " (FORMAT PARQUET);");
		ExecOk(gcon, "COPY (SELECT 101::BIGINT AS trade_id, 50::INT AS qty) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(multi_dir, "trades"), "part.parquet")) +
		                 " (FORMAT PARQUET);");

		string empty_dir = fs->JoinPath(root, "empty_dir");
		fs->CreateDirectoriesRecursive(empty_dir);
	}

	string hive_dir = fs->JoinPath(root, "hive_bars");
	CreateHiveBarsDataset(hive_dir);

	// 2. Single file mount
	{
		DuckDB db(nullptr);
		Connection con(db);
		string uri = "parquet://" + fs->JoinPath(root, "single_bars.parquet") + "?key=symbol,dt";
		ExecOk(con, "MOUNT " + SqlQuoteLiteral(uri) + ";");
		auto res = con.Query("SELECT symbol, dt, close FROM single_bars;");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(0, 0).ToString() == "AAPL");
		REQUIRE(res->Collection().GetValue(2, 0).GetValue<double>() == Approx(100.5));
	}

	// 3. Flat directory mount
	{
		DuckDB db(nullptr);
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + fs->JoinPath(root, "flat_bars") + "?key=id") + ";");
		auto res = con.Query("SELECT COUNT(*), SUM(px) FROM flat_bars;");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
		REQUIRE(res->Collection().GetValue(1, 0).GetValue<double>() == Approx(30.0));
	}

	// 4. Glob mount preserving Hive partition columns (year=2025/*/*.parquet)
	{
		DuckDB db(nullptr);
		Connection con(db);
		string glob_uri = "parquet://" + hive_dir + "/year=2025/*/*.parquet?table=bars_2025&key=symbol,dt";
		ExecOk(con, "MOUNT " + SqlQuoteLiteral(glob_uri) + ";");
		auto res = con.Query("SELECT year, COUNT(*), SUM(close) FROM bars_2025 GROUP BY year;");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 2025);
		REQUIRE(res->Collection().GetValue(1, 0).GetValue<int64_t>() == 4);
		REQUIRE(res->Collection().GetValue(2, 0).GetValue<double>() == Approx(150.0 + 160.0 + 400.0 + 410.0));
	}

	// 5. Multi-table parent directory mount
	{
		DuckDB db(nullptr);
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + fs->JoinPath(root, "warehouse")) + ";");
		auto r1 = con.Query("SELECT symbol, close FROM bars;");
		REQUIRE_FALSE(r1->HasError());
		REQUIRE(r1->RowCount() == 1);
		auto r2 = con.Query("SELECT trade_id, qty FROM trades;");
		REQUIRE_FALSE(r2->HasError());
		REQUIRE(r2->RowCount() == 1);
	}

	// 6. Relative path persistence across DB reopen
	{
		string db_path = fs->JoinPath(root, "persist.duckdb");
		string cwd = FileSystem::GetWorkingDirectory();
		// Compute a path relative to current working directory if root is under cwd, otherwise use ./test_dir...
		string rel_target = hive_dir;
		if (StringUtil::StartsWith(hive_dir, cwd + "/")) {
			rel_target = "./" + hive_dir.substr(cwd.size() + 1);
		}
		{
			DuckDB db(db_path);
			Connection con(db);
			ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + rel_target + "?table=bars&key=symbol,dt") + ";");
			auto r = con.Query("SELECT COUNT(*) FROM bars;");
			REQUIRE_FALSE(r->HasError());
			REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 8);
		}
		{
			DuckDB db(db_path);
			Connection con(db);
			auto r = con.Query("SELECT COUNT(*) FROM bars;");
			REQUIRE_FALSE(r->HasError());
			REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 8);
			auto mt = con.Query("SELECT source_engine, pk_columns FROM mounted_tables() WHERE table_name = 'bars';");
			REQUIRE_FALSE(mt->HasError());
			REQUIRE(mt->RowCount() == 1);
			REQUIRE(mt->Collection().GetValue(0, 0).ToString() == "parquet");
			REQUIRE(mt->Collection().GetValue(1, 0).ToString() == "symbol,dt");
		}
	}

	// 7. Error handling: empty dir, nonexistent path, bad ?key=
	{
		DuckDB db(nullptr);
		Connection con(db);
		ExecErrorContains(con, "MOUNT " + SqlQuoteLiteral("parquet://" + fs->JoinPath(root, "empty_dir")) + ";",
		                  "no parquet");
		ExecErrorContains(con, "MOUNT " + SqlQuoteLiteral("parquet://" + fs->JoinPath(root, "no_such_path")) + ";", "");
		ExecErrorContains(con, "MOUNT " + SqlQuoteLiteral("parquet://" + hive_dir + "?key=does_not_exist") + ";",
		                  "does_not_exist");
	}
}

TEST_CASE("Parquet schema inference, hive_types leading zeros, union_by_name, and edge cases", "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	// Put dataset under an ancestor directory containing '=' ("run=1") to verify ancestor '=' is ignored.
	string root = MakeTempParquetDir("pq_schema");
	string ancestor = fs->JoinPath(root, "run=1");
	string ds = fs->JoinPath(ancestor, "cn_bars");
	fs->CreateDirectoriesRecursive(fs->JoinPath(ds, "symbol=000001"));
	fs->CreateDirectoriesRecursive(fs->JoinPath(ds, "symbol=600519"));
	fs->CreateDirectoriesRecursive(fs->JoinPath(ds, "_temporary"));

	{
		DuckDB gen_db(nullptr);
		Connection gcon(gen_db);
		// File 1 has (dt, close)
		ExecOk(gcon, "COPY (SELECT DATE '2025-01-02' AS dt, 11.25::DOUBLE AS close) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(ds, "symbol=000001"), "p1.parquet")) +
		                 " (FORMAT PARQUET);");
		// File 2 has extra column vwap AND physical column symbol matching Hive column name
		ExecOk(gcon, "COPY (SELECT '600519'::VARCHAR AS symbol, DATE '2025-01-02' AS dt, 1500.0::DOUBLE AS close, "
		             "1498.5::DOUBLE AS vwap) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(ds, "symbol=600519"), "p2.parquet")) +
		                 " (FORMAT PARQUET);");
		// Hidden / Spark artifacts that MUST be skipped
		WriteRawFile(fs->JoinPath(ds, "_SUCCESS"), "");
		WriteRawFile(fs->JoinPath(ds, ".DS_Store"), "junk");
		ExecOk(gcon, "COPY (SELECT 999 AS bogus) TO " +
		                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(ds, "_temporary"), "junk.parquet")) +
		                 " (FORMAT PARQUET);");
	}

	DuckDB db(nullptr);
	Connection con(db);
	string uri = "parquet://" + ds + "?table=cn_bars&key=symbol,dt&hive_types=symbol:VARCHAR&union_by_name=true";
	ExecOk(con, "MOUNT " + SqlQuoteLiteral(uri) + ";");

	// Verify schema: no 'run' column from ancestor 'run=1', single 'symbol' column of type VARCHAR, includes 'vwap'
	auto desc = con.Query("DESCRIBE cn_bars;");
	REQUIRE_FALSE(desc->HasError());
	idx_t symbol_count = 0;
	bool saw_run = false;
	bool saw_vwap = false;
	string symbol_type;
	for (idx_t r = 0; r < desc->RowCount(); r++) {
		string cname = desc->Collection().GetValue(0, r).ToString();
		string ctype = desc->Collection().GetValue(1, r).ToString();
		if (cname == "symbol") {
			symbol_count++;
			symbol_type = ctype;
		}
		if (cname == "run") {
			saw_run = true;
		}
		if (cname == "vwap") {
			saw_vwap = true;
		}
	}
	REQUIRE(symbol_count == 1);
	REQUIRE(symbol_type == "VARCHAR");
	REQUIRE_FALSE(saw_run);
	REQUIRE(saw_vwap);

	// Verify leading zero preserved on '000001' and vwap filled with NULL
	auto rows = con.Query("SELECT symbol, close, vwap FROM cn_bars ORDER BY symbol;");
	REQUIRE_FALSE(rows->HasError());
	REQUIRE(rows->RowCount() == 2);
	REQUIRE(rows->Collection().GetValue(0, 0).ToString() == "000001");
	REQUIRE(rows->Collection().GetValue(1, 0).GetValue<double>() == Approx(11.25));
	REQUIRE(rows->Collection().GetValue(2, 0).IsNull());
	REQUIRE(rows->Collection().GetValue(0, 1).ToString() == "600519");
	REQUIRE(rows->Collection().GetValue(1, 1).GetValue<double>() == Approx(1500.0));
	REQUIRE(rows->Collection().GetValue(2, 1).GetValue<double>() == Approx(1498.5));
}

TEST_CASE("Parquet two-level Hive and footer stats pruning", "[parquet_overlay]") {
	string hive_dir = MakeTempParquetDir("pq_prune");
	CreateHiveBarsDataset(hive_dir);

	DuckDB db(nullptr);
	Connection con(db);
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + hive_dir + "?table=bars&key=symbol,dt") + ";");

	// 1. Exact Hive partition pruning: year = 2025 AND symbol = 'AAPL'
	{
		auto r = con.Query("SELECT COUNT(*), SUM(close) FROM bars WHERE year = 2025 AND symbol = 'AAPL';");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
		REQUIRE(r->Collection().GetValue(1, 0).GetValue<double>() == Approx(310.0));

		auto st = con.Query("SELECT total_data_files, pruned_by_hive, pruned_by_stats, scanned_data_files "
		                    "FROM graft_parquet_scan_stats();");
		REQUIRE_FALSE(st->HasError());
		REQUIRE(st->Collection().GetValue(0, 0).GetValue<uint64_t>() == 4);
		REQUIRE(st->Collection().GetValue(1, 0).GetValue<uint64_t>() == 3);
		REQUIRE(st->Collection().GetValue(2, 0).GetValue<uint64_t>() == 0);
		REQUIRE(st->Collection().GetValue(3, 0).GetValue<uint64_t>() == 1);
	}

	// 2. NOT EQUAL (<>) Hive pruning
	{
		auto r = con.Query("SELECT COUNT(*) FROM bars WHERE year <> 2025;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 4);

		auto st = con.Query("SELECT total_data_files, pruned_by_hive, scanned_data_files "
		                    "FROM graft_parquet_scan_stats();");
		REQUIRE_FALSE(st->HasError());
		REQUIRE(st->Collection().GetValue(0, 0).GetValue<uint64_t>() == 4);
		REQUIRE(st->Collection().GetValue(1, 0).GetValue<uint64_t>() == 2);
		REQUIRE(st->Collection().GetValue(2, 0).GetValue<uint64_t>() == 2);
	}

	// 3. Non-Hive column footer min/max stats pruning: close > 550 (only 2026/MSFT matches)
	{
		auto r = con.Query("SELECT COUNT(*), MIN(close) FROM bars WHERE close > 550.0;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
		REQUIRE(r->Collection().GetValue(1, 0).GetValue<double>() == Approx(600.0));

		auto st = con.Query("SELECT total_data_files, pruned_by_hive, pruned_by_stats, scanned_data_files "
		                    "FROM graft_parquet_scan_stats();");
		REQUIRE_FALSE(st->HasError());
		REQUIRE(st->Collection().GetValue(0, 0).GetValue<uint64_t>() == 4);
		REQUIRE(st->Collection().GetValue(1, 0).GetValue<uint64_t>() == 0);
		REQUIRE(st->Collection().GetValue(2, 0).GetValue<uint64_t>() == 3);
		REQUIRE(st->Collection().GetValue(3, 0).GetValue<uint64_t>() == 1);
	}

	// 4. Long string filter (may have truncated stats in Parquet footer) must never drop matching rows
	{
		string target_note = "prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_msft_2026_2";
		auto r = con.Query("SELECT close FROM bars WHERE note = " + SqlQuoteLiteral(target_note) + ";");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->RowCount() == 1);
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<double>() == Approx(610.0));
	}
}

TEST_CASE("Parquet ObjectCache hit and external file fingerprint invalidation", "[parquet_overlay]") {
	string hive_dir = MakeTempParquetDir("pq_cache");
	CreateHiveBarsDataset(hive_dir);

	DuckDB db(nullptr);
	Connection con(db);
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + hive_dir + "?table=bars&key=symbol,dt") + ";");

	ParquetScanEngine::ResetCacheStats();

	// First unfiltered full scan on a scoped Connection populates L2 snapshot cache, then Connection closes
	ParquetCacheStats cs1;
	{
		Connection con1(db);
		auto r1 = con1.Query("SELECT COUNT(*) FROM bars;");
		REQUIRE_FALSE(r1->HasError());
		REQUIRE(r1->Collection().GetValue(0, 0).GetValue<int64_t>() == 8);
		cs1 = ParquetScanEngine::GetCacheStats();
		REQUIRE(cs1.snapshot_data_misses >= 1);
	}

	// Second unfiltered full scan from a brand new Connection hits L2 snapshot cache cleanly (no per-connection UAF)
	{
		Connection con2(db);
		auto r2 = con2.Query("SELECT COUNT(*) FROM bars;");
		REQUIRE_FALSE(r2->HasError());
		REQUIRE(r2->Collection().GetValue(0, 0).GetValue<int64_t>() == 8);
		auto cs2_inner = ParquetScanEngine::GetCacheStats();
		REQUIRE(cs2_inner.snapshot_data_hits == cs1.snapshot_data_hits + 1);
		auto st2 = con2.Query("SELECT used_snapshot_cache FROM graft_parquet_scan_stats();");
		REQUIRE_FALSE(st2->HasError());
		REQUIRE(st2->Collection().GetValue(0, 0).GetValue<bool>() == true);
	}
	auto cs2 = ParquetScanEngine::GetCacheStats();

	// Externally add a new Parquet file under year=2026/symbol=NVDA -> fingerprint invalidates L2 cache automatically
	{
		auto fs = FileSystem::CreateLocal();
		string new_part = fs->JoinPath(hive_dir, "year=2026/symbol=NVDA");
		fs->CreateDirectoriesRecursive(new_part);
		DuckDB gen_db(nullptr);
		Connection gcon(gen_db);
		ExecOk(gcon,
		       "COPY (SELECT DATE '2026-01-03' AS dt, 900.0::DOUBLE AS close, 5000::BIGINT AS volume, 'nvda' AS note) "
		       "TO " +
		           SqlQuoteLiteral(fs->JoinPath(new_part, "part-0.parquet")) + " (FORMAT PARQUET);");
	}

	auto r3 = con.Query("SELECT COUNT(*), MAX(close) FROM bars;");
	REQUIRE_FALSE(r3->HasError());
	REQUIRE(r3->Collection().GetValue(0, 0).GetValue<int64_t>() == 9);
	REQUIRE(r3->Collection().GetValue(1, 0).GetValue<double>() == Approx(900.0));
	auto cs3 = ParquetScanEngine::GetCacheStats();
	REQUIRE(cs3.snapshot_data_misses > cs2.snapshot_data_misses);
}

TEST_CASE("Parquet quant branch workflow, delta DML/DDL, and read-only source verification", "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_quant_wf");
	string hive_dir = fs->JoinPath(root, "src_bars");
	CreateHiveBarsDataset(hive_dir);

	// Snapshot every byte of every file in source directory before mounting
	auto before_bytes = SnapshotDirectoryBytes(hive_dir);
	REQUIRE(before_bytes.size() == 4);

	DuckDB db(fs->JoinPath(root, "wf.duckdb"));
	Connection con(db);

	// Mount without ?key=, then configure composite logical key via set_table_key()
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + hive_dir + "?table=bars") + ";");
	ExecOk(con, "SELECT * FROM set_table_key('bars', 'symbol,dt');");

	ExecOk(con, "CREATE BRANCH adj_fix;");
	ExecOk(con, "USE BRANCH adj_fix;");

	// 1. Corporate action split adjustment (UPDATE)
	ExecOk(con, "UPDATE bars SET close = close * 0.5 WHERE symbol = 'AAPL' AND dt < DATE '2025-01-03';");
	// 2. Remove bad tick (DELETE)
	ExecOk(con, "DELETE FROM bars WHERE symbol = 'MSFT' AND dt = DATE '2025-01-02';");
	// 3. Backfill missing bar (INSERT)
	ExecOk(con, "INSERT INTO bars (dt, close, volume, note, year, symbol) "
	            "VALUES (DATE '2025-01-10', 188.5, 1500, 'backfill', 2025, 'AAPL');");
	// 4. Update a Hive/PK key column
	ExecOk(con, "UPDATE bars SET symbol = 'AAPL_ADJ' WHERE symbol = 'AAPL' AND dt = DATE '2025-01-10';");
	// 5. Add new factor column via ALTER TABLE + populate it
	ExecOk(con, "ALTER TABLE bars ADD COLUMN alpha DOUBLE DEFAULT 0.0;");
	ExecOk(con, "UPDATE bars SET alpha = 1.25 WHERE symbol = 'AAPL' AND year = 2025;");
	ExecOk(con, "COMMIT BRANCH 'quant split + bad tick + alpha';");

	// Verify adj_fix state
	{
		auto r = con.Query("SELECT COUNT(*) FROM bars;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 8); // 8 - 1 deleted + 1 inserted

		auto split_r = con.Query("SELECT close, alpha FROM bars WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
		REQUIRE_FALSE(split_r->HasError());
		REQUIRE(split_r->RowCount() == 1);
		REQUIRE(split_r->Collection().GetValue(0, 0).GetValue<double>() == Approx(75.0));
		REQUIRE(split_r->Collection().GetValue(1, 0).GetValue<double>() == Approx(1.25));

		auto pk_chg = con.Query("SELECT COUNT(*) FROM bars WHERE symbol = 'AAPL_ADJ';");
		REQUIRE_FALSE(pk_chg->HasError());
		REQUIRE(pk_chg->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	}

	// Verify main branch is completely untouched
	ExecOk(con, "USE BRANCH main;");
	{
		auto r = con.Query("SELECT close FROM bars WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->RowCount() == 1);
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<double>() == Approx(150.0));

		// main does not have alpha column
		ExecErrorContains(con, "SELECT alpha FROM bars;", "alpha");
	}

	// DIFF & MERGE BRANCH adj_fix into main
	{
		auto diff = con.Query("SELECT * FROM branch_diff('main', 'adj_fix');");
		REQUIRE_FALSE(diff->HasError());
		REQUIRE(diff->RowCount() > 0);
	}
	ExecOk(con, "MERGE BRANCH adj_fix;");
	{
		auto r = con.Query("SELECT close, alpha FROM bars WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<double>() == Approx(75.0));
		REQUIRE(r->Collection().GetValue(1, 0).GetValue<double>() == Approx(1.25));
	}

	// FREEZE TABLE materializes bars into a native local table (marks is_frozen = true)
	ExecOk(con, "FREEZE TABLE bars;");
	{
		auto r = con.Query("SELECT COUNT(*) FROM bars;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int64_t>() == 8);
		auto mt = con.Query("SELECT is_frozen FROM mounted_tables() WHERE table_name = 'bars';");
		REQUIRE_FALSE(mt->HasError());
		REQUIRE(mt->RowCount() == 1);
		REQUIRE(mt->Collection().GetValue(0, 0).GetValue<bool>() == true);
	}

	// Byte-level read-only verification of all original Parquet files
	auto after_bytes = SnapshotDirectoryBytes(hive_dir);
	REQUIRE(after_bytes.size() == before_bytes.size());
	REQUIRE(after_bytes == before_bytes);
}

TEST_CASE("Parquet write protection guardrails: PUSH rejection and export overlap prevention", "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_guard");
	string hive_dir = fs->JoinPath(root, "bars");
	CreateHiveBarsDataset(hive_dir);

	DuckDB db(fs->JoinPath(root, "guard.duckdb"));
	Connection con(db);
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + hive_dir + "?table=bars&key=symbol,dt") + ";");
	ExecOk(con, "CREATE BRANCH fix1;");
	ExecOk(con, "USE BRANCH fix1;");
	ExecOk(con, "UPDATE bars SET close = 99.0 WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
	ExecOk(con, "COMMIT BRANCH 'fix';");

	// PUSH BRANCH and dry_run_push_branch must reject parquet:// mounts with clear guidance
	ExecErrorContains(con, "PUSH BRANCH fix1;", "read-only");
	ExecErrorContains(con, "SELECT * FROM dry_run_push_branch('fix1');", "read-only");

	// EXPORT BRANCH into mounted dir, subdir of mounted dir, or parent dir of mounted dir must be rejected
	ExecErrorContains(con, "EXPORT BRANCH fix1 TO PARQUET " + SqlQuoteLiteral(hive_dir) + " TABLE 'bars';",
	                  "refusing to export into mounted read-only parquet");
	ExecErrorContains(con,
	                  "EXPORT BRANCH fix1 TO PARQUET " + SqlQuoteLiteral(fs->JoinPath(hive_dir, "out.parquet")) +
	                      " TABLE 'bars';",
	                  "refusing to export into mounted read-only parquet");
	ExecErrorContains(con, "EXPORT BRANCH fix1 TO PARQUET " + SqlQuoteLiteral(root) + " TABLE 'bars';",
	                  "refusing to export into mounted read-only parquet");
	ExecErrorContains(con, "EXPORT BRANCH fix1 TO ICEBERG " + SqlQuoteLiteral(hive_dir) + " TABLE 'bars';",
	                  "refusing to export into mounted read-only parquet");
}

TEST_CASE("EXPORT BRANCH TO PARQUET: single file, Hive partitioned, historical, explicit TX, multi-table",
          "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_export");
	string src_dir = fs->JoinPath(root, "src_bars");
	CreateHiveBarsDataset(src_dir);

	DuckDB db(fs->JoinPath(root, "export.duckdb"));
	Connection con(db);
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + src_dir + "?table=bars&key=symbol,dt") + ";");
	// Also create a second native table for multi-table export test
	ExecOk(con, "CREATE TABLE meta_info (k VARCHAR PRIMARY KEY, v INT);");
	ExecOk(con, "INSERT INTO meta_info VALUES ('ver', 1), ('batch', 42);");

	ExecOk(con, "CREATE BRANCH feat;");
	ExecOk(con, "USE BRANCH feat;");
	ExecOk(con, "UPDATE bars SET close = 777.0 WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
	ExecOk(con, "DELETE FROM bars WHERE symbol = 'MSFT' AND dt = DATE '2026-01-02';");
	ExecOk(con, "ALTER TABLE bars ADD COLUMN signal DOUBLE DEFAULT 0.5;");
	ExecOk(con, "COMMIT BRANCH 'feat changes';");

	// 1. Single-file export from active branch
	string single_out = fs->JoinPath(root, "out_single.parquet");
	{
		auto res = con.Query("EXPORT BRANCH feat TO PARQUET " + SqlQuoteLiteral(single_out) + " TABLE 'bars';");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(0, 0).ToString() == "bars");
		REQUIRE(res->Collection().GetValue(1, 0).ToString() == "PARQUET");
		REQUIRE(res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 7);
		REQUIRE(res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 1);

		auto rd = con.Query("SELECT COUNT(*), MIN(close), MAX(close), AVG(signal) FROM read_parquet(" +
		                    SqlQuoteLiteral(single_out) + ");");
		REQUIRE_FALSE(rd->HasError());
		REQUIRE(rd->Collection().GetValue(0, 0).GetValue<int64_t>() == 7);
		REQUIRE(rd->Collection().GetValue(2, 0).GetValue<double>() == Approx(777.0));
		REQUIRE(rd->Collection().GetValue(3, 0).GetValue<double>() == Approx(0.5));
	}

	// 2. Hive-partitioned export from a NON-ACTIVE historical branch (switch back to main first)
	ExecOk(con, "USE BRANCH main;");
	string hive_out = fs->JoinPath(root, "out_hive");
	{
		auto res = con.Query("EXPORT BRANCH feat TO PARQUET " + SqlQuoteLiteral(hive_out) +
		                     " TABLE 'bars' PARTITION BY (year, symbol);");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 7);
		REQUIRE(res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 4);
		REQUIRE(res->Collection().GetValue(5, 0).ToString() == "year,symbol");

		auto rd = con.Query("SELECT COUNT(*), SUM(CASE WHEN close = 777.0 THEN 1 ELSE 0 END) "
		                    "FROM read_parquet(" +
		                    SqlQuoteLiteral(hive_out + "/**/*.parquet") + ", hive_partitioning=true);");
		REQUIRE_FALSE(rd->HasError());
		REQUIRE(rd->Collection().GetValue(0, 0).GetValue<int64_t>() == 7);
		REQUIRE(rd->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);
	}

	// 3. Explicit uncommitted transaction export on active branch
	ExecOk(con, "USE BRANCH feat;");
	string tx_out = fs->JoinPath(root, "out_tx.parquet");
	{
		ExecOk(con, "BEGIN TRANSACTION;");
		ExecOk(con, "UPDATE bars SET close = 9999.0 WHERE symbol = 'MSFT' AND dt = DATE '2025-01-01';");
		auto res = con.Query("EXPORT BRANCH feat TO PARQUET " + SqlQuoteLiteral(tx_out) + " TABLE 'bars';");
		REQUIRE_FALSE(res->HasError());
		ExecOk(con, "ROLLBACK;");

		auto rd = con.Query("SELECT MAX(close) FROM read_parquet(" + SqlQuoteLiteral(tx_out) + ");");
		REQUIRE_FALSE(rd->HasError());
		REQUIRE(rd->Collection().GetValue(0, 0).GetValue<double>() == Approx(9999.0));
	}

	// 4. Multi-table export (omitting TABLE filter)
	string multi_out = fs->JoinPath(root, "out_multi");
	{
		auto res = con.Query("EXPORT BRANCH feat TO PARQUET " + SqlQuoteLiteral(multi_out) + ";");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 2);
		REQUIRE(fs->FileExists(fs->JoinPath(multi_out, "bars.parquet")));
		REQUIRE(fs->FileExists(fs->JoinPath(multi_out, "meta_info.parquet")));
	}
}

TEST_CASE("EXPORT BRANCH TO ICEBERG one-click upgrade, auto-inherited partitions, and OCC PUSH", "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_to_iceberg");
	string src_dir = fs->JoinPath(root, "src_bars");
	CreateHiveBarsDataset(src_dir);

	DuckDB db(fs->JoinPath(root, "upgrade.duckdb"));
	Connection con(db);
	ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + src_dir + "?table=bars&key=symbol,dt") + ";");
	ExecOk(con, "CREATE BRANCH upgrade_br;");
	ExecOk(con, "USE BRANCH upgrade_br;");
	ExecOk(con, "UPDATE bars SET close = 88.8 WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
	ExecOk(con, "DELETE FROM bars WHERE symbol = 'MSFT' AND dt = DATE '2025-01-02';");
	ExecOk(con, "ALTER TABLE bars ADD COLUMN alpha DOUBLE DEFAULT 2.5;");
	ExecOk(con, "COMMIT BRANCH 'ready for iceberg';");

	// 1. One-click upgrade to Iceberg v2 (without explicit PARTITION BY -> auto-inherits Hive partitions year,symbol)
	string ice_dir = fs->JoinPath(root, "iceberg_bars");
	{
		auto res = con.Query("EXPORT BRANCH upgrade_br TO ICEBERG " + SqlQuoteLiteral(ice_dir) + " TABLE 'bars';");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(0, 0).ToString() == "bars");
		REQUIRE(res->Collection().GetValue(1, 0).ToString() == "ICEBERG");
		REQUIRE(res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 7);
		REQUIRE(res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 4);
		REQUIRE(res->Collection().GetValue(5, 0).ToString() == "year,symbol");
		REQUIRE(fs->FileExists(fs->JoinPath(fs->JoinPath(ice_dir, "metadata"), "v1.metadata.json")));
		REQUIRE(fs->FileExists(fs->JoinPath(fs->JoinPath(ice_dir, "metadata"), "version-hint.text")));
	}

	// Re-exporting to existing Iceberg metadata directory must be rejected
	ExecErrorContains(con, "EXPORT BRANCH upgrade_br TO ICEBERG " + SqlQuoteLiteral(ice_dir) + " TABLE 'bars';",
	                  "already contains an iceberg table");

	// 2. Mount upgraded Iceberg v2 table in a fresh DB: verify engine, PK inheritance, data parity, pruning, and PUSH!
	{
		DuckDB ice_db(fs->JoinPath(root, "ice_mount.duckdb"));
		Connection icon(ice_db);
		ExecOk(icon, "MOUNT " + SqlQuoteLiteral("iceberg://" + ice_dir + "?table=bars") + ";");

		auto mt = icon.Query("SELECT source_engine, pk_columns FROM mounted_tables() WHERE table_name = 'bars';");
		REQUIRE_FALSE(mt->HasError());
		REQUIRE(mt->RowCount() == 1);
		REQUIRE(mt->Collection().GetValue(0, 0).ToString() == "iceberg");
		REQUIRE(mt->Collection().GetValue(1, 0).ToString() == "symbol,dt");

		auto cnt = icon.Query("SELECT COUNT(*) FROM bars;");
		REQUIRE_FALSE(cnt->HasError());
		REQUIRE(cnt->Collection().GetValue(0, 0).GetValue<int64_t>() == 7);

		// Verify pruning on auto-inherited partition columns (year=2025 AND symbol='AAPL')
		auto pr = icon.Query("SELECT close, alpha FROM bars WHERE year = 2025 AND symbol = 'AAPL' ORDER BY dt;");
		REQUIRE_FALSE(pr->HasError());
		REQUIRE(pr->RowCount() == 2);
		REQUIRE(pr->Collection().GetValue(0, 0).GetValue<double>() == Approx(88.8));
		REQUIRE(pr->Collection().GetValue(1, 0).GetValue<double>() == Approx(2.5));

		auto ist = icon.Query("SELECT total_data_files, pruned_data_files, scanned_data_files "
		                      "FROM graft_iceberg_scan_stats();");
		REQUIRE_FALSE(ist->HasError());
		REQUIRE(ist->Collection().GetValue(0, 0).GetValue<uint64_t>() == 4);
		REQUIRE(ist->Collection().GetValue(1, 0).GetValue<uint64_t>() == 3);
		REQUIRE(ist->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1);

		// Continue with Iceberg branch + DML + OCC PUSH BRANCH!
		ExecOk(icon, "CREATE BRANCH alpha_v2;");
		ExecOk(icon, "USE BRANCH alpha_v2;");
		ExecOk(icon, "UPDATE bars SET alpha = 9.9 WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
		ExecOk(icon, "COMMIT BRANCH 'update alpha';");
		auto push = icon.Query("PUSH BRANCH alpha_v2;");
		REQUIRE_FALSE(push->HasError());
	}

	// 3. Verify pushed Iceberg v2 commit is visible from a third DB
	{
		DuckDB verify_db(nullptr);
		Connection vcon(verify_db);
		ExecOk(vcon, "MOUNT " + SqlQuoteLiteral("iceberg://" + ice_dir + "?table=bars") + ";");
		auto r = vcon.Query("SELECT alpha FROM bars WHERE symbol = 'AAPL' AND dt = DATE '2025-01-01';");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->RowCount() == 1);
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<double>() == Approx(9.9));
	}

	// 4. Empty (0-row) table Iceberg export + explicit PARTITION BY export
	{
		ExecOk(con, "CREATE TABLE empty_tbl (id INT PRIMARY KEY, grp VARCHAR);");
		string empty_ice = fs->JoinPath(root, "iceberg_empty");
		auto res = con.Query("EXPORT BRANCH upgrade_br TO ICEBERG " + SqlQuoteLiteral(empty_ice) +
		                     " TABLE 'empty_tbl' PARTITION BY (grp);");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->RowCount() == 1);
		REQUIRE(res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 0);
		REQUIRE(res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 0);

		DuckDB empty_db(nullptr);
		Connection econ(empty_db);
		ExecOk(econ, "MOUNT " + SqlQuoteLiteral("iceberg://" + empty_ice + "?table=empty_tbl") + ";");
		auto cnt = econ.Query("SELECT COUNT(*) FROM empty_tbl;");
		REQUIRE_FALSE(cnt->HasError());
		REQUIRE(cnt->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
	}
}

TEST_CASE("Parquet mount sandbox mode integration", "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_sandbox");
	string src_dir = fs->JoinPath(root, "bars");
	CreateHiveBarsDataset(src_dir);

	DuckDB db(nullptr);
	{
		Connection setup_con(db);
		ExecOk(setup_con, "MOUNT " + SqlQuoteLiteral("parquet://" + src_dir + "?table=bars&key=symbol,dt") + ";");
	}

	GraftSessionRunner runner;
	runner.SetSandboxMode(true);
	GraftSessionState session(db, 1);
	string err = runner.InitSession(session, "main");
	REQUIRE(err.empty());

	// Reading mounted parquet table works inside sandbox (parquet_root whitelisted)
	{
		auto res = runner.ExecuteQuery(session, "SELECT COUNT(*) FROM bars WHERE year = 2025;");
		REQUIRE_FALSE(res->HasError());
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int64_t>() == 4);
	}

	// MOUNT and EXPORT BRANCH (SQL and table-function forms) are blocked in sandbox mode
	string out_pq = fs->JoinPath(root, "blocked.parquet");
	string out_ice = fs->JoinPath(root, "blocked_ice");
	{
		auto r1 = runner.ExecuteQuery(session, "MOUNT " + SqlQuoteLiteral("parquet://" + src_dir + "?table=b2") + ";");
		REQUIRE(r1->HasError());
		auto r2 = runner.ExecuteQuery(session, "EXPORT BRANCH main TO PARQUET " + SqlQuoteLiteral(out_pq) + ";");
		REQUIRE(r2->HasError());
		auto r3 = runner.ExecuteQuery(session, "EXPORT BRANCH main TO ICEBERG " + SqlQuoteLiteral(out_ice) + ";");
		REQUIRE(r3->HasError());
		auto r4 = runner.ExecuteQuery(session,
		                              "SELECT * FROM export_branch_parquet('main', " + SqlQuoteLiteral(out_pq) + ");");
		REQUIRE(r4->HasError());
		auto r5 = runner.ExecuteQuery(session,
		                              "SELECT * FROM export_branch_iceberg('main', " + SqlQuoteLiteral(out_ice) + ");");
		REQUIRE(r5->HasError());
	}

	// Tight sandbox isolation: single Hive partition must NOT expose sibling partitions
	{
		string tenant_root = fs->JoinPath(root, "multi_tenant");
		string alice_dir = fs->JoinPath(tenant_root, "tenant=alice");
		string bob_dir = fs->JoinPath(tenant_root, "tenant=bob");
		fs->CreateDirectoriesRecursive(alice_dir);
		fs->CreateDirectoriesRecursive(bob_dir);
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 1 AS id, 'alice_ok' AS msg) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(alice_dir, "data.parquet")) + " (FORMAT PARQUET);");
			ExecOk(gcon, "COPY (SELECT 2 AS id, 'bob_secret' AS msg) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(bob_dir, "secret.parquet")) + " (FORMAT PARQUET);");
		}
		DuckDB tenant_db(nullptr);
		{
			Connection sc(tenant_db);
			ExecOk(sc, "MOUNT " + SqlQuoteLiteral("parquet://" + alice_dir + "?table=alice_tbl") + ";");
		}
		GraftSessionRunner trunner;
		trunner.SetSandboxMode(true);
		GraftSessionState tsession(tenant_db, 1);
		REQUIRE(trunner.InitSession(tsession, "main").empty());

		auto ok_res = trunner.ExecuteQuery(tsession, "SELECT msg FROM alice_tbl;");
		REQUIRE_FALSE(ok_res->HasError());
		REQUIRE(ok_res->RowCount() == 1);
		REQUIRE(ok_res->Collection().GetValue(0, 0).ToString() == "alice_ok");

		auto blocked_sibling = trunner.ExecuteQuery(
		    tsession, "SELECT * FROM read_parquet(" + SqlQuoteLiteral(fs->JoinPath(bob_dir, "secret.parquet")) + ");");
		REQUIRE(blocked_sibling->HasError());
	}

	// Tight sandbox isolation: single file mount must NOT expose other files in the same directory
	{
		string mixed_dir = fs->JoinPath(root, "mixed_single");
		fs->CreateDirectoriesRecursive(mixed_dir);
		string allowed_file = fs->JoinPath(mixed_dir, "prices.parquet");
		string sibling_file = fs->JoinPath(mixed_dir, "secrets.parquet");
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 42 AS px) TO " + SqlQuoteLiteral(allowed_file) + " (FORMAT PARQUET);");
			ExecOk(gcon,
			       "COPY (SELECT 'top_secret' AS tok) TO " + SqlQuoteLiteral(sibling_file) + " (FORMAT PARQUET);");
		}
		DuckDB single_db(nullptr);
		{
			Connection sc(single_db);
			ExecOk(sc, "MOUNT " + SqlQuoteLiteral("parquet://" + allowed_file + "?table=prices") + ";");
		}
		GraftSessionRunner srunner;
		srunner.SetSandboxMode(true);
		GraftSessionState ssession(single_db, 1);
		REQUIRE(srunner.InitSession(ssession, "main").empty());

		auto ok_res = srunner.ExecuteQuery(ssession, "SELECT px FROM prices;");
		REQUIRE_FALSE(ok_res->HasError());
		REQUIRE(ok_res->RowCount() == 1);
		REQUIRE(ok_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 42);

		auto blocked_sibling =
		    srunner.ExecuteQuery(ssession, "SELECT * FROM read_parquet(" + SqlQuoteLiteral(sibling_file) + ");");
		REQUIRE(blocked_sibling->HasError());
	}
}

TEST_CASE("Parquet review regressions: nested columns, NaN pruning, complex hive_types, cache isolation, and guards",
          "[parquet_overlay]") {
	auto fs = FileSystem::CreateLocal();
	string root = MakeTempParquetDir("pq_regressions");

	// 1. URI parser regressions: empty param error, malformed param, glob '?=...', '..' after glob, credential redact
	{
		REQUIRE_THROWS_WITH(ParquetUri::Parse("parquet:///tmp/a.parquet?table="), Catch::Contains("cannot be empty"));
		REQUIRE_THROWS_WITH(ParquetUri::Parse("parquet:///tmp/a.parquet?key=id&foo"), Catch::Contains("Malformed"));
		auto g0 = ParquetUri::Parse("parquet:///tmp/part_?.parquet");
		REQUIRE(g0.raw_path == "/tmp/part_?.parquet");
		REQUIRE(g0.is_glob);
		auto g1 = ParquetUri::Parse("parquet:///tmp/part_?=1.parquet");
		REQUIRE(g1.raw_path == "/tmp/part_?=1.parquet");
		REQUIRE(g1.is_glob);
		auto g2 = ParquetUri::Parse("parquet:///data/*/../x.parquet");
		REQUIRE(g2.resolved_path == "/data/*/../x.parquet");
		auto r1 = ParquetUri::Parse("parquet://https://alice:supersecret@example.com/data/a.parquet");
		string redacted = r1.ToRedactedString();
		REQUIRE_FALSE(StringUtil::Contains(redacted, "supersecret"));
		REQUIRE(StringUtil::Contains(redacted, "https://***@example.com/data/a.parquet"));
	}

	// 2. Nested columns (STRUCT/LIST) and column containing ", " must never be falsely pruned on Parquet or Iceberg
	{
		string nested_dir = fs->JoinPath(root, "nested_src");
		fs->CreateDirectoriesRecursive(nested_dir);
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon,
			       "COPY (SELECT 1::INT AS id, ['a', 'b'] AS tags, {'k': 'x', 'v': 10} AS meta, 42::INT AS \"a, b\" "
			       "UNION ALL "
			       "SELECT 2::INT, NULL::VARCHAR[], NULL::STRUCT(k VARCHAR, v INT), 99::INT) TO " +
			           SqlQuoteLiteral(fs->JoinPath(nested_dir, "part.parquet")) + " (FORMAT PARQUET);");
		}
		DuckDB db(fs->JoinPath(root, "nested.duckdb"));
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + nested_dir + "?table=nested_tbl&key=id,id") + ";");
		// Duplicate ?key=id,id must be deduplicated
		auto mt = con.Query("SELECT pk_columns FROM mounted_tables() WHERE table_name = 'nested_tbl';");
		REQUIRE_FALSE(mt->HasError());
		REQUIRE(mt->Collection().GetValue(0, 0).ToString() == "id");

		// L1 footer pruning must NOT drop rows on nested columns or columns containing ", "
		auto r_nn_tags = con.Query("SELECT COUNT(*) FROM nested_tbl WHERE tags IS NOT NULL;");
		REQUIRE_FALSE(r_nn_tags->HasError());
		REQUIRE(r_nn_tags->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);

		auto r_nn_meta = con.Query("SELECT COUNT(*) FROM nested_tbl WHERE meta IS NOT NULL;");
		REQUIRE_FALSE(r_nn_meta->HasError());
		REQUIRE(r_nn_meta->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);

		auto r_comma = con.Query("SELECT id FROM nested_tbl WHERE \"a, b\" = 42;");
		REQUIRE_FALSE(r_comma->HasError());
		REQUIRE(r_comma->RowCount() == 1);
		REQUIRE(r_comma->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);

		// Export to Iceberg v2: nested IS NULL / IS NOT NULL must both return accurate counts (no fake null_count=0)
		ExecOk(con, "COMMIT BRANCH 'init nested';");
		string nested_ice = fs->JoinPath(root, "nested_ice");
		ExecOk(con, "EXPORT BRANCH main TO ICEBERG " + SqlQuoteLiteral(nested_ice) + " TABLE 'nested_tbl';");

		// Verify identifier field 'id' is marked required:true in Iceberg v2 metadata JSON
		string meta_json = ReadRawFile(fs->JoinPath(fs->JoinPath(nested_ice, "metadata"), "v1.metadata.json"));
		REQUIRE(StringUtil::Contains(meta_json, "\"identifier-field-ids\""));
		REQUIRE(StringUtil::Contains(meta_json, "\"required\": true"));

		DuckDB ice_db(nullptr);
		Connection icon(ice_db);
		ExecOk(icon, "MOUNT " + SqlQuoteLiteral("iceberg://" + nested_ice + "?table=nested_tbl") + ";");

		auto ir1 = icon.Query("SELECT COUNT(*) FROM nested_tbl WHERE tags IS NULL;");
		REQUIRE_FALSE(ir1->HasError());
		REQUIRE(ir1->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);

		auto ir2 = icon.Query("SELECT COUNT(*) FROM nested_tbl WHERE meta IS NULL;");
		REQUIRE_FALSE(ir2->HasError());
		REQUIRE(ir2->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);

		auto ir3 = icon.Query("SELECT COUNT(*) FROM nested_tbl WHERE tags IS NOT NULL;");
		REQUIRE_FALSE(ir3->HasError());
		REQUIRE(ir3->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	}

	// 3. Complex/multi-word hive_types (DECIMAL(18,4) and TIMESTAMPTZ) under strict DISABLE_IMPLICIT_STRING
	{
		string ht_dir = fs->JoinPath(root, "complex_ht");
		string part_dir = fs->JoinPath(ht_dir, "p=12.3456/ts=2025-01-01 00:00:00+00");
		fs->CreateDirectoriesRecursive(part_dir);
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 1::INT AS id, 'ok' AS label) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(part_dir, "part.parquet")) + " (FORMAT PARQUET);");
		}
		DuckDB db(nullptr);
		Connection con(db);
		ExecOk(con, "SET table_function_identifier_conversion = 'DISABLE_IMPLICIT_STRING';");
		ExecOk(con,
		       "MOUNT " +
		           SqlQuoteLiteral("parquet://" + ht_dir + "?table=ht_tbl&hive_types=p:DECIMAL(18,4),ts:TIMESTAMPTZ") +
		           ";");
		auto r = con.Query("SELECT id, p, typeof(p), typeof(ts) FROM ht_tbl WHERE p = 12.3456;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->RowCount() == 1);
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(r->Collection().GetValue(1, 0).ToString() == "12.3456");
		REQUIRE(r->Collection().GetValue(2, 0).ToString() == "DECIMAL(18,4)");
		REQUIRE(r->Collection().GetValue(3, 0).ToString() == "TIMESTAMP WITH TIME ZONE");
	}

	// 4. FLOAT/DOUBLE NaN pruning safety (!= and >) on both Parquet mount and exported Iceberg
	{
		string nan_dir = fs->JoinPath(root, "nan_src");
		fs->CreateDirectoriesRecursive(nan_dir);
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			// File 1 has [1.0, NaN], File 2 has [1.0, 1.0]
			ExecOk(gcon, "COPY (SELECT 1::INT AS id, 1.0::DOUBLE AS x UNION ALL SELECT 2::INT, 'NaN'::DOUBLE) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(nan_dir, "f1.parquet")) + " (FORMAT PARQUET);");
			ExecOk(gcon, "COPY (SELECT 3::INT AS id, 1.0::DOUBLE AS x UNION ALL SELECT 4::INT, 1.0::DOUBLE) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(nan_dir, "f2.parquet")) + " (FORMAT PARQUET);");
		}
		DuckDB db(fs->JoinPath(root, "nan.duckdb"));
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + nan_dir + "?table=nan_tbl&key=id") + ";");
		ExecOk(con, "COMMIT BRANCH 'init nan';");

		// NaN != 1.0 and NaN > 5.0 are TRUE in DuckDB SQL -> row id=2 MUST be returned
		auto r_ne = con.Query("SELECT id FROM nan_tbl WHERE x != 1.0;");
		REQUIRE_FALSE(r_ne->HasError());
		REQUIRE(r_ne->RowCount() == 1);
		REQUIRE(r_ne->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);

		auto r_gt = con.Query("SELECT id FROM nan_tbl WHERE x > 5.0;");
		REQUIRE_FALSE(r_gt->HasError());
		REQUIRE(r_gt->RowCount() == 1);
		REQUIRE(r_gt->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);

		// Export to Iceberg and re-verify NaN survival on != and >
		string nan_ice = fs->JoinPath(root, "nan_ice");
		ExecOk(con, "EXPORT BRANCH main TO ICEBERG " + SqlQuoteLiteral(nan_ice) + " TABLE 'nan_tbl';");
		DuckDB ice_db(nullptr);
		Connection icon(ice_db);
		ExecOk(icon, "MOUNT " + SqlQuoteLiteral("iceberg://" + nan_ice + "?table=nan_tbl") + ";");

		auto ir_ne = icon.Query("SELECT id FROM nan_tbl WHERE x != 1.0;");
		REQUIRE_FALSE(ir_ne->HasError());
		REQUIRE(ir_ne->RowCount() == 1);
		REQUIRE(ir_ne->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);

		auto ir_gt = icon.Query("SELECT id FROM nan_tbl WHERE x > 5.0;");
		REQUIRE_FALSE(ir_gt->HasError());
		REQUIRE(ir_gt->RowCount() == 1);
		REQUIRE(ir_gt->Collection().GetValue(0, 0).GetValue<int32_t>() == 2);
	}

	// 5. L2 ObjectCache key isolation across different ?hive_types= on the same path, plus physical+Hive alignment
	{
		string shared_dir = fs->JoinPath(root, "shared_hive");
		fs->CreateDirectoriesRecursive(fs->JoinPath(shared_dir, "year=2025"));
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 100.0::DOUBLE AS px) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(shared_dir, "year=2025"), "p.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		DuckDB db(nullptr);
		Connection con(db);
		ExecOk(con,
		       "MOUNT " + SqlQuoteLiteral("parquet://" + shared_dir + "?table=t_str&hive_types=year:VARCHAR") + ";");
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + shared_dir + "?table=t_int") + ";");

		auto rs = con.Query("SELECT year, typeof(year) FROM t_str;");
		REQUIRE_FALSE(rs->HasError());
		REQUIRE(rs->Collection().GetValue(0, 0).ToString() == "2025");
		REQUIRE(rs->Collection().GetValue(1, 0).ToString() == "VARCHAR");

		// Second table on same source_path must NOT collide with t_str's VARCHAR snapshot cache entry
		auto ri = con.Query("SELECT year, typeof(year) FROM t_int;");
		REQUIRE_FALSE(ri->HasError());
		REQUIRE(ri->Collection().GetValue(0, 0).GetValue<int64_t>() == 2025);
		REQUIRE(ri->Collection().GetValue(1, 0).ToString() == "BIGINT");

		// Warm filtered scan on t_str serves from L2 cache with 0 disk files scanned
		auto rf = con.Query("SELECT COUNT(*) FROM t_str WHERE px > 50.0;");
		REQUIRE_FALSE(rf->HasError());
		REQUIRE(rf->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
		auto st = con.Query("SELECT used_snapshot_cache, scanned_data_files FROM graft_parquet_scan_stats();");
		REQUIRE_FALSE(st->HasError());
		REQUIRE(st->Collection().GetValue(0, 0).GetValue<bool>() == true);
		REQUIRE(st->Collection().GetValue(1, 0).GetValue<uint64_t>() == 0);

		// Physical VARCHAR column overlapping numeric Hive dir (auto-cast would infer BIGINT) without explicit
		// ?hive_types=
		string phys_dir = fs->JoinPath(root, "phys_hive");
		fs->CreateDirectoriesRecursive(fs->JoinPath(phys_dir, "symbol=600519"));
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT '600519'::VARCHAR AS symbol, 10.0::DOUBLE AS px) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(phys_dir, "symbol=600519"), "p.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + phys_dir + "?table=t_phys") + ";");
		auto rp = con.Query("SELECT symbol, typeof(symbol) FROM t_phys;");
		REQUIRE_FALSE(rp->HasError());
		REQUIRE(rp->Collection().GetValue(0, 0).ToString() == "600519");
		REQUIRE(rp->Collection().GetValue(1, 0).ToString() == "VARCHAR");
	}

	// 6. Mixed root + Hive files under explicit hive_partitioning=true, plus case-insensitive multi-table TABLE filter
	{
		string mixed_hive = fs->JoinPath(root, "mixed_hive");
		fs->CreateDirectoriesRecursive(fs->JoinPath(mixed_hive, "year=2025"));
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			// a.parquet sorts BEFORE year=2025/b.parquet
			ExecOk(gcon, "COPY (SELECT 1::INT AS id) TO " + SqlQuoteLiteral(fs->JoinPath(mixed_hive, "a.parquet")) +
			                 " (FORMAT PARQUET);");
			ExecOk(gcon, "COPY (SELECT 2::INT AS id) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(mixed_hive, "year=2025"), "b.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		DuckDB db(nullptr);
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + mixed_hive + "?table=mh&hive_types=year:INTEGER") + ";");
		auto r = con.Query("SELECT id, year FROM mh ORDER BY id;");
		REQUIRE_FALSE(r->HasError());
		REQUIRE(r->RowCount() == 2);
		REQUIRE(r->Collection().GetValue(1, 0).IsNull());
		REQUIRE(r->Collection().GetValue(1, 1).GetValue<int32_t>() == 2025);

		// Multi-table dir with mixed-case subdir "Trades" filtered by lowercase TABLE 'trades'
		string mt_dir = fs->JoinPath(root, "ci_warehouse");
		fs->CreateDirectoriesRecursive(fs->JoinPath(mt_dir, "Trades"));
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 7::INT AS tid) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(mt_dir, "Trades"), "p.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		ExecOk(con, "SELECT * FROM mount_source(" + SqlQuoteLiteral("parquet://" + mt_dir) + ", '', 'trades');");
		auto tr = con.Query("SELECT tid FROM Trades;");
		REQUIRE_FALSE(tr->HasError());
		REQUIRE(tr->RowCount() == 1);
		REQUIRE(tr->Collection().GetValue(0, 0).GetValue<int32_t>() == 7);
	}

	// 7. EXPORT BRANCH path traversal guard ('..'), dropped-table active-branch guard, duplicate PARTITION BY,
	// pre-existing files
	{
		string src_dir = fs->JoinPath(root, "guard_src");
		CreateHiveBarsDataset(src_dir);
		DuckDB db(fs->JoinPath(root, "guard_ext.duckdb"));
		Connection con(db);
		ExecOk(con, "MOUNT " + SqlQuoteLiteral("parquet://" + src_dir + "?table=bars&key=symbol,dt") + ";");
		ExecOk(con, "COMMIT BRANCH 'init guard';");

		// '..' path traversal attempting to write into mounted source dir MUST be rejected
		string sneaky = fs->JoinPath(fs->JoinPath(root, "other_dir"), "../guard_src/evil.parquet");
		ExecErrorContains(con, "EXPORT BRANCH main TO PARQUET " + SqlQuoteLiteral(sneaky) + " TABLE 'bars';",
		                  "refusing to export into mounted read-only parquet");

		// Duplicate PARTITION BY column MUST be rejected
		string dup_out = fs->JoinPath(root, "dup_part_out");
		ExecErrorContains(con,
		                  "EXPORT BRANCH main TO PARQUET " + SqlQuoteLiteral(dup_out) +
		                      " TABLE 'bars' PARTITION BY (year, year);",
		                  "duplicate partition column");

		// Dropping table on a branch must NOT allow exporting that branch into main's mounted source dir
		ExecOk(con, "CREATE TABLE local_keep (k INT PRIMARY KEY);");
		ExecOk(con, "INSERT INTO local_keep VALUES (1);");
		ExecOk(con, "CREATE BRANCH drop_br;");
		ExecOk(con, "USE BRANCH drop_br;");
		ExecOk(con, "DROP TABLE bars;");
		ExecOk(con, "COMMIT BRANCH 'dropped bars';");
		ExecOk(con, "USE BRANCH main;");
		ExecErrorContains(con, "EXPORT BRANCH drop_br TO PARQUET " + SqlQuoteLiteral(src_dir) + " TABLE 'local_keep';",
		                  "refusing to export into mounted read-only parquet");

		// Partitioned Parquet export into a dir with an existing stale .parquet file counts ONLY newly written files
		string pre_dir = fs->JoinPath(root, "pre_existing_pq");
		fs->CreateDirectoriesRecursive(pre_dir);
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 999 AS stale) TO " + SqlQuoteLiteral(fs->JoinPath(pre_dir, "stale.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		auto ex_res = con.Query("EXPORT BRANCH main TO PARQUET " + SqlQuoteLiteral(pre_dir) +
		                        " TABLE 'bars' PARTITION BY (year);");
		REQUIRE_FALSE(ex_res->HasError());
		REQUIRE(ex_res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 8);
		REQUIRE(ex_res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 2);

		// Iceberg export into a dir whose data/ already contains parquet files MUST be rejected
		string dirty_ice = fs->JoinPath(root, "dirty_ice");
		fs->CreateDirectoriesRecursive(fs->JoinPath(dirty_ice, "data"));
		{
			DuckDB gen_db(nullptr);
			Connection gcon(gen_db);
			ExecOk(gcon, "COPY (SELECT 1 AS x) TO " +
			                 SqlQuoteLiteral(fs->JoinPath(fs->JoinPath(dirty_ice, "data"), "old.parquet")) +
			                 " (FORMAT PARQUET);");
		}
		ExecErrorContains(con, "EXPORT BRANCH main TO ICEBERG " + SqlQuoteLiteral(dirty_ice) + " TABLE 'bars';",
		                  "already contains parquet files");
	}
}

} // namespace duckdb
