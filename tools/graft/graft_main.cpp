#include "duckdb.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/branch/server/pg_wire_server.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include <chrono>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <string>

using namespace duckdb;

namespace {

GraftPgWireServer *g_active_server = nullptr;

void SignalHandler(int) {
	if (g_active_server) {
		g_active_server->Stop();
	}
}

void PrintUsage() {
	std::cout << R"(Graft v0.1 — Git-style branches grafted onto any running PostgreSQL

Usage:
  graft [options]                    Start interactive SQL shell
  graft serve [options]              Start PostgreSQL Wire v3 proxy server

Options:
  --pg <conn_str>        PostgreSQL URI (e.g. postgres://user:pass@127.0.0.1:5432/demo)
  --store <path>         Local Graft CoW branch store file (default: ./graft.db)
  --schema <name>        PostgreSQL schema to mount (default: public)
  --listen <host:port>   Listen address for 'graft serve' (default: 127.0.0.1:5433)
  -c <sql>               Execute SQL command(s) and exit
  -v, --verbose          Log incoming SQL statements in 'graft serve' mode
  -h, --help             Show this help message

Interactive dot-commands:
  .help                  Show Graft SQL cheat sheet
  .branches              List all branches (SHOW BRANCHES)
  .tables                List mounted PG tables (SHOW PG TABLES)
  .log                   Show commit log of current branch
  .quit / .exit          Exit Graft shell
)";
}

void PrintCheatSheet() {
	std::cout << R"(Graft SQL Cheat Sheet:
  SHOW PG TABLES;                                 -- Inspect mounted PostgreSQL tables
  SHOW BRANCHES;                                  -- List all CoW branches
  CREATE BRANCH exp_1;                            -- O(1) zero-copy branch (< 1ms)
  USE BRANCH exp_1;                               -- Switch active branch
  UPDATE products SET price = 80 WHERE id = 1;    -- Isolated in local CoW delta (0 writes to PG!)
  ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';
  COMMIT BRANCH 'pricing experiment';             -- Seal immutable CoW commit
  SELECT * FROM products AT (BRANCH => 'main');   -- Time-travel query on another branch
  SELECT * FROM DIFF('main', 'exp_1', 'products');-- Fast delta-only diff (0 PG queries)
  MERGE BRANCH exp_1;                             -- LCA-based 3-way PK merge
  SELECT * FROM merge_conflicts();                -- Inspect any 3-way merge conflicts
  EXPORT PATCH FROM main TO exp_1;                -- Export OCC-guarded PostgreSQL SQL patch
  PUSH BRANCH exp_1 TO PG;                        -- Atomic OCC-verified push to PostgreSQL
  FREEZE TABLE products;                          -- Materialize PG table locally for offline use
  VACUUM BRANCHES;                                -- Mark-and-Sweep GC for unreachable CoW blocks
)";
}

string GetActiveBranchLabel(Connection &con) {
	try {
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = db_mgr.GetDefaultDatabase();
		auto attached = db_mgr.GetDatabase(db_name);
		if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
			auto &sf = attached->GetStorageManager().Cast<SingleFileStorageManager>();
			if (sf.IsBranched()) {
				return sf.GetBranchManager().GetActiveBranch();
			}
		}
	} catch (...) {
	}
	return "main";
}

bool ExecuteAndPrint(Connection &con, const string &sql) {
	auto start = std::chrono::steady_clock::now();
	auto res = con.Query(sql);
	auto elapsed_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
	bool ok = true;
	for (QueryResult *cur = res.get(); cur != nullptr; cur = cur->next.get()) {
		if (cur->HasError()) {
			std::cerr << "Error: " << cur->GetError() << std::endl;
			ok = false;
			break;
		}
		if (cur->ColumnCount() > 0) {
			std::cout << cur->ToString();
		}
	}
	std::cout << std::fixed << std::setprecision(2) << "Run Time: " << elapsed_ms << " ms\n" << std::endl;
	return ok;
}

bool HasMountedPgTables(Connection &con) {
	auto res = con.Query("SHOW PG TABLES;");
	return !res->HasError() && res->RowCount() > 0;
}

void ParseListenAddr(const string &listen_str, string &out_host, uint16_t &out_port) {
	auto colon = listen_str.rfind(':');
	if (colon == string::npos) {
		out_host = listen_str;
		out_port = 5433;
		return;
	}
	out_host = listen_str.substr(0, colon);
	out_port = static_cast<uint16_t>(std::stoul(listen_str.substr(colon + 1)));
}

} // namespace

int main(int argc, char **argv) {
	bool serve_mode = false;
	bool verbose = false;
	string pg_conn;
	string store_path = "graft.db";
	string pg_schema;
	string listen_addr = "127.0.0.1:5433";
	string one_shot_sql;

	int i = 1;
	if (i < argc && string(argv[i]) == "serve") {
		serve_mode = true;
		i++;
	}
	for (; i < argc; i++) {
		string arg = argv[i];
		if (arg == "-h" || arg == "--help") {
			PrintUsage();
			return 0;
		} else if (arg == "--version") {
			std::cout << "Graft v0.1.0 (DuckDB 2.0 CoW Branching Engine)" << std::endl;
			return 0;
		} else if (arg == "-v" || arg == "--verbose") {
			verbose = true;
		} else if (arg == "--pg" && i + 1 < argc) {
			pg_conn = argv[++i];
		} else if (arg == "--store" && i + 1 < argc) {
			store_path = argv[++i];
		} else if (arg == "--schema" && i + 1 < argc) {
			pg_schema = argv[++i];
		} else if (arg == "--listen" && i + 1 < argc) {
			listen_addr = argv[++i];
		} else if (arg == "-c" && i + 1 < argc) {
			one_shot_sql = argv[++i];
		} else {
			std::cerr << "Unknown option: " << arg << "\nRun 'graft --help' for usage." << std::endl;
			return 1;
		}
	}

	try {
		DuckDB db(store_path);
		Connection con(db);

		// Auto-mount PostgreSQL if --pg was provided and no PG tables are mounted yet in this store.
		if (!pg_conn.empty()) {
			if (!HasMountedPgTables(con)) {
				string mount_sql = "MOUNT PG '" + StringUtil::Replace(pg_conn, "'", "''") + "'";
				if (!pg_schema.empty()) {
					mount_sql += " SCHEMA '" + StringUtil::Replace(pg_schema, "'", "''") + "'";
				}
				mount_sql += ";";
				auto mres = con.Query(mount_sql);
				if (mres->HasError()) {
					std::cerr << "Failed to mount PostgreSQL: " << mres->GetError() << std::endl;
					return 1;
				}
				auto cres = con.Query("COMMIT BRANCH 'initial PG mount';");
				if (cres->HasError()) {
					std::cerr << "Failed to commit initial mount: " << cres->GetError() << std::endl;
					return 1;
				}
				auto parsed = PgConnectionParams::Parse(pg_conn);
				std::cout << "Graft v0.1 — Mounted " << parsed.ToRedactedString() << " (" << mres->RowCount()
				          << " tables, 0 rows copied)" << std::endl;
			} else {
				std::cout << "Graft v0.1 — Opened existing store '" << store_path
				          << "' (branch: " << GetActiveBranchLabel(con) << ")" << std::endl;
			}
		} else {
			std::cout << "Graft v0.1 — Opened store '" << store_path << "' (branch: " << GetActiveBranchLabel(con)
			          << ")" << std::endl;
		}

		if (!one_shot_sql.empty()) {
			return ExecuteAndPrint(con, one_shot_sql) ? 0 : 1;
		}

		if (serve_mode) {
			GraftServerConfig cfg;
			ParseListenAddr(listen_addr, cfg.listen_host, cfg.listen_port);
			cfg.default_branch = GetActiveBranchLabel(con);
			cfg.verbose = verbose;

			GraftPgWireServer server(db, cfg);
			uint16_t port = server.Start();
			g_active_server = &server;
			std::signal(SIGINT, SignalHandler);
			std::signal(SIGTERM, SignalHandler);

			std::cout << "Graft PG Wire v3 server listening on " << cfg.listen_host << ":" << port << std::endl;
			std::cout << "Connect with: psql \"postgres://postgres@" << cfg.listen_host << ":" << port << "/demo\""
			          << std::endl;
			std::cout << "Select branch on connect: psql \"postgres://postgres@" << cfg.listen_host << ":" << port
			          << "/demo?options=-c%20branch=main\"" << std::endl;
			std::cout << "Press Ctrl+C to stop." << std::endl;

			server.WaitUntilStopped();
			g_active_server = nullptr;
			return 0;
		}

		// Interactive REPL mode
		std::cout << "Type SQL ending with ';', or '.help' for cheat sheet, '.quit' to exit.\n" << std::endl;
		string buffer;
		string line;
		while (true) {
			if (buffer.empty()) {
				std::cout << "graft [" << GetActiveBranchLabel(con) << "]> " << std::flush;
			} else {
				std::cout << "      ...> " << std::flush;
			}
			if (!std::getline(std::cin, line)) {
				break;
			}
			string trimmed = line;
			StringUtil::Trim(trimmed);
			if (buffer.empty() && !trimmed.empty() && trimmed[0] == '.') {
				if (trimmed == ".quit" || trimmed == ".exit") {
					break;
				} else if (trimmed == ".help") {
					PrintCheatSheet();
				} else if (trimmed == ".branches") {
					ExecuteAndPrint(con, "SHOW BRANCHES;");
				} else if (trimmed == ".tables") {
					ExecuteAndPrint(con, "SHOW PG TABLES;");
				} else if (trimmed == ".log") {
					ExecuteAndPrint(con, "SHOW BRANCH LOG;");
				} else {
					std::cerr << "Unknown dot-command: " << trimmed << " (try .help)" << std::endl;
				}
				continue;
			}
			if (trimmed.empty() && buffer.empty()) {
				continue;
			}
			buffer += line + "\n";
			if (!trimmed.empty() && trimmed.back() == ';') {
				ExecuteAndPrint(con, buffer);
				buffer.clear();
			}
		}
		return 0;
	} catch (const std::exception &ex) {
		std::cerr << "Fatal error: " << ex.what() << std::endl;
		return 1;
	}
}
