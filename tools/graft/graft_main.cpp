#include "duckdb.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/branch/server/pg_wire_server.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "utf8proc_wrapper.hpp"

#include <algorithm>
#include <chrono>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <unistd.h>
#endif

using namespace duckdb;

namespace {

GraftPgWireServer *g_active_server = nullptr;
bool g_use_ansi_color = false;

void InitConsoleUtf8AndColor() {
#ifdef _WIN32
	SetConsoleOutputCP(CP_UTF8);
	SetConsoleCP(CP_UTF8);
	HANDLE h_out = GetStdHandle(STD_OUTPUT_HANDLE);
	DWORD mode = 0;
	if (h_out != INVALID_HANDLE_VALUE && GetConsoleMode(h_out, &mode)) {
		if (SetConsoleMode(h_out, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING)) {
			g_use_ansi_color = true;
		}
	}
#else
	g_use_ansi_color = (isatty(STDOUT_FILENO) != 0);
#endif
}

const char *Ansi(const char *code) {
	return g_use_ansi_color ? code : "";
}

static constexpr const char *ANSI_RESET = "\x1b[0m";
static constexpr const char *ANSI_BOLD = "\x1b[1m";
static constexpr const char *ANSI_DIM = "\x1b[2m";
static constexpr const char *ANSI_GRAY = "\x1b[90m";
static constexpr const char *ANSI_GREEN = "\x1b[32m";
static constexpr const char *ANSI_CYAN = "\x1b[36m";
static constexpr const char *ANSI_RED = "\x1b[31m";

void SignalHandler(int) {
	if (g_active_server) {
		g_active_server->Stop();
	}
}

void PrintUsage() {
	std::cout << R"(Graft v0.1 — Git-style branches grafted onto any running database

Usage:
  graft [options]                    Start interactive SQL shell
  graft serve [options]              Start wire-protocol proxy server

Options:
  --mount <uri>          Upstream database URI (e.g. postgres://user:pass@127.0.0.1:5432/demo)
  --store <path>         Local Graft CoW branch store file (default: ./graft.db)
  --schema <name>        Upstream schema to mount (default: public)
  --listen <host:port>   Listen address for 'graft serve' (default: 127.0.0.1:5433)
  -c <sql>               Execute SQL command(s) and exit
  -v, --verbose          Log incoming SQL statements in 'graft serve' mode
  -h, --help             Show this help message

Interactive dot-commands:
  .help                  Show Graft SQL cheat sheet
  .branches              List all branches (SHOW BRANCHES)
  .tables                List mounted upstream tables (SHOW MOUNTED TABLES)
  .log                   Show commit log of current branch
  .quit / .exit          Exit Graft shell
)";
}

void PrintCheatSheet() {
	std::cout << R"(Graft SQL Cheat Sheet:
  MOUNT '<uri>' [SCHEMA '<name>'];                -- Mount upstream database (0 rows copied)
  SHOW MOUNTED TABLES;                            -- Inspect mounted upstream tables
  SHOW BRANCHES;                                  -- List all CoW branches
  CREATE BRANCH exp_1;                            -- O(1) zero-copy branch (< 6ms)
  USE BRANCH exp_1;                               -- Switch active branch
  UPDATE products SET price = 80 WHERE id = 1;    -- Isolated in local CoW delta (0 upstream writes!)
  ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';
  COMMIT BRANCH 'pricing experiment';             -- Seal immutable CoW commit
  SELECT * FROM products AT (BRANCH => 'main');   -- Time-travel query on another branch
  SELECT * FROM DIFF('main', 'exp_1', 'products');-- Fast delta-only diff (0 upstream queries)
  MERGE BRANCH exp_1;                             -- LCA-based 3-way PK merge
  SELECT * FROM merge_conflicts();                -- Inspect any 3-way merge conflicts
  EXPORT PATCH FROM main TO exp_1;                -- Export OCC-guarded SQL patch
  PUSH BRANCH exp_1 [TO '<uri>'];                 -- Atomic OCC-verified push to upstream
  FREEZE TABLE products;                          -- Materialize table locally into columnar CoW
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

string RepeatStr(const char *s, idx_t count) {
	string out;
	out.reserve(strlen(s) * count);
	for (idx_t i = 0; i < count; i++) {
		out += s;
	}
	return out;
}

string SanitizeCellText(const string &raw) {
	string out;
	out.reserve(raw.size());
	for (char ch : raw) {
		if (ch == '\n' || ch == '\r' || ch == '\t') {
			out.push_back(' ');
		} else {
			out.push_back(ch);
		}
	}
	return out;
}

idx_t DisplayWidth(const string &s) {
	return Utf8Proc::RenderWidth(s);
}

//! Renders a QueryResult in ClickHouse PrettyCompactMonoBlock style with row numbers & UTF-8 box drawing.
void PrintClickHouseTable(QueryResult &res) {
	idx_t ncols = res.ColumnCount();
	if (ncols == 0) {
		return;
	}
	idx_t nrows = res.RowCount();
	if (nrows == 0) {
		return;
	}

	auto &names = res.GetNames();
	auto &types = res.GetTypes();
	auto &col_data = res.Collection();

	vector<string> headers(ncols);
	vector<idx_t> header_widths(ncols);
	vector<idx_t> col_widths(ncols);
	vector<bool> right_align(ncols);

	for (idx_t c = 0; c < ncols; c++) {
		headers[c] = SanitizeCellText(names[c].GetIdentifierName());
		header_widths[c] = DisplayWidth(headers[c]);
		col_widths[c] = MaxValue<idx_t>(1, header_widths[c]);
		right_align[c] = types[c].IsNumeric();
	}

	struct Cell {
		string text;
		idx_t width = 0;
		bool is_null = false;
	};
	vector<vector<Cell>> grid(nrows, vector<Cell>(ncols));
	for (idx_t r = 0; r < nrows; r++) {
		for (idx_t c = 0; c < ncols; c++) {
			auto val = col_data.GetValue(c, r);
			Cell cell;
			if (val.IsNull()) {
				cell.text = "NULL";
				cell.width = 4;
				cell.is_null = true;
			} else {
				cell.text = SanitizeCellText(val.ToString());
				cell.width = DisplayWidth(cell.text);
			}
			col_widths[c] = MaxValue<idx_t>(col_widths[c], cell.width);
			grid[r][c] = std::move(cell);
		}
	}

	idx_t num_digits = to_string(nrows).size();
	// Gutter format: " " + right-aligned row_num + ". " -> total width = num_digits + 3
	string empty_gutter(num_digits + 3, ' ');

	// Top border with inline column names: ┌─col1─┬─col2───┐
	std::cout << empty_gutter << Ansi(ANSI_GRAY) << "\xE2\x94\x8C"; // ┌
	for (idx_t c = 0; c < ncols; c++) {
		if (c > 0) {
			std::cout << "\xE2\x94\xAC"; // ┬
		}
		idx_t pad_right = col_widths[c] - header_widths[c] + 1;
		std::cout << "\xE2\x94\x80" << Ansi(ANSI_RESET) << Ansi(ANSI_BOLD) << headers[c] << Ansi(ANSI_RESET)
		          << Ansi(ANSI_GRAY) << RepeatStr("\xE2\x94\x80", pad_right);
	}
	std::cout << "\xE2\x94\x90" << Ansi(ANSI_RESET) << "\n"; // ┐

	// Data rows: " 1. │ val1 │ val2 │"
	for (idx_t r = 0; r < nrows; r++) {
		string rnum = to_string(r + 1);
		string lpad(num_digits - rnum.size() + 1, ' ');
		std::cout << Ansi(ANSI_GRAY) << lpad << rnum << ". \xE2\x94\x82" << Ansi(ANSI_RESET); // │
		for (idx_t c = 0; c < ncols; c++) {
			auto &cell = grid[r][c];
			idx_t pad = col_widths[c] - cell.width;
			std::cout << ' ';
			if (right_align[c] && !cell.is_null) {
				if (pad > 0) {
					std::cout << string(pad, ' ');
				}
				std::cout << cell.text;
			} else {
				if (cell.is_null) {
					std::cout << Ansi(ANSI_DIM) << cell.text << Ansi(ANSI_RESET);
				} else {
					std::cout << cell.text;
				}
				if (pad > 0) {
					std::cout << string(pad, ' ');
				}
			}
			std::cout << ' ' << Ansi(ANSI_GRAY) << "\xE2\x94\x82" << Ansi(ANSI_RESET); // │
		}
		std::cout << "\n";
	}

	// Bottom border: └──────┴────────┘
	std::cout << empty_gutter << Ansi(ANSI_GRAY) << "\xE2\x94\x94"; // └
	for (idx_t c = 0; c < ncols; c++) {
		if (c > 0) {
			std::cout << "\xE2\x94\xB4"; // ┴
		}
		std::cout << RepeatStr("\xE2\x94\x80", col_widths[c] + 2);
	}
	std::cout << "\xE2\x94\x98" << Ansi(ANSI_RESET) << "\n"; // ┘
}

bool ExecuteAndPrint(Connection &con, const string &sql) {
	auto start = std::chrono::steady_clock::now();
	auto res = con.Query(sql);
	auto elapsed_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	bool ok = true;
	idx_t last_rows = 0;
	bool saw_result_set = false;
	for (QueryResult *cur = res.get(); cur != nullptr; cur = cur->next.get()) {
		if (cur->HasError()) {
			std::cerr << Ansi(ANSI_RED) << "Error: " << Ansi(ANSI_RESET) << cur->GetError() << std::endl;
			ok = false;
			break;
		}
		if (cur->ColumnCount() > 0) {
			saw_result_set = true;
			last_rows = cur->RowCount();
			PrintClickHouseTable(*cur);
		}
	}

	if (ok) {
		std::cout << "\n" << Ansi(ANSI_GRAY);
		if (saw_result_set) {
			std::cout << last_rows << (last_rows == 1 ? " row in set. " : " rows in set. ");
		} else {
			std::cout << "Ok. ";
		}
		std::cout << std::fixed << std::setprecision(3) << "Elapsed: " << elapsed_sec << " sec." << Ansi(ANSI_RESET)
		          << "\n\n";
	}
	return ok;
}

bool HasMountedTables(Connection &con) {
	auto res = con.Query("SHOW MOUNTED TABLES;");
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
	InitConsoleUtf8AndColor();

	bool serve_mode = false;
	bool verbose = false;
	string mount_uri;
	string store_path = "graft.db";
	string mount_schema;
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
		} else if (arg == "--mount" && i + 1 < argc) {
			mount_uri = argv[++i];
		} else if (arg == "--store" && i + 1 < argc) {
			store_path = argv[++i];
		} else if (arg == "--schema" && i + 1 < argc) {
			mount_schema = argv[++i];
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

		// Auto-mount upstream database if --mount was provided and no tables are mounted yet in this store.
		if (!mount_uri.empty()) {
			if (!HasMountedTables(con)) {
				string mount_sql = "MOUNT '" + StringUtil::Replace(mount_uri, "'", "''") + "'";
				if (!mount_schema.empty()) {
					mount_sql += " SCHEMA '" + StringUtil::Replace(mount_schema, "'", "''") + "'";
				}
				mount_sql += ";";
				auto mres = con.Query(mount_sql);
				if (mres->HasError()) {
					std::cerr << "Failed to mount upstream database: " << mres->GetError() << std::endl;
					return 1;
				}
				auto cres = con.Query("COMMIT BRANCH 'initial upstream mount';");
				if (cres->HasError()) {
					std::cerr << "Failed to commit initial mount: " << cres->GetError() << std::endl;
					return 1;
				}
				auto parsed = PgConnectionParams::Parse(mount_uri);
				std::cout << Ansi(ANSI_CYAN) << "Graft v0.1" << Ansi(ANSI_RESET) << " — Mounted "
				          << parsed.ToRedactedString() << " (" << mres->RowCount() << " tables, 0 rows copied)"
				          << std::endl;
			} else {
				std::cout << Ansi(ANSI_CYAN) << "Graft v0.1" << Ansi(ANSI_RESET) << " — Opened existing store '"
				          << store_path << "' (branch: " << Ansi(ANSI_GREEN) << GetActiveBranchLabel(con)
				          << Ansi(ANSI_RESET) << ")" << std::endl;
			}
		} else {
			std::cout << Ansi(ANSI_CYAN) << "Graft v0.1" << Ansi(ANSI_RESET) << " — Opened store '" << store_path
			          << "' (branch: " << Ansi(ANSI_GREEN) << GetActiveBranchLabel(con) << Ansi(ANSI_RESET) << ")"
			          << std::endl;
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
			          << "/demo?options=-c%20branch%3Dmain\"" << std::endl;
			std::cout << "Press Ctrl+C to stop." << std::endl;

			server.WaitUntilStopped();
			g_active_server = nullptr;
			return 0;
		}

		// Interactive REPL mode
		std::cout << Ansi(ANSI_GRAY) << "Type SQL ending with ';', or '.help' for cheat sheet, '.quit' to exit."
		          << Ansi(ANSI_RESET) << "\n\n";
		string buffer;
		string line;
		while (true) {
			if (buffer.empty()) {
				std::cout << "graft [" << Ansi(ANSI_GREEN) << GetActiveBranchLabel(con) << Ansi(ANSI_RESET) << "]> "
				          << std::flush;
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
					ExecuteAndPrint(con, "SHOW MOUNTED TABLES;");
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
