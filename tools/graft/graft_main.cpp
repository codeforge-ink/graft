#include "duckdb.hpp"
#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/server/graft_server_base.hpp"
#include "duckdb/branch/server/mcp_server.hpp"
#include "duckdb/branch/server/mysql_wire_server.hpp"
#include "duckdb/branch/server/pg_wire_server.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "utf8proc_wrapper.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <unistd.h>
#endif

using namespace duckdb;
using namespace duckdb_yyjson;

namespace {

volatile sig_atomic_t g_stop_requested = 0;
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

#ifndef GRAFT_VERSION_STRING
#define GRAFT_VERSION_STRING "dev"
#endif

void SignalHandler(int) {
	g_stop_requested = 1;
}

void PrintUsage() {
	std::cout << "Graft " << GRAFT_VERSION_STRING << R"( — Git-style branches grafted onto any running database

Usage:
  graft [options]                    Start interactive SQL shell
  graft serve [options]              Start wire-protocol proxy server (PostgreSQL v3 or MySQL 8.0 v10)
  graft mcp [options]                Start native in-process MCP server (Stdio or Streamable HTTP)

Options:
  --mount <uri>              Upstream URI (parquet://..., iceberg://..., iceberg+rest://..., postgres://..., mysql://...)
  --mount-file <path>        Read upstream URI from file (avoids exposing credentials in process argv)
  --store <path>             Local Graft CoW branch store file (default: ./graft.db)
  --schema <name>            Upstream schema/database override (PG default: public, MySQL default: URI database)
  --protocol <mode>          Wire proxy protocol for 'graft serve': auto | pg | mysql (default: auto)
  --transport <mode>         MCP transport for 'graft mcp': stdio | http (default: stdio)
  --path <endpoint>          HTTP endpoint path for 'graft mcp --transport http' (default: /mcp)
  --listen <host:port>       Listen address for 'graft serve' / 'graft mcp --transport http'
                             (defaults: 127.0.0.1:5433 PG, 127.0.0.1:3307 MySQL, 127.0.0.1:8080 MCP HTTP)
  --auth-token <token>       Require auth token/password in 'graft serve' or 'graft mcp --transport http'
  --auth-token-file <path>   Read auth token/password from file
  --allow-unauthenticated    Allow binding to a non-loopback address without --auth-token
  --sandbox                  Lock down external file access, MOUNT, PUSH BRANCH, COPY TO, EXPORT BRANCH, and EXPORT DATABASE
                             (enabled by default in 'graft mcp')
  --no-sandbox               Disable default sandbox mode in 'graft mcp'
  --json                     Emit structured JSON output for -c queries without banner or ANSI codes
  -c <sql>                   Execute SQL command(s) and exit
  -v, --verbose              Log incoming SQL/MCP calls in 'graft serve' / 'graft mcp' mode
  --version                  Print Graft version and exit
  -h, --help                 Show this help message

Environment Variables:
  GRAFT_MOUNT_URI            Default upstream URI when --mount and --mount-file are omitted
  GRAFT_AUTH_TOKEN           Default wire/MCP authentication token when --auth-token and --auth-token-file are omitted

Interactive dot-commands:
  .help                      Show Graft SQL cheat sheet
  .branches                  List all branches (SHOW BRANCHES)
  .tables                    List mounted upstream tables (SHOW MOUNTED TABLES)
  .log                       Show commit log of current branch
  .quit / .exit              Exit Graft shell
)";
}

void PrintCheatSheet() {
	std::cout << R"(Graft SQL Cheat Sheet:
  MOUNT '<uri>' [SCHEMA '<name>'];                -- Mount Parquet, Iceberg, PG, or MySQL upstream (0 rows copied)
  SELECT * FROM set_table_key('tbl', 'id');       -- Declare logical key for keyless tables (e.g. Parquet/Iceberg)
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
  EXPORT BRANCH exp_1 TO PARQUET '<path>';        -- Export materialized branch to Parquet
  EXPORT BRANCH exp_1 TO ICEBERG '<dir>';         -- Upgrade branch to Apache Iceberg v2 table/warehouse
  PUSH BRANCH exp_1 [TO '<uri>'];                 -- Atomic OCC-verified push to upstream
  FREEZE TABLE products;                          -- Materialize table locally into columnar CoW
  VACUUM BRANCHES;                                -- Mark-and-Sweep GC for unreachable CoW blocks
)";
}

string ReadTrimmedSecretFile(const string &path, const char *flag_name) {
	std::ifstream in(path, std::ios::in | std::ios::binary);
	if (!in.is_open()) {
		throw InvalidInputException("Failed to open %s file: %s", flag_name, path);
	}
	std::ostringstream ss;
	ss << in.rdbuf();
	string content = ss.str();
	while (!content.empty() &&
	       (content.back() == '\n' || content.back() == '\r' || content.back() == ' ' || content.back() == '\t')) {
		content.pop_back();
	}
	return content;
}

void PrintJsonError(const string &message) {
	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *root = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, root);
	yyjson_mut_obj_add_bool(doc, root, "ok", false);
	yyjson_mut_obj_add_strcpy(doc, root, "error", message.c_str());
	char *json_str = yyjson_mut_write(doc, 0, nullptr);
	if (json_str) {
		std::cout << json_str << "\n";
		free(json_str);
	} else {
		std::cout << "{\"ok\":false,\"error\":\"JSON serialization failed\"}\n";
	}
	yyjson_mut_doc_free(doc);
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
	} catch (const std::exception &) {
		// Fall back to default branch label if storage is not branched.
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
	vector<vector<Cell>> grid;
	grid.reserve(nrows);
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			vector<Cell> row(ncols);
			for (idx_t c = 0; c < ncols; c++) {
				auto val = chunk.GetValue(c, r);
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
				row[c] = std::move(cell);
			}
			grid.push_back(std::move(row));
		}
	}
	nrows = grid.size();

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

bool ExecuteAndPrintJson(Connection &con, const string &sql) {
	auto start = std::chrono::steady_clock::now();
	auto res = con.Query(sql);
	auto elapsed_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	optional_ptr<QueryResult> last_res;
	for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
		if (cur->HasError()) {
			PrintJsonError(cur->GetError());
			return false;
		}
		last_res = cur;
	}

	yyjson_mut_doc *doc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *root = yyjson_mut_obj(doc);
	yyjson_mut_doc_set_root(doc, root);
	yyjson_mut_obj_add_bool(doc, root, "ok", true);
	yyjson_mut_obj_add_real(doc, root, "elapsed_sec", elapsed_sec);

	yyjson_mut_val *cols_arr = yyjson_mut_arr(doc);
	yyjson_mut_val *rows_arr = yyjson_mut_arr(doc);
	idx_t row_count = 0;

	if (last_res && last_res->ColumnCount() > 0) {
		auto &names = last_res->GetNames();
		idx_t ncols = last_res->ColumnCount();
		for (idx_t c = 0; c < ncols; c++) {
			yyjson_mut_arr_add_strcpy(doc, cols_arr, names[c].GetIdentifierName().c_str());
		}
		auto &col_data = last_res->Collection();
		for (auto &chunk : col_data.Chunks()) {
			idx_t chunk_size = chunk.size();
			for (idx_t r = 0; r < chunk_size; r++) {
				yyjson_mut_val *row_arr = yyjson_mut_arr(doc);
				for (idx_t c = 0; c < ncols; c++) {
					auto val = chunk.GetValue(c, r);
					if (val.IsNull()) {
						yyjson_mut_arr_add_null(doc, row_arr);
					} else {
						switch (val.type().id()) {
						case LogicalTypeId::BOOLEAN:
							yyjson_mut_arr_add_bool(doc, row_arr, BooleanValue::Get(val));
							break;
						case LogicalTypeId::TINYINT:
						case LogicalTypeId::SMALLINT:
						case LogicalTypeId::INTEGER:
						case LogicalTypeId::BIGINT:
							yyjson_mut_arr_add_sint(doc, row_arr, val.GetValue<int64_t>());
							break;
						case LogicalTypeId::UTINYINT:
						case LogicalTypeId::USMALLINT:
						case LogicalTypeId::UINTEGER:
						case LogicalTypeId::UBIGINT:
							yyjson_mut_arr_add_uint(doc, row_arr, val.GetValue<uint64_t>());
							break;
						case LogicalTypeId::FLOAT: {
							double dv = static_cast<double>(FloatValue::Get(val));
							if (std::isfinite(dv)) {
								yyjson_mut_arr_add_real(doc, row_arr, dv);
							} else {
								yyjson_mut_arr_add_strcpy(doc, row_arr, val.ToString().c_str());
							}
							break;
						}
						case LogicalTypeId::DOUBLE: {
							double dv = DoubleValue::Get(val);
							if (std::isfinite(dv)) {
								yyjson_mut_arr_add_real(doc, row_arr, dv);
							} else {
								yyjson_mut_arr_add_strcpy(doc, row_arr, val.ToString().c_str());
							}
							break;
						}
						default:
							yyjson_mut_arr_add_strcpy(doc, row_arr, val.ToString().c_str());
							break;
						}
					}
				}
				yyjson_mut_arr_append(rows_arr, row_arr);
				row_count++;
			}
		}
	}

	yyjson_mut_obj_add_uint(doc, root, "row_count", row_count);
	yyjson_mut_obj_add_val(doc, root, "columns", cols_arr);
	yyjson_mut_obj_add_val(doc, root, "rows", rows_arr);

	char *json_str = yyjson_mut_write(doc, 0, nullptr);
	if (json_str) {
		std::cout << json_str << "\n";
		free(json_str);
	}
	yyjson_mut_doc_free(doc);
	return true;
}

bool ExecuteAndPrint(Connection &con, const string &sql) {
	auto start = std::chrono::steady_clock::now();
	auto res = con.Query(sql);
	auto elapsed_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();

	bool ok = true;
	idx_t last_rows = 0;
	bool saw_result_set = false;
	for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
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

void AllowMountedIcebergDirectories(DuckDB &db, Connection &con) {
	try {
		con.context->RunFunctionInTransaction([&]() {
			auto &db_mgr = DatabaseManager::Get(*con.context);
			auto db_name = db_mgr.GetDefaultDatabase(*con.context);
			auto attached = db_mgr.GetDatabase(*con.context, db_name);
			if (attached && attached->GetCatalog().IsDuckCatalog()) {
				auto &duck_cat = attached->GetCatalog().Cast<DuckCatalog>();
				duck_cat.ScanSchemas(*con.context, [&](SchemaCatalogEntry &schema) {
					schema.Scan(*con.context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
						if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
							return;
						}
						auto &tbl = entry.Cast<DuckTableEntry>();
						if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
							return;
						}
						auto ocfg = PgOverlayHelpers::ParseConfig(tbl);
						if (!ocfg.iceberg_table_loc.empty()) {
							auto local_loc = IcebergPathUtil::UriToLocalPath(ocfg.iceberg_table_loc);
							if (!local_loc.empty() && local_loc.find("://") == string::npos) {
								db.instance->config.AddAllowedDirectory(local_loc);
							}
						}
						if (!ocfg.parquet_path.empty() || !ocfg.parquet_root.empty()) {
							ParquetCatalogClient::AllowMountedPathInSandbox(db.instance->config, ocfg.parquet_path,
							                                                ocfg.parquet_root);
						}
					});
				});
			}
		});
	} catch (const std::exception &) {
		// Best-effort collection of mounted Iceberg directories.
	}
}

void ParseListenAddr(const string &listen_str, uint16_t default_port, string &out_host, uint16_t &out_port) {
	auto parse_port = [&](const string &port_str) -> uint16_t {
		if (port_str.empty()) {
			throw InvalidInputException("Invalid listen port: empty");
		}
		uint64_t val = 0;
		for (char ch : port_str) {
			if (ch < '0' || ch > '9') {
				throw InvalidInputException("Invalid listen port: %s", port_str);
			}
			val = val * 10 + static_cast<uint64_t>(ch - '0');
			if (val > 65535) {
				throw InvalidInputException("Listen port out of range: %s", port_str);
			}
		}
		return static_cast<uint16_t>(val);
	};

	if (!listen_str.empty() && listen_str.front() == '[') {
		auto close_bracket = listen_str.find(']');
		if (close_bracket == string::npos) {
			throw InvalidInputException("Invalid IPv6 listen address: %s", listen_str);
		}
		out_host = listen_str.substr(0, close_bracket + 1);
		if (close_bracket + 1 < listen_str.size() && listen_str[close_bracket + 1] == ':') {
			out_port = parse_port(listen_str.substr(close_bracket + 2));
		} else {
			out_port = default_port;
		}
		return;
	}

	auto first_colon = listen_str.find(':');
	auto last_colon = listen_str.rfind(':');
	if (last_colon == string::npos || first_colon != last_colon) {
		out_host = listen_str;
		out_port = default_port;
		return;
	}
	out_host = listen_str.substr(0, last_colon);
	out_port = parse_port(listen_str.substr(last_colon + 1));
}

string DetectMountedDbName(Connection &con, const string &mount_uri, const string &mount_schema) {
	if (!mount_uri.empty()) {
		try {
			auto parsed = UpstreamConnectionParams::Parse(mount_uri);
			if (parsed.engine == UpstreamEngineType::ICEBERG) {
				if (!mount_schema.empty()) {
					return mount_schema;
				}
				return !parsed.database.empty() ? parsed.database : "iceberg";
			} else if (parsed.engine == UpstreamEngineType::PARQUET) {
				if (!mount_schema.empty()) {
					return mount_schema;
				}
				return !parsed.database.empty() ? parsed.database : "parquet";
			} else if (parsed.engine == UpstreamEngineType::MYSQL) {
				if (!mount_schema.empty()) {
					return mount_schema;
				}
				if (!parsed.database.empty()) {
					return parsed.database;
				}
			} else if (!parsed.database.empty()) {
				return parsed.database;
			}
		} catch (const std::exception &) {
			// Fall back to catalog inspection when mount URI cannot be parsed.
		}
	}
	try {
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = db_mgr.GetDefaultDatabase();
		auto attached = db_mgr.GetDatabase(db_name);
		if (attached) {
			auto &catalog = attached->GetCatalog().Cast<DuckCatalog>();
			auto tx = catalog.GetCatalogTransaction(*con.context);
			auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
			if (main_schema) {
				string detected;
				main_schema->Scan(*con.context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
					if (!detected.empty() || entry.type != CatalogType::TABLE_ENTRY) {
						return;
					}
					auto &tbl = entry.Cast<DuckTableEntry>();
					if (PgOverlayHelpers::IsPgOverlayTable(tbl)) {
						auto ocfg = PgOverlayHelpers::ParseConfig(tbl);
						if (ocfg.engine == UpstreamEngineType::MYSQL && !ocfg.pg_schema.empty()) {
							detected = ocfg.pg_schema;
						} else if (!ocfg.conn_str.empty()) {
							auto parsed = UpstreamConnectionParams::Parse(ocfg.conn_str);
							if (!parsed.database.empty()) {
								detected = parsed.database;
							}
						}
					}
				});
				if (!detected.empty()) {
					return detected;
				}
			}
		}
	} catch (const std::exception &) {
		// Store may not contain any mounted overlay tables.
	}
	return "graft";
}

UpstreamEngineType DetectStoreEngine(Connection &con, const string &mount_uri) {
	if (!mount_uri.empty()) {
		return DetectEngineTypeFromUri(mount_uri);
	}
	try {
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = db_mgr.GetDefaultDatabase();
		auto attached = db_mgr.GetDatabase(db_name);
		if (attached) {
			auto &catalog = attached->GetCatalog().Cast<DuckCatalog>();
			auto tx = catalog.GetCatalogTransaction(*con.context);
			auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
			if (main_schema) {
				UpstreamEngineType found = UpstreamEngineType::POSTGRES;
				bool has_any = false;
				main_schema->Scan(*con.context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
					if (has_any || entry.type != CatalogType::TABLE_ENTRY) {
						return;
					}
					auto &tbl = entry.Cast<DuckTableEntry>();
					if (PgOverlayHelpers::IsPgOverlayTable(tbl)) {
						found = PgOverlayHelpers::ParseConfig(tbl).engine;
						has_any = true;
					}
				});
				if (has_any) {
					return found;
				}
			}
		}
	} catch (const std::exception &) {
		// Fall back to PostgreSQL dialect if no overlay table is mounted.
	}
	return UpstreamEngineType::POSTGRES;
}

} // namespace

int main(int argc, char **argv) {
	InitConsoleUtf8AndColor();

	bool serve_mode = false;
	bool mcp_mode = false;
	bool verbose = false;
	bool allow_unauthenticated = false;
	bool sandbox_mode = false;
	bool no_sandbox_flag = false;
	bool json_mode = false;
	string mount_uri;
	string mount_file;
	string store_path = "graft.db";
	string mount_schema;
	string protocol_mode = "auto";
	string mcp_transport = "stdio";
	string mcp_path = "/mcp";
	string listen_addr;
	string auth_token;
	string auth_token_file;
	string one_shot_sql;

	int i = 1;
	if (i < argc && string(argv[i]) == "serve") {
		serve_mode = true;
		i++;
	} else if (i < argc && string(argv[i]) == "mcp") {
		mcp_mode = true;
		i++;
	}
	for (; i < argc; i++) {
		string arg = argv[i];
		if (arg == "-h" || arg == "--help") {
			PrintUsage();
			return 0;
		} else if (arg == "--version") {
			std::cout << "Graft " << GRAFT_VERSION_STRING << " (DuckDB 2.0 CoW Branching Engine)" << std::endl;
			return 0;
		} else if (arg == "-v" || arg == "--verbose") {
			verbose = true;
		} else if (arg == "--allow-unauthenticated") {
			allow_unauthenticated = true;
		} else if (arg == "--sandbox") {
			sandbox_mode = true;
		} else if (arg == "--no-sandbox") {
			no_sandbox_flag = true;
		} else if (arg == "--json") {
			json_mode = true;
		} else if (arg == "--mount" && i + 1 < argc) {
			mount_uri = argv[++i];
		} else if (arg == "--mount-file" && i + 1 < argc) {
			mount_file = argv[++i];
		} else if (arg == "--store" && i + 1 < argc) {
			store_path = argv[++i];
		} else if (arg == "--schema" && i + 1 < argc) {
			mount_schema = argv[++i];
		} else if (arg == "--protocol" && i + 1 < argc) {
			protocol_mode = StringUtil::Lower(argv[++i]);
		} else if (arg == "--transport" && i + 1 < argc) {
			mcp_transport = StringUtil::Lower(argv[++i]);
		} else if (arg == "--path" && i + 1 < argc) {
			mcp_path = argv[++i];
		} else if (arg == "--listen" && i + 1 < argc) {
			listen_addr = argv[++i];
		} else if (arg == "--auth-token" && i + 1 < argc) {
			auth_token = argv[++i];
		} else if (arg == "--auth-token-file" && i + 1 < argc) {
			auth_token_file = argv[++i];
		} else if (arg == "-c" && i + 1 < argc) {
			one_shot_sql = argv[++i];
		} else {
			std::cerr << "Unknown or incomplete option: " << arg << "\nRun 'graft --help' for usage." << std::endl;
			return 1;
		}
	}

	if (mcp_mode && !no_sandbox_flag) {
		sandbox_mode = true;
	}
	bool mcp_http = mcp_mode && (mcp_transport == "http" || mcp_transport == "streamable-http");
	bool quiet_stdout_banner = json_mode || (mcp_mode && !mcp_http);

	if (quiet_stdout_banner) {
		g_use_ansi_color = false;
	}

	try {
		if (mount_uri.empty() && !mount_file.empty()) {
			mount_uri = ReadTrimmedSecretFile(mount_file, "--mount-file");
		}
		if (mount_uri.empty()) {
			const char *env_mount = std::getenv("GRAFT_MOUNT_URI");
			if (env_mount && *env_mount != '\0') {
				mount_uri = env_mount;
			}
		}

		if (auth_token.empty() && !auth_token_file.empty()) {
			auth_token = ReadTrimmedSecretFile(auth_token_file, "--auth-token-file");
		}
		if (auth_token.empty()) {
			const char *env_token = std::getenv("GRAFT_AUTH_TOKEN");
			if (env_token && *env_token != '\0') {
				auth_token = env_token;
			}
		}

		// Validate server flags and non-loopback authentication policy BEFORE creating or opening the .graft store.
		if (serve_mode) {
			if (protocol_mode != "auto" && protocol_mode != "pg" && protocol_mode != "postgres" &&
			    protocol_mode != "postgresql" && protocol_mode != "mysql") {
				std::cerr << "Invalid --protocol value: " << protocol_mode << " (expected auto, pg, or mysql)"
				          << std::endl;
				return 1;
			}
			string pre_host = "127.0.0.1";
			uint16_t pre_port = 0;
			if (!listen_addr.empty()) {
				ParseListenAddr(listen_addr, 5433, pre_host, pre_port);
			}
			if (!TcpSocket::IsLoopbackHost(pre_host) && auth_token.empty() && !allow_unauthenticated) {
				std::cerr << "Refusing to bind Graft wire server to non-loopback host '" << pre_host
				          << "' without authentication. Provide --auth-token / --auth-token-file / GRAFT_AUTH_TOKEN, "
				             "or pass --allow-unauthenticated to explicitly override."
				          << std::endl;
				return 1;
			}
		}

		if (mcp_mode) {
			if (mcp_transport != "stdio" && mcp_transport != "http" && mcp_transport != "streamable-http") {
				std::cerr << "Invalid --transport value: " << mcp_transport << " (expected stdio or http)" << std::endl;
				return 1;
			}
			if (mcp_http) {
				string pre_host = "127.0.0.1";
				uint16_t pre_port = 0;
				if (!listen_addr.empty()) {
					ParseListenAddr(listen_addr, 8080, pre_host, pre_port);
				}
				if (!TcpSocket::IsLoopbackHost(pre_host) && auth_token.empty() && !allow_unauthenticated) {
					std::cerr << "Refusing to bind Graft MCP HTTP server to non-loopback host '" << pre_host
					          << "' without authentication. Provide --auth-token / --auth-token-file / "
					             "GRAFT_AUTH_TOKEN, or pass --allow-unauthenticated to explicitly override."
					          << std::endl;
					return 1;
				}
			}
		}

		DuckDB db(store_path);
		Connection con(db);

		// Always hydrate credential cache when a mount URI is supplied (even when tables are already mounted).
		if (!mount_uri.empty()) {
			string cred_db_path;
			{
				auto &db_mgr = DatabaseManager::Get(*db.instance);
				auto attached = db_mgr.GetDatabase(db_mgr.GetDefaultDatabase());
				if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
					cred_db_path = attached->GetStorageManager().GetDBPath();
				}
			}
			auto cred_cache = GraftCredentialCache::GetOrCreate(*db.instance, cred_db_path);
			if (cred_cache) {
				auto parsed_cred = UpstreamConnectionParams::Parse(mount_uri);
				cred_cache->Store(parsed_cred.ToRedactedString(), mount_uri);
			}

			if (!HasMountedTables(con)) {
				string mount_sql = "MOUNT '" + StringUtil::Replace(mount_uri, "'", "''") + "'";
				if (!mount_schema.empty()) {
					mount_sql += " SCHEMA '" + StringUtil::Replace(mount_schema, "'", "''") + "'";
				}
				mount_sql += ";";
				auto mres = con.Query(mount_sql);
				if (mres->HasError()) {
					if (json_mode) {
						PrintJsonError("Failed to mount upstream database: " + mres->GetError());
					} else {
						std::cerr << "Failed to mount upstream database: " << mres->GetError() << std::endl;
					}
					return 1;
				}
				auto cres = con.Query("COMMIT BRANCH 'initial upstream mount';");
				if (cres->HasError()) {
					if (json_mode) {
						PrintJsonError("Failed to commit initial mount: " + cres->GetError());
					} else {
						std::cerr << "Failed to commit initial mount: " << cres->GetError() << std::endl;
					}
					return 1;
				}
				if (!quiet_stdout_banner) {
					auto parsed = UpstreamConnectionParams::Parse(mount_uri);
					if (!mount_schema.empty()) {
						parsed.schema = mount_schema;
					}
					std::cout << Ansi(ANSI_CYAN) << "Graft " << GRAFT_VERSION_STRING << Ansi(ANSI_RESET)
					          << " — Mounted " << parsed.ToRedactedString() << " (" << mres->RowCount()
					          << " tables, 0 rows copied)" << std::endl;
				} else if (mcp_mode && verbose) {
					auto parsed = UpstreamConnectionParams::Parse(mount_uri);
					if (!mount_schema.empty()) {
						parsed.schema = mount_schema;
					}
					std::cerr << "[graft mcp] Mounted " << parsed.ToRedactedString() << " (" << mres->RowCount()
					          << " tables, 0 rows copied)" << std::endl;
				}
			} else if (!quiet_stdout_banner) {
				std::cout << Ansi(ANSI_CYAN) << "Graft " << GRAFT_VERSION_STRING << Ansi(ANSI_RESET)
				          << " — Opened existing store '" << store_path << "' (branch: " << Ansi(ANSI_GREEN)
				          << GetActiveBranchLabel(con) << Ansi(ANSI_RESET) << ")" << std::endl;
			}
		} else if (!quiet_stdout_banner) {
			std::cout << Ansi(ANSI_CYAN) << "Graft " << GRAFT_VERSION_STRING << Ansi(ANSI_RESET) << " — Opened store '"
			          << store_path << "' (branch: " << Ansi(ANSI_GREEN) << GetActiveBranchLabel(con)
			          << Ansi(ANSI_RESET) << ")" << std::endl;
		}

		// Apply sandbox after initial --mount and Iceberg directory allowlisting.
		if (sandbox_mode) {
			AllowMountedIcebergDirectories(db, con);
			if (con.context && con.context->client_data) {
				con.context->client_data->graft_sandbox_mode = true;
			}
			auto ext_res = con.Query("SET enable_external_access = false;");
			if (ext_res->HasError()) {
				throw InvalidInputException("Failed to enable sandbox external access lock: %s", ext_res->GetError());
			}
			auto lock_res = con.Query("SET lock_configuration = true;");
			if (lock_res->HasError()) {
				throw InvalidInputException("Failed to lock sandbox configuration: %s", lock_res->GetError());
			}
		}

		if (mcp_mode) {
			GraftMcpConfig mcfg;
			mcfg.default_branch = GetActiveBranchLabel(con);
			mcfg.server_version = GRAFT_VERSION_STRING;
			mcfg.sandbox = sandbox_mode;
			mcfg.verbose = verbose;
			mcfg.auth_token = auth_token;
			mcfg.endpoint_path = mcp_path;

			if (mcp_http) {
				if (listen_addr.empty()) {
					mcfg.listen_host = "127.0.0.1";
					mcfg.listen_port = 8080;
				} else {
					ParseListenAddr(listen_addr, 8080, mcfg.listen_host, mcfg.listen_port);
				}
				if (!TcpSocket::IsLoopbackHost(mcfg.listen_host) && mcfg.auth_token.empty()) {
					std::cerr << Ansi(ANSI_RED) << "Warning: " << Ansi(ANSI_RESET)
					          << "Graft MCP HTTP server is binding to non-loopback host '" << mcfg.listen_host
					          << "' with no authentication enabled (--allow-unauthenticated). Restrict network access "
					             "accordingly."
					          << std::endl;
				}
				GraftMcpHttpServer http_server(db, mcfg);
				uint16_t port = http_server.Start();
				g_stop_requested = 0;
				std::signal(SIGINT, SignalHandler);
				std::signal(SIGTERM, SignalHandler);

				std::cout << "Graft MCP Streamable HTTP server listening on http://" << mcfg.listen_host << ":" << port
				          << http_server.GetMcpConfig().endpoint_path << " (sandbox: " << (mcfg.sandbox ? "on" : "off")
				          << ")" << std::endl;
				std::cout << "Press Ctrl+C to stop." << std::endl;

				while (!g_stop_requested && http_server.IsRunning()) {
					std::this_thread::sleep_for(std::chrono::milliseconds(50));
				}
				http_server.Stop();
				return 0;
			}

			// Stdio transport: stdout is reserved exclusively for JSON-RPC 2.0 frames.
			if (verbose) {
				std::cerr << "[graft mcp] Ready on stdio (store: " << store_path << ", branch: " << mcfg.default_branch
				          << ", sandbox: " << (mcfg.sandbox ? "on" : "off") << ")" << std::endl;
			}
			GraftSessionRunner mcp_runner;
			GraftMcpEngine mcp_engine(db, mcp_runner, mcfg);
			mcp_engine.ServeStdio(std::cin, std::cout, nullptr);
			return 0;
		}

		if (!one_shot_sql.empty()) {
			if (json_mode) {
				return ExecuteAndPrintJson(con, one_shot_sql) ? 0 : 1;
			}
			return ExecuteAndPrint(con, one_shot_sql) ? 0 : 1;
		}

		if (serve_mode) {
			bool use_mysql = false;
			if (protocol_mode == "mysql") {
				use_mysql = true;
			} else if (protocol_mode == "pg" || protocol_mode == "postgres" || protocol_mode == "postgresql") {
				use_mysql = false;
			} else {
				use_mysql = (DetectStoreEngine(con, mount_uri) == UpstreamEngineType::MYSQL);
			}

			GraftServerConfig cfg;
			uint16_t default_port = use_mysql ? 3307 : 5433;
			if (listen_addr.empty()) {
				cfg.listen_host = "127.0.0.1";
				cfg.listen_port = default_port;
			} else {
				ParseListenAddr(listen_addr, default_port, cfg.listen_host, cfg.listen_port);
			}
			cfg.default_branch = GetActiveBranchLabel(con);
			cfg.verbose = verbose;
			cfg.auth_token = auth_token;
			cfg.sandbox = sandbox_mode;

			if (!TcpSocket::IsLoopbackHost(cfg.listen_host) && cfg.auth_token.empty()) {
				std::cerr << Ansi(ANSI_RED) << "Warning: " << Ansi(ANSI_RESET)
				          << "Graft wire server is binding to non-loopback host '" << cfg.listen_host
				          << "' with no authentication enabled (--allow-unauthenticated). Restrict network access "
				             "accordingly."
				          << std::endl;
			}

			unique_ptr<GraftWireServerBase> server;
			if (use_mysql) {
				server = make_uniq<GraftMysqlWireServer>(db, cfg);
			} else {
				server = make_uniq<GraftPgWireServer>(db, cfg);
			}
			uint16_t port = server->Start();
			g_stop_requested = 0;
			std::signal(SIGINT, SignalHandler);
			std::signal(SIGTERM, SignalHandler);

			string hint_db = DetectMountedDbName(con, mount_uri, mount_schema);
			if (use_mysql) {
				std::cout << "Graft MySQL 8.0 Wire v10 server listening on " << cfg.listen_host << ":" << port
				          << std::endl;
				std::cout << "Connect with: mysql -h " << cfg.listen_host << " -P " << port << " -u root " << hint_db
				          << std::endl;
				std::cout << "Select branch on connect: mysql -h " << cfg.listen_host << " -P " << port << " -u root \""
				          << hint_db << "/main\"" << std::endl;
			} else {
				std::cout << "Graft PG Wire v3 server listening on " << cfg.listen_host << ":" << port << std::endl;
				std::cout << "Connect with: psql \"postgres://postgres@" << cfg.listen_host << ":" << port << "/"
				          << hint_db << "\"" << std::endl;
				std::cout << "Select branch on connect: psql \"postgres://postgres@" << cfg.listen_host << ":" << port
				          << "/" << hint_db << "?options=-c%20branch%3Dmain\"" << std::endl;
			}
			std::cout << "Press Ctrl+C to stop." << std::endl;

			while (!g_stop_requested && server->IsRunning()) {
				std::this_thread::sleep_for(std::chrono::milliseconds(50));
			}
			server->Stop();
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
		if (json_mode) {
			PrintJsonError(ex.what());
		} else {
			std::cerr << "Fatal error: " << ex.what() << std::endl;
		}
		return 1;
	}
}
