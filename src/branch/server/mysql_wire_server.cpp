#include "duckdb/branch/server/mysql_wire_server.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/prepared_statement.hpp"

#include <array>
#include <cctype>
#include <cstring>

namespace duckdb {

namespace {

static constexpr const char *GRAFT_MYSQL_SERVER_VERSION = "8.0.36-Graft-0.1";
static constexpr uint16_t MYSQL_OPTION_MULTI_STATEMENTS_ON = 0;
static constexpr uint16_t MYSQL_OPTION_MULTI_STATEMENTS_OFF = 1;

struct MysqlPreparedStmt {
	uint32_t stmt_id = 0;
	string rewritten_sql;
	unique_ptr<PreparedStatement> duck_stmt;
	uint16_t num_params = 0;
	uint16_t num_columns = 0;
	vector<pair<uint8_t, bool>> param_types; // (field_type, is_unsigned)
	unordered_map<uint16_t, string> long_data;
};

struct MysqlErrorInfo {
	uint16_t code;
	const char *sqlstate;
};

static MysqlErrorInfo MapDuckErrorToMysql(ExceptionType type, const string &message = "") {
	switch (type) {
	case ExceptionType::CONSTRAINT:
		return {1062, "23000"};
	case ExceptionType::CATALOG:
		return {1146, "42S02"};
	case ExceptionType::PARSER:
	case ExceptionType::SYNTAX:
		return {1064, "42000"};
	case ExceptionType::TRANSACTION:
		return {1213, "40001"};
	case ExceptionType::BINDER:
		if (StringUtil::Contains(StringUtil::Lower(message), "does not exist")) {
			return {1146, "42S02"};
		}
		return {1054, "42S22"};
	default:
		return {1105, "HY000"};
	}
}

enum class MysqlTokKind : uint8_t {
	WORD,
	NUMBER,
	SINGLE_STRING,
	DOUBLE_STRING,
	BACKTICK_IDENT,
	SEMICOLON,
	COMMA,
	SYMBOL
};

struct MysqlToken {
	MysqlTokKind kind = MysqlTokKind::SYMBOL;
	idx_t start = 0;
	idx_t end = 0;
};

//! Single-pass MySQL SQL lexer handling strings ('...' / "..."), backticks (`...`),
//! block comments (/* ... */ / /*! ... */), and line comments (-- and #).
static vector<MysqlToken> TokenizeMysqlSql(const string &sql, bool ansi_quotes) {
	vector<MysqlToken> tokens;
	idx_t n = sql.size();
	idx_t i = 0;
	while (i < n) {
		unsigned char uch = static_cast<unsigned char>(sql[i]);
		if (std::isspace(uch)) {
			i++;
			continue;
		}
		if (sql[i] == '/' && i + 1 < n && sql[i + 1] == '*') {
			i += 2;
			while (i + 1 < n && !(sql[i] == '*' && sql[i + 1] == '/')) {
				i++;
			}
			i = (i + 1 < n) ? (i + 2) : n;
			continue;
		}
		if (sql[i] == '-' && i + 1 < n && sql[i + 1] == '-') {
			i += 2;
			while (i < n && sql[i] != '\n') {
				i++;
			}
			continue;
		}
		if (sql[i] == '#') {
			i++;
			while (i < n && sql[i] != '\n') {
				i++;
			}
			continue;
		}
		if (sql[i] == '\'') {
			idx_t start = i++;
			while (i < n) {
				if (sql[i] == '\\' && i + 1 < n) {
					i += 2;
				} else if (sql[i] == '\'') {
					if (i + 1 < n && sql[i + 1] == '\'') {
						i += 2;
					} else {
						i++;
						break;
					}
				} else {
					i++;
				}
			}
			tokens.push_back({MysqlTokKind::SINGLE_STRING, start, i});
			continue;
		}
		if (sql[i] == '"') {
			idx_t start = i++;
			while (i < n) {
				if (!ansi_quotes && sql[i] == '\\' && i + 1 < n) {
					i += 2;
				} else if (sql[i] == '"') {
					if (i + 1 < n && sql[i + 1] == '"') {
						i += 2;
					} else {
						i++;
						break;
					}
				} else {
					i++;
				}
			}
			tokens.push_back({MysqlTokKind::DOUBLE_STRING, start, i});
			continue;
		}
		if (sql[i] == '`') {
			idx_t start = i++;
			while (i < n) {
				if (sql[i] == '`') {
					if (i + 1 < n && sql[i + 1] == '`') {
						i += 2;
					} else {
						i++;
						break;
					}
				} else {
					i++;
				}
			}
			tokens.push_back({MysqlTokKind::BACKTICK_IDENT, start, i});
			continue;
		}
		if (sql[i] == ';') {
			tokens.push_back({MysqlTokKind::SEMICOLON, i, i + 1});
			i++;
			continue;
		}
		if (sql[i] == ',') {
			tokens.push_back({MysqlTokKind::COMMA, i, i + 1});
			i++;
			continue;
		}
		if (std::isdigit(uch)) {
			idx_t start = i;
			while (i < n && std::isdigit(static_cast<unsigned char>(sql[i]))) {
				i++;
			}
			if (i < n && (std::isalpha(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
				while (i < n && (std::isalnum(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
					i++;
				}
				tokens.push_back({MysqlTokKind::WORD, start, i});
			} else {
				tokens.push_back({MysqlTokKind::NUMBER, start, i});
			}
			continue;
		}
		if (std::isalpha(uch) || sql[i] == '_') {
			idx_t start = i;
			while (i < n && (std::isalnum(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
				i++;
			}
			tokens.push_back({MysqlTokKind::WORD, start, i});
			continue;
		}
		tokens.push_back({MysqlTokKind::SYMBOL, i, i + 1});
		i++;
	}
	return tokens;
}

static vector<pair<idx_t, idx_t>> SplitMysqlStatements(const vector<MysqlToken> &tokens) {
	vector<pair<idx_t, idx_t>> stmts;
	idx_t stmt_start = 0;
	for (idx_t i = 0; i < tokens.size(); i++) {
		if (tokens[i].kind == MysqlTokKind::SEMICOLON) {
			if (i > stmt_start) {
				stmts.emplace_back(stmt_start, i);
			}
			stmt_start = i + 1;
		}
	}
	if (tokens.size() > stmt_start) {
		stmts.emplace_back(stmt_start, tokens.size());
	}
	return stmts;
}

static bool TokWordIEq(const string &sql, const MysqlToken &tok, const char *kw) {
	if (tok.kind != MysqlTokKind::WORD) {
		return false;
	}
	idx_t kw_len = strlen(kw);
	if (tok.end - tok.start != kw_len) {
		return false;
	}
	for (idx_t i = 0; i < kw_len; i++) {
		if (StringUtil::CharacterToUpper(sql[tok.start + i]) != StringUtil::CharacterToUpper(kw[i])) {
			return false;
		}
	}
	return true;
}

static bool TokSymbolIs(const string &sql, const MysqlToken &tok, char ch) {
	return tok.kind == MysqlTokKind::SYMBOL && tok.end - tok.start == 1 && sql[tok.start] == ch;
}

static string TokText(const string &sql, const MysqlToken &tok) {
	return sql.substr(tok.start, tok.end - tok.start);
}

static string UnescapeMysqlQuotedString(const string &sql, const MysqlToken &tok, bool backslash_escapes) {
	if (tok.end <= tok.start + 1) {
		return string();
	}
	char quote = sql[tok.start];
	idx_t inner_end = (sql[tok.end - 1] == quote) ? (tok.end - 1) : tok.end;
	string out;
	out.reserve(inner_end - tok.start);
	for (idx_t i = tok.start + 1; i < inner_end; i++) {
		char ch = sql[i];
		if (backslash_escapes && ch == '\\' && i + 1 < inner_end) {
			char next = sql[++i];
			switch (next) {
			case 'n':
				out.push_back('\n');
				break;
			case 'r':
				out.push_back('\r');
				break;
			case 't':
				out.push_back('\t');
				break;
			case 'b':
				out.push_back('\b');
				break;
			case '0':
				out.push_back('\0');
				break;
			case 'Z':
				out.push_back('\x1A');
				break;
			case '%':
			case '_':
				out.push_back('\\');
				out.push_back(next);
				break;
			default:
				out.push_back(next);
				break;
			}
		} else if (ch == quote && i + 1 < inner_end && sql[i + 1] == quote) {
			out.push_back(quote);
			i++;
		} else {
			out.push_back(ch);
		}
	}
	return out;
}

static string UnquoteIdent(const string &raw) {
	string s = raw;
	StringUtil::Trim(s);
	if (s.size() >= 2 && ((s.front() == '`' && s.back() == '`') || (s.front() == '"' && s.back() == '"') ||
	                      (s.front() == '\'' && s.back() == '\''))) {
		char q = s.front();
		string out;
		out.reserve(s.size() - 2);
		for (idx_t i = 1; i + 1 < s.size(); i++) {
			if (s[i] == q && i + 2 < s.size() && s[i + 1] == q) {
				out.push_back(q);
				i++;
			} else {
				out.push_back(s[i]);
			}
		}
		return out;
	}
	return s;
}

static string UnquoteTokenValue(const string &sql, const MysqlToken &tok, bool ansi_quotes) {
	if (tok.kind == MysqlTokKind::SINGLE_STRING) {
		return UnescapeMysqlQuotedString(sql, tok, true);
	}
	if (tok.kind == MysqlTokKind::DOUBLE_STRING) {
		return UnescapeMysqlQuotedString(sql, tok, !ansi_quotes);
	}
	if (tok.kind == MysqlTokKind::BACKTICK_IDENT) {
		return UnquoteIdent(TokText(sql, tok));
	}
	return TokText(sql, tok);
}

static void AppendDuckStringLiteral(string &out, const string &raw_value) {
	out.push_back('\'');
	for (char ch : raw_value) {
		if (ch == '\'') {
			out += "''";
		} else {
			out.push_back(ch);
		}
	}
	out.push_back('\'');
}

//! Rewrites a single tokenized MySQL statement into DuckDB SQL in one pass:
//! backtick idents -> "ident", MySQL string escapes / "..." literals -> '...',
//! START TRANSACTION -> BEGIN TRANSACTION, and LIMIT offset, count -> LIMIT count OFFSET offset.
static string RewriteMysqlTokensForDuckDb(const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin,
                                          idx_t tok_end, bool ansi_quotes) {
	if (tok_begin >= tok_end) {
		return string();
	}
	string out;
	out.reserve((tokens[tok_end - 1].end - tokens[tok_begin].start) + 16);

	for (idx_t t = tok_begin; t < tok_end; t++) {
		if (t > tok_begin && tokens[t].start > tokens[t - 1].end) {
			out.push_back(' ');
		}

		// Leading START TRANSACTION -> BEGIN TRANSACTION.
		if (t == tok_begin && t + 1 < tok_end && TokWordIEq(sql, tokens[t], "START") &&
		    TokWordIEq(sql, tokens[t + 1], "TRANSACTION")) {
			out += "BEGIN TRANSACTION";
			t++;
			continue;
		}

		// LIMIT <offset>, <count> -> LIMIT <count> OFFSET <offset>.
		if (TokWordIEq(sql, tokens[t], "LIMIT") && t + 3 < tok_end &&
		    (t == tok_begin || !TokSymbolIs(sql, tokens[t - 1], '.')) && tokens[t + 1].kind == MysqlTokKind::NUMBER &&
		    tokens[t + 2].kind == MysqlTokKind::COMMA && tokens[t + 3].kind == MysqlTokKind::NUMBER) {
			out += "LIMIT ";
			out.append(sql, tokens[t + 3].start, tokens[t + 3].end - tokens[t + 3].start);
			out += " OFFSET ";
			out.append(sql, tokens[t + 1].start, tokens[t + 1].end - tokens[t + 1].start);
			t += 3;
			continue;
		}

		const auto &tok = tokens[t];
		if (tok.kind == MysqlTokKind::SINGLE_STRING) {
			bool terminated = (tok.end > tok.start + 1 && sql[tok.end - 1] == '\'');
			if (!terminated) {
				out.append(sql, tok.start, tok.end - tok.start);
			} else {
				AppendDuckStringLiteral(out, UnescapeMysqlQuotedString(sql, tok, true));
			}
		} else if (tok.kind == MysqlTokKind::DOUBLE_STRING) {
			bool terminated = (tok.end > tok.start + 1 && sql[tok.end - 1] == '"');
			if (ansi_quotes || !terminated) {
				out.append(sql, tok.start, tok.end - tok.start);
			} else {
				AppendDuckStringLiteral(out, UnescapeMysqlQuotedString(sql, tok, true));
			}
		} else if (tok.kind == MysqlTokKind::BACKTICK_IDENT) {
			bool terminated = (tok.end > tok.start + 1 && sql[tok.end - 1] == '`');
			if (!terminated) {
				out.append(sql, tok.start, tok.end - tok.start);
			} else {
				out.push_back('"');
				idx_t inner_end = tok.end - 1;
				for (idx_t i = tok.start + 1; i < inner_end; i++) {
					if (sql[i] == '`' && i + 1 < inner_end && sql[i + 1] == '`') {
						out.push_back('`');
						i++;
					} else if (sql[i] == '"') {
						out += "\"\"";
					} else {
						out.push_back(sql[i]);
					}
				}
				out.push_back('"');
			}
		} else {
			out.append(sql, tok.start, tok.end - tok.start);
		}
	}
	return out;
}

//! Case-insensitive SQL LIKE matcher supporting %, _, and backslash escapes.
static bool SqlLikeMatchCI(const string &text, const string &pattern) {
	idx_t ti = 0;
	idx_t pi = 0;
	idx_t star_pi = string::npos;
	idx_t star_ti = 0;
	while (ti < text.size()) {
		if (pi < pattern.size() && pattern[pi] == '%') {
			star_pi = pi++;
			star_ti = ti;
		} else if (pi < pattern.size() && pattern[pi] == '\\' && pi + 1 < pattern.size()) {
			if (StringUtil::CharacterToLower(text[ti]) == StringUtil::CharacterToLower(pattern[pi + 1])) {
				ti++;
				pi += 2;
			} else if (star_pi != string::npos) {
				pi = star_pi + 1;
				ti = ++star_ti;
			} else {
				return false;
			}
		} else if (pi < pattern.size() && (pattern[pi] == '_' || StringUtil::CharacterToLower(text[ti]) ==
		                                                             StringUtil::CharacterToLower(pattern[pi]))) {
			ti++;
			pi++;
		} else if (star_pi != string::npos) {
			pi = star_pi + 1;
			ti = ++star_ti;
		} else {
			return false;
		}
	}
	while (pi < pattern.size() && pattern[pi] == '%') {
		pi++;
	}
	return pi == pattern.size();
}

//! Parses "db/branch" or "db@branch" database routing specs (Dolt/Vitess style).
static void ParseMysqlDbAndBranch(const string &db_spec, string &out_db, string &out_branch) {
	out_db.clear();
	out_branch.clear();
	string clean = UnquoteIdent(db_spec);
	if (clean.empty()) {
		return;
	}
	auto sep = clean.find('/');
	if (sep == string::npos) {
		sep = clean.find('@');
	}
	if (sep != string::npos) {
		out_db = clean.substr(0, sep);
		out_branch = clean.substr(sep + 1);
	} else {
		out_db = clean;
	}
}

static unordered_map<string, string> BuildMysqlSysVars(const string &active_branch, bool autocommit_on) {
	unordered_map<string, string> vars;
	vars["version"] = GRAFT_MYSQL_SERVER_VERSION;
	vars["version_comment"] = "Graft 0.1 on DuckDB 2.0 (MySQL 8.0 Wire)";
	vars["max_allowed_packet"] = "67108864";
	vars["character_set_client"] = "utf8mb4";
	vars["character_set_connection"] = "utf8mb4";
	vars["character_set_results"] = "utf8mb4";
	vars["character_set_server"] = "utf8mb4";
	vars["character_set_database"] = "utf8mb4";
	vars["collation_connection"] = "utf8mb4_0900_ai_ci";
	vars["collation_server"] = "utf8mb4_0900_ai_ci";
	vars["collation_database"] = "utf8mb4_0900_ai_ci";
	vars["transaction_isolation"] = "REPEATABLE-READ";
	vars["tx_isolation"] = "REPEATABLE-READ";
	vars["transaction_read_only"] = "0";
	vars["tx_read_only"] = "0";
	vars["autocommit"] = autocommit_on ? "1" : "0";
	vars["auto_increment_increment"] = "1";
	vars["auto_increment_offset"] = "1";
	vars["lower_case_table_names"] = "1";
	vars["sql_mode"] = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION";
	vars["time_zone"] = "SYSTEM";
	vars["system_time_zone"] = "UTC";
	vars["net_buffer_length"] = "16384";
	vars["net_write_timeout"] = "60";
	vars["interactive_timeout"] = "28800";
	vars["wait_timeout"] = "28800";
	vars["performance_schema"] = "0";
	vars["query_cache_size"] = "0";
	vars["query_cache_type"] = "OFF";
	vars["init_connect"] = "";
	vars["license"] = "MIT";
	vars["graft_branch"] = active_branch;
	vars["branch"] = active_branch;
	return vars;
}

static bool IsKnownMysqlDriverSetVar(const string &lower_name) {
	if (StringUtil::StartsWith(lower_name, "character_set_") || StringUtil::StartsWith(lower_name, "collation_")) {
		return true;
	}
	return lower_name == "autocommit" || lower_name == "names" || lower_name == "sql_mode" ||
	       lower_name == "time_zone" || lower_name == "transaction_isolation" || lower_name == "tx_isolation" ||
	       lower_name == "transaction_read_only" || lower_name == "tx_read_only" || lower_name == "sql_select_limit" ||
	       lower_name == "net_write_timeout" || lower_name == "net_read_timeout" || lower_name == "wait_timeout" ||
	       lower_name == "interactive_timeout" || lower_name == "max_execution_time" ||
	       lower_name == "sql_safe_updates" || lower_name == "foreign_key_checks" || lower_name == "unique_checks" ||
	       lower_name == "group_concat_max_len" || lower_name == "sql_auto_is_null" ||
	       lower_name == "default_storage_engine";
}

static void SendTextResultset(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                              const vector<MysqlColumnDef41> &cols, const vector<vector<pair<bool, string>>> &rows) {
	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}
	vector<uint8_t> row_pkt;
	for (auto &row : rows) {
		row_pkt.clear();
		for (auto &cell : row) {
			if (cell.first) {
				row_pkt.push_back(0xFB);
			} else {
				MysqlWireCodec::WriteLenEncString(row_pkt, cell.second);
			}
		}
		client.SendMysqlPacket(row_pkt, seq_id);
	}
	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

static void SendDuckResultAsText(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                 const string &current_db, QueryResult &qr) {
	auto &names = qr.GetNames();
	auto &types = qr.GetTypes();
	idx_t ncols = qr.ColumnCount();

	vector<MysqlColumnDef41> cols;
	cols.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		MysqlColumnDef41 def;
		def.schema = current_db;
		def.name = names[c].GetIdentifierName();
		def.org_name = def.name;
		MysqlWireCodec::DuckTypeToMysqlField(types[c], def);
		cols.push_back(std::move(def));
	}

	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}

	auto &col_data = qr.Collection();
	vector<uint8_t> row_pkt;
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			row_pkt.clear();
			for (idx_t c = 0; c < ncols; c++) {
				auto val = chunk.GetValue(c, r);
				if (val.IsNull()) {
					row_pkt.push_back(0xFB);
				} else if (val.type().id() == LogicalTypeId::BOOLEAN) {
					MysqlWireCodec::WriteLenEncString(row_pkt, BooleanValue::Get(val) ? "1" : "0");
				} else if (val.type().id() == LogicalTypeId::BLOB) {
					const auto &blob = StringValue::Get(val);
					MysqlWireCodec::WriteLenEncString(row_pkt, blob);
				} else {
					MysqlWireCodec::WriteLenEncString(row_pkt, val.ToString());
				}
			}
			client.SendMysqlPacket(row_pkt, seq_id);
		}
	}

	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

static void AppendBinaryRowValue(vector<uint8_t> &buf, const Value &val, const MysqlColumnDef41 &def) {
	switch (def.field_type) {
	case MysqlFieldType::TINY: {
		if (val.type().id() == LogicalTypeId::BOOLEAN) {
			MysqlWireCodec::WriteUInt8(buf, BooleanValue::Get(val) ? 1 : 0);
		} else if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt8(buf, val.DefaultCastAs(LogicalType::UTINYINT).GetValue<uint8_t>());
		} else {
			MysqlWireCodec::WriteUInt8(
			    buf, static_cast<uint8_t>(val.DefaultCastAs(LogicalType::TINYINT).GetValue<int8_t>()));
		}
		break;
	}
	case MysqlFieldType::SHORT: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt16LE(buf, val.DefaultCastAs(LogicalType::USMALLINT).GetValue<uint16_t>());
		} else {
			MysqlWireCodec::WriteUInt16LE(
			    buf, static_cast<uint16_t>(val.DefaultCastAs(LogicalType::SMALLINT).GetValue<int16_t>()));
		}
		break;
	}
	case MysqlFieldType::LONG: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, val.DefaultCastAs(LogicalType::UINTEGER).GetValue<uint32_t>());
		} else {
			MysqlWireCodec::WriteUInt32LE(
			    buf, static_cast<uint32_t>(val.DefaultCastAs(LogicalType::INTEGER).GetValue<int32_t>()));
		}
		break;
	}
	case MysqlFieldType::LONGLONG: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt64LE(buf, val.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>());
		} else {
			MysqlWireCodec::WriteUInt64LE(
			    buf, static_cast<uint64_t>(val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>()));
		}
		break;
	}
	case MysqlFieldType::FLOAT: {
		float f = val.DefaultCastAs(LogicalType::FLOAT).GetValue<float>();
		uint32_t bits = 0;
		memcpy(&bits, &f, sizeof(bits));
		MysqlWireCodec::WriteUInt32LE(buf, bits);
		break;
	}
	case MysqlFieldType::DOUBLE: {
		double d = val.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
		uint64_t bits = 0;
		memcpy(&bits, &d, sizeof(bits));
		MysqlWireCodec::WriteUInt64LE(buf, bits);
		break;
	}
	case MysqlFieldType::DATE: {
		auto d = val.DefaultCastAs(LogicalType::DATE).GetValue<date_t>();
		int32_t year = 0, month = 0, day = 0;
		Date::Convert(d, year, month, day);
		MysqlWireCodec::WriteUInt8(buf, 4);
		MysqlWireCodec::WriteUInt16LE(buf, static_cast<uint16_t>(year));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(month));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(day));
		break;
	}
	case MysqlFieldType::DATETIME:
	case MysqlFieldType::TIMESTAMP: {
		auto ts = val.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
		date_t d;
		dtime_t t;
		Timestamp::Convert(ts, d, t);
		int32_t year = 0, month = 0, day = 0, hour = 0, min = 0, sec = 0, micros = 0;
		Date::Convert(d, year, month, day);
		Time::Convert(t, hour, min, sec, micros);
		MysqlWireCodec::WriteUInt8(buf, micros != 0 ? 11 : 7);
		MysqlWireCodec::WriteUInt16LE(buf, static_cast<uint16_t>(year));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(month));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(day));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(hour));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(min));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(sec));
		if (micros != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, static_cast<uint32_t>(micros));
		}
		break;
	}
	case MysqlFieldType::TIME: {
		auto t = val.DefaultCastAs(LogicalType::TIME).GetValue<dtime_t>();
		int32_t hour = 0, min = 0, sec = 0, micros = 0;
		Time::Convert(t, hour, min, sec, micros);
		MysqlWireCodec::WriteUInt8(buf, micros != 0 ? 12 : 8);
		MysqlWireCodec::WriteUInt8(buf, 0);    // non-negative
		MysqlWireCodec::WriteUInt32LE(buf, 0); // days
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(hour));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(min));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(sec));
		if (micros != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, static_cast<uint32_t>(micros));
		}
		break;
	}
	case MysqlFieldType::BLOB: {
		const auto &blob = StringValue::Get(val);
		MysqlWireCodec::WriteLenEncString(buf, blob);
		break;
	}
	default: {
		MysqlWireCodec::WriteLenEncString(buf, val.ToString());
		break;
	}
	}
}

static void SendDuckResultAsBinary(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                   const string &current_db, QueryResult &qr) {
	auto &names = qr.GetNames();
	auto &types = qr.GetTypes();
	idx_t ncols = qr.ColumnCount();

	vector<MysqlColumnDef41> cols;
	cols.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		MysqlColumnDef41 def;
		def.schema = current_db;
		def.name = names[c].GetIdentifierName();
		def.org_name = def.name;
		MysqlWireCodec::DuckTypeToMysqlField(types[c], def);
		cols.push_back(std::move(def));
	}

	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}

	auto &col_data = qr.Collection();
	idx_t bitmap_bytes = (ncols + 7 + 2) / 8;
	vector<uint8_t> row_pkt;
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			row_pkt.clear();
			row_pkt.push_back(0x00); // binary row header
			idx_t bitmap_offset = row_pkt.size();
			row_pkt.resize(bitmap_offset + bitmap_bytes, 0);

			for (idx_t c = 0; c < ncols; c++) {
				auto val = chunk.GetValue(c, r);
				if (val.IsNull()) {
					idx_t bit_pos = c + 2;
					row_pkt[bitmap_offset + (bit_pos / 8)] |= static_cast<uint8_t>(1U << (bit_pos % 8));
				} else {
					AppendBinaryRowValue(row_pkt, val, cols[c]);
				}
			}
			client.SendMysqlPacket(row_pkt, seq_id);
		}
	}

	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

static bool IsMysqlBlobFieldType(uint8_t field_type) {
	return field_type == MysqlFieldType::TINY_BLOB || field_type == MysqlFieldType::MEDIUM_BLOB ||
	       field_type == MysqlFieldType::LONG_BLOB || field_type == MysqlFieldType::BLOB;
}

static Value ParseMysqlDecimalParam(const string &raw) {
	idx_t i = 0;
	if (i < raw.size() && (raw[i] == '+' || raw[i] == '-')) {
		i++;
	}
	idx_t int_digits = 0;
	while (i < raw.size() && std::isdigit(static_cast<unsigned char>(raw[i]))) {
		int_digits++;
		i++;
	}
	idx_t frac_digits = 0;
	if (i < raw.size() && raw[i] == '.') {
		i++;
		while (i < raw.size() && std::isdigit(static_cast<unsigned char>(raw[i]))) {
			frac_digits++;
			i++;
		}
	}
	idx_t total_digits = int_digits + frac_digits;
	if (i == raw.size() && total_digits > 0 && total_digits <= 38) {
		auto target_type = LogicalType::DECIMAL(static_cast<uint8_t>(total_digits), static_cast<uint8_t>(frac_digits));
		auto cast_val = Value(raw).DefaultTryCastAs(target_type);
		if (cast_val.has_value()) {
			return std::move(*cast_val);
		}
	}
	return Value(raw);
}

static Value DecodeBinaryParamToDuckValue(const vector<uint8_t> &payload, idx_t &pos, uint8_t field_type,
                                          bool is_unsigned) {
	switch (field_type) {
	case MysqlFieldType::NULL_TYPE:
		return Value(LogicalType::SQLNULL);
	case MysqlFieldType::TINY: {
		uint8_t b = MysqlWireCodec::ReadUInt8(payload, pos);
		return is_unsigned ? Value::UTINYINT(b) : Value::TINYINT(static_cast<int8_t>(b));
	}
	case MysqlFieldType::SHORT:
	case MysqlFieldType::YEAR: {
		uint16_t u = MysqlWireCodec::ReadUInt16LE(payload, pos);
		return is_unsigned ? Value::USMALLINT(u) : Value::SMALLINT(static_cast<int16_t>(u));
	}
	case MysqlFieldType::LONG:
	case MysqlFieldType::INT24: {
		uint32_t u = MysqlWireCodec::ReadUInt32LE(payload, pos);
		return is_unsigned ? Value::UINTEGER(u) : Value::INTEGER(static_cast<int32_t>(u));
	}
	case MysqlFieldType::LONGLONG: {
		uint64_t u = MysqlWireCodec::ReadUInt64LE(payload, pos);
		return is_unsigned ? Value::UBIGINT(u) : Value::BIGINT(static_cast<int64_t>(u));
	}
	case MysqlFieldType::FLOAT: {
		uint32_t bits = MysqlWireCodec::ReadUInt32LE(payload, pos);
		float f = 0.0f;
		memcpy(&f, &bits, sizeof(f));
		return Value::FLOAT(f);
	}
	case MysqlFieldType::DOUBLE: {
		uint64_t bits = MysqlWireCodec::ReadUInt64LE(payload, pos);
		double d = 0.0;
		memcpy(&d, &bits, sizeof(d));
		return Value::DOUBLE(d);
	}
	case MysqlFieldType::DATE:
	case MysqlFieldType::NEWDATE: {
		uint8_t len = MysqlWireCodec::ReadUInt8(payload, pos);
		if (len == 0) {
			return Value(LogicalType::DATE);
		}
		if (len != 4 && len != 7 && len != 11) {
			throw InvalidInputException("Invalid MySQL binary DATE parameter length: %u", len);
		}
		uint16_t year = MysqlWireCodec::ReadUInt16LE(payload, pos);
		uint8_t month = MysqlWireCodec::ReadUInt8(payload, pos);
		uint8_t day = MysqlWireCodec::ReadUInt8(payload, pos);
		if (len > 4) {
			(void)MysqlWireCodec::ReadBytesAsString(payload, pos, static_cast<idx_t>(len - 4));
		}
		if (year == 0 && month == 0 && day == 0) {
			return Value(LogicalType::DATE);
		}
		date_t d;
		if (!Date::TryFromDate(year, month, day, d)) {
			throw InvalidInputException("Invalid DATE parameter: %04u-%02u-%02u", year, month, day);
		}
		return Value::DATE(d);
	}
	case MysqlFieldType::DATETIME:
	case MysqlFieldType::DATETIME2:
	case MysqlFieldType::TIMESTAMP:
	case MysqlFieldType::TIMESTAMP2: {
		uint8_t len = MysqlWireCodec::ReadUInt8(payload, pos);
		if (len == 0) {
			return Value(LogicalType::TIMESTAMP);
		}
		if (len != 4 && len != 7 && len != 11) {
			throw InvalidInputException("Invalid MySQL binary TIMESTAMP parameter length: %u", len);
		}
		uint16_t year = MysqlWireCodec::ReadUInt16LE(payload, pos);
		uint8_t month = MysqlWireCodec::ReadUInt8(payload, pos);
		uint8_t day = MysqlWireCodec::ReadUInt8(payload, pos);
		uint8_t hour = 0;
		uint8_t min = 0;
		uint8_t sec = 0;
		uint32_t micros = 0;
		if (len >= 7) {
			hour = MysqlWireCodec::ReadUInt8(payload, pos);
			min = MysqlWireCodec::ReadUInt8(payload, pos);
			sec = MysqlWireCodec::ReadUInt8(payload, pos);
		}
		if (len >= 11) {
			micros = MysqlWireCodec::ReadUInt32LE(payload, pos);
		}
		if (year == 0 && month == 0 && day == 0) {
			return Value(LogicalType::TIMESTAMP);
		}
		date_t d;
		if (!Date::TryFromDate(year, month, day, d)) {
			throw InvalidInputException("Invalid TIMESTAMP date parameter: %04u-%02u-%02u", year, month, day);
		}
		if (!Time::IsValidTime(hour, min, sec, static_cast<int32_t>(micros))) {
			throw InvalidInputException("Invalid TIMESTAMP time parameter: %02u:%02u:%02u.%06u", hour, min, sec,
			                            micros);
		}
		dtime_t t = Time::FromTime(hour, min, sec, static_cast<int32_t>(micros));
		timestamp_t ts;
		if (!Timestamp::TryFromDatetime(d, t, ts)) {
			throw InvalidInputException("TIMESTAMP parameter out of range");
		}
		return Value::TIMESTAMP(ts);
	}
	case MysqlFieldType::TIME:
	case MysqlFieldType::TIME2: {
		uint8_t len = MysqlWireCodec::ReadUInt8(payload, pos);
		if (len == 0) {
			return Value::TIME(0, 0, 0, 0);
		}
		if (len != 8 && len != 12) {
			throw InvalidInputException("Invalid MySQL binary TIME parameter length: %u", len);
		}
		uint8_t neg = MysqlWireCodec::ReadUInt8(payload, pos);
		uint32_t days = MysqlWireCodec::ReadUInt32LE(payload, pos);
		uint8_t hour = MysqlWireCodec::ReadUInt8(payload, pos);
		uint8_t min = MysqlWireCodec::ReadUInt8(payload, pos);
		uint8_t sec = MysqlWireCodec::ReadUInt8(payload, pos);
		uint32_t micros = (len == 12) ? MysqlWireCodec::ReadUInt32LE(payload, pos) : 0;
		if (!neg && days == 0 && Time::IsValidTime(hour, min, sec, static_cast<int32_t>(micros))) {
			return Value::TIME(hour, min, sec, static_cast<int32_t>(micros));
		}
		int64_t total_micros =
		    (static_cast<int64_t>(hour) * 3600 + static_cast<int64_t>(min) * 60 + static_cast<int64_t>(sec)) *
		        1000000LL +
		    static_cast<int64_t>(micros);
		int32_t signed_days = NumericCast<int32_t>(days);
		if (neg) {
			signed_days = -signed_days;
			total_micros = -total_micros;
		}
		return Value::INTERVAL(0, signed_days, total_micros);
	}
	case MysqlFieldType::DECIMAL:
	case MysqlFieldType::NEWDECIMAL: {
		auto s = MysqlWireCodec::ReadLenEncString(payload, pos);
		return ParseMysqlDecimalParam(s);
	}
	case MysqlFieldType::TINY_BLOB:
	case MysqlFieldType::MEDIUM_BLOB:
	case MysqlFieldType::LONG_BLOB:
	case MysqlFieldType::BLOB: {
		auto bytes = MysqlWireCodec::ReadLenEncString(payload, pos);
		return Value::BLOB_RAW(bytes);
	}
	default: {
		auto s = MysqlWireCodec::ReadLenEncString(payload, pos);
		return Value(std::move(s));
	}
	}
}

enum class CompatStatus : uint8_t { NOT_HANDLED, HANDLED_OK, HANDLED_ERROR };

static bool TryHandleSelectSystemVars(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                      const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin,
                                      idx_t tok_end, bool ansi_quotes, const string &active_branch, bool autocommit_on,
                                      bool &emitted_response) {
	if (tok_begin + 2 >= tok_end || !TokWordIEq(sql, tokens[tok_begin], "SELECT")) {
		return false;
	}
	bool saw_sysvar = false;
	idx_t expr_end = tok_end;
	for (idx_t i = tok_begin + 1; i < tok_end; i++) {
		if (TokWordIEq(sql, tokens[i], "FROM")) {
			return false;
		}
		if (TokSymbolIs(sql, tokens[i], '@') && i + 1 < tok_end && TokSymbolIs(sql, tokens[i + 1], '@')) {
			saw_sysvar = true;
		}
		if (TokWordIEq(sql, tokens[i], "LIMIT")) {
			expr_end = i;
			break;
		}
	}
	if (!saw_sysvar) {
		return false;
	}

	auto sys_vars = BuildMysqlSysVars(active_branch, autocommit_on);
	vector<MysqlColumnDef41> cols;
	vector<pair<bool, string>> row;

	idx_t idx = tok_begin + 1;
	while (idx < expr_end) {
		idx_t seg_end = idx;
		while (seg_end < expr_end && tokens[seg_end].kind != MysqlTokKind::COMMA) {
			seg_end++;
		}
		if (seg_end - idx < 3 || !TokSymbolIs(sql, tokens[idx], '@') || !TokSymbolIs(sql, tokens[idx + 1], '@')) {
			return false;
		}
		idx_t p = idx + 2;
		if (p + 2 < seg_end && TokSymbolIs(sql, tokens[p + 1], '.')) {
			p += 2; // skip scope prefix like session. or global.
		}
		if (p >= seg_end) {
			return false;
		}
		string var_name = StringUtil::Lower(UnquoteTokenValue(sql, tokens[p], ansi_quotes));
		idx_t expr_last = p;
		p++;

		string col_alias;
		if (p < seg_end) {
			if (TokWordIEq(sql, tokens[p], "AS") && p + 2 == seg_end) {
				col_alias = UnquoteTokenValue(sql, tokens[p + 1], ansi_quotes);
			} else if (p + 1 == seg_end &&
			           (tokens[p].kind == MysqlTokKind::WORD || tokens[p].kind == MysqlTokKind::BACKTICK_IDENT ||
			            tokens[p].kind == MysqlTokKind::SINGLE_STRING ||
			            tokens[p].kind == MysqlTokKind::DOUBLE_STRING)) {
				col_alias = UnquoteTokenValue(sql, tokens[p], ansi_quotes);
			} else {
				return false;
			}
		} else {
			col_alias = sql.substr(tokens[idx].start, tokens[expr_last].end - tokens[idx].start);
		}

		MysqlColumnDef41 def;
		def.name = col_alias;
		def.org_name = col_alias;
		def.field_type = MysqlFieldType::VAR_STRING;
		def.column_length = 255;
		cols.push_back(std::move(def));

		auto it = sys_vars.find(var_name);
		if (it != sys_vars.end()) {
			row.emplace_back(false, it->second);
		} else {
			row.emplace_back(false, "");
		}

		idx = (seg_end < expr_end) ? (seg_end + 1) : expr_end;
	}

	if (cols.empty()) {
		return false;
	}
	emitted_response = true;
	SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, {row});
	return true;
}

static CompatStatus TryHandleMysqlSet(MysqlSocket &client, uint8_t &seq_id, uint16_t extra_status,
                                      GraftSessionRunner &runner, GraftSessionState &session, bool &session_autocommit,
                                      bool &ansi_quotes, const string &sql, const vector<MysqlToken> &tokens,
                                      idx_t tok_begin, idx_t tok_end, bool verbose, bool &emitted_response) {
	if (tok_begin + 1 >= tok_end || !TokWordIEq(sql, tokens[tok_begin], "SET")) {
		return CompatStatus::NOT_HANDLED;
	}

	auto send_ok = [&]() -> CompatStatus {
		uint16_t flags = session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0;
		if (!GraftSessionRunner::IsAutoCommit(session)) {
			flags |= MysqlServerStatus::IN_TRANS;
		}
		flags |= extra_status;
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	};

	idx_t next = tok_begin + 1;
	// SET NAMES ... / SET CHARSET ... / SET CHARACTER SET ...
	if (TokWordIEq(sql, tokens[next], "NAMES") || TokWordIEq(sql, tokens[next], "CHARSET") ||
	    (TokWordIEq(sql, tokens[next], "CHARACTER") && next + 1 < tok_end &&
	     TokWordIEq(sql, tokens[next + 1], "SET"))) {
		return send_ok();
	}

	// SET [SESSION|LOCAL|GLOBAL] TRANSACTION ...
	{
		idx_t p = next;
		if (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL") ||
		    TokWordIEq(sql, tokens[p], "GLOBAL")) {
			p++;
		}
		if (p < tok_end && TokWordIEq(sql, tokens[p], "TRANSACTION")) {
			return send_ok();
		}
	}

	// Parse comma-separated assignments; ALL targets must be known MySQL driver system variables.
	struct SetAssignment {
		string var_name;
		idx_t rhs_begin = 0;
		idx_t rhs_end = 0;
	};
	vector<SetAssignment> assigns;
	idx_t cur = next;
	while (cur < tok_end) {
		idx_t seg_end = cur;
		int32_t paren_depth = 0;
		while (seg_end < tok_end) {
			if (TokSymbolIs(sql, tokens[seg_end], '(')) {
				paren_depth++;
			} else if (TokSymbolIs(sql, tokens[seg_end], ')')) {
				paren_depth = MaxValue<int32_t>(0, paren_depth - 1);
			} else if (paren_depth == 0 && tokens[seg_end].kind == MysqlTokKind::COMMA) {
				break;
			}
			seg_end++;
		}

		idx_t p = cur;
		if (p < seg_end && (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL"))) {
			p++;
		}
		if (p < seg_end && TokSymbolIs(sql, tokens[p], '@')) {
			// Single '@' is a MySQL user variable (e.g., SET @x = 1) -> pass through to DuckDB.
			if (p + 1 >= seg_end || !TokSymbolIs(sql, tokens[p + 1], '@')) {
				return CompatStatus::NOT_HANDLED;
			}
			p += 2;
			if (p + 2 < seg_end && TokSymbolIs(sql, tokens[p + 1], '.') &&
			    (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL") ||
			     TokWordIEq(sql, tokens[p], "GLOBAL"))) {
				p += 2;
			}
		}
		if (p >= seg_end || (tokens[p].kind != MysqlTokKind::WORD && tokens[p].kind != MysqlTokKind::BACKTICK_IDENT)) {
			return CompatStatus::NOT_HANDLED;
		}
		string var_name = StringUtil::Lower(UnquoteTokenValue(sql, tokens[p], ansi_quotes));
		p++;
		if (p >= seg_end || !TokSymbolIs(sql, tokens[p], '=')) {
			return CompatStatus::NOT_HANDLED;
		}
		p++;
		if (p >= seg_end) {
			return CompatStatus::NOT_HANDLED;
		}
		if (!IsKnownMysqlDriverSetVar(var_name)) {
			return CompatStatus::NOT_HANDLED;
		}
		assigns.push_back({std::move(var_name), p, seg_end});
		cur = (seg_end < tok_end) ? (seg_end + 1) : tok_end;
	}

	if (assigns.empty()) {
		return CompatStatus::NOT_HANDLED;
	}

	bool has_new_ac = false;
	bool new_ac = session_autocommit;
	bool has_new_ansi_quotes = false;
	bool new_ansi_quotes = ansi_quotes;

	for (const auto &a : assigns) {
		if (a.var_name == "autocommit") {
			string rhs_val;
			if (a.rhs_begin + 1 == a.rhs_end) {
				rhs_val = StringUtil::Upper(UnquoteTokenValue(sql, tokens[a.rhs_begin], ansi_quotes));
			} else {
				rhs_val = StringUtil::Upper(
				    sql.substr(tokens[a.rhs_begin].start, tokens[a.rhs_end - 1].end - tokens[a.rhs_begin].start));
			}
			StringUtil::Trim(rhs_val);
			if (rhs_val == "1" || rhs_val == "ON" || rhs_val == "TRUE" || rhs_val == "DEFAULT") {
				new_ac = true;
			} else if (rhs_val == "0" || rhs_val == "OFF" || rhs_val == "FALSE") {
				new_ac = false;
			} else {
				emitted_response = true;
				client.SendMysqlPacket(
				    MysqlWireCodec::BuildErrPacket(
				        1231, "42000", StringUtil::Format("Variable 'autocommit' can't be set to '%s'", rhs_val)),
				    seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			has_new_ac = true;
		} else if (a.var_name == "sql_mode") {
			string mode_str;
			if (a.rhs_begin + 1 == a.rhs_end) {
				mode_str = StringUtil::Upper(UnquoteTokenValue(sql, tokens[a.rhs_begin], ansi_quotes));
			} else {
				mode_str = StringUtil::Upper(
				    sql.substr(tokens[a.rhs_begin].start, tokens[a.rhs_end - 1].end - tokens[a.rhs_begin].start));
			}
			new_ansi_quotes = StringUtil::Contains(mode_str, "ANSI_QUOTES") || mode_str == "ANSI";
			has_new_ansi_quotes = true;
		}
	}

	if (has_new_ac) {
		if (new_ac && !GraftSessionRunner::IsAutoCommit(session)) {
			auto cres = runner.ExecuteQuery(session, "COMMIT;", verbose);
			if (cres->HasError()) {
				auto err = MapDuckErrorToMysql(cres->GetErrorType(), cres->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, cres->GetError()),
				                       seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
		}
		session_autocommit = new_ac;
	}
	if (has_new_ansi_quotes) {
		ansi_quotes = new_ansi_quotes;
	}
	return send_ok();
}

static bool IsPlainDmlTokens(const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end) {
	if (tok_begin >= tok_end) {
		return false;
	}
	return TokWordIEq(sql, tokens[tok_begin], "INSERT") || TokWordIEq(sql, tokens[tok_begin], "UPDATE") ||
	       TokWordIEq(sql, tokens[tok_begin], "DELETE");
}

static bool IsDescribeQueryKeyword(const string &sql, const MysqlToken &tok) {
	if (TokSymbolIs(sql, tok, '(')) {
		return true;
	}
	return TokWordIEq(sql, tok, "SELECT") || TokWordIEq(sql, tok, "WITH") || TokWordIEq(sql, tok, "VALUES") ||
	       TokWordIEq(sql, tok, "TABLE") || TokWordIEq(sql, tok, "FROM") || TokWordIEq(sql, tok, "PIVOT") ||
	       TokWordIEq(sql, tok, "UNPIVOT") || TokWordIEq(sql, tok, "SUMMARIZE") || TokWordIEq(sql, tok, "SHOW") ||
	       TokWordIEq(sql, tok, "EXPLAIN") || TokWordIEq(sql, tok, "CALL") || TokWordIEq(sql, tok, "PRAGMA");
}

static CompatStatus TryHandleMysqlCompatQuery(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof,
                                              uint16_t base_status_flags, uint16_t extra_status,
                                              GraftSessionRunner &runner, GraftSessionState &session,
                                              string &current_db, bool &session_autocommit, bool &ansi_quotes,
                                              const string &user_name, const string &sql,
                                              const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end,
                                              bool verbose, bool &emitted_response) {
	if (tok_begin >= tok_end) {
		emitted_response = true;
		client.SendMysqlPacket(
		    MysqlWireCodec::BuildOkPacket(0, 0, static_cast<uint16_t>(base_status_flags | extra_status), 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	uint16_t status_flags = static_cast<uint16_t>(base_status_flags | extra_status);
	idx_t tok_count = tok_end - tok_begin;

	// 1. Known MySQL driver session SET statements.
	if (TokWordIEq(sql, tokens[tok_begin], "SET")) {
		return TryHandleMysqlSet(client, seq_id, extra_status, runner, session, session_autocommit, ansi_quotes, sql,
		                         tokens, tok_begin, tok_end, verbose, emitted_response);
	}

	// 1b. Bare COMMIT / ROLLBACK when no DuckDB transaction is active (e.g. PyMySQL/JDBC conn.commit()).
	if ((TokWordIEq(sql, tokens[tok_begin], "COMMIT") || TokWordIEq(sql, tokens[tok_begin], "ROLLBACK")) &&
	    (tok_count == 1 || (tok_count == 2 && TokWordIEq(sql, tokens[tok_begin + 1], "WORK"))) &&
	    GraftSessionRunner::IsAutoCommit(session)) {
		uint16_t flags = static_cast<uint16_t>((session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0) | extra_status);
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	// 2. USE <db> or USE `db/branch` (never intercept USE BRANCH <name>).
	if (TokWordIEq(sql, tokens[tok_begin], "USE") && tok_count >= 2 &&
	    !TokWordIEq(sql, tokens[tok_begin + 1], "BRANCH")) {
		string db_arg = sql.substr(tokens[tok_begin + 1].start, tokens[tok_end - 1].end - tokens[tok_begin + 1].start);
		string parsed_db;
		string parsed_branch;
		ParseMysqlDbAndBranch(db_arg, parsed_db, parsed_branch);
		if (!parsed_branch.empty()) {
			auto err = runner.SwitchBranch(session, parsed_branch);
			if (!err.empty()) {
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", err), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
		}
		if (!parsed_db.empty()) {
			current_db = parsed_db;
		}
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	// 3. SELECT @@var1, @@var2 ... (mysql CLI, JDBC Connector/J, PyMySQL, SQLAlchemy, DBeaver probes).
	if (TryHandleSelectSystemVars(client, seq_id, deprecate_eof, status_flags, sql, tokens, tok_begin, tok_end,
	                              ansi_quotes, session.session_branch, session_autocommit, emitted_response)) {
		return CompatStatus::HANDLED_OK;
	}

	auto send_single_str = [&](const string &col_name, const string &val) {
		MysqlColumnDef41 def;
		def.name = col_name;
		def.org_name = col_name;
		def.field_type = MysqlFieldType::VAR_STRING;
		def.column_length = 255;
		emitted_response = true;
		SendTextResultset(client, seq_id, deprecate_eof, status_flags, {def}, {{{false, val}}});
	};

	if (TokWordIEq(sql, tokens[tok_begin], "SELECT")) {
		auto is_call = [&](const char *fn_name, idx_t &after_call) {
			if (tok_count >= 4 && TokWordIEq(sql, tokens[tok_begin + 1], fn_name) &&
			    TokSymbolIs(sql, tokens[tok_begin + 2], '(') && TokSymbolIs(sql, tokens[tok_begin + 3], ')')) {
				after_call = tok_begin + 4;
				return true;
			}
			return false;
		};
		idx_t after = 0;
		if (is_call("VERSION", after) &&
		    (after == tok_end || (after + 2 == tok_end && TokWordIEq(sql, tokens[after], "AS") &&
		                          TokWordIEq(sql, tokens[after + 1], "VERSION")))) {
			send_single_str("VERSION()", GRAFT_MYSQL_SERVER_VERSION);
			return CompatStatus::HANDLED_OK;
		}
		if ((is_call("DATABASE", after) || is_call("SCHEMA", after)) && after == tok_end) {
			send_single_str("DATABASE()", current_db);
			return CompatStatus::HANDLED_OK;
		}
		if (((is_call("USER", after) || is_call("CURRENT_USER", after)) && after == tok_end) ||
		    (tok_count == 2 && TokWordIEq(sql, tokens[tok_begin + 1], "CURRENT_USER"))) {
			send_single_str("USER()", (user_name.empty() ? "root" : user_name) + "@localhost");
			return CompatStatus::HANDLED_OK;
		}
		return CompatStatus::NOT_HANDLED;
	}

	if (TokWordIEq(sql, tokens[tok_begin], "SHOW") && tok_count >= 2) {
		idx_t p = tok_begin + 1;
		if (tok_count == 2 && (TokWordIEq(sql, tokens[p], "DATABASES") || TokWordIEq(sql, tokens[p], "SCHEMAS"))) {
			MysqlColumnDef41 def;
			def.name = "Database";
			def.org_name = "Database";
			def.field_type = MysqlFieldType::VAR_STRING;
			emitted_response = true;
			SendTextResultset(client, seq_id, deprecate_eof, status_flags, {def},
			                  {{{false, current_db.empty() ? "graft" : current_db}}});
			return CompatStatus::HANDLED_OK;
		}

		bool is_full = false;
		if (TokWordIEq(sql, tokens[p], "FULL") && p + 1 < tok_end) {
			is_full = true;
			p++;
		}

		if (TokWordIEq(sql, tokens[p], "TABLES")) {
			string db_label = current_db.empty() ? "graft" : current_db;
			string like_clause;
			for (idx_t k = p + 1; k + 1 < tok_end; k++) {
				if (TokWordIEq(sql, tokens[k], "LIKE")) {
					string pat = UnquoteTokenValue(sql, tokens[k + 1], ansi_quotes);
					like_clause = StringUtil::Format(" AND lower(table_name) LIKE lower('%s') ESCAPE '\\'",
					                                 StringUtil::Replace(pat, "'", "''"));
					break;
				}
			}
			string q =
			    is_full ? StringUtil::Format("SELECT table_name AS \"Tables_in_%s\", 'BASE TABLE' AS \"Table_type\" "
			                                 "FROM duckdb_tables() WHERE schema_name = 'main'%s ORDER BY table_name;",
			                                 StringUtil::Replace(db_label, "\"", "\"\""), like_clause)
			            : StringUtil::Format("SELECT table_name AS \"Tables_in_%s\" "
			                                 "FROM duckdb_tables() WHERE schema_name = 'main'%s ORDER BY table_name;",
			                                 StringUtil::Replace(db_label, "\"", "\"\""), like_clause);
			auto res = runner.ExecuteQuery(session, q, verbose);
			if (res->HasError()) {
				auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			emitted_response = true;
			SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
			return CompatStatus::HANDLED_OK;
		}

		if (TokWordIEq(sql, tokens[p], "COLUMNS") && p + 2 < tok_end &&
		    (TokWordIEq(sql, tokens[p + 1], "FROM") || TokWordIEq(sql, tokens[p + 1], "IN"))) {
			idx_t tbl_idx = p + 2;
			if (tbl_idx + 2 < tok_end && TokSymbolIs(sql, tokens[tbl_idx + 1], '.')) {
				tbl_idx += 2;
			}
			string tbl = UnquoteTokenValue(sql, tokens[tbl_idx], ansi_quotes);
			string q = StringUtil::Format(
			    "SELECT column_name AS \"Field\", data_type AS \"Type\", "
			    "CASE WHEN is_nullable THEN 'YES' ELSE 'NO' END AS \"Null\", '' AS \"Key\", "
			    "column_default AS \"Default\", '' AS \"Extra\" "
			    "FROM duckdb_columns() WHERE schema_name = 'main' AND lower(table_name) = lower('%s') "
			    "ORDER BY column_index;",
			    StringUtil::Replace(tbl, "'", "''"));
			auto res = runner.ExecuteQuery(session, q, verbose);
			if (res->HasError()) {
				auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			emitted_response = true;
			SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
			return CompatStatus::HANDLED_OK;
		}

		if (!is_full) {
			idx_t vp = p;
			if ((TokWordIEq(sql, tokens[vp], "SESSION") || TokWordIEq(sql, tokens[vp], "GLOBAL")) && vp + 1 < tok_end) {
				vp++;
			}
			if (TokWordIEq(sql, tokens[vp], "VARIABLES")) {
				bool has_like = false;
				string like_pattern;
				if (vp + 2 < tok_end && TokWordIEq(sql, tokens[vp + 1], "LIKE")) {
					has_like = true;
					like_pattern = UnquoteTokenValue(sql, tokens[vp + 2], ansi_quotes);
				}
				auto vars = BuildMysqlSysVars(session.session_branch, session_autocommit);
				vector<MysqlColumnDef41> cols(2);
				cols[0].name = cols[0].org_name = "Variable_name";
				cols[1].name = cols[1].org_name = "Value";
				vector<vector<pair<bool, string>>> rows;
				for (auto &kv : vars) {
					if (has_like && !SqlLikeMatchCI(kv.first, like_pattern)) {
						continue;
					}
					rows.push_back({{false, kv.first}, {false, kv.second}});
				}
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, rows);
				return CompatStatus::HANDLED_OK;
			}

			if (tok_count == 2 && (TokWordIEq(sql, tokens[p], "WARNINGS") || TokWordIEq(sql, tokens[p], "ERRORS"))) {
				vector<MysqlColumnDef41> cols(3);
				cols[0].name = cols[0].org_name = "Level";
				cols[1].name = cols[1].org_name = "Code";
				cols[2].name = cols[2].org_name = "Message";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, {});
				return CompatStatus::HANDLED_OK;
			}

			if (tok_count == 2 && TokWordIEq(sql, tokens[p], "ENGINES")) {
				vector<MysqlColumnDef41> cols(2);
				cols[0].name = cols[0].org_name = "Engine";
				cols[1].name = cols[1].org_name = "Support";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols,
				                  {{{false, "InnoDB"}, {false, "DEFAULT"}}});
				return CompatStatus::HANDLED_OK;
			}

			if (TokWordIEq(sql, tokens[p], "COLLATION")) {
				vector<MysqlColumnDef41> cols(3);
				cols[0].name = cols[0].org_name = "Collation";
				cols[1].name = cols[1].org_name = "Charset";
				cols[2].name = cols[2].org_name = "Id";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols,
				                  {{{false, "utf8mb4_general_ci"}, {false, "utf8mb4"}, {false, "45"}},
				                   {{false, "utf8mb4_0900_ai_ci"}, {false, "utf8mb4"}, {false, "255"}}});
				return CompatStatus::HANDLED_OK;
			}
		}
		return CompatStatus::NOT_HANDLED;
	}

	// DESCRIBE / DESC <table> (never intercept DESCRIBE SELECT / WITH / VALUES / (...) / TABLE).
	if ((TokWordIEq(sql, tokens[tok_begin], "DESCRIBE") || TokWordIEq(sql, tokens[tok_begin], "DESC")) &&
	    tok_count >= 2 && !IsDescribeQueryKeyword(sql, tokens[tok_begin + 1])) {
		idx_t tbl_idx = tok_begin + 1;
		if (tbl_idx + 2 < tok_end && TokSymbolIs(sql, tokens[tbl_idx + 1], '.')) {
			tbl_idx += 2;
		}
		string tbl = UnquoteTokenValue(sql, tokens[tbl_idx], ansi_quotes);
		string q =
		    StringUtil::Format("SELECT column_name AS \"Field\", data_type AS \"Type\", "
		                       "CASE WHEN is_nullable THEN 'YES' ELSE 'NO' END AS \"Null\", '' AS \"Key\", "
		                       "column_default AS \"Default\", '' AS \"Extra\" "
		                       "FROM duckdb_columns() WHERE schema_name = 'main' AND lower(table_name) = lower('%s') "
		                       "ORDER BY column_index;",
		                       StringUtil::Replace(tbl, "'", "''"));
		auto res = runner.ExecuteQuery(session, q, verbose);
		if (res->HasError()) {
			auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
			emitted_response = true;
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
			return CompatStatus::HANDLED_ERROR;
		}
		emitted_response = true;
		SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
		return CompatStatus::HANDLED_OK;
	}

	return CompatStatus::NOT_HANDLED;
}

} // namespace

GraftMysqlWireServer::GraftMysqlWireServer(DuckDB &db_p, GraftServerConfig config_p)
    : GraftWireServerBase(db_p, std::move(config_p)) {
}

GraftMysqlWireServer::~GraftMysqlWireServer() {
	Stop();
}

void GraftMysqlWireServer::HandleClient(TcpSocket base_client, uint32_t session_id) {
	MysqlSocket client(std::move(base_client));
	ActiveClientGuard client_guard(*this, session_id, client);
	if (!client_guard.IsActive()) {
		return;
	}

	try {
		// 1. Send MySQL Initial HandshakeV10 packet (seq_id == 0).
		std::array<uint8_t, 20> scramble {};
		RandomEngine rng;
		rng.RandomData(scramble.data(), scramble.size());
		for (auto &b : scramble) {
			// Keep scramble bytes strictly non-NUL printable ASCII [0x21..0x7E] like MySQL Server.
			b = static_cast<uint8_t>(0x21 + (b % 94));
		}

		uint32_t server_caps = MysqlCap::LONG_PASSWORD | MysqlCap::FOUND_ROWS | MysqlCap::LONG_FLAG |
		                       MysqlCap::CONNECT_WITH_DB | MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS |
		                       MysqlCap::SECURE_CONNECTION | MysqlCap::MULTI_STATEMENTS | MysqlCap::MULTI_RESULTS |
		                       MysqlCap::PS_MULTI_RESULTS | MysqlCap::PLUGIN_AUTH | MysqlCap::CONNECT_ATTRS |
		                       MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA | MysqlCap::DEPRECATE_EOF;

		vector<uint8_t> greeting;
		MysqlWireCodec::WriteUInt8(greeting, 0x0A); // protocol version 10
		MysqlWireCodec::WriteNulString(greeting, GRAFT_MYSQL_SERVER_VERSION);
		MysqlWireCodec::WriteUInt32LE(greeting, session_id);
		MysqlWireCodec::WriteBytes(greeting, scramble.data(), 8);
		MysqlWireCodec::WriteUInt8(greeting, 0x00); // filler
		MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>(server_caps & 0xFFFF));
		MysqlWireCodec::WriteUInt8(greeting, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
		MysqlWireCodec::WriteUInt16LE(greeting, MysqlServerStatus::AUTOCOMMIT);
		MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>((server_caps >> 16) & 0xFFFF));
		MysqlWireCodec::WriteUInt8(greeting, 21); // auth_plugin_data_len (8 + 12 + 1 NUL)
		for (idx_t i = 0; i < 10; i++) {
			greeting.push_back(0); // reserved
		}
		MysqlWireCodec::WriteBytes(greeting, scramble.data() + 8, 12);
		MysqlWireCodec::WriteUInt8(greeting, 0x00); // trailing NUL for part2
		MysqlWireCodec::WriteNulString(greeting, "mysql_native_password");

		uint8_t seq_id = 0;
		client.SendMysqlPacket(greeting, seq_id);

		// 2. Receive Client HandshakeResponse41 (seq_id == 1).
		vector<uint8_t> resp_pkt;
		uint8_t cli_seq = 0;
		if (!client.TryRecvMysqlPacket(resp_pkt, cli_seq) || resp_pkt.size() < 32) {
			return;
		}
		seq_id = static_cast<uint8_t>(cli_seq + 1);

		idx_t pos = 0;
		uint32_t client_caps = MysqlWireCodec::ReadUInt32LE(resp_pkt, pos);
		(void)MysqlWireCodec::ReadUInt32LE(resp_pkt, pos); // max_packet_size
		(void)MysqlWireCodec::ReadUInt8(resp_pkt, pos);    // charset
		pos += 23;                                         // reserved

		bool deprecate_eof = (client_caps & MysqlCap::DEPRECATE_EOF) != 0;
		bool allow_multi_statements = (client_caps & MysqlCap::MULTI_STATEMENTS) != 0;
		string user_name = pos < resp_pkt.size() ? MysqlWireCodec::ReadNulString(resp_pkt, pos) : "root";

		// Skip auth response bytes.
		if (pos < resp_pkt.size()) {
			if ((client_caps & MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0) {
				(void)MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
			} else if ((client_caps & MysqlCap::SECURE_CONNECTION) != 0) {
				uint8_t auth_len = MysqlWireCodec::ReadUInt8(resp_pkt, pos);
				if (auth_len <= resp_pkt.size() - pos) {
					pos += auth_len;
				}
			} else {
				(void)MysqlWireCodec::ReadNulString(resp_pkt, pos);
			}
		}

		string raw_db;
		if ((client_caps & MysqlCap::CONNECT_WITH_DB) != 0 && pos < resp_pkt.size()) {
			raw_db = MysqlWireCodec::ReadNulString(resp_pkt, pos);
		}
		if ((client_caps & MysqlCap::PLUGIN_AUTH) != 0 && pos < resp_pkt.size()) {
			(void)MysqlWireCodec::ReadNulString(resp_pkt, pos); // client auth plugin name
		}

		unordered_map<string, string> connect_attrs;
		if ((client_caps & MysqlCap::CONNECT_ATTRS) != 0 && pos < resp_pkt.size()) {
			try {
				uint64_t attrs_len = MysqlWireCodec::ReadLenEncInt(resp_pkt, pos);
				idx_t remaining = resp_pkt.size() - pos;
				idx_t attrs_end = pos + MinValue<idx_t>(remaining, static_cast<idx_t>(attrs_len));
				while (pos < attrs_end) {
					string k = MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
					if (pos >= attrs_end) {
						break;
					}
					string v = MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
					connect_attrs[StringUtil::Lower(k)] = std::move(v);
				}
			} catch (const std::exception &) {
				// Optional client connect attributes are malformed; continue handshake with parsed subset.
			}
		}

		// Resolve startup branch from connect_attrs["branch"] or database ("db/branch" / "db@branch").
		string current_db;
		string requested_branch = config.default_branch;
		if (!raw_db.empty()) {
			string parsed_branch;
			ParseMysqlDbAndBranch(raw_db, current_db, parsed_branch);
			if (!parsed_branch.empty()) {
				requested_branch = parsed_branch;
			}
		}
		auto attr_it = connect_attrs.find("branch");
		if (attr_it != connect_attrs.end() && !attr_it->second.empty()) {
			requested_branch = attr_it->second;
		}
		if (current_db.empty()) {
			current_db = "graft";
		}

		GraftSessionState session(db, session_id);
		string init_err = runner.InitSession(session, requested_branch);
		if (!init_err.empty()) {
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", init_err), seq_id);
			return;
		}

		// Send Authentication OK packet.
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);

		// 3. Main Command Loop.
		unordered_map<uint32_t, MysqlPreparedStmt> prepared_stmts;
		uint32_t next_stmt_id = 1;
		bool session_autocommit = true;
		bool ansi_quotes = false;

		auto current_status_flags = [&]() -> uint16_t {
			uint16_t flags = session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0;
			if (!GraftSessionRunner::IsAutoCommit(session)) {
				flags |= MysqlServerStatus::IN_TRANS;
			}
			return flags;
		};

		auto maybe_begin_implicit_tx_for_dml = [&](bool is_dml) {
			if (is_dml && !session_autocommit && GraftSessionRunner::IsAutoCommit(session)) {
				(void)runner.ExecuteQuery(session, "BEGIN TRANSACTION;", config.verbose);
			}
		};

		vector<uint8_t> cmd_pkt;
		while (running.load()) {
			uint8_t cmd_seq = 0;
			if (!client.TryRecvMysqlPacket(cmd_pkt, cmd_seq) || cmd_pkt.empty()) {
				break;
			}
			uint8_t resp_seq = static_cast<uint8_t>(cmd_seq + 1);
			uint8_t cmd = cmd_pkt[0];

			if (cmd == MysqlCmd::QUIT) {
				break;
			}

			bool expects_response = (cmd != MysqlCmd::STMT_SEND_LONG_DATA && cmd != MysqlCmd::STMT_CLOSE);
			bool emitted_response = false;
			bool keep_alive = true;

			try {
				if (cmd == MysqlCmd::PING) {
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::INIT_DB) {
					string db_spec(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					string parsed_db;
					string parsed_branch;
					ParseMysqlDbAndBranch(db_spec, parsed_db, parsed_branch);
					if (!parsed_branch.empty()) {
						auto err = runner.SwitchBranch(session, parsed_branch);
						if (!err.empty()) {
							emitted_response = true;
							client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", err), resp_seq);
							continue;
						}
					}
					if (!parsed_db.empty()) {
						current_db = parsed_db;
					}
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::FIELD_LIST) {
					idx_t p = 1;
					string tbl = UnquoteIdent(MysqlWireCodec::ReadNulString(cmd_pkt, p));
					string q = StringUtil::Format(
					    "SELECT column_name, data_type FROM duckdb_columns() "
					    "WHERE schema_name = 'main' AND lower(table_name) = lower('%s') ORDER BY column_index;",
					    StringUtil::Replace(tbl, "'", "''"));
					auto res = runner.ExecuteQuery(session, q, config.verbose);
					if (res->HasError()) {
						auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()),
						                       resp_seq);
					} else {
						emitted_response = true;
						auto &col_data = res->Collection();
						for (auto &chunk : col_data.Chunks()) {
							idx_t chunk_size = chunk.size();
							for (idx_t r = 0; r < chunk_size; r++) {
								MysqlColumnDef41 def;
								def.schema = current_db;
								def.table = tbl;
								def.org_table = tbl;
								def.name = chunk.GetValue(0, r).ToString();
								def.org_name = def.name;
								def.field_type = MysqlFieldType::VAR_STRING;
								auto pkt = MysqlWireCodec::BuildColumnDef41(def);
								pkt.push_back(0xFB); // default value NULL
								client.SendMysqlPacket(pkt, resp_seq);
							}
						}
						if (deprecate_eof) {
							client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0, true),
							                       resp_seq);
						} else {
							client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()), resp_seq);
						}
					}
				} else if (cmd == MysqlCmd::QUERY) {
					string raw_sql(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					auto tokens = TokenizeMysqlSql(raw_sql, ansi_quotes);
					auto stmts = SplitMysqlStatements(tokens);
					if (stmts.empty()) {
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0),
						                       resp_seq);
					} else if (stmts.size() > 1 && !allow_multi_statements) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(
						        1064, "42000", "Multiple statements are disabled; enable CLIENT_MULTI_STATEMENTS"),
						    resp_seq);
					} else {
						for (idx_t si = 0; si < stmts.size(); si++) {
							emitted_response = false;
							bool has_more = (si + 1 < stmts.size());
							uint16_t extra_status = has_more ? MysqlServerStatus::MORE_RESULTS_EXISTS : 0;
							idx_t tok_begin = stmts[si].first;
							idx_t tok_end = stmts[si].second;

							auto compat = TryHandleMysqlCompatQuery(
							    client, resp_seq, deprecate_eof, current_status_flags(), extra_status, runner, session,
							    current_db, session_autocommit, ansi_quotes, user_name, raw_sql, tokens, tok_begin,
							    tok_end, config.verbose, emitted_response);
							if (compat == CompatStatus::HANDLED_OK) {
								continue;
							}
							if (compat == CompatStatus::HANDLED_ERROR) {
								break;
							}

							string rewritten =
							    RewriteMysqlTokensForDuckDb(raw_sql, tokens, tok_begin, tok_end, ansi_quotes);
							maybe_begin_implicit_tx_for_dml(IsPlainDmlTokens(raw_sql, tokens, tok_begin, tok_end));
							auto res = runner.ExecuteQuery(session, rewritten, config.verbose);

							bool sent_error = false;
							optional_ptr<QueryResult> last_ok;
							for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
								if (cur->HasError()) {
									auto err = MapDuckErrorToMysql(cur->GetErrorType(), cur->GetError());
									emitted_response = true;
									client.SendMysqlPacket(
									    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, cur->GetError()),
									    resp_seq);
									sent_error = true;
									break;
								}
								last_ok = cur;
							}
							if (sent_error) {
								break;
							}
							if (last_ok) {
								uint16_t stmt_status = static_cast<uint16_t>(current_status_flags() | extra_status);
								emitted_response = true;
								if (GraftSessionRunner::IsRowProducingResult(*last_ok)) {
									SendDuckResultAsText(client, resp_seq, deprecate_eof, stmt_status, current_db,
									                     *last_ok);
								} else {
									idx_t affected = GraftSessionRunner::ExtractAffectedRows(*last_ok);
									client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(affected, 0, stmt_status, 0),
									                       resp_seq);
								}
							}
						}
					}
				} else if (cmd == MysqlCmd::STMT_PREPARE) {
					string raw_sql(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					auto tokens = TokenizeMysqlSql(raw_sql, ansi_quotes);
					auto stmts = SplitMysqlStatements(tokens);
					if (stmts.empty()) {
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1065, "42000", "Query was empty"),
						                       resp_seq);
					} else if (stmts.size() > 1) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1064, "42000",
						                                   "Prepared statement cannot contain multiple statements"),
						    resp_seq);
					} else {
						string rewritten =
						    RewriteMysqlTokensForDuckDb(raw_sql, tokens, stmts[0].first, stmts[0].second, ansi_quotes);
						auto duck_stmt = runner.Prepare(session, rewritten);
						if (duck_stmt->HasError()) {
							auto err = MapDuckErrorToMysql(duck_stmt->GetErrorObject().Type(), duck_stmt->GetError());
							emitted_response = true;
							client.SendMysqlPacket(
							    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, duck_stmt->GetError()),
							    resp_seq);
						} else {
							MysqlPreparedStmt ps;
							ps.stmt_id = next_stmt_id++;
							ps.rewritten_sql = std::move(rewritten);
							ps.num_params = NumericCast<uint16_t>(duck_stmt->GetParameterCount());
							if (duck_stmt->MetadataAvailable() &&
							    duck_stmt->GetStatementProperties().return_type == StatementReturnType::QUERY_RESULT) {
								ps.num_columns = NumericCast<uint16_t>(duck_stmt->ColumnCount());
							} else {
								ps.num_columns = 0;
							}
							ps.duck_stmt = std::move(duck_stmt);

							emitted_response = true;
							vector<uint8_t> ok_pkt;
							MysqlWireCodec::WriteUInt8(ok_pkt, 0x00); // status OK
							MysqlWireCodec::WriteUInt32LE(ok_pkt, ps.stmt_id);
							MysqlWireCodec::WriteUInt16LE(ok_pkt, ps.num_columns);
							MysqlWireCodec::WriteUInt16LE(ok_pkt, ps.num_params);
							MysqlWireCodec::WriteUInt8(ok_pkt, 0x00); // reserved
							MysqlWireCodec::WriteUInt16LE(ok_pkt, 0); // warning_count
							client.SendMysqlPacket(ok_pkt, resp_seq);

							if (ps.num_params > 0) {
								for (uint16_t i = 0; i < ps.num_params; i++) {
									MysqlColumnDef41 pdef;
									pdef.name = "?";
									LogicalType expected_type;
									if (ps.duck_stmt->TryGetParameterType(Identifier(to_string(i + 1)),
									                                      expected_type) &&
									    expected_type.id() != LogicalTypeId::UNKNOWN &&
									    expected_type.id() != LogicalTypeId::ANY) {
										MysqlWireCodec::DuckTypeToMysqlField(expected_type, pdef);
									} else {
										pdef.field_type = MysqlFieldType::VAR_STRING;
									}
									client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(pdef), resp_seq);
								}
								if (!deprecate_eof) {
									client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
									                       resp_seq);
								}
							}

							if (ps.num_columns > 0) {
								auto &names = ps.duck_stmt->GetNames();
								auto &types = ps.duck_stmt->GetTypes();
								for (uint16_t c = 0; c < ps.num_columns; c++) {
									MysqlColumnDef41 cdef;
									cdef.schema = current_db;
									cdef.name = names[c].GetIdentifierName();
									cdef.org_name = cdef.name;
									MysqlWireCodec::DuckTypeToMysqlField(types[c], cdef);
									client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(cdef), resp_seq);
								}
								if (!deprecate_eof) {
									client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
									                       resp_seq);
								}
							}

							prepared_stmts[ps.stmt_id] = std::move(ps);
						}
					}
				} else if (cmd == MysqlCmd::STMT_SEND_LONG_DATA) {
					// Per MySQL wire specification, COM_STMT_SEND_LONG_DATA sends no response packet.
					if (cmd_pkt.size() >= 7) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						uint16_t param_id = MysqlWireCodec::ReadUInt16LE(cmd_pkt, p);
						auto sit = prepared_stmts.find(stmt_id);
						if (sit != prepared_stmts.end() && param_id < sit->second.num_params) {
							sit->second.long_data[param_id].append(reinterpret_cast<const char *>(cmd_pkt.data() + p),
							                                       cmd_pkt.size() - p);
						}
					}
				} else if (cmd == MysqlCmd::STMT_EXECUTE) {
					idx_t p = 1;
					uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
					(void)MysqlWireCodec::ReadUInt8(cmd_pkt, p);    // flags
					(void)MysqlWireCodec::ReadUInt32LE(cmd_pkt, p); // iteration_count

					auto sit = prepared_stmts.find(stmt_id);
					if (sit == prepared_stmts.end() || !sit->second.duck_stmt) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1243, "HY000", "Unknown prepared statement handler"),
						    resp_seq);
					} else {
						auto &ps = sit->second;
						auto long_data = std::move(ps.long_data);
						ps.long_data.clear();
						vector<Value> param_values;
						bool parse_error = false;
						if (ps.num_params > 0) {
							idx_t null_bitmap_len = (ps.num_params + 7) / 8;
							if (null_bitmap_len + 1 > cmd_pkt.size() - p) {
								emitted_response = true;
								client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(
								                           1210, "HY000", "Truncated COM_STMT_EXECUTE parameters"),
								                       resp_seq);
								parse_error = true;
							} else {
								vector<uint8_t> null_bitmap(cmd_pkt.begin() + static_cast<std::ptrdiff_t>(p),
								                            cmd_pkt.begin() +
								                                static_cast<std::ptrdiff_t>(p + null_bitmap_len));
								p += null_bitmap_len;
								uint8_t new_params_flag = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
								if (new_params_flag == 1) {
									ps.param_types.clear();
									ps.param_types.reserve(ps.num_params);
									for (uint16_t i = 0; i < ps.num_params; i++) {
										uint8_t ftype = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
										uint8_t uflag = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
										ps.param_types.emplace_back(ftype, (uflag & 0x80) != 0);
									}
								}
								param_values.reserve(ps.num_params);
								for (uint16_t i = 0; i < ps.num_params; i++) {
									bool is_null = (null_bitmap[i / 8] & (1U << (i % 8))) != 0;
									if (is_null) {
										param_values.emplace_back(LogicalType::SQLNULL);
										continue;
									}
									uint8_t ftype = i < ps.param_types.size() ? ps.param_types[i].first
									                                          : MysqlFieldType::VAR_STRING;
									bool is_unsigned = i < ps.param_types.size() ? ps.param_types[i].second : false;
									auto ld_it = long_data.find(i);
									if (ld_it != long_data.end()) {
										bool use_blob = IsMysqlBlobFieldType(ftype);
										if (use_blob) {
											LogicalType expected_type;
											if (ps.duck_stmt->TryGetParameterType(Identifier(to_string(i + 1)),
											                                      expected_type) &&
											    expected_type.id() == LogicalTypeId::VARCHAR &&
											    Value::StringIsValid(ld_it->second)) {
												use_blob = false;
											}
										}
										if (use_blob) {
											param_values.push_back(Value::BLOB_RAW(ld_it->second));
										} else {
											param_values.emplace_back(ld_it->second);
										}
									} else {
										param_values.push_back(
										    DecodeBinaryParamToDuckValue(cmd_pkt, p, ftype, is_unsigned));
									}
								}
							}
						}

						if (!parse_error) {
							auto st = ps.duck_stmt->GetStatementType();
							bool is_dml =
							    (st == StatementType::INSERT_STATEMENT || st == StatementType::UPDATE_STATEMENT ||
							     st == StatementType::DELETE_STATEMENT);
							maybe_begin_implicit_tx_for_dml(is_dml);

							auto res = runner.ExecutePrepared(session, *ps.duck_stmt, param_values, config.verbose);
							if (res->HasError()) {
								auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
								emitted_response = true;
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), resp_seq);
							} else if (GraftSessionRunner::IsRowProducingResult(*res)) {
								emitted_response = true;
								SendDuckResultAsBinary(client, resp_seq, deprecate_eof, current_status_flags(),
								                       current_db, *res);
							} else {
								idx_t affected = GraftSessionRunner::ExtractAffectedRows(*res);
								emitted_response = true;
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(affected, 0, current_status_flags(), 0), resp_seq);
							}
						}
					}
				} else if (cmd == MysqlCmd::STMT_RESET) {
					if (cmd_pkt.size() >= 5) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						auto sit = prepared_stmts.find(stmt_id);
						if (sit != prepared_stmts.end()) {
							sit->second.long_data.clear();
						}
					}
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::STMT_CLOSE) {
					if (cmd_pkt.size() >= 5) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						prepared_stmts.erase(stmt_id);
					}
					// Per MySQL wire specification, COM_STMT_CLOSE sends no response packet.
				} else if (cmd == MysqlCmd::SET_OPTION) {
					if (cmd_pkt.size() < 3) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1064, "42000", "Truncated COM_SET_OPTION packet"), resp_seq);
					} else {
						idx_t p = 1;
						uint16_t option = MysqlWireCodec::ReadUInt16LE(cmd_pkt, p);
						if (option == MYSQL_OPTION_MULTI_STATEMENTS_ON) {
							allow_multi_statements = true;
							emitted_response = true;
							if (deprecate_eof) {
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0, true), resp_seq);
							} else {
								client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
								                       resp_seq);
							}
						} else if (option == MYSQL_OPTION_MULTI_STATEMENTS_OFF) {
							allow_multi_statements = false;
							emitted_response = true;
							if (deprecate_eof) {
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0, true), resp_seq);
							} else {
								client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
								                       resp_seq);
							}
						} else {
							emitted_response = true;
							client.SendMysqlPacket(
							    MysqlWireCodec::BuildErrPacket(
							        1064, "42000", StringUtil::Format("Unsupported COM_SET_OPTION value: %u", option)),
							    resp_seq);
						}
					}
				} else if (cmd == MysqlCmd::RESET_CONNECTION) {
					if (!GraftSessionRunner::IsAutoCommit(session)) {
						(void)runner.ExecuteQuery(session, "ROLLBACK;", config.verbose);
					}
					session_autocommit = true;
					ansi_quotes = false;
					prepared_stmts.clear();
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else {
					emitted_response = true;
					client.SendMysqlPacket(
					    MysqlWireCodec::BuildErrPacket(1047, "08S01",
					                                   StringUtil::Format("Unsupported MySQL command: 0x%02x", cmd)),
					    resp_seq);
				}
			} catch (const IOException &) {
				throw;
			} catch (const Exception &ex) {
				if (expects_response && !emitted_response) {
					ErrorData err(ex);
					auto mapped = MapDuckErrorToMysql(err.Type(), err.Message());
					client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(mapped.code, mapped.sqlstate, err.Message()),
					                       resp_seq);
				} else if (emitted_response) {
					keep_alive = false;
				}
			} catch (const std::exception &ex) {
				if (expects_response && !emitted_response) {
					client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1105, "HY000", ex.what()), resp_seq);
				} else if (emitted_response) {
					keep_alive = false;
				}
			}

			if (!keep_alive) {
				break;
			}
		}
	} catch (const IOException &) {
		// Client disconnected or network error.
	} catch (const std::exception &) {
		// Unexpected fatal session error; close connection cleanly.
	}
}

} // namespace duckdb
