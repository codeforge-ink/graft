#include "mysql_wire_server_internal.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <cctype>
#include <cstring>

namespace duckdb {
namespace detail {

MysqlErrorInfo MapDuckErrorToMysql(ExceptionType type, const string &message) {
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

//! Single-pass MySQL SQL lexer handling strings ('...' / "..."), backticks (`...`),
//! block comments (/* ... */ / /*! ... */), and line comments (-- and #).
vector<MysqlToken> TokenizeMysqlSql(const string &sql, bool ansi_quotes) {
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

vector<pair<idx_t, idx_t>> SplitMysqlStatements(const vector<MysqlToken> &tokens) {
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

bool TokWordIEq(const string &sql, const MysqlToken &tok, const char *kw) {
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

bool TokSymbolIs(const string &sql, const MysqlToken &tok, char ch) {
	return tok.kind == MysqlTokKind::SYMBOL && tok.end - tok.start == 1 && sql[tok.start] == ch;
}

string TokText(const string &sql, const MysqlToken &tok) {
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

string UnquoteIdent(const string &raw) {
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

string UnquoteTokenValue(const string &sql, const MysqlToken &tok, bool ansi_quotes) {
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
string RewriteMysqlTokensForDuckDb(const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end,
                                   bool ansi_quotes) {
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
bool SqlLikeMatchCI(const string &text, const string &pattern) {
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
void ParseMysqlDbAndBranch(const string &db_spec, string &out_db, string &out_branch) {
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

unordered_map<string, string> BuildMysqlSysVars(const string &active_branch, bool autocommit_on) {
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

bool IsKnownMysqlDriverSetVar(const string &lower_name) {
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

bool IsMysqlBlobFieldType(uint8_t field_type) {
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

Value DecodeBinaryParamToDuckValue(const vector<uint8_t> &payload, idx_t &pos, uint8_t field_type, bool is_unsigned) {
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

vector<uint8_t> BuildMysqlGreetingPacket(uint32_t session_id, const std::array<uint8_t, 20> &scramble) {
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
	return greeting;
}

bool VerifyMysqlNativePasswordAuth(const string &auth_token, const std::array<uint8_t, 20> &scramble,
                                   const string &client_auth_plugin, const string &auth_response) {
	vector<uint8_t> scramble_vec(scramble.begin(), scramble.end());
	auto expected = MysqlAuthCrypto::ComputeNativePasswordResponse(auth_token, scramble_vec);
	bool match = (!client_auth_plugin.empty() ? client_auth_plugin == "mysql_native_password" : true) &&
	             auth_response.size() == expected.size();
	uint8_t diff = match ? 0 : 1;
	for (idx_t i = 0; i < expected.size(); i++) {
		uint8_t got = (i < auth_response.size()) ? static_cast<uint8_t>(auth_response[i]) : 0;
		diff |= static_cast<uint8_t>(got ^ expected[i]);
	}
	return match && diff == 0;
}

} // namespace detail
} // namespace duckdb
