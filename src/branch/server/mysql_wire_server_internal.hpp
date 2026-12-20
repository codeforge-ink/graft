//===----------------------------------------------------------------------===//
//                         DuckDB
//
// src/branch/server/mysql_wire_server_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/server/mysql_wire_server.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/prepared_statement.hpp"

#include <array>

namespace duckdb {
namespace detail {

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

enum class CompatStatus : uint8_t { NOT_HANDLED, HANDLED_OK, HANDLED_ERROR };

// Defined in mysql_wire_codec_server.cpp
MysqlErrorInfo MapDuckErrorToMysql(ExceptionType type, const string &message = "");
vector<MysqlToken> TokenizeMysqlSql(const string &sql, bool ansi_quotes);
vector<pair<idx_t, idx_t>> SplitMysqlStatements(const vector<MysqlToken> &tokens);
bool TokWordIEq(const string &sql, const MysqlToken &tok, const char *kw);
bool TokSymbolIs(const string &sql, const MysqlToken &tok, char ch);
string TokText(const string &sql, const MysqlToken &tok);
string UnquoteIdent(const string &raw);
string UnquoteTokenValue(const string &sql, const MysqlToken &tok, bool ansi_quotes);
string RewriteMysqlTokensForDuckDb(const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end,
                                   bool ansi_quotes);
bool SqlLikeMatchCI(const string &text, const string &pattern);
void ParseMysqlDbAndBranch(const string &db_spec, string &out_db, string &out_branch);
unordered_map<string, string> BuildMysqlSysVars(const string &active_branch, bool autocommit_on);
bool IsKnownMysqlDriverSetVar(const string &lower_name);
bool IsMysqlBlobFieldType(uint8_t field_type);
Value DecodeBinaryParamToDuckValue(const vector<uint8_t> &payload, idx_t &pos, uint8_t field_type, bool is_unsigned);
vector<uint8_t> BuildMysqlGreetingPacket(uint32_t session_id, const std::array<uint8_t, 20> &scramble);
bool VerifyMysqlNativePasswordAuth(const string &auth_token, const std::array<uint8_t, 20> &scramble,
                                   const string &client_auth_plugin, const string &auth_response);

// Defined in mysql_wire_result_encoder.cpp
void SendTextResultset(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                       const vector<MysqlColumnDef41> &cols, const vector<vector<pair<bool, string>>> &rows);
void SendDuckResultAsText(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                          const string &current_db, QueryResult &qr);
void SendDuckResultAsBinary(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                            const string &current_db, QueryResult &qr);
void SendMysqlFieldListColumns(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                               const string &current_db, const string &tbl, QueryResult &qr);
void SendMysqlPreparedOkAndMetadata(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                    const string &current_db, const MysqlPreparedStmt &ps);
CompatStatus TryHandleMysqlCompatQuery(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof,
                                       uint16_t base_status_flags, uint16_t extra_status, GraftSessionRunner &runner,
                                       GraftSessionState &session, string &current_db, bool &session_autocommit,
                                       bool &ansi_quotes, const string &user_name, const string &sql,
                                       const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end, bool verbose,
                                       bool &emitted_response);

} // namespace detail
} // namespace duckdb
