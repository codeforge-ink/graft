#include "duckdb/branch/server/session_runner.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include <iostream>

namespace duckdb {

namespace {

bool IsWordChar(char c) {
	unsigned char uc = static_cast<unsigned char>(c);
	return (uc >= 'a' && uc <= 'z') || (uc >= 'A' && uc <= 'Z') || (uc >= '0' && uc <= '9') || uc == '_';
}

vector<string> ExtractUpperSqlWords(const string &sql) {
	vector<string> words;
	idx_t i = 0;
	idx_t n = sql.size();
	while (i < n) {
		char c = sql[i];
		if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' || c == '(') {
			i++;
			continue;
		}
		if (c == '-' && i + 1 < n && sql[i + 1] == '-') {
			i += 2;
			while (i < n && sql[i] != '\n') {
				i++;
			}
			continue;
		}
		if (c == '/' && i + 1 < n && sql[i + 1] == '*') {
			i += 2;
			while (i + 1 < n && !(sql[i] == '*' && sql[i + 1] == '/')) {
				i++;
			}
			i = (i + 1 < n) ? (i + 2) : n;
			continue;
		}
		if (c == '\'' || c == '"' || c == '`') {
			char quote = c;
			i++;
			while (i < n) {
				if (sql[i] == quote) {
					if (i + 1 < n && sql[i + 1] == quote) {
						i += 2;
						continue;
					}
					i++;
					break;
				}
				i++;
			}
			continue;
		}
		if (IsWordChar(c)) {
			idx_t start = i;
			while (i < n && IsWordChar(sql[i])) {
				i++;
			}
			words.push_back(StringUtil::Upper(sql.substr(start, i - start)));
			continue;
		}
		i++;
	}
	return words;
}

bool IsMutatingSqlKeyword(const string &word) {
	return word == "INSERT" || word == "UPDATE" || word == "DELETE" || word == "MERGE" || word == "CREATE" ||
	       word == "ALTER" || word == "DROP" || word == "TRUNCATE" || word == "COPY" || word == "EXPORT" ||
	       word == "IMPORT" || word == "ATTACH" || word == "DETACH" || word == "CHECKPOINT" || word == "VACUUM" ||
	       word == "ANALYZE" || word == "CALL" || word == "BEGIN" || word == "START" || word == "COMMIT" ||
	       word == "ROLLBACK" || word == "SET" || word == "USE" || word == "MOUNT" || word == "FREEZE" ||
	       word == "PUSH" || word == "RESET" || word == "CREATE_BRANCH" || word == "USE_BRANCH" ||
	       word == "COMMIT_BRANCH" || word == "DROP_BRANCH" || word == "RESET_BRANCH" || word == "BRANCH_GC" ||
	       word == "MERGE_BRANCH" || word == "MOUNT_SOURCE" || word == "FREEZE_TABLE" || word == "PUSH_BRANCH" ||
	       word == "SET_TABLE_KEY" || word == "EXPORT_BRANCH_PARQUET" || word == "EXPORT_BRANCH_ICEBERG";
}

} // namespace

void GraftSessionRunner::SetSandboxMode(bool enabled) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	sandbox_mode = enabled;
}

bool GraftSessionRunner::IsSandboxMode() const {
	return sandbox_mode;
}

string GraftSessionRunner::GetActiveBranchName(Connection &con) {
	try {
		if (!con.context) {
			return "main";
		}
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = DatabaseManager::TryGetDefaultDatabase(*con.context);
		if (db_name.GetIdentifierName().empty()) {
			db_name = db_mgr.GetDefaultDatabase();
		}
		auto attached = db_name.GetIdentifierName().empty() ? nullptr : db_mgr.GetDatabase(db_name);
		if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
			auto &sf = attached->GetStorageManager().Cast<SingleFileStorageManager>();
			if (sf.IsBranched()) {
				return sf.GetBranchManager().GetActiveBranch();
			}
		}
		return "main";
	} catch (std::exception &) {
		return string();
	}
}

bool GraftSessionRunner::BranchExists(Connection &con, const string &branch_name, string &out_err) {
	if (branch_name.empty()) {
		out_err = "Branch name cannot be empty";
		return false;
	}
	try {
		if (!con.context) {
			out_err = "Session context is not initialized";
			return false;
		}
		auto &db_mgr = DatabaseManager::Get(*con.context);
		auto db_name = DatabaseManager::TryGetDefaultDatabase(*con.context);
		if (db_name.GetIdentifierName().empty()) {
			db_name = db_mgr.GetDefaultDatabase();
		}
		auto attached = db_name.GetIdentifierName().empty() ? nullptr : db_mgr.GetDatabase(db_name);
		if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
			auto &sf = attached->GetStorageManager().Cast<SingleFileStorageManager>();
			if (sf.IsBranched()) {
				auto branches = sf.GetBranchManager().ListBranches();
				for (auto &b : branches) {
					if (b.name == branch_name) {
						return true;
					}
				}
				out_err = StringUtil::Format("Branch \"%s\" does not exist", branch_name);
				return false;
			}
		}
		if (branch_name == "main") {
			return true;
		}
		out_err = StringUtil::Format("Branch \"%s\" does not exist", branch_name);
		return false;
	} catch (std::exception &ex) {
		out_err = ex.what();
		return false;
	}
}

bool GraftSessionRunner::IsAutoCommit(const GraftSessionState &session) {
	return session.con.context->transaction.IsAutoCommit();
}

bool GraftSessionRunner::MayChangeBranchState(const string &sql) {
	static constexpr const char *KEYWORD = "BRANCH";
	static constexpr idx_t KEYWORD_LEN = 6;
	if (sql.size() >= KEYWORD_LEN) {
		for (idx_t i = 0; i + KEYWORD_LEN <= sql.size(); i++) {
			idx_t k = 0;
			while (k < KEYWORD_LEN && StringUtil::CharacterToUpper(sql[i + k]) == KEYWORD[k]) {
				k++;
			}
			if (k == KEYWORD_LEN) {
				return true;
			}
		}
	}
	auto words = ExtractUpperSqlWords(sql);
	for (auto &w : words) {
		if (w == "MOUNT" || w == "MOUNT_SOURCE" || w == "FREEZE" || w == "FREEZE_TABLE") {
			return true;
		}
	}
	return false;
}

bool GraftSessionRunner::MayMutateActiveBranch(const string &sql) {
	auto words = ExtractUpperSqlWords(sql);
	if (words.empty()) {
		return false;
	}
	const auto &first = words[0];
	if (first != "SELECT" && first != "SHOW" && first != "DESCRIBE" && first != "DESC" && first != "SUMMARIZE" &&
	    first != "EXPLAIN" && first != "VALUES" && first != "WITH" && first != "FROM") {
		return true;
	}
	for (auto &w : words) {
		if (IsMutatingSqlKeyword(w)) {
			return true;
		}
	}
	return false;
}

void GraftSessionRunner::ApplySandboxToSessionLocked(GraftSessionState &session) {
	if (!sandbox_mode) {
		return;
	}
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->graft_sandbox_mode = true;
	}
	auto &db_instance = *session.con.context->db;
	if (Settings::Get<EnableExternalAccessSetting>(db_instance)) {
		try {
			auto &db_mgr = DatabaseManager::Get(*session.con.context);
			auto db_name = DatabaseManager::TryGetDefaultDatabase(*session.con.context);
			if (db_name.GetIdentifierName().empty()) {
				db_name = db_mgr.GetDefaultDatabase();
			}
			auto attached = db_name.GetIdentifierName().empty() ? nullptr : db_mgr.GetDatabase(db_name);
			if (attached && attached->GetCatalog().IsDuckCatalog()) {
				auto &duck_cat = attached->GetCatalog().Cast<DuckCatalog>();
				duck_cat.ScanSchemas([&](SchemaCatalogEntry &schema) {
					schema.Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
						if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
							return;
						}
						auto &tbl = entry.Cast<DuckTableEntry>();
						if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
							return;
						}
						auto cfg = PgOverlayHelpers::ParseConfig(tbl);
						if (!cfg.iceberg_table_loc.empty()) {
							auto local_loc = IcebergPathUtil::UriToLocalPath(cfg.iceberg_table_loc);
							if (!local_loc.empty() && local_loc.find("://") == string::npos) {
								db_instance.config.AddAllowedDirectory(local_loc);
							}
						}
						if (!cfg.parquet_path.empty() || !cfg.parquet_root.empty()) {
							ParquetCatalogClient::AllowMountedPathInSandbox(db_instance.config, cfg.parquet_path,
							                                                cfg.parquet_root);
						}
					});
				});
			}
		} catch (...) {
			// Best-effort collection of mounted Iceberg directories.
		}
		(void)session.con.Query("SET enable_external_access = false;");
		(void)session.con.Query("SET lock_configuration = true;");
	}
}

string GraftSessionRunner::EnsureSessionBranchActive(GraftSessionState &session) {
	if (session.session_branch.empty() || !IsAutoCommit(session)) {
		return string();
	}
	auto cur_branch = GetActiveBranchName(session.con);
	if (cur_branch == session.session_branch) {
		return string();
	}
	auto sw = session.con.Query(string("USE BRANCH ") + SQLQuotedIdentifier(session.session_branch) + ";");
	if (sw->HasError()) {
		return StringUtil::Format(
		    "Cannot activate branch '%s' for this session: %s (another session may hold an open transaction on "
		    "branch '%s')",
		    session.session_branch, sw->GetError(), cur_branch);
	}
	return string();
}

string GraftSessionRunner::InitSession(GraftSessionState &session, const string &requested_branch) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	ApplySandboxToSessionLocked(session);
	if (requested_branch.empty()) {
		session.session_branch = GetActiveBranchName(session.con);
		if (session.con.context && session.con.context->client_data) {
			session.con.context->client_data->session_branch = session.session_branch;
		}
		return string();
	}
	string err;
	if (!BranchExists(session.con, requested_branch, err)) {
		return "Failed to select startup branch '" + requested_branch + "': " + err;
	}
	session.session_branch = requested_branch;
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->session_branch = requested_branch;
	}
	return string();
}

string GraftSessionRunner::SwitchBranch(GraftSessionState &session, const string &target_branch) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	if (!IsAutoCommit(session)) {
		return "Cannot switch branch inside an explicit transaction";
	}
	string err;
	if (!BranchExists(session.con, target_branch, err)) {
		return err;
	}
	session.session_branch = target_branch;
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->session_branch = target_branch;
	}
	return string();
}

unique_ptr<QueryResult> GraftSessionRunner::ExecuteQuery(GraftSessionState &session, const string &sql, bool verbose) {
	if (verbose) {
		std::cout << "[graft session=" << session.session_id << " branch=" << session.session_branch << "] " << sql
		          << std::endl;
	}
	bool change_branch = MayChangeBranchState(sql);
	bool exclusive = change_branch || MayMutateActiveBranch(sql);
	if (!exclusive) {
		std::shared_lock<std::shared_mutex> guard(exec_lock);
		if (session.con.context && session.con.context->client_data) {
			session.con.context->client_data->session_branch = session.session_branch;
		}
		return session.con.Query(sql);
	}
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->session_branch = session.session_branch;
	}
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return make_uniq<QueryResult>(ErrorData(TransactionException(err)));
	}
	auto res = session.con.Query(sql);
	if (change_branch && !res->HasError()) {
		auto new_branch = GetActiveBranchName(session.con);
		if (!new_branch.empty()) {
			session.session_branch = new_branch;
			if (session.con.context && session.con.context->client_data) {
				session.con.context->client_data->session_branch = new_branch;
			}
		}
	}
	return res;
}

void GraftSessionRunner::ExecuteReadCallback(GraftSessionState &session,
                                             const std::function<void(ClientContext &)> &callback) {
	std::shared_lock<std::shared_mutex> guard(exec_lock);
	if (!session.con.context) {
		throw InternalException("Session context is not initialized");
	}
	if (session.con.context->client_data) {
		session.con.context->client_data->session_branch = session.session_branch;
		if (sandbox_mode) {
			session.con.context->client_data->graft_sandbox_mode = true;
		}
	}
	callback(*session.con.context);
}

unique_ptr<PreparedStatement> GraftSessionRunner::Prepare(GraftSessionState &session, const string &sql) {
	bool change_branch = MayChangeBranchState(sql);
	bool exclusive = change_branch || MayMutateActiveBranch(sql);
	if (!exclusive) {
		std::shared_lock<std::shared_mutex> guard(exec_lock);
		if (session.con.context && session.con.context->client_data) {
			session.con.context->client_data->session_branch = session.session_branch;
		}
		return session.con.Prepare(sql);
	}
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->session_branch = session.session_branch;
	}
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return make_uniq<PreparedStatement>(ErrorData(TransactionException(err)));
	}
	return session.con.Prepare(sql);
}

unique_ptr<QueryResult> GraftSessionRunner::ExecutePrepared(GraftSessionState &session, PreparedStatement &stmt,
                                                            vector<Value> &values, bool verbose) {
	if (verbose) {
		std::cout << "[graft session=" << session.session_id << " branch=" << session.session_branch << "] EXECUTE "
		          << stmt.GetQuery() << " (" << values.size() << " params)" << std::endl;
	}
	auto run = [&]() {
		auto res = stmt.Execute(values);
		if (!res->HasError()) {
			res->Complete();
		}
		return res;
	};
	bool change_branch = MayChangeBranchState(stmt.GetQuery());
	bool exclusive = change_branch || MayMutateActiveBranch(stmt.GetQuery());
	if (!exclusive) {
		std::shared_lock<std::shared_mutex> guard(exec_lock);
		if (session.con.context && session.con.context->client_data) {
			session.con.context->client_data->session_branch = session.session_branch;
		}
		return run();
	}
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	if (session.con.context && session.con.context->client_data) {
		session.con.context->client_data->session_branch = session.session_branch;
	}
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return make_uniq<QueryResult>(ErrorData(TransactionException(err)));
	}
	auto res = run();
	if (change_branch && !res->HasError()) {
		auto new_branch = GetActiveBranchName(session.con);
		if (!new_branch.empty()) {
			session.session_branch = new_branch;
			if (session.con.context && session.con.context->client_data) {
				session.con.context->client_data->session_branch = new_branch;
			}
		}
	}
	return res;
}

bool GraftSessionRunner::IsRowProducingResult(const QueryResult &qr) {
	return qr.GetStatementProperties().return_type == StatementReturnType::QUERY_RESULT && qr.ColumnCount() > 0;
}

idx_t GraftSessionRunner::ExtractAffectedRows(QueryResult &qr) {
	if (qr.GetStatementProperties().return_type != StatementReturnType::CHANGED_ROWS || qr.ColumnCount() == 0) {
		return 0;
	}
	auto &collection = qr.Collection();
	for (auto &chunk : collection.Chunks()) {
		if (chunk.size() == 0) {
			continue;
		}
		auto val = chunk.GetValue(0, 0);
		if (val.IsNull()) {
			return 0;
		}
		auto count = val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
		return count < 0 ? 0 : static_cast<idx_t>(count);
	}
	return 0;
}

} // namespace duckdb
