#include "duckdb/branch/server/session_runner.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include <iostream>

namespace duckdb {

string GraftSessionRunner::GetActiveBranchName(Connection &con) {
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
		return "main";
	} catch (std::exception &) {
		return string();
	}
}

bool GraftSessionRunner::IsAutoCommit(const GraftSessionState &session) {
	return session.con.context->transaction.IsAutoCommit();
}

bool GraftSessionRunner::MayChangeBranchState(const string &sql) {
	static constexpr const char *KEYWORD = "BRANCH";
	static constexpr idx_t KEYWORD_LEN = 6;
	if (sql.size() < KEYWORD_LEN) {
		return false;
	}
	for (idx_t i = 0; i + KEYWORD_LEN <= sql.size(); i++) {
		idx_t k = 0;
		while (k < KEYWORD_LEN && StringUtil::CharacterToUpper(sql[i + k]) == KEYWORD[k]) {
			k++;
		}
		if (k == KEYWORD_LEN) {
			return true;
		}
	}
	return false;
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
		    "Cannot activate branch '%s' for this session: %s (Graft switches the database-wide active branch; "
		    "another session may hold an open transaction on branch '%s')",
		    session.session_branch, sw->GetError(), cur_branch);
	}
	return string();
}

string GraftSessionRunner::InitSession(GraftSessionState &session, const string &requested_branch) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	if (requested_branch.empty()) {
		session.session_branch = GetActiveBranchName(session.con);
		return string();
	}
	session.session_branch = requested_branch;
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return "Failed to select startup branch '" + requested_branch + "': " + err;
	}
	return string();
}

string GraftSessionRunner::SwitchBranch(GraftSessionState &session, const string &target_branch) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	auto previous = session.session_branch;
	session.session_branch = target_branch;
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		session.session_branch = previous;
	}
	return err;
}

unique_ptr<QueryResult> GraftSessionRunner::ExecuteQuery(GraftSessionState &session, const string &sql, bool verbose) {
	if (verbose) {
		std::cout << "[graft session=" << session.session_id << " branch=" << session.session_branch << "] " << sql
		          << std::endl;
	}
	bool exclusive = MayChangeBranchState(sql);
	if (!exclusive) {
		std::shared_lock<std::shared_mutex> guard(exec_lock);
		auto cur_branch = GetActiveBranchName(session.con);
		if (!IsAutoCommit(session) || session.session_branch.empty() || cur_branch == session.session_branch) {
			return session.con.Query(sql);
		}
	}
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return make_uniq<QueryResult>(ErrorData(TransactionException(err)));
	}
	auto res = session.con.Query(sql);
	if (exclusive && !res->HasError()) {
		auto new_branch = GetActiveBranchName(session.con);
		if (!new_branch.empty()) {
			session.session_branch = new_branch;
		}
	}
	return res;
}

unique_ptr<PreparedStatement> GraftSessionRunner::Prepare(GraftSessionState &session, const string &sql) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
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
	{
		std::shared_lock<std::shared_mutex> guard(exec_lock);
		auto cur_branch = GetActiveBranchName(session.con);
		if (!IsAutoCommit(session) || session.session_branch.empty() || cur_branch == session.session_branch) {
			return run();
		}
	}
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	auto err = EnsureSessionBranchActive(session);
	if (!err.empty()) {
		return make_uniq<QueryResult>(ErrorData(TransactionException(err)));
	}
	return run();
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
