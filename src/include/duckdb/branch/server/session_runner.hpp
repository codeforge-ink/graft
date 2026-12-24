//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/server/session_runner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result.hpp"

#include <functional>
#include <shared_mutex>

namespace duckdb {

struct GraftSessionState {
	explicit GraftSessionState(DuckDB &db, uint32_t session_id_p) : con(db), session_id(session_id_p) {
	}

	Connection con;
	uint32_t session_id = 0;
	string session_branch;
};

//! Pins each client session to its own Graft branch on top of the database-wide active branch.
//! Queries on the already-active branch run concurrently; branch switches (and statements that may change branch
//! state) run exclusively.
class GraftSessionRunner {
public:
	GraftSessionRunner() = default;

	//! Initializes a newly connected client session on requested_branch (empty = inherit current branch).
	//! Returns empty string on success, or an error message if switching failed.
	string InitSession(GraftSessionState &session, const string &requested_branch);

	//! Switches the given session to target_branch. Returns empty string on success or an error message.
	string SwitchBranch(GraftSessionState &session, const string &target_branch);

	//! Executes SQL on the session's pinned branch (switching the active branch under an exclusive lock if needed).
	unique_ptr<QueryResult> ExecuteQuery(GraftSessionState &session, const string &sql, bool verbose = false);

	//! Executes a read-only C++ callback on session under the shared execution lock.
	void ExecuteReadCallback(GraftSessionState &session, const std::function<void(ClientContext &)> &callback);

	//! Prepares SQL on the session's pinned branch.
	unique_ptr<PreparedStatement> Prepare(GraftSessionState &session, const string &sql);

	//! Executes a prepared statement on the session's pinned branch.
	unique_ptr<QueryResult> ExecutePrepared(GraftSessionState &session, PreparedStatement &stmt, vector<Value> &values,
	                                        bool verbose = false);

	//! Configures Graft sandbox mode to be propagated onto session connections.
	void SetSandboxMode(bool enabled);
	bool IsSandboxMode() const;

	//! Returns true if the session is currently in autocommit mode (outside explicit BEGIN..COMMIT).
	static bool IsAutoCommit(const GraftSessionState &session);

	//! Returns the active branch name of the default database ("main" if not branched, "" if unknown).
	static string GetActiveBranchName(Connection &con);

	//! Returns true if a query result carries rows for the client (SELECT, SHOW, ... RETURNING, ...).
	static bool IsRowProducingResult(const QueryResult &qr);

	//! Returns the affected row count of a CHANGED_ROWS result (INSERT/UPDATE/DELETE), 0 otherwise.
	static idx_t ExtractAffectedRows(QueryResult &qr);

private:
	//! Switches the database-wide active branch to the session branch. Caller must hold the exclusive lock.
	string EnsureSessionBranchActive(GraftSessionState &session);
	void ApplySandboxToSessionLocked(GraftSessionState &session);
	static bool BranchExists(Connection &con, const string &branch_name, string &out_err);
	static bool MayChangeBranchState(const string &sql);
	static bool MayMutateActiveBranch(const string &sql);

private:
	std::shared_mutex exec_lock;
	bool sandbox_mode = false;
};

} // namespace duckdb
