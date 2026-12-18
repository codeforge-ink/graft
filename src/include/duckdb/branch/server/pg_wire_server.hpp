//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/server/pg_wire_server.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

struct GraftServerConfig {
	string listen_host = "127.0.0.1";
	uint16_t listen_port = 5433;
	string default_branch = "main";
	bool verbose = false;
};

//! Lightweight PostgreSQL Wire Protocol v3 server exposing Graft branches to psql, psycopg, DBeaver, and AI agents.
class GraftPgWireServer {
public:
	GraftPgWireServer(DuckDB &db, GraftServerConfig config);
	~GraftPgWireServer();

	//! Binds and starts the background accept loop; returns the actual bound port (useful when listen_port == 0).
	uint16_t Start();
	//! Stops accepting new connections and waits for worker threads to finish.
	void Stop();
	//! Blocks until Stop() is called (e.g., from a signal handler).
	void WaitUntilStopped();

	uint16_t GetBoundPort() const {
		return bound_port;
	}
	bool IsRunning() const {
		return running.load();
	}

private:
	void AcceptLoop();
	void HandleClient(PgSocket client, uint32_t session_id);

private:
	DuckDB &db;
	GraftServerConfig config;
	intptr_t listen_fd = -1;
	uint16_t bound_port = 0;
	atomic<bool> running {false};
	atomic<uint32_t> next_session_id {1};
	mutex exec_lock;
	mutex workers_lock;
	std::thread accept_thread;
	vector<std::thread> worker_threads;
};

} // namespace duckdb
