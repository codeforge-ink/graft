//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/server/graft_server_base.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/server/session_runner.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/database.hpp"

#include <condition_variable>

namespace duckdb {

struct GraftServerConfig {
	string listen_host = "127.0.0.1";
	uint16_t listen_port = 5433;
	string default_branch = "main";
	bool verbose = false;
	string auth_token;
	bool sandbox = false;
	idx_t max_connections = 64;
	idx_t max_message_bytes = 64ULL * 1024ULL * 1024ULL;
};

//! Shared TCP accept loop, active client tracking, worker thread reaping, and graceful shutdown
//! for Graft wire-protocol servers (PostgreSQL v3 and MySQL 8.0 v10).
class GraftWireServerBase {
public:
	GraftWireServerBase(DuckDB &db, GraftServerConfig config);
	virtual ~GraftWireServerBase();

	GraftWireServerBase(const GraftWireServerBase &) = delete;
	GraftWireServerBase &operator=(const GraftWireServerBase &) = delete;

	//! Binds and starts the background accept loop; returns the actual bound port (useful when listen_port == 0).
	uint16_t Start();
	//! Wakes the accept loop and all active client sockets, then joins every thread before returning.
	void Stop();
	//! Blocks until Stop() completes.
	void WaitUntilStopped();

	uint16_t GetBoundPort() const {
		return bound_port;
	}
	bool IsRunning() const {
		return running.load();
	}

protected:
	//! Registers a live client socket so Stop() can wake it if blocked in recv().
	//! Destroy this guard before the socket itself so Stop() never accesses a destroyed socket.
	class ActiveClientGuard {
	public:
		ActiveClientGuard() = default;
		ActiveClientGuard(GraftWireServerBase &server_p, uint32_t session_id_p, TcpSocket &sock_p);
		~ActiveClientGuard();

		ActiveClientGuard(const ActiveClientGuard &) = delete;
		ActiveClientGuard &operator=(const ActiveClientGuard &) = delete;

		bool IsActive() const {
			return active;
		}

	private:
		optional_ptr<GraftWireServerBase> server;
		optional_ptr<TcpSocket> sock;
		uint32_t session_id = 0;
		bool active = false;
	};

	virtual void HandleClient(TcpSocket client, uint32_t session_id) = 0;

private:
	struct WorkerEntry {
		uint32_t session_id = 0;
		thread worker;
		shared_ptr<atomic<bool>> finished;
	};

	void AcceptLoop(intptr_t lfd);
	void RunWorker(TcpSocket client, uint32_t session_id, shared_ptr<atomic<bool>> finished);
	void ReapFinishedWorkers();

protected:
	DuckDB &db;
	GraftServerConfig config;
	GraftSessionRunner runner;
	atomic<bool> running {false};

private:
	intptr_t listen_fd = TcpSocket::INVALID_FD;
	uint16_t bound_port = 0;
	atomic<uint32_t> next_session_id {1};

	mutex workers_lock;
	thread accept_thread;
	vector<WorkerEntry> workers;

	mutex clients_lock;
	unordered_map<uint32_t, optional_ptr<TcpSocket>> active_clients;

	mutex stop_lock;
	std::condition_variable stop_cv;
	bool stopped = true;
};

} // namespace duckdb
