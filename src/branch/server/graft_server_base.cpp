#include "duckdb/branch/server/graft_server_base.hpp"

namespace duckdb {

GraftWireServerBase::ActiveClientGuard::ActiveClientGuard(GraftWireServerBase &server_p, uint32_t session_id_p,
                                                          TcpSocket &sock_p)
    : server(&server_p), sock(&sock_p), session_id(session_id_p) {
	lock_guard<mutex> guard(server_p.clients_lock);
	if (!server_p.running.load()) {
		sock_p.Shutdown();
		active = false;
		return;
	}
	sock_p.SetCancelFlag(&server_p.running);
	server_p.active_clients[session_id_p] = &sock_p;
	active = true;
}

GraftWireServerBase::ActiveClientGuard::~ActiveClientGuard() {
	if (!active || !server) {
		return;
	}
	lock_guard<mutex> guard(server->clients_lock);
	if (sock) {
		sock->SetCancelFlag(nullptr);
	}
	server->active_clients.erase(session_id);
}

GraftWireServerBase::GraftWireServerBase(DuckDB &db_p, GraftServerConfig config_p)
    : db(db_p), config(std::move(config_p)) {
	runner.SetSandboxMode(config.sandbox);
}

GraftWireServerBase::~GraftWireServerBase() {
	Stop();
}

uint16_t GraftWireServerBase::Start() {
	intptr_t fd = TcpSocket::Listen(config.listen_host, config.listen_port, bound_port, 64);
	listen_fd = fd;
	{
		lock_guard<mutex> guard(stop_lock);
		stopped = false;
	}
	running.store(true);
	accept_thread = thread(&GraftWireServerBase::AcceptLoop, this, fd);
	return bound_port;
}

void GraftWireServerBase::Stop() {
	if (!running.exchange(false)) {
		return;
	}

	// Wake the listener and active client sockets without closing handles while worker/accept threads run.
	TcpSocket::ShutdownFd(listen_fd);
	{
		lock_guard<mutex> guard(clients_lock);
		for (auto &kv : active_clients) {
			if (kv.second) {
				kv.second->Shutdown();
			}
		}
	}

	if (accept_thread.joinable()) {
		accept_thread.join();
	}

	TcpSocket::CloseFd(listen_fd);

	vector<WorkerEntry> to_join;
	{
		lock_guard<mutex> guard(workers_lock);
		to_join.swap(workers);
	}
	for (auto &entry : to_join) {
		if (entry.worker.joinable()) {
			entry.worker.join();
		}
	}

	{
		lock_guard<mutex> guard(stop_lock);
		stopped = true;
	}
	stop_cv.notify_all();
}

void GraftWireServerBase::WaitUntilStopped() {
	unique_lock<mutex> lock(stop_lock);
	stop_cv.wait(lock, [this]() { return stopped; });
}

void GraftWireServerBase::ReapFinishedWorkers() {
	vector<thread> finished_threads;
	{
		lock_guard<mutex> guard(workers_lock);
		idx_t write_idx = 0;
		for (idx_t i = 0; i < workers.size(); i++) {
			if (workers[i].finished && workers[i].finished->load()) {
				finished_threads.push_back(std::move(workers[i].worker));
			} else {
				if (write_idx != i) {
					workers[write_idx] = std::move(workers[i]);
				}
				write_idx++;
			}
		}
		workers.resize(write_idx);
	}
	for (auto &t : finished_threads) {
		if (t.joinable()) {
			t.join();
		}
	}
}

void GraftWireServerBase::RunWorker(TcpSocket client, uint32_t session_id, shared_ptr<atomic<bool>> finished) {
	try {
		HandleClient(std::move(client), session_id);
	} catch (const std::exception &) {
		// Unhandled worker exception; connection is closed by TcpSocket destructor.
	} catch (...) {
		// Ensure worker completion flag is always set for reaping.
	}
	finished->store(true);
}

void GraftWireServerBase::AcceptLoop(intptr_t lfd) {
	while (running.load()) {
		auto client_sock = TcpSocket::Accept(lfd, running, 50);
		if (!client_sock.IsValid() || !running.load()) {
			break;
		}
		ReapFinishedWorkers();

		uint32_t sid = next_session_id++;
		auto finished = make_shared_ptr<atomic<bool>>(false);
		lock_guard<mutex> guard(workers_lock);
		if (!running.load()) {
			break;
		}
		if (config.max_connections > 0 && workers.size() >= config.max_connections) {
			client_sock.Shutdown();
			client_sock.Close();
			continue;
		}
		WorkerEntry entry;
		entry.session_id = sid;
		entry.finished = finished;
		entry.worker = thread(&GraftWireServerBase::RunWorker, this, std::move(client_sock), sid, std::move(finished));
		workers.push_back(std::move(entry));
	}
}

} // namespace duckdb
