//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/net/tcp_socket.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! Cross-platform RAII TCP socket shared by all Graft upstream clients and wire proxy servers.
class TcpSocket {
public:
	static constexpr intptr_t INVALID_FD = -1;

	TcpSocket();
	explicit TcpSocket(intptr_t native_fd);
	TcpSocket(const TcpSocket &) = delete;
	TcpSocket &operator=(const TcpSocket &) = delete;
	TcpSocket(TcpSocket &&other) noexcept;
	TcpSocket &operator=(TcpSocket &&other) noexcept;
	virtual ~TcpSocket();

	static void EnsureNetworkInitialized();
	static TcpSocket Connect(const string &host, uint16_t port);
	//! Creates a listening socket (IPv4 or IPv6, host may be a name). Returns the native fd.
	static intptr_t Listen(const string &host, uint16_t port, uint16_t &out_bound_port, int32_t backlog = 64);
	//! Accepts a connection; retries on transient errors. Returns an invalid socket once the listener is shut down.
	static TcpSocket Accept(intptr_t listen_fd);
	//! Wakes up any thread blocked in accept/recv/send on fd without releasing the descriptor.
	static void ShutdownFd(intptr_t fd);
	static void CloseFd(intptr_t &fd);
	//! Returns true if host is a loopback address or name.
	static bool IsLoopbackHost(const string &host);

	bool IsValid() const;
	//! Returns true if the socket is invalid, closed/errored, or has unexpected readable bytes while idle.
	bool IsIdleReadableOrClosed() const;
	void Close();
	void Shutdown();
	intptr_t NativeHandle() const {
		return fd.load();
	}

	void SendAll(const void *data, idx_t len);
	void RecvExact(void *data, idx_t len);
	//! Returns false on clean EOF before any byte was read; throws IOException on socket errors or truncation.
	bool TryRecvExact(void *data, idx_t len);

protected:
	atomic<intptr_t> fd;
};

} // namespace duckdb
