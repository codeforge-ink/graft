//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/net/tcp_socket.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct TlsContextState;

struct TlsContextDeleter {
	void operator()(TlsContextState *ptr) const;
};

struct TlsServerConfig {
	string cert_pem;
	string key_pem;
	string cert_file;
	string key_file;
	string common_name = "localhost";
	bool generate_ephemeral_self_signed = true;
};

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
	//! Polls fd for readability/close/error up to timeout_ms. Returns false on timeout, true if
	//! readable/closed/errored.
	static bool PollFdReadable(intptr_t fd, int32_t timeout_ms);
	//! Accepts a connection while polling running flag; returns an invalid socket once running becomes false or
	//! listener closes.
	static TcpSocket Accept(intptr_t listen_fd, const atomic<bool> &running, int32_t poll_ms = 50);
	//! Accepts a connection; retries on transient errors. Returns an invalid socket once the listener is shut down.
	static TcpSocket Accept(intptr_t listen_fd);
	//! Wakes up any thread blocked in accept/recv/send on fd without releasing the descriptor.
	static void ShutdownFd(intptr_t fd);
	static void CloseFd(intptr_t &fd);
	//! Returns true if host is a loopback address or name.
	static bool IsLoopbackHost(const string &host);

	//! Associates an optional cooperative cancellation flag checked during TryRecvExact().
	void SetCancelFlag(const atomic<bool> *flag);

	//! Upgrades this connected client socket to TLS (native SChannel on Windows, OpenSSL on POSIX).
	void StartTls(const string &hostname, bool verify_peer = true, bool verify_hostname = true);
	//! Upgrades this accepted server socket to TLS (uses provided cert/key or ephemeral self-signed cert).
	void AcceptTls(const TlsServerConfig &config = TlsServerConfig());
	//! Returns true if TLS is active on this socket.
	bool IsTlsActive() const;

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
	//! Reads up to max_len bytes; returns 0 on clean EOF or cancellation, throws IOException on socket errors.
	idx_t TryRecvSome(void *data, idx_t max_len);

protected:
	atomic<intptr_t> fd;
	const atomic<bool> *cancel_flag = nullptr;
	unique_ptr<TlsContextState, TlsContextDeleter> tls;
};

} // namespace duckdb
