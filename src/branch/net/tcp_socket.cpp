#include "duckdb/branch/net/tcp_socket.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include <cerrno>
#include <cstring>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace duckdb {

namespace {

#ifdef _WIN32
using native_socket_t = SOCKET;
static constexpr int SEND_FLAGS = 0;

bool IsInvalidNative(native_socket_t s) {
	return s == INVALID_SOCKET;
}

void CloseNative(native_socket_t s) {
	closesocket(s);
}

int LastSocketError() {
	return WSAGetLastError();
}

bool IsInterrupted(int err) {
	return err == WSAEINTR;
}

bool IsTransientAcceptError(int err) {
	return err == WSAEINTR || err == WSAECONNRESET || err == WSAEWOULDBLOCK;
}
#else
using native_socket_t = int;
#ifdef MSG_NOSIGNAL
static constexpr int SEND_FLAGS = MSG_NOSIGNAL;
#else
static constexpr int SEND_FLAGS = 0;
#endif

bool IsInvalidNative(native_socket_t s) {
	return s < 0;
}

void CloseNative(native_socket_t s) {
	close(s);
}

int LastSocketError() {
	return errno;
}

bool IsInterrupted(int err) {
	return err == EINTR;
}

bool IsTransientAcceptError(int err) {
	return err == EINTR || err == ECONNABORTED || err == EAGAIN || err == EPROTO;
}
#endif

native_socket_t ToNative(intptr_t fd) {
	return static_cast<native_socket_t>(fd);
}

//! Applies per-socket options shared by client and accepted sockets.
void ConfigureStreamSocket(native_socket_t s) {
	int32_t nodelay = 1;
	setsockopt(s, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char *>(&nodelay), sizeof(nodelay));
#if !defined(_WIN32) && defined(SO_NOSIGPIPE)
	int32_t nosigpipe = 1;
	setsockopt(s, SOL_SOCKET, SO_NOSIGPIPE, &nosigpipe, sizeof(nosigpipe));
#endif
#if !defined(_WIN32) && defined(FD_CLOEXEC)
	fcntl(s, F_SETFD, FD_CLOEXEC);
#endif
}

struct AddrInfoGuard {
	struct addrinfo *res = nullptr;
	~AddrInfoGuard() {
		if (res) {
			freeaddrinfo(res);
		}
	}
};

} // namespace

void TcpSocket::EnsureNetworkInitialized() {
#ifdef _WIN32
	static bool initialized = []() {
		WSADATA wsa_data;
		int rc = WSAStartup(MAKEWORD(2, 2), &wsa_data);
		if (rc != 0) {
			throw IOException("WSAStartup failed with error code %d", rc);
		}
		return true;
	}();
	(void)initialized;
#endif
}

TcpSocket::TcpSocket() : fd(INVALID_FD) {
}

TcpSocket::TcpSocket(intptr_t native_fd) : fd(native_fd) {
}

TcpSocket::TcpSocket(TcpSocket &&other) noexcept : fd(other.fd.exchange(INVALID_FD)) {
}

TcpSocket &TcpSocket::operator=(TcpSocket &&other) noexcept {
	if (this != &other) {
		Close();
		fd.store(other.fd.exchange(INVALID_FD));
	}
	return *this;
}

TcpSocket::~TcpSocket() {
	Close();
}

bool TcpSocket::IsValid() const {
	return fd.load() != INVALID_FD;
}

bool TcpSocket::IsIdleReadableOrClosed() const {
	intptr_t cur = fd.load();
	if (cur == INVALID_FD) {
		return true;
	}
#ifdef _WIN32
	WSAPOLLFD pfd {};
	pfd.fd = ToNative(cur);
	pfd.events = POLLRDNORM;
	int rc = WSAPoll(&pfd, 1, 0);
	if (rc < 0) {
		return true;
	}
	if (rc == 0) {
		return false;
	}
	return (pfd.revents & (POLLERR | POLLHUP | POLLNVAL | POLLRDNORM)) != 0;
#else
	struct pollfd pfd {};
	pfd.fd = ToNative(cur);
	pfd.events = POLLIN;
	int rc;
	do {
		rc = poll(&pfd, 1, 0);
	} while (rc < 0 && errno == EINTR);
	if (rc < 0) {
		return true;
	}
	if (rc == 0) {
		return false;
	}
	return (pfd.revents & (POLLERR | POLLHUP | POLLNVAL | POLLIN)) != 0;
#endif
}

void TcpSocket::ShutdownFd(intptr_t target_fd) {
	if (target_fd == INVALID_FD) {
		return;
	}
#ifdef _WIN32
	shutdown(ToNative(target_fd), SD_BOTH);
#else
	shutdown(ToNative(target_fd), SHUT_RDWR);
#endif
}

void TcpSocket::CloseFd(intptr_t &target_fd) {
	if (target_fd != INVALID_FD) {
		CloseNative(ToNative(target_fd));
		target_fd = INVALID_FD;
	}
}

void TcpSocket::Close() {
	intptr_t cur = fd.exchange(INVALID_FD);
	if (cur != INVALID_FD) {
		CloseNative(ToNative(cur));
	}
}

void TcpSocket::Shutdown() {
	ShutdownFd(fd.load());
}

bool TcpSocket::IsLoopbackHost(const string &host) {
	auto lower = StringUtil::Lower(host);
	return lower == "localhost" || lower == "::1" || lower == "[::1]" || StringUtil::StartsWith(lower, "127.");
}

TcpSocket TcpSocket::Connect(const string &host, uint16_t port) {
	EnsureNetworkInitialized();

	struct addrinfo hints {};
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_protocol = IPPROTO_TCP;

	auto port_str = to_string(port);
	AddrInfoGuard guard;
	int rc = getaddrinfo(host.c_str(), port_str.c_str(), &hints, &guard.res);
	if (rc != 0 || !guard.res) {
		throw IOException("Failed to resolve host \"%s:%u\"", host, port);
	}

	for (auto p = guard.res; p != nullptr; p = p->ai_next) {
		auto s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
		if (IsInvalidNative(s)) {
			continue;
		}
		ConfigureStreamSocket(s);
		int conn_rc;
		do {
			conn_rc = connect(s, p->ai_addr, static_cast<int>(p->ai_addrlen));
		} while (conn_rc != 0 && IsInterrupted(LastSocketError()));
		if (conn_rc == 0) {
			return TcpSocket(static_cast<intptr_t>(s));
		}
		CloseNative(s);
	}
	throw IOException("Failed to connect to TCP server at %s:%u", host, port);
}

intptr_t TcpSocket::Listen(const string &host, uint16_t port, uint16_t &out_bound_port, int32_t backlog) {
	EnsureNetworkInitialized();

	string bind_host = host;
	if (bind_host.size() >= 2 && bind_host.front() == '[' && bind_host.back() == ']') {
		bind_host = bind_host.substr(1, bind_host.size() - 2);
	}

	struct addrinfo hints {};
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_protocol = IPPROTO_TCP;
	hints.ai_flags = AI_PASSIVE;

	auto port_str = to_string(port);
	AddrInfoGuard guard;
	const char *node = (bind_host.empty() || bind_host == "0.0.0.0") ? nullptr : bind_host.c_str();
	if (!node) {
		hints.ai_family = AF_INET;
	}
	int rc = getaddrinfo(node, port_str.c_str(), &hints, &guard.res);
	if (rc != 0 || !guard.res) {
		throw InvalidInputException("Invalid listen address: %s", host);
	}

	for (auto p = guard.res; p != nullptr; p = p->ai_next) {
		auto s = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
		if (IsInvalidNative(s)) {
			continue;
		}
		int32_t opt = 1;
#ifdef _WIN32
		setsockopt(s, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char *>(&opt), sizeof(opt));
#else
		setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef FD_CLOEXEC
		fcntl(s, F_SETFD, FD_CLOEXEC);
#endif
#endif
		if (bind(s, p->ai_addr, static_cast<int>(p->ai_addrlen)) != 0 || listen(s, backlog) != 0) {
			CloseNative(s);
			continue;
		}
		sockaddr_storage addr {};
#ifdef _WIN32
		int addr_len = sizeof(addr);
#else
		socklen_t addr_len = sizeof(addr);
#endif
		if (getsockname(s, reinterpret_cast<sockaddr *>(&addr), &addr_len) != 0) {
			CloseNative(s);
			throw IOException("Graft server failed to query bound address for %s:%u", host, port);
		}
		if (addr.ss_family == AF_INET6) {
			out_bound_port = ntohs(reinterpret_cast<sockaddr_in6 *>(&addr)->sin6_port);
		} else {
			out_bound_port = ntohs(reinterpret_cast<sockaddr_in *>(&addr)->sin_port);
		}
		return static_cast<intptr_t>(s);
	}
	throw IOException("Graft server failed to bind/listen on %s:%u", host, port);
}

TcpSocket TcpSocket::Accept(intptr_t listen_fd) {
	while (true) {
		sockaddr_storage cli_addr {};
#ifdef _WIN32
		int cli_len = sizeof(cli_addr);
#else
		socklen_t cli_len = sizeof(cli_addr);
#endif
		auto cli = accept(ToNative(listen_fd), reinterpret_cast<sockaddr *>(&cli_addr), &cli_len);
		if (IsInvalidNative(cli)) {
			if (IsTransientAcceptError(LastSocketError())) {
				continue;
			}
			return TcpSocket();
		}
		ConfigureStreamSocket(cli);
		return TcpSocket(static_cast<intptr_t>(cli));
	}
}

void TcpSocket::SendAll(const void *data, idx_t len) {
	const auto *ptr = static_cast<const char *>(data);
	idx_t sent = 0;
	while (sent < len) {
		intptr_t cur = fd.load();
		if (cur == INVALID_FD) {
			throw IOException("TCP socket send failed (connection closed)");
		}
		auto chunk = static_cast<int>(MinValue<idx_t>(len - sent, 1 << 20));
#ifdef _WIN32
		int n = send(ToNative(cur), ptr + sent, chunk, SEND_FLAGS);
#else
		ssize_t n = send(ToNative(cur), ptr + sent, static_cast<size_t>(chunk), SEND_FLAGS);
#endif
		if (n < 0 && IsInterrupted(LastSocketError())) {
			continue;
		}
		if (n <= 0) {
			throw IOException("TCP socket send failed (connection closed)");
		}
		sent += static_cast<idx_t>(n);
	}
}

bool TcpSocket::TryRecvExact(void *data, idx_t len) {
	auto ptr = static_cast<char *>(data);
	idx_t received = 0;
	while (received < len) {
		intptr_t cur = fd.load();
		if (cur == INVALID_FD) {
			if (received == 0) {
				return false;
			}
			throw IOException("TCP socket recv failed (connection closed mid-message)");
		}
		auto chunk = static_cast<int>(MinValue<idx_t>(len - received, 1 << 20));
#ifdef _WIN32
		int n = recv(ToNative(cur), ptr + received, chunk, 0);
#else
		ssize_t n = recv(ToNative(cur), ptr + received, static_cast<size_t>(chunk), 0);
#endif
		if (n < 0 && IsInterrupted(LastSocketError())) {
			continue;
		}
		if (n <= 0) {
			if (received == 0) {
				return false;
			}
			throw IOException("TCP socket recv failed (connection closed mid-message)");
		}
		received += static_cast<idx_t>(n);
	}
	return true;
}

void TcpSocket::RecvExact(void *data, idx_t len) {
	if (!TryRecvExact(data, len)) {
		throw IOException("TCP socket recv failed (unexpected EOF)");
	}
}

} // namespace duckdb
