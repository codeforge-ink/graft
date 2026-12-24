#include "duckdb/branch/net/tcp_socket.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

#include <cerrno>
#include <csignal>
#include <cstring>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef SECURITY_WIN32
#define SECURITY_WIN32
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <security.h>
#include <schannel.h>
#include <wincrypt.h>
#include "duckdb/common/windows_undefs.hpp"
#ifndef SCH_USE_STRONG_CRYPTO
#define SCH_USE_STRONG_CRYPTO 0x00400000
#endif
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#ifdef GRAFT_HAS_OPENSSL
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#endif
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

void SendRawAll(const atomic<intptr_t> &fd, const void *data, idx_t len) {
	const auto *ptr = static_cast<const char *>(data);
	idx_t sent = 0;
	while (sent < len) {
		intptr_t cur = fd.load();
		if (cur == TcpSocket::INVALID_FD) {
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

#ifdef _WIN32
bool RecvRawSome(const atomic<intptr_t> &fd, const atomic<bool> *cancel_flag, vector<uint8_t> &out_buf) {
	uint8_t tmp[16384];
	while (true) {
		if (cancel_flag != nullptr) {
			while (cancel_flag->load()) {
				intptr_t cur_check = fd.load();
				if (cur_check == TcpSocket::INVALID_FD || TcpSocket::PollFdReadable(cur_check, 50)) {
					break;
				}
			}
			if (!cancel_flag->load()) {
				return false;
			}
		}
		intptr_t cur = fd.load();
		if (cur == TcpSocket::INVALID_FD) {
			return false;
		}
#ifdef _WIN32
		int n = recv(ToNative(cur), reinterpret_cast<char *>(tmp), sizeof(tmp), 0);
#else
		ssize_t n = recv(ToNative(cur), reinterpret_cast<char *>(tmp), sizeof(tmp), 0);
#endif
		if (n < 0 && IsInterrupted(LastSocketError())) {
			continue;
		}
		if (n <= 0) {
			return false;
		}
		out_buf.insert(out_buf.end(), tmp, tmp + n);
		return true;
	}
}
#endif

} // namespace

struct TlsContextState {
	bool handshake_done = false;
#ifdef _WIN32
	bool is_server = false;
	bool has_cred = false;
	bool has_ctxt = false;
	bool verify_peer = true;
	bool verify_hostname = true;
	string target_hostname;
	CredHandle cred_handle {};
	CtxtHandle ctxt_handle {};
	SecPkgContext_StreamSizes stream_sizes {};
	HCRYPTPROV h_prov = 0;
	HCRYPTKEY h_key = 0;
	string key_container_name;
	HCERTSTORE mem_store = nullptr;
	PCCERT_CONTEXT server_cert = nullptr;
	vector<uint8_t> enc_in_buf;
	vector<uint8_t> dec_in_buf;
	idx_t dec_in_pos = 0;

	~TlsContextState() {
		if (has_ctxt) {
			DeleteSecurityContext(&ctxt_handle);
			has_ctxt = false;
		}
		if (has_cred) {
			FreeCredentialsHandle(&cred_handle);
			has_cred = false;
		}
		if (server_cert) {
			CertFreeCertificateContext(server_cert);
			server_cert = nullptr;
		}
		if (mem_store) {
			CertCloseStore(mem_store, 0);
			mem_store = nullptr;
		}
		if (h_key) {
			CryptDestroyKey(h_key);
			h_key = 0;
		}
		if (h_prov) {
			CryptReleaseContext(h_prov, 0);
			h_prov = 0;
		}
		if (!key_container_name.empty()) {
			HCRYPTPROV del_prov = 0;
			CryptAcquireContextA(&del_prov, key_container_name.c_str(), MS_ENH_RSA_AES_PROV_A, PROV_RSA_AES,
			                     CRYPT_DELETEKEYSET | CRYPT_SILENT);
			key_container_name.clear();
		}
	}
#elif defined(GRAFT_HAS_OPENSSL)
	SSL_CTX *ctx = nullptr;
	SSL *ssl = nullptr;

	~TlsContextState() {
		if (ssl) {
			SSL_free(ssl);
			ssl = nullptr;
		}
		if (ctx) {
			SSL_CTX_free(ctx);
			ctx = nullptr;
		}
	}
#endif
};

void TlsContextDeleter::operator()(TlsContextState *ptr) const {
	delete ptr;
}

namespace {

#ifdef _WIN32
void CreateEphemeralSChannelCert(TlsContextState &st, const string &common_name) {
	static atomic<uint64_t> container_counter {0};
	uint64_t seq = container_counter.fetch_add(1, std::memory_order_relaxed);
	string container_name = StringUtil::Format("graft_tls_%lu_%llu", GetCurrentProcessId(), seq);

	if (!CryptAcquireContextA(&st.h_prov, container_name.c_str(), MS_ENH_RSA_AES_PROV_A, PROV_RSA_AES,
	                          CRYPT_NEWKEYSET | CRYPT_SILENT)) {
		if (GetLastError() == static_cast<DWORD>(NTE_EXISTS)) {
			HCRYPTPROV del_prov = 0;
			CryptAcquireContextA(&del_prov, container_name.c_str(), MS_ENH_RSA_AES_PROV_A, PROV_RSA_AES,
			                     CRYPT_DELETEKEYSET | CRYPT_SILENT);
			if (!CryptAcquireContextA(&st.h_prov, container_name.c_str(), MS_ENH_RSA_AES_PROV_A, PROV_RSA_AES,
			                          CRYPT_NEWKEYSET | CRYPT_SILENT)) {
				throw IOException("CryptAcquireContextA failed (error %lu)", GetLastError());
			}
		} else {
			throw IOException("CryptAcquireContextA failed (error %lu)", GetLastError());
		}
	}
	st.key_container_name = container_name;

	if (!CryptGenKey(st.h_prov, AT_KEYEXCHANGE, (2048U << 16) | CRYPT_EXPORTABLE, &st.h_key)) {
		throw IOException("CryptGenKey failed (error %lu)", GetLastError());
	}

	string cn = common_name.empty() ? "localhost" : common_name;
	string x500 = "CN=" + cn;
	DWORD cb_name = 0;
	if (!CertStrToNameA(X509_ASN_ENCODING, x500.c_str(), CERT_X500_NAME_STR, nullptr, nullptr, &cb_name, nullptr)) {
		throw IOException("CertStrToNameA sizing failed (error %lu)", GetLastError());
	}
	vector<BYTE> name_blob(cb_name);
	if (!CertStrToNameA(X509_ASN_ENCODING, x500.c_str(), CERT_X500_NAME_STR, nullptr, name_blob.data(), &cb_name,
	                    nullptr)) {
		throw IOException("CertStrToNameA failed (error %lu)", GetLastError());
	}

	CERT_NAME_BLOB subject_blob {};
	subject_blob.cbData = cb_name;
	subject_blob.pbData = name_blob.data();

	std::wstring wcontainer(container_name.begin(), container_name.end());
	wchar_t wprov[] = MS_ENH_RSA_AES_PROV_W;
	CRYPT_KEY_PROV_INFO key_prov_info {};
	key_prov_info.pwszContainerName = &wcontainer[0];
	key_prov_info.pwszProvName = wprov;
	key_prov_info.dwProvType = PROV_RSA_AES;
	key_prov_info.dwFlags = CRYPT_SILENT;
	key_prov_info.dwKeySpec = AT_KEYEXCHANGE;

	char sig_oid[] = szOID_RSA_SHA256RSA;
	CRYPT_ALGORITHM_IDENTIFIER sig_alg {};
	sig_alg.pszObjId = sig_oid;

	SYSTEMTIME end_st {};
	GetSystemTime(&end_st);
	end_st.wYear += 1;

	PCCERT_CONTEXT raw_cert =
	    CertCreateSelfSignCertificate(st.h_prov, &subject_blob, 0, &key_prov_info, &sig_alg, nullptr, &end_st, nullptr);
	if (!raw_cert) {
		throw IOException("CertCreateSelfSignCertificate failed (error %lu)", GetLastError());
	}

	st.mem_store = CertOpenStore(CERT_STORE_PROV_MEMORY, 0, 0, CERT_STORE_CREATE_NEW_FLAG, nullptr);
	if (!st.mem_store) {
		CertFreeCertificateContext(raw_cert);
		throw IOException("CertOpenStore(MEMORY) failed (error %lu)", GetLastError());
	}
	if (!CertAddCertificateContextToStore(st.mem_store, raw_cert, CERT_STORE_ADD_REPLACE_EXISTING, &st.server_cert)) {
		CertFreeCertificateContext(raw_cert);
		throw IOException("CertAddCertificateContextToStore failed (error %lu)", GetLastError());
	}
	CertFreeCertificateContext(raw_cert);
}

void SChannelRunHandshake(TlsContextState &st, const atomic<intptr_t> &fd, const atomic<bool> *cancel_flag) {
	if (!st.is_server) {
		DWORD isc_flags = ISC_REQ_SEQUENCE_DETECT | ISC_REQ_REPLAY_DETECT | ISC_REQ_CONFIDENTIALITY |
		                  ISC_RET_EXTENDED_ERROR | ISC_REQ_ALLOCATE_MEMORY | ISC_REQ_STREAM;
		if (!st.verify_peer) {
			isc_flags |= ISC_REQ_MANUAL_CRED_VALIDATION;
		}
		string target_mut = (st.verify_peer && st.verify_hostname) ? st.target_hostname : string();
		SEC_CHAR *target_ptr = target_mut.empty() ? nullptr : &target_mut[0];
		DWORD out_attrs = 0;

		if (!st.has_ctxt) {
			SecBuffer out_buf {0, SECBUFFER_TOKEN, nullptr};
			SecBufferDesc out_desc {SECBUFFER_VERSION, 1, &out_buf};
			SECURITY_STATUS ss =
			    InitializeSecurityContextA(&st.cred_handle, nullptr, target_ptr, isc_flags, 0, SECURITY_NATIVE_DREP,
			                               nullptr, 0, &st.ctxt_handle, &out_desc, &out_attrs, nullptr);
			if (ss == SEC_E_OK || ss == SEC_I_CONTINUE_NEEDED) {
				st.has_ctxt = true;
			}
			if (out_buf.cbBuffer > 0 && out_buf.pvBuffer != nullptr) {
				try {
					SendRawAll(fd, out_buf.pvBuffer, out_buf.cbBuffer);
				} catch (...) {
					FreeContextBuffer(out_buf.pvBuffer);
					throw;
				}
				FreeContextBuffer(out_buf.pvBuffer);
			}
			if (ss == SEC_E_OK) {
				QueryContextAttributesA(&st.ctxt_handle, SECPKG_ATTR_STREAM_SIZES, &st.stream_sizes);
				st.handshake_done = true;
				return;
			}
			if (ss != SEC_I_CONTINUE_NEEDED) {
				throw IOException("TLS client handshake init failed (SChannel status 0x%08x)",
				                  static_cast<uint32_t>(ss));
			}
		}

		while (true) {
			if (st.enc_in_buf.empty()) {
				if (!RecvRawSome(fd, cancel_flag, st.enc_in_buf)) {
					throw IOException("TLS client handshake failed: unexpected EOF");
				}
			}
			SecBuffer in_bufs[2] = {
			    {static_cast<unsigned long>(st.enc_in_buf.size()), SECBUFFER_TOKEN, st.enc_in_buf.data()},
			    {0, SECBUFFER_EMPTY, nullptr}};
			SecBufferDesc in_desc {SECBUFFER_VERSION, 2, in_bufs};
			SecBuffer out_buf {0, SECBUFFER_TOKEN, nullptr};
			SecBufferDesc out_desc {SECBUFFER_VERSION, 1, &out_buf};

			SECURITY_STATUS ss =
			    InitializeSecurityContextA(&st.cred_handle, &st.ctxt_handle, target_ptr, isc_flags, 0,
			                               SECURITY_NATIVE_DREP, &in_desc, 0, nullptr, &out_desc, &out_attrs, nullptr);
			if (out_buf.cbBuffer > 0 && out_buf.pvBuffer != nullptr) {
				try {
					SendRawAll(fd, out_buf.pvBuffer, out_buf.cbBuffer);
				} catch (...) {
					FreeContextBuffer(out_buf.pvBuffer);
					throw;
				}
				FreeContextBuffer(out_buf.pvBuffer);
			}
			if (ss == SEC_E_INCOMPLETE_MESSAGE) {
				if (!RecvRawSome(fd, cancel_flag, st.enc_in_buf)) {
					throw IOException("TLS client handshake failed: unexpected EOF");
				}
				continue;
			}
			if (ss == SEC_E_OK || ss == SEC_I_CONTINUE_NEEDED || ss == SEC_I_INCOMPLETE_CREDENTIALS) {
				if (in_bufs[1].BufferType == SECBUFFER_EXTRA && in_bufs[1].cbBuffer > 0) {
					idx_t extra = in_bufs[1].cbBuffer;
					memmove(st.enc_in_buf.data(), st.enc_in_buf.data() + (st.enc_in_buf.size() - extra), extra);
					st.enc_in_buf.resize(extra);
				} else {
					st.enc_in_buf.clear();
				}
				if (ss == SEC_E_OK) {
					SECURITY_STATUS qs =
					    QueryContextAttributesA(&st.ctxt_handle, SECPKG_ATTR_STREAM_SIZES, &st.stream_sizes);
					if (qs != SEC_E_OK) {
						throw IOException("QueryContextAttributesA(STREAM_SIZES) failed (0x%08x)",
						                  static_cast<uint32_t>(qs));
					}
					st.handshake_done = true;
					return;
				}
				continue;
			}
			throw IOException("TLS client handshake failed (SChannel status 0x%08x)", static_cast<uint32_t>(ss));
		}
	} else {
		DWORD asc_flags = ASC_REQ_SEQUENCE_DETECT | ASC_REQ_REPLAY_DETECT | ASC_REQ_CONFIDENTIALITY |
		                  ASC_RET_EXTENDED_ERROR | ASC_REQ_ALLOCATE_MEMORY | ASC_REQ_STREAM;
		DWORD out_attrs = 0;

		while (true) {
			if (st.enc_in_buf.empty()) {
				if (!RecvRawSome(fd, cancel_flag, st.enc_in_buf)) {
					throw IOException("TLS server handshake failed: unexpected EOF");
				}
			}
			SecBuffer in_bufs[2] = {
			    {static_cast<unsigned long>(st.enc_in_buf.size()), SECBUFFER_TOKEN, st.enc_in_buf.data()},
			    {0, SECBUFFER_EMPTY, nullptr}};
			SecBufferDesc in_desc {SECBUFFER_VERSION, 2, in_bufs};
			SecBuffer out_buf {0, SECBUFFER_TOKEN, nullptr};
			SecBufferDesc out_desc {SECBUFFER_VERSION, 1, &out_buf};

			SECURITY_STATUS ss = AcceptSecurityContext(
			    &st.cred_handle, st.has_ctxt ? &st.ctxt_handle : nullptr, &in_desc, asc_flags, SECURITY_NATIVE_DREP,
			    st.has_ctxt ? nullptr : &st.ctxt_handle, &out_desc, &out_attrs, nullptr);
			if (ss == SEC_E_OK || ss == SEC_I_CONTINUE_NEEDED) {
				st.has_ctxt = true;
			}
			if (out_buf.cbBuffer > 0 && out_buf.pvBuffer != nullptr) {
				try {
					SendRawAll(fd, out_buf.pvBuffer, out_buf.cbBuffer);
				} catch (...) {
					FreeContextBuffer(out_buf.pvBuffer);
					throw;
				}
				FreeContextBuffer(out_buf.pvBuffer);
			}
			if (ss == SEC_E_INCOMPLETE_MESSAGE) {
				if (!RecvRawSome(fd, cancel_flag, st.enc_in_buf)) {
					throw IOException("TLS server handshake failed: unexpected EOF");
				}
				continue;
			}
			if (ss == SEC_E_OK || ss == SEC_I_CONTINUE_NEEDED) {
				if (in_bufs[1].BufferType == SECBUFFER_EXTRA && in_bufs[1].cbBuffer > 0) {
					idx_t extra = in_bufs[1].cbBuffer;
					memmove(st.enc_in_buf.data(), st.enc_in_buf.data() + (st.enc_in_buf.size() - extra), extra);
					st.enc_in_buf.resize(extra);
				} else {
					st.enc_in_buf.clear();
				}
				if (ss == SEC_E_OK) {
					SECURITY_STATUS qs =
					    QueryContextAttributesA(&st.ctxt_handle, SECPKG_ATTR_STREAM_SIZES, &st.stream_sizes);
					if (qs != SEC_E_OK) {
						throw IOException("QueryContextAttributesA(STREAM_SIZES) failed (0x%08x)",
						                  static_cast<uint32_t>(qs));
					}
					st.handshake_done = true;
					return;
				}
				continue;
			}
			throw IOException("TLS server handshake failed (SChannel status 0x%08x)", static_cast<uint32_t>(ss));
		}
	}
}

void SChannelSendCloseNotify(TlsContextState &st, const atomic<intptr_t> &fd) {
	if (!st.handshake_done || !st.has_ctxt || fd.load() == TcpSocket::INVALID_FD) {
		return;
	}
	DWORD type = SCHANNEL_SHUTDOWN;
	SecBuffer in_buf {sizeof(type), SECBUFFER_TOKEN, &type};
	SecBufferDesc in_desc {SECBUFFER_VERSION, 1, &in_buf};
	if (FAILED(ApplyControlToken(&st.ctxt_handle, &in_desc))) {
		return;
	}
	SecBuffer out_buf {0, SECBUFFER_TOKEN, nullptr};
	SecBufferDesc out_desc {SECBUFFER_VERSION, 1, &out_buf};
	DWORD out_attrs = 0;
	SECURITY_STATUS ss;
	if (st.is_server) {
		DWORD asc_flags = ASC_REQ_SEQUENCE_DETECT | ASC_REQ_REPLAY_DETECT | ASC_REQ_CONFIDENTIALITY |
		                  ASC_REQ_ALLOCATE_MEMORY | ASC_REQ_STREAM;
		ss = AcceptSecurityContext(&st.cred_handle, &st.ctxt_handle, nullptr, asc_flags, SECURITY_NATIVE_DREP, nullptr,
		                           &out_desc, &out_attrs, nullptr);
	} else {
		DWORD isc_flags = ISC_REQ_SEQUENCE_DETECT | ISC_REQ_REPLAY_DETECT | ISC_REQ_CONFIDENTIALITY |
		                  ISC_REQ_ALLOCATE_MEMORY | ISC_REQ_STREAM;
		ss = InitializeSecurityContextA(&st.cred_handle, &st.ctxt_handle, nullptr, isc_flags, 0, SECURITY_NATIVE_DREP,
		                                nullptr, 0, nullptr, &out_desc, &out_attrs, nullptr);
	}
	if ((ss == SEC_E_OK || ss == SEC_I_CONTEXT_EXPIRED) && out_buf.cbBuffer > 0 && out_buf.pvBuffer != nullptr) {
		try {
			SendRawAll(fd, out_buf.pvBuffer, out_buf.cbBuffer);
		} catch (...) {
		}
		FreeContextBuffer(out_buf.pvBuffer);
	}
}
#elif defined(GRAFT_HAS_OPENSSL)
string FormatOpenSslError(const char *prefix) {
	unsigned long err = ERR_get_error();
	if (err == 0) {
		return string(prefix);
	}
	char buf[256];
	ERR_error_string_n(err, buf, sizeof(buf));
	return StringUtil::Format("%s: %s", prefix, buf);
}

bool IsIpAddressLiteral(const string &host) {
	struct in_addr ipv4 {};
	struct in6_addr ipv6 {};
	return inet_pton(AF_INET, host.c_str(), &ipv4) == 1 || inet_pton(AF_INET6, host.c_str(), &ipv6) == 1;
}

void ConfigureEphemeralOpenSslCert(SSL_CTX *ctx, const string &common_name) {
	EVP_PKEY_CTX *pctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr);
	if (!pctx) {
		throw IOException(FormatOpenSslError("EVP_PKEY_CTX_new_id failed"));
	}
	EVP_PKEY *pkey = nullptr;
	if (EVP_PKEY_keygen_init(pctx) <= 0 || EVP_PKEY_CTX_set_rsa_keygen_bits(pctx, 2048) <= 0 ||
	    EVP_PKEY_keygen(pctx, &pkey) <= 0) {
		EVP_PKEY_CTX_free(pctx);
		throw IOException(FormatOpenSslError("OpenSSL RSA keygen failed"));
	}
	EVP_PKEY_CTX_free(pctx);

	X509 *x509 = X509_new();
	if (!x509) {
		EVP_PKEY_free(pkey);
		throw IOException(FormatOpenSslError("X509_new failed"));
	}
	X509_set_version(x509, 2);
	ASN1_INTEGER_set(X509_get_serialNumber(x509), 1);
	X509_gmtime_adj(X509_getm_notBefore(x509), 0);
	X509_gmtime_adj(X509_getm_notAfter(x509), 86400L * 365L);
	X509_set_pubkey(x509, pkey);

	string cn = common_name.empty() ? "localhost" : common_name;
	X509_NAME *name = X509_get_subject_name(x509);
	X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>(cn.c_str()), -1, -1,
	                           0);
	X509_set_issuer_name(x509, name);

	if (X509_sign(x509, pkey, EVP_sha256()) == 0) {
		X509_free(x509);
		EVP_PKEY_free(pkey);
		throw IOException(FormatOpenSslError("X509_sign failed"));
	}

	if (SSL_CTX_use_certificate(ctx, x509) != 1 || SSL_CTX_use_PrivateKey(ctx, pkey) != 1) {
		X509_free(x509);
		EVP_PKEY_free(pkey);
		throw IOException(FormatOpenSslError("SSL_CTX_use_certificate/PrivateKey failed"));
	}
	X509_free(x509);
	EVP_PKEY_free(pkey);
}
#endif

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
#else
	static bool initialized = []() {
		std::signal(SIGPIPE, SIG_IGN);
		return true;
	}();
	(void)initialized;
#endif
}

TcpSocket::TcpSocket() : fd(INVALID_FD) {
}

TcpSocket::TcpSocket(intptr_t native_fd) : fd(native_fd) {
}

TcpSocket::TcpSocket(TcpSocket &&other) noexcept
    : fd(other.fd.exchange(INVALID_FD)), cancel_flag(other.cancel_flag), tls(std::move(other.tls)) {
	other.cancel_flag = nullptr;
}

TcpSocket &TcpSocket::operator=(TcpSocket &&other) noexcept {
	if (this != &other) {
		Close();
		fd.store(other.fd.exchange(INVALID_FD));
		cancel_flag = other.cancel_flag;
		tls = std::move(other.tls);
		other.cancel_flag = nullptr;
	}
	return *this;
}

TcpSocket::~TcpSocket() {
	Close();
}

void TcpSocket::SetCancelFlag(const atomic<bool> *flag) {
	cancel_flag = flag;
}

bool TcpSocket::IsTlsActive() const {
	return tls != nullptr && tls->handshake_done;
}

void TcpSocket::StartTls(const string &hostname, bool verify_peer, bool verify_hostname) {
	intptr_t cur = fd.load();
	if (cur == INVALID_FD) {
		throw IOException("Cannot start TLS on invalid TCP socket");
	}
	if (tls) {
		throw IOException("TLS is already active on this TCP socket");
	}
#ifdef _WIN32
	auto st = unique_ptr<TlsContextState, TlsContextDeleter>(new TlsContextState());
	st->is_server = false;
	st->verify_peer = verify_peer;
	st->verify_hostname = verify_hostname;
	st->target_hostname = hostname;

	SCHANNEL_CRED cred {};
	cred.dwVersion = SCHANNEL_CRED_VERSION;
	cred.dwFlags = SCH_USE_STRONG_CRYPTO | SCH_CRED_NO_DEFAULT_CREDS;
	if (!verify_peer) {
		cred.dwFlags |=
		    SCH_CRED_MANUAL_CRED_VALIDATION | SCH_CRED_IGNORE_NO_REVOCATION_CHECK | SCH_CRED_IGNORE_REVOCATION_OFFLINE;
	} else {
		cred.dwFlags |= SCH_CRED_AUTO_CRED_VALIDATION;
	}

	char pkg_name[] = UNISP_NAME_A;
	SECURITY_STATUS ss = AcquireCredentialsHandleA(nullptr, pkg_name, SECPKG_CRED_OUTBOUND, nullptr, &cred, nullptr,
	                                               nullptr, &st->cred_handle, nullptr);
	if (ss != SEC_E_OK) {
		throw IOException("AcquireCredentialsHandleA (TLS client) failed (0x%08x)", static_cast<uint32_t>(ss));
	}
	st->has_cred = true;
	SChannelRunHandshake(*st, fd, cancel_flag);
	tls = std::move(st);
#elif defined(GRAFT_HAS_OPENSSL)
	auto st = unique_ptr<TlsContextState, TlsContextDeleter>(new TlsContextState());
	st->ctx = SSL_CTX_new(TLS_client_method());
	if (!st->ctx) {
		throw IOException(FormatOpenSslError("SSL_CTX_new (client) failed"));
	}
	SSL_CTX_set_min_proto_version(st->ctx, TLS1_2_VERSION);
	if (verify_peer) {
		SSL_CTX_set_default_verify_paths(st->ctx);
		SSL_CTX_set_verify(st->ctx, SSL_VERIFY_PEER, nullptr);
	} else {
		SSL_CTX_set_verify(st->ctx, SSL_VERIFY_NONE, nullptr);
	}
	st->ssl = SSL_new(st->ctx);
	if (!st->ssl) {
		throw IOException(FormatOpenSslError("SSL_new (client) failed"));
	}
	if (!hostname.empty()) {
		SSL_set_tlsext_host_name(st->ssl, hostname.c_str());
		if (verify_peer && verify_hostname) {
			if (IsIpAddressLiteral(hostname)) {
				X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(st->ssl), hostname.c_str());
			} else {
				SSL_set1_host(st->ssl, hostname.c_str());
			}
		}
	}
	SSL_set_fd(st->ssl, static_cast<int>(cur));
	if (SSL_connect(st->ssl) != 1) {
		throw IOException(FormatOpenSslError("TLS handshake (SSL_connect) failed"));
	}
	st->handshake_done = true;
	tls = std::move(st);
#else
	(void)hostname;
	(void)verify_peer;
	(void)verify_hostname;
	throw NotImplementedException("TLS client transport requires OpenSSL on POSIX platforms");
#endif
}

void TcpSocket::AcceptTls(const TlsServerConfig &config) {
	intptr_t cur = fd.load();
	if (cur == INVALID_FD) {
		throw IOException("Cannot accept TLS on invalid TCP socket");
	}
	if (tls) {
		throw IOException("TLS is already active on this TCP socket");
	}
#ifdef _WIN32
	if (!config.cert_pem.empty() || !config.cert_file.empty()) {
		throw NotImplementedException("PEM certificate loading is not implemented for Windows SChannel; use "
		                              "ephemeral self-signed mode");
	}
	if (!config.generate_ephemeral_self_signed) {
		throw InvalidInputException("TLS server requires either a certificate or generate_ephemeral_self_signed=true");
	}
	auto st = unique_ptr<TlsContextState, TlsContextDeleter>(new TlsContextState());
	st->is_server = true;
	CreateEphemeralSChannelCert(*st, config.common_name);

	SCHANNEL_CRED cred {};
	cred.dwVersion = SCHANNEL_CRED_VERSION;
	cred.dwFlags = SCH_USE_STRONG_CRYPTO;
	cred.cCreds = 1;
	cred.paCred = &st->server_cert;

	char pkg_name[] = UNISP_NAME_A;
	SECURITY_STATUS ss = AcquireCredentialsHandleA(nullptr, pkg_name, SECPKG_CRED_INBOUND, nullptr, &cred, nullptr,
	                                               nullptr, &st->cred_handle, nullptr);
	if (ss != SEC_E_OK) {
		throw IOException("AcquireCredentialsHandleA (TLS server) failed (0x%08x)", static_cast<uint32_t>(ss));
	}
	st->has_cred = true;
	SChannelRunHandshake(*st, fd, cancel_flag);
	tls = std::move(st);
#elif defined(GRAFT_HAS_OPENSSL)
	auto st = unique_ptr<TlsContextState, TlsContextDeleter>(new TlsContextState());
	st->ctx = SSL_CTX_new(TLS_server_method());
	if (!st->ctx) {
		throw IOException(FormatOpenSslError("SSL_CTX_new (server) failed"));
	}
	SSL_CTX_set_min_proto_version(st->ctx, TLS1_2_VERSION);
	if (!config.cert_file.empty() && !config.key_file.empty()) {
		if (SSL_CTX_use_certificate_chain_file(st->ctx, config.cert_file.c_str()) != 1 ||
		    SSL_CTX_use_PrivateKey_file(st->ctx, config.key_file.c_str(), SSL_FILETYPE_PEM) != 1) {
			throw IOException(FormatOpenSslError("Failed to load TLS server certificate/key files"));
		}
	} else if (!config.cert_pem.empty() && !config.key_pem.empty()) {
		BIO *cbio = BIO_new_mem_buf(config.cert_pem.data(), static_cast<int>(config.cert_pem.size()));
		X509 *cert = cbio ? PEM_read_bio_X509(cbio, nullptr, nullptr, nullptr) : nullptr;
		BIO_free(cbio);
		BIO *kbio = BIO_new_mem_buf(config.key_pem.data(), static_cast<int>(config.key_pem.size()));
		EVP_PKEY *pkey = kbio ? PEM_read_bio_PrivateKey(kbio, nullptr, nullptr, nullptr) : nullptr;
		BIO_free(kbio);
		if (!cert || !pkey || SSL_CTX_use_certificate(st->ctx, cert) != 1 ||
		    SSL_CTX_use_PrivateKey(st->ctx, pkey) != 1) {
			if (cert) {
				X509_free(cert);
			}
			if (pkey) {
				EVP_PKEY_free(pkey);
			}
			throw IOException(FormatOpenSslError("Failed to parse PEM TLS server certificate/key"));
		}
		X509_free(cert);
		EVP_PKEY_free(pkey);
	} else if (config.generate_ephemeral_self_signed) {
		ConfigureEphemeralOpenSslCert(st->ctx, config.common_name);
	} else {
		throw InvalidInputException("TLS server requires either a certificate or generate_ephemeral_self_signed=true");
	}
	st->ssl = SSL_new(st->ctx);
	if (!st->ssl) {
		throw IOException(FormatOpenSslError("SSL_new (server) failed"));
	}
	SSL_set_fd(st->ssl, static_cast<int>(cur));
	if (SSL_accept(st->ssl) != 1) {
		throw IOException(FormatOpenSslError("TLS server handshake (SSL_accept) failed"));
	}
	st->handshake_done = true;
	tls = std::move(st);
#else
	(void)config;
	throw NotImplementedException("TLS server transport requires OpenSSL on POSIX platforms");
#endif
}

bool TcpSocket::IsValid() const {
	return fd.load() != INVALID_FD;
}

bool TcpSocket::PollFdReadable(intptr_t target_fd, int32_t timeout_ms) {
	if (target_fd == INVALID_FD) {
		return true;
	}
#ifdef _WIN32
	WSAPOLLFD pfd {};
	pfd.fd = ToNative(target_fd);
	pfd.events = POLLRDNORM;
	int rc = WSAPoll(&pfd, 1, timeout_ms);
	if (rc < 0) {
		return true;
	}
	if (rc == 0) {
		return false;
	}
	return (pfd.revents & (POLLERR | POLLHUP | POLLNVAL | POLLRDNORM)) != 0;
#else
	struct pollfd pfd {};
	pfd.fd = ToNative(target_fd);
	pfd.events = POLLIN;
	int rc;
	do {
		rc = poll(&pfd, 1, timeout_ms);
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

bool TcpSocket::IsIdleReadableOrClosed() const {
	intptr_t cur = fd.load();
	if (cur == INVALID_FD) {
		return true;
	}
#ifdef _WIN32
	if (tls && (tls->dec_in_pos < tls->dec_in_buf.size() || !tls->enc_in_buf.empty())) {
		return true;
	}
#elif defined(GRAFT_HAS_OPENSSL)
	if (tls && tls->ssl && SSL_pending(tls->ssl) > 0) {
		return true;
	}
#endif
	return PollFdReadable(cur, 0);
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
	if (tls) {
#ifdef _WIN32
		SChannelSendCloseNotify(*tls, fd);
#elif defined(GRAFT_HAS_OPENSSL)
		if (tls->handshake_done && tls->ssl && fd.load() != INVALID_FD) {
			SSL_shutdown(tls->ssl);
		}
#endif
	}
	intptr_t cur = fd.exchange(INVALID_FD);
	tls.reset();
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

	auto port_str = std::to_string(port);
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
#ifdef _WIN32
			conn_rc = connect(s, p->ai_addr, static_cast<int>(p->ai_addrlen));
#else
			conn_rc = connect(s, p->ai_addr, static_cast<socklen_t>(p->ai_addrlen));
#endif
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

	auto port_str = std::to_string(port);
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
#ifdef _WIN32
		int bind_rc = bind(s, p->ai_addr, static_cast<int>(p->ai_addrlen));
#else
		int bind_rc = bind(s, p->ai_addr, static_cast<socklen_t>(p->ai_addrlen));
#endif
		if (bind_rc != 0 || listen(s, backlog) != 0) {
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

TcpSocket TcpSocket::Accept(intptr_t listen_fd, const atomic<bool> &running, int32_t poll_ms) {
	while (running.load() && listen_fd != INVALID_FD) {
		if (!PollFdReadable(listen_fd, poll_ms)) {
			continue;
		}
		if (!running.load()) {
			return TcpSocket();
		}
		sockaddr_storage cli_addr {};
#ifdef _WIN32
		int cli_len = sizeof(cli_addr);
#else
		socklen_t cli_len = sizeof(cli_addr);
#endif
		auto cli = accept(ToNative(listen_fd), reinterpret_cast<sockaddr *>(&cli_addr), &cli_len);
		if (IsInvalidNative(cli)) {
			if (running.load() && IsTransientAcceptError(LastSocketError())) {
				continue;
			}
			return TcpSocket();
		}
		ConfigureStreamSocket(cli);
		return TcpSocket(static_cast<intptr_t>(cli));
	}
	return TcpSocket();
}

TcpSocket TcpSocket::Accept(intptr_t listen_fd) {
	static const atomic<bool> always_running {true};
	return Accept(listen_fd, always_running, 50);
}

void TcpSocket::SendAll(const void *data, idx_t len) {
	if (len == 0) {
		return;
	}
	if (!tls || !tls->handshake_done) {
		SendRawAll(fd, data, len);
		return;
	}
#ifdef _WIN32
	const auto *ptr = static_cast<const uint8_t *>(data);
	idx_t sent = 0;
	idx_t max_msg = tls->stream_sizes.cbMaximumMessage > 0 ? tls->stream_sizes.cbMaximumMessage : 16384;
	vector<uint8_t> pkt(tls->stream_sizes.cbHeader + max_msg + tls->stream_sizes.cbTrailer);
	while (sent < len) {
		idx_t chunk = MinValue<idx_t>(len - sent, max_msg);
		memcpy(pkt.data() + tls->stream_sizes.cbHeader, ptr + sent, chunk);
		SecBuffer bufs[4] = {
		    {tls->stream_sizes.cbHeader, SECBUFFER_STREAM_HEADER, pkt.data()},
		    {static_cast<unsigned long>(chunk), SECBUFFER_DATA, pkt.data() + tls->stream_sizes.cbHeader},
		    {tls->stream_sizes.cbTrailer, SECBUFFER_STREAM_TRAILER, pkt.data() + tls->stream_sizes.cbHeader + chunk},
		    {0, SECBUFFER_EMPTY, nullptr}};
		SecBufferDesc desc {SECBUFFER_VERSION, 4, bufs};
		SECURITY_STATUS ss = EncryptMessage(&tls->ctxt_handle, 0, &desc, 0);
		if (ss != SEC_E_OK) {
			throw IOException("TLS EncryptMessage failed (0x%08x)", static_cast<uint32_t>(ss));
		}
		idx_t total_len = bufs[0].cbBuffer + bufs[1].cbBuffer + bufs[2].cbBuffer;
		SendRawAll(fd, pkt.data(), total_len);
		sent += chunk;
	}
#elif defined(GRAFT_HAS_OPENSSL)
	const auto *ptr = static_cast<const char *>(data);
	idx_t sent = 0;
	while (sent < len) {
		if (fd.load() == INVALID_FD) {
			throw IOException("TLS socket send failed (connection closed)");
		}
		int chunk = static_cast<int>(MinValue<idx_t>(len - sent, 1 << 20));
		int n = SSL_write(tls->ssl, ptr + sent, chunk);
		if (n > 0) {
			sent += static_cast<idx_t>(n);
			continue;
		}
		int err = SSL_get_error(tls->ssl, n);
		if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ || (err == SSL_ERROR_SYSCALL && errno == EINTR)) {
			continue;
		}
		throw IOException(FormatOpenSslError("TLS socket send (SSL_write) failed"));
	}
#endif
}

bool TcpSocket::TryRecvExact(void *data, idx_t len) {
	if (len == 0) {
		return true;
	}
	auto ptr = static_cast<char *>(data);
	idx_t received = 0;

	if (tls && tls->handshake_done) {
#ifdef _WIN32
		while (received < len) {
			if (tls->dec_in_pos < tls->dec_in_buf.size()) {
				idx_t avail = tls->dec_in_buf.size() - tls->dec_in_pos;
				idx_t take = MinValue<idx_t>(avail, len - received);
				memcpy(ptr + received, tls->dec_in_buf.data() + tls->dec_in_pos, take);
				tls->dec_in_pos += take;
				received += take;
				if (tls->dec_in_pos == tls->dec_in_buf.size()) {
					tls->dec_in_buf.clear();
					tls->dec_in_pos = 0;
				}
				continue;
			}
			if (tls->enc_in_buf.empty()) {
				if (!RecvRawSome(fd, cancel_flag, tls->enc_in_buf)) {
					if (received == 0) {
						return false;
					}
					throw IOException("TLS socket recv failed (connection closed mid-message)");
				}
			}
			SecBuffer bufs[4] = {
			    {static_cast<unsigned long>(tls->enc_in_buf.size()), SECBUFFER_DATA, tls->enc_in_buf.data()},
			    {0, SECBUFFER_EMPTY, nullptr},
			    {0, SECBUFFER_EMPTY, nullptr},
			    {0, SECBUFFER_EMPTY, nullptr}};
			SecBufferDesc desc {SECBUFFER_VERSION, 4, bufs};
			SECURITY_STATUS ss = DecryptMessage(&tls->ctxt_handle, &desc, 0, nullptr);
			if (ss == SEC_E_INCOMPLETE_MESSAGE) {
				if (!RecvRawSome(fd, cancel_flag, tls->enc_in_buf)) {
					if (received == 0 && tls->enc_in_buf.empty()) {
						return false;
					}
					throw IOException("TLS socket recv failed (incomplete TLS record at EOF)");
				}
				continue;
			}
			if (ss == SEC_I_CONTEXT_EXPIRED) {
				tls->enc_in_buf.clear();
				if (received == 0) {
					return false;
				}
				throw IOException("TLS socket recv failed (peer closed connection mid-message)");
			}
			if (ss != SEC_E_OK && ss != SEC_I_RENEGOTIATE) {
				throw IOException("TLS DecryptMessage failed (0x%08x)", static_cast<uint32_t>(ss));
			}

			const uint8_t *plain_ptr = nullptr;
			idx_t plain_len = 0;
			const uint8_t *extra_ptr = nullptr;
			idx_t extra_len = 0;
			for (idx_t i = 0; i < 4; i++) {
				if (bufs[i].BufferType == SECBUFFER_DATA && bufs[i].cbBuffer > 0) {
					plain_ptr = static_cast<const uint8_t *>(bufs[i].pvBuffer);
					plain_len = bufs[i].cbBuffer;
				} else if (bufs[i].BufferType == SECBUFFER_EXTRA && bufs[i].cbBuffer > 0) {
					extra_ptr = static_cast<const uint8_t *>(bufs[i].pvBuffer);
					extra_len = bufs[i].cbBuffer;
				}
			}
			if (plain_len > 0 && plain_ptr != nullptr) {
				idx_t take = MinValue<idx_t>(plain_len, len - received);
				memcpy(ptr + received, plain_ptr, take);
				received += take;
				if (take < plain_len) {
					tls->dec_in_buf.assign(plain_ptr + take, plain_ptr + plain_len);
					tls->dec_in_pos = 0;
				}
			}
			if (extra_len > 0 && extra_ptr != nullptr) {
				memmove(tls->enc_in_buf.data(), extra_ptr, extra_len);
				tls->enc_in_buf.resize(extra_len);
			} else {
				tls->enc_in_buf.clear();
			}
			if (ss == SEC_I_RENEGOTIATE) {
				SChannelRunHandshake(*tls, fd, cancel_flag);
			}
		}
		return true;
#elif defined(GRAFT_HAS_OPENSSL)
		while (received < len) {
			if (cancel_flag != nullptr && SSL_pending(tls->ssl) == 0) {
				while (cancel_flag->load()) {
					intptr_t cur_check = fd.load();
					if (cur_check == INVALID_FD || PollFdReadable(cur_check, 50)) {
						break;
					}
				}
				if (!cancel_flag->load()) {
					if (received == 0) {
						return false;
					}
					throw IOException("TLS socket recv cancelled");
				}
			}
			if (fd.load() == INVALID_FD) {
				if (received == 0) {
					return false;
				}
				throw IOException("TLS socket recv failed (connection closed mid-message)");
			}
			int chunk = static_cast<int>(MinValue<idx_t>(len - received, 1 << 20));
			int n = SSL_read(tls->ssl, ptr + received, chunk);
			if (n > 0) {
				received += static_cast<idx_t>(n);
				continue;
			}
			int err = SSL_get_error(tls->ssl, n);
			if (err == SSL_ERROR_ZERO_RETURN) {
				if (received == 0) {
					return false;
				}
				throw IOException("TLS socket recv failed (connection closed mid-message)");
			}
			if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE ||
			    (err == SSL_ERROR_SYSCALL && errno == EINTR)) {
				continue;
			}
			if (err == SSL_ERROR_SYSCALL && n == 0) {
				if (received == 0) {
					return false;
				}
				throw IOException("TLS socket recv failed (connection closed mid-message)");
			}
			throw IOException(FormatOpenSslError("TLS socket recv (SSL_read) failed"));
		}
		return true;
#endif
	}

	while (received < len) {
		if (cancel_flag != nullptr) {
			while (cancel_flag->load()) {
				intptr_t cur_check = fd.load();
				if (cur_check == INVALID_FD || PollFdReadable(cur_check, 50)) {
					break;
				}
			}
			if (!cancel_flag->load()) {
				if (received == 0) {
					return false;
				}
				throw IOException("TCP socket recv cancelled");
			}
		}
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

idx_t TcpSocket::TryRecvSome(void *data, idx_t max_len) {
	if (max_len == 0) {
		return 0;
	}
	auto ptr = static_cast<char *>(data);

	if (tls && tls->handshake_done) {
#ifdef _WIN32
		while (true) {
			if (tls->dec_in_pos < tls->dec_in_buf.size()) {
				idx_t avail = tls->dec_in_buf.size() - tls->dec_in_pos;
				idx_t take = MinValue<idx_t>(avail, max_len);
				memcpy(ptr, tls->dec_in_buf.data() + tls->dec_in_pos, take);
				tls->dec_in_pos += take;
				if (tls->dec_in_pos == tls->dec_in_buf.size()) {
					tls->dec_in_buf.clear();
					tls->dec_in_pos = 0;
				}
				return take;
			}
			if (tls->enc_in_buf.empty()) {
				if (!RecvRawSome(fd, cancel_flag, tls->enc_in_buf)) {
					return 0;
				}
			}
			SecBuffer bufs[4] = {
			    {static_cast<unsigned long>(tls->enc_in_buf.size()), SECBUFFER_DATA, tls->enc_in_buf.data()},
			    {0, SECBUFFER_EMPTY, nullptr},
			    {0, SECBUFFER_EMPTY, nullptr},
			    {0, SECBUFFER_EMPTY, nullptr}};
			SecBufferDesc desc {SECBUFFER_VERSION, 4, bufs};
			SECURITY_STATUS ss = DecryptMessage(&tls->ctxt_handle, &desc, 0, nullptr);
			if (ss == SEC_E_INCOMPLETE_MESSAGE) {
				if (!RecvRawSome(fd, cancel_flag, tls->enc_in_buf)) {
					if (tls->enc_in_buf.empty()) {
						return 0;
					}
					throw IOException("TLS socket recv failed (incomplete TLS record at EOF)");
				}
				continue;
			}
			if (ss == SEC_I_CONTEXT_EXPIRED) {
				tls->enc_in_buf.clear();
				return 0;
			}
			if (ss != SEC_E_OK && ss != SEC_I_RENEGOTIATE) {
				throw IOException("TLS DecryptMessage failed (0x%08x)", static_cast<uint32_t>(ss));
			}
			const uint8_t *plain_ptr = nullptr;
			idx_t plain_len = 0;
			const uint8_t *extra_ptr = nullptr;
			idx_t extra_len = 0;
			for (idx_t i = 0; i < 4; i++) {
				if (bufs[i].BufferType == SECBUFFER_DATA && bufs[i].cbBuffer > 0) {
					plain_ptr = static_cast<const uint8_t *>(bufs[i].pvBuffer);
					plain_len = bufs[i].cbBuffer;
				} else if (bufs[i].BufferType == SECBUFFER_EXTRA && bufs[i].cbBuffer > 0) {
					extra_ptr = static_cast<const uint8_t *>(bufs[i].pvBuffer);
					extra_len = bufs[i].cbBuffer;
				}
			}
			idx_t taken = 0;
			if (plain_len > 0 && plain_ptr != nullptr) {
				taken = MinValue<idx_t>(plain_len, max_len);
				memcpy(ptr, plain_ptr, taken);
				if (taken < plain_len) {
					tls->dec_in_buf.assign(plain_ptr + taken, plain_ptr + plain_len);
					tls->dec_in_pos = 0;
				}
			}
			if (extra_len > 0 && extra_ptr != nullptr) {
				memmove(tls->enc_in_buf.data(), extra_ptr, extra_len);
				tls->enc_in_buf.resize(extra_len);
			} else {
				tls->enc_in_buf.clear();
			}
			if (ss == SEC_I_RENEGOTIATE) {
				SChannelRunHandshake(*tls, fd, cancel_flag);
			}
			if (taken > 0) {
				return taken;
			}
		}
#elif defined(GRAFT_HAS_OPENSSL)
		while (true) {
			if (cancel_flag != nullptr && SSL_pending(tls->ssl) == 0) {
				while (cancel_flag->load()) {
					intptr_t cur_check = fd.load();
					if (cur_check == INVALID_FD || PollFdReadable(cur_check, 50)) {
						break;
					}
				}
				if (!cancel_flag->load()) {
					return 0;
				}
			}
			if (fd.load() == INVALID_FD) {
				return 0;
			}
			int chunk = static_cast<int>(MinValue<idx_t>(max_len, 1 << 20));
			int n = SSL_read(tls->ssl, ptr, chunk);
			if (n > 0) {
				return static_cast<idx_t>(n);
			}
			int err = SSL_get_error(tls->ssl, n);
			if (err == SSL_ERROR_ZERO_RETURN || (err == SSL_ERROR_SYSCALL && n == 0)) {
				return 0;
			}
			if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE ||
			    (err == SSL_ERROR_SYSCALL && errno == EINTR)) {
				continue;
			}
			throw IOException(FormatOpenSslError("TLS socket recv (SSL_read) failed"));
		}
#endif
	}

	while (true) {
		if (cancel_flag != nullptr) {
			while (cancel_flag->load()) {
				intptr_t cur_check = fd.load();
				if (cur_check == INVALID_FD || PollFdReadable(cur_check, 50)) {
					break;
				}
			}
			if (!cancel_flag->load()) {
				return 0;
			}
		}
		intptr_t cur = fd.load();
		if (cur == INVALID_FD) {
			return 0;
		}
		auto chunk = static_cast<int>(MinValue<idx_t>(max_len, 1 << 20));
#ifdef _WIN32
		int n = recv(ToNative(cur), ptr, chunk, 0);
#else
		ssize_t n = recv(ToNative(cur), ptr, static_cast<size_t>(chunk), 0);
#endif
		if (n < 0 && IsInterrupted(LastSocketError())) {
			continue;
		}
		if (n <= 0) {
			return 0;
		}
		return static_cast<idx_t>(n);
	}
}

} // namespace duckdb
