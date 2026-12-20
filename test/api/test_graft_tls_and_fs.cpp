#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/avro_ocf.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/branch/mysql_wire/mysql_client.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/pg_wire/pg_client.hpp"
#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "test_helpers.hpp"
#include "yyjson.hpp"

#include <cstring>
#include <fstream>
#include <thread>
#include <vector>

using namespace duckdb;
using namespace duckdb_yyjson;

namespace {

static string MakeTlsTempDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

static void AppendZigzag(string &out, int64_t v) {
	uint64_t mask = (v < 0) ? ~uint64_t(0) : uint64_t(0);
	uint64_t u = (static_cast<uint64_t>(v) << 1) ^ mask;
	while ((u & ~0x7FULL) != 0) {
		out.push_back(static_cast<char>((u & 0x7F) | 0x80));
		u >>= 7;
	}
	out.push_back(static_cast<char>(u & 0x7F));
}

static string BuildTestAvroHeaderOnly(const string &schema_json, const uint8_t sync[16]) {
	string out;
	out.append("Obj\x01", 4);
	// 2 metadata entries: avro.schema, avro.codec
	AppendZigzag(out, 2);
	auto write_str = [&](const string &s) {
		AppendZigzag(out, static_cast<int64_t>(s.size()));
		out.append(s);
	};
	write_str("avro.schema");
	write_str(schema_json);
	write_str("avro.codec");
	write_str("null");
	AppendZigzag(out, 0);
	out.append(reinterpret_cast<const char *>(sync), 16);
	return out;
}

//! Minimal in-process PG server supporting SSLRequest ('N' or 'S' + AcceptTls) and simple queries.
class TlsMockPgServer {
public:
	explicit TlsMockPgServer(bool accept_ssl_p) : accept_ssl(accept_ssl_p) {
	}
	~TlsMockPgServer() {
		Stop();
	}

	uint16_t Start() {
		TcpSocket::EnsureNetworkInitialized();
		uint16_t port = 0;
		listen_fd = TcpSocket::Listen("127.0.0.1", 0, port);
		running = true;
		worker = std::thread([this]() { Serve(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		TcpSocket::ShutdownFd(listen_fd);
		if (worker.joinable()) {
			worker.join();
		}
		TcpSocket::CloseFd(listen_fd);
	}

private:
	void Serve() {
		while (running.load()) {
			TcpSocket base = TcpSocket::Accept(listen_fd, running, 50);
			if (!base.IsValid()) {
				continue;
			}
			PgSocket cli(std::move(base));
			try {
				while (running.load()) {
					uint8_t hdr[8];
					if (!cli.TryRecvExact(hdr, 8)) {
						return;
					}
					uint32_t mlen = (uint32_t(hdr[0]) << 24) | (uint32_t(hdr[1]) << 16) | (uint32_t(hdr[2]) << 8) |
					                uint32_t(hdr[3]);
					uint32_t code = (uint32_t(hdr[4]) << 24) | (uint32_t(hdr[5]) << 16) | (uint32_t(hdr[6]) << 8) |
					                uint32_t(hdr[7]);
					if (code == 80877103) { // SSLRequest
						uint8_t reply = accept_ssl ? 'S' : 'N';
						cli.SendAll(&reply, 1);
						if (!accept_ssl) {
							return;
						}
						TlsServerConfig tcfg;
						tcfg.common_name = "localhost";
						tcfg.generate_ephemeral_self_signed = true;
						cli.AcceptTls(tcfg);
						continue;
					}
					if (mlen > 8) {
						vector<uint8_t> body(mlen - 8);
						cli.RecvExact(body.data(), body.size());
					}
					break;
				}
				vector<uint8_t> auth_ok;
				PgWireCodec::WriteInt32(auth_ok, 0);
				cli.SendPgMessage('R', auth_ok);
				cli.SendPgMessage('Z', {'I'});

				while (running.load()) {
					auto m = cli.RecvPgMessage();
					if (m.type == 'X') {
						break;
					}
					if (m.type == 'Q') {
						vector<uint8_t> rd;
						PgWireCodec::WriteInt16(rd, 1);
						PgWireCodec::WriteCString(rd, "v");
						PgWireCodec::WriteInt32(rd, 0);
						PgWireCodec::WriteInt16(rd, 0);
						PgWireCodec::WriteInt32(rd, static_cast<int32_t>(PgOid::INT4));
						PgWireCodec::WriteInt16(rd, 4);
						PgWireCodec::WriteInt32(rd, -1);
						PgWireCodec::WriteInt16(rd, 0);
						cli.SendPgMessage('T', rd);

						vector<uint8_t> dr;
						PgWireCodec::WriteInt16(dr, 1);
						PgWireCodec::WriteInt32(dr, 2);
						PgWireCodec::WriteBytes(dr, "42", 2);
						cli.SendPgMessage('D', dr);

						vector<uint8_t> cc;
						PgWireCodec::WriteCString(cc, "SELECT 1");
						cli.SendPgMessage('C', cc);
						cli.SendPgMessage('Z', {'I'});
					}
				}
			} catch (...) {
			}
		}
	}

	bool accept_ssl;
	intptr_t listen_fd = TcpSocket::INVALID_FD;
	atomic<bool> running {false};
	std::thread worker;
};

//! Minimal in-process MySQL server supporting optional CLIENT_SSL + AcceptTls.
class TlsMockMysqlServer {
public:
	explicit TlsMockMysqlServer(bool advertise_ssl_p) : advertise_ssl(advertise_ssl_p) {
	}
	~TlsMockMysqlServer() {
		Stop();
	}

	uint16_t Start() {
		TcpSocket::EnsureNetworkInitialized();
		uint16_t port = 0;
		listen_fd = TcpSocket::Listen("127.0.0.1", 0, port);
		running = true;
		worker = std::thread([this]() { Serve(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		TcpSocket::ShutdownFd(listen_fd);
		if (worker.joinable()) {
			worker.join();
		}
		TcpSocket::CloseFd(listen_fd);
	}

private:
	void Serve() {
		while (running.load()) {
			TcpSocket base = TcpSocket::Accept(listen_fd, running, 50);
			if (!base.IsValid()) {
				continue;
			}
			MysqlSocket cli(std::move(base));
			try {
				uint32_t caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::PROTOCOL_41 |
				                MysqlCap::TRANSACTIONS | MysqlCap::SECURE_CONNECTION | MysqlCap::PLUGIN_AUTH |
				                MysqlCap::CONNECT_WITH_DB;
				if (advertise_ssl) {
					caps |= MysqlCap::SSL;
				}
				vector<uint8_t> greeting;
				MysqlWireCodec::WriteUInt8(greeting, 0x0A);
				MysqlWireCodec::WriteNulString(greeting, "8.0.36-TlsMock");
				MysqlWireCodec::WriteUInt32LE(greeting, 1);
				const char *s1 = "12345678";
				MysqlWireCodec::WriteBytes(greeting, s1, 8);
				MysqlWireCodec::WriteUInt8(greeting, 0);
				MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>(caps & 0xFFFF));
				MysqlWireCodec::WriteUInt8(greeting, 45);
				MysqlWireCodec::WriteUInt16LE(greeting, MysqlServerStatus::AUTOCOMMIT);
				MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>((caps >> 16) & 0xFFFF));
				MysqlWireCodec::WriteUInt8(greeting, 21);
				for (int i = 0; i < 10; i++) {
					greeting.push_back(0);
				}
				const char *s2 = "abcdefghijkl";
				MysqlWireCodec::WriteBytes(greeting, s2, 12);
				MysqlWireCodec::WriteUInt8(greeting, 0);
				MysqlWireCodec::WriteNulString(greeting, "mysql_native_password");

				uint8_t seq = 0;
				cli.SendMysqlPacket(greeting, seq);

				uint8_t cli_seq = 0;
				auto pkt1 = cli.RecvMysqlPacket(cli_seq);
				if (pkt1.size() == 32 && advertise_ssl) {
					idx_t p = 0;
					uint32_t cli_caps = MysqlWireCodec::ReadUInt32LE(pkt1, p);
					if ((cli_caps & MysqlCap::SSL) != 0) {
						TlsServerConfig tcfg;
						tcfg.common_name = "localhost";
						tcfg.generate_ephemeral_self_signed = true;
						cli.AcceptTls(tcfg);
						(void)cli.RecvMysqlPacket(cli_seq);
					}
				} else if (!advertise_ssl) {
					return;
				}
				seq = static_cast<uint8_t>(cli_seq + 1);
				cli.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq);

				while (running.load()) {
					vector<uint8_t> cmd;
					if (!cli.TryRecvMysqlPacket(cmd, cli_seq) || cmd.empty() || cmd[0] == MysqlCmd::QUIT) {
						break;
					}
					uint8_t rseq = static_cast<uint8_t>(cli_seq + 1);
					string sql(reinterpret_cast<const char *>(cmd.data() + 1), cmd.size() - 1);
					if (StringUtil::StartsWith(StringUtil::Upper(sql), "SET ")) {
						cli.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0),
						                    rseq);
					} else {
						vector<uint8_t> cnt;
						MysqlWireCodec::WriteLenEncInt(cnt, 1);
						cli.SendMysqlPacket(cnt, rseq);
						MysqlColumnDef41 cd;
						cd.name = "val";
						cd.field_type = MysqlFieldType::LONGLONG;
						cli.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(cd), rseq);
						cli.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), rseq);
						vector<uint8_t> row;
						MysqlWireCodec::WriteLenEncString(row, "99");
						cli.SendMysqlPacket(row, rseq);
						cli.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), rseq);
					}
				}
			} catch (...) {
			}
		}
	}

	bool advertise_ssl;
	intptr_t listen_fd = TcpSocket::INVALID_FD;
	atomic<bool> running {false};
	std::thread worker;
};

//! Minimal TLS HTTP/1.1 Iceberg REST Catalog server for iceberg+https:// E2E testing.
class TlsMockIcebergRestServer {
public:
	TlsMockIcebergRestServer(string ns_p, string tbl_p, string table_dir_p, string token_p)
	    : ns(std::move(ns_p)), tbl(std::move(tbl_p)), table_dir(std::move(table_dir_p)), token(std::move(token_p)) {
	}
	~TlsMockIcebergRestServer() {
		Stop();
	}

	uint16_t Start() {
		TcpSocket::EnsureNetworkInitialized();
		uint16_t port = 0;
		listen_fd = TcpSocket::Listen("127.0.0.1", 0, port);
		running = true;
		worker = std::thread([this]() { Serve(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		TcpSocket::ShutdownFd(listen_fd);
		if (worker.joinable()) {
			worker.join();
		}
		TcpSocket::CloseFd(listen_fd);
	}

private:
	static string ReadLine(TcpSocket &sock) {
		string line;
		while (true) {
			char ch = 0;
			if (!sock.TryRecvExact(&ch, 1)) {
				return line;
			}
			if (ch == '\n') {
				if (!line.empty() && line.back() == '\r') {
					line.pop_back();
				}
				return line;
			}
			line.push_back(ch);
		}
	}

	void Serve() {
		while (running.load()) {
			TcpSocket sock = TcpSocket::Accept(listen_fd, running, 50);
			if (!sock.IsValid()) {
				continue;
			}
			try {
				TlsServerConfig tcfg;
				tcfg.common_name = "localhost";
				tcfg.generate_ephemeral_self_signed = true;
				sock.AcceptTls(tcfg);

				string req_line = ReadLine(sock);
				if (req_line.empty()) {
					continue;
				}
				auto parts = StringUtil::Split(req_line, ' ');
				string method = parts.size() >= 1 ? parts[0] : "";
				string path = parts.size() >= 2 ? parts[1] : "";
				auto qpos = path.find('?');
				string clean_path = (qpos == string::npos) ? path : path.substr(0, qpos);

				idx_t content_len = 0;
				string auth_hdr;
				while (true) {
					string hdr = ReadLine(sock);
					if (hdr.empty()) {
						break;
					}
					auto colon = hdr.find(':');
					if (colon != string::npos) {
						string k = StringUtil::Lower(hdr.substr(0, colon));
						string v = hdr.substr(colon + 1);
						StringUtil::Trim(k);
						StringUtil::Trim(v);
						if (k == "content-length") {
							content_len = static_cast<idx_t>(SafeParseInt64(v, "Content-Length"));
						} else if (k == "authorization") {
							auth_hdr = v;
						}
					}
				}
				string body;
				if (content_len > 0) {
					body.resize(content_len);
					sock.RecvExact(&body[0], content_len);
				}

				auto send_json = [&](int code, const string &json_body) {
					string resp = StringUtil::Format(
					    "HTTP/1.1 %d OK\r\nContent-Type: application/json\r\nContent-Length: %llu\r\nConnection: "
					    "close\r\n\r\n%s",
					    code, json_body.size(), json_body);
					sock.SendAll(resp.data(), resp.size());
				};

				if (auth_hdr != "Bearer " + token) {
					send_json(401, "{\"error\":{\"message\":\"Unauthorized\",\"code\":401}}");
					continue;
				}

				if (method == "GET" && clean_path == "/v1/config") {
					send_json(200, "{\"defaults\":{},\"overrides\":{\"prefix\":\"lake\"}}");
				} else if (method == "GET" && clean_path == "/v1/lake/namespaces") {
					send_json(200, StringUtil::Format("{\"namespaces\":[[\"%s\"]]}", ns));
				} else if (method == "GET" && clean_path == StringUtil::Format("/v1/lake/namespaces/%s/tables", ns)) {
					send_json(200, StringUtil::Format("{\"identifiers\":[{\"namespace\":[\"%s\"],\"name\":\"%s\"}]}",
					                                  ns, tbl));
				} else if (method == "GET" &&
				           clean_path == StringUtil::Format("/v1/lake/namespaces/%s/tables/%s", ns, tbl)) {
					string meta_dir = IcebergPathUtil::JoinPath(table_dir, "metadata");
					std::ifstream vf(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"));
					string ver_s;
					vf >> ver_s;
					string mfile = IcebergPathUtil::JoinPath(meta_dir, "v" + ver_s + ".metadata.json");
					std::ifstream mf(mfile);
					string mjson((std::istreambuf_iterator<char>(mf)), std::istreambuf_iterator<char>());
					string resp = StringUtil::Format("{\"metadata-location\":\"%s\",\"metadata\":%s}", mfile, mjson);
					send_json(200, resp);
				} else {
					send_json(404, "{\"error\":{\"message\":\"Not found\",\"code\":404}}");
				}
			} catch (...) {
			}
		}
	}

	string ns;
	string tbl;
	string table_dir;
	string token;
	intptr_t listen_fd = TcpSocket::INVALID_FD;
	atomic<bool> running {false};
	std::thread worker;
};

} // namespace

TEST_CASE("Graft TLS: TcpSocket AcceptTls/StartTls, PgClient & MysqlClient sslmode=require, and iceberg+https://",
          "[graft_tls]") {
	// 1. Raw TcpSocket AcceptTls + StartTls round-trip
	{
		TcpSocket::EnsureNetworkInitialized();
		uint16_t port = 0;
		intptr_t lfd = TcpSocket::Listen("127.0.0.1", 0, port);
		REQUIRE(port > 0);

		atomic<bool> server_ok {false};
		string server_err;
		std::thread srv([&]() {
			try {
				TcpSocket peer = TcpSocket::Accept(lfd);
				if (!peer.IsValid()) {
					server_err = "Accept returned invalid socket";
					return;
				}
				TlsServerConfig cfg;
				cfg.common_name = "localhost";
				cfg.generate_ephemeral_self_signed = true;
				peer.AcceptTls(cfg);
				if (!peer.IsTlsActive()) {
					server_err = "AcceptTls did not activate TLS";
					return;
				}
				char buf[8] {};
				peer.RecvExact(buf, 8);
				if (memcmp(buf, "ping-tls", 8) == 0) {
					peer.SendAll("pong-tls", 8);
					server_ok.store(true);
				}
			} catch (const std::exception &ex) {
				server_err = ex.what();
			}
		});

		TcpSocket cli = TcpSocket::Connect("127.0.0.1", port);
		string client_err;
		try {
			cli.StartTls("localhost", false, false);
			REQUIRE(cli.IsTlsActive());
			cli.SendAll("ping-tls", 8);
			char reply[8] {};
			cli.RecvExact(reply, 8);
			REQUIRE(memcmp(reply, "pong-tls", 8) == 0);
		} catch (const std::exception &ex) {
			client_err = ex.what();
		}
		cli.Close();
		srv.join();
		TcpSocket::CloseFd(lfd);
		INFO("server_err=" << server_err << " client_err=" << client_err);
		REQUIRE(server_err.empty());
		REQUIRE(client_err.empty());
		REQUIRE(server_ok.load());
	}

	// 2. PgClient ?sslmode=require: rejects 'N', succeeds over 'S' + TLS
	{
		TlsMockPgServer plain_srv(false);
		uint16_t plain_port = plain_srv.Start();
		auto p_fail = PgConnectionParams::Parse(
		    StringUtil::Format("postgres://postgres@127.0.0.1:%u/db?sslmode=require", plain_port));
		PgClient cli_fail(p_fail);
		REQUIRE_THROWS_AS(cli_fail.Connect(), IOException);
		plain_srv.Stop();

		TlsMockPgServer tls_srv(true);
		uint16_t tls_port = tls_srv.Start();
		auto p_ok = PgConnectionParams::Parse(
		    StringUtil::Format("postgres://postgres@127.0.0.1:%u/db?sslmode=require", tls_port));
		PgClient cli_ok(p_ok);
		cli_ok.Connect();
		REQUIRE(cli_ok.IsTlsActive());
		auto res = cli_ok.Query("SELECT 42;");
		REQUIRE(res.rows.size() == 1);
		REQUIRE(res.rows[0].values[0] == "42");
		cli_ok.Close();
		tls_srv.Stop();
	}

	// 3. MysqlClient ?sslmode=require: rejects non-SSL server, succeeds over CLIENT_SSL + TLS
	{
		TlsMockMysqlServer plain_srv(false);
		uint16_t plain_port = plain_srv.Start();
		auto p_fail = UpstreamConnectionParams::Parse(
		    StringUtil::Format("mysql://root@127.0.0.1:%u/db?sslmode=require", plain_port));
		MysqlClient cli_fail(p_fail);
		REQUIRE_THROWS_AS(cli_fail.Connect(), IOException);
		plain_srv.Stop();

		TlsMockMysqlServer tls_srv(true);
		uint16_t tls_port = tls_srv.Start();
		auto p_ok = UpstreamConnectionParams::Parse(
		    StringUtil::Format("mysql://root@127.0.0.1:%u/db?sslmode=require", tls_port));
		MysqlClient cli_ok(p_ok);
		cli_ok.Connect();
		REQUIRE(cli_ok.IsTlsActive());
		auto res = cli_ok.Query("SELECT 99;");
		REQUIRE(res.rows.size() == 1);
		REQUIRE(res.rows[0].values[0] == "99");
		cli_ok.Close();
		tls_srv.Stop();
	}

	// 4. iceberg+https:// HTTP/1.1 catalog client over TLS + credential redaction check
	{
		string ice_dir = MakeTlsTempDir("graft_https_iceberg");
		string db_path = TestCreatePath("test_graft_https_iceberg.db");
		TestDeleteFile(db_path);
		TestDeleteFile(db_path + ".wal");
		TestDeleteFile(db_path + ".graft_creds");

		IcebergSchema schema;
		schema.schema_id = 0;
		int32_t next_id = 1;
		schema.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, next_id, true));
		schema.fields.push_back(IcebergField::FromDuckType("item", LogicalType::VARCHAR, next_id, false));
		schema.identifier_field_ids = {1};
		IcebergCatalogClient::CreateLocalTable(
		    ice_dir, schema, {{{"id", Value::INTEGER(1)}, {"item", Value("tls_widget")}}}, IcebergPartitionSpec(), 2);

		TlsMockIcebergRestServer rest_srv("retail", "products", ice_dir, "https-secret-tok");
		uint16_t port = rest_srv.Start();

		{
			DuckDB db(db_path);
			Connection con(db);
			string uri = StringUtil::Format(
			    "iceberg+https://127.0.0.1:%u?warehouse=demo&token=https-secret-tok&sslmode=require", port);
			REQUIRE_NO_FAIL(*con.Query("MOUNT '" + uri + "' SCHEMA 'retail';"));
			auto q = con.Query("SELECT item FROM products WHERE id = 1;");
			REQUIRE_NO_FAIL(*q);
			REQUIRE(q->Collection().GetValue(0, 0).ToString() == "tls_widget");

			// Verify credential redaction in SHOW MOUNTED TABLES and duckdb_tables() while preserving
			// sslmode/warehouse.
			auto mt = con.Query("SHOW MOUNTED TABLES;");
			REQUIRE_NO_FAIL(*mt);
			string shown_uri = mt->Collection().GetValue(7, 0).ToString();
			REQUIRE(!StringUtil::Contains(shown_uri, "https-secret-tok"));
			REQUIRE(StringUtil::Contains(shown_uri, "sslmode=require"));
			REQUIRE(StringUtil::Contains(shown_uri, "warehouse=demo"));

			auto dt = con.Query("SELECT tags::VARCHAR FROM duckdb_tables() WHERE table_name = 'products';");
			REQUIRE_NO_FAIL(*dt);
			string tags_str = dt->Collection().GetValue(0, 0).ToString();
			REQUIRE(!StringUtil::Contains(tags_str, "https-secret-tok"));
			REQUIRE(StringUtil::Contains(tags_str, "graft_conn"));

			auto delta_sch =
			    con.Query("SELECT schema_name FROM duckdb_tables() WHERE table_name = '__delta_products';");
			REQUIRE_NO_FAIL(*delta_sch);
			REQUIRE(delta_sch->RowCount() == 1);
			REQUIRE(delta_sch->Collection().GetValue(0, 0).ToString() == "__graft");
		}

		rest_srv.Stop();
		TestDeleteFile(db_path);
		TestDeleteFile(db_path + ".wal");
		TestDeleteFile(db_path + ".graft_creds");
		auto fs = FileSystem::CreateLocal();
		if (fs->DirectoryExists(ice_dir)) {
			fs->RemoveDirectory(ice_dir);
		}
	}
}

TEST_CASE("Graft Hardening & FS: AvroOcfCodec bounds, SafeParse*, LocalCommitLockGuard OCC, and FileSystem propagation",
          "[graft_tls]") {
	// 1. SafeParse* validation
	REQUIRE(SafeParseInt64(" -42 ") == -42);
	REQUIRE(SafeParseInt32("+123") == 123);
	REQUIRE(SafeParseUint32("4000000000") == 4000000000U);
	REQUIRE(SafeParseUint16("65535") == 65535);
	REQUIRE(SafeParseDouble("3.5") == Approx(3.5));

	REQUIRE_THROWS_AS(SafeParseInt64(""), InvalidInputException);
	REQUIRE_THROWS_AS(SafeParseInt64("12abc"), InvalidInputException);
	REQUIRE_THROWS_AS(SafeParseInt32("999999999999"), InvalidInputException);
	REQUIRE_THROWS_AS(SafeParseUint32("-1"), InvalidInputException);
	REQUIRE_THROWS_AS(SafeParseUint16("70000"), InvalidInputException);
	REQUIRE_THROWS_AS(SafeParseDouble("1.5xyz"), InvalidInputException);

	// 2. AvroOcfCodec::ReadBuffer malformed obj_count / block_size bounds checks
	{
		const string schema_json = R"({"type":"record","name":"r","fields":[{"name":"x","type":"int"}]})";
		uint8_t sync[16] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
		string hdr = BuildTestAvroHeaderOnly(schema_json, sync);

		// 2a. Negative obj_count (-1)
		{
			string bad = hdr;
			AppendZigzag(bad, -1);
			AppendZigzag(bad, 4);
			bad.append("abcd", 4);
			bad.append(reinterpret_cast<const char *>(sync), 16);
			REQUIRE_THROWS_AS(AvroOcfCodec::ReadBuffer(bad), IOException);
		}
		// 2b. Negative block_size (-5)
		{
			string bad = hdr;
			AppendZigzag(bad, 1);
			AppendZigzag(bad, -5);
			bad.append(reinterpret_cast<const char *>(sync), 16);
			REQUIRE_THROWS_AS(AvroOcfCodec::ReadBuffer(bad), IOException);
		}
		// 2c. block_size exceeding remaining buffer
		{
			string bad = hdr;
			AppendZigzag(bad, 1);
			AppendZigzag(bad, 500000000LL);
			bad.append("tiny", 4);
			REQUIRE_THROWS_AS(AvroOcfCodec::ReadBuffer(bad), IOException);
		}
		// 2d. obj_count exceeding decoded block capacity
		{
			string bad = hdr;
			AppendZigzag(bad, 1000000);
			AppendZigzag(bad, 2);
			bad.append("\x00\x00", 2);
			bad.append(reinterpret_cast<const char *>(sync), 16);
			REQUIRE_THROWS_AS(AvroOcfCodec::ReadBuffer(bad), IOException);
		}
	}

	// 3. IcebergPathUtil remote scheme preservation + ClientContext FileSystem propagation
	REQUIRE(IcebergPathUtil::UriToLocalPath("s3://my-bucket/warehouse/tbl/") == "s3://my-bucket/warehouse/tbl");
	REQUIRE(IcebergPathUtil::UriToLocalPath("gs://gcs-bucket/tbl/") == "gs://gcs-bucket/tbl");
	REQUIRE(IcebergPathUtil::ResolveToLocalPath("s3://my-bucket/tbl", "s3://my-bucket/tbl/data/f.parquet") ==
	        "s3://my-bucket/tbl/data/f.parquet");
	REQUIRE(IcebergPathUtil::ResolveToLocalPath("abfs://cont@acct.dfs.core.windows.net/tbl", "data/a.parquet") ==
	        "abfs://cont@acct.dfs.core.windows.net/tbl/data/a.parquet");

	// 4. LocalCommitLockGuard concurrent local Iceberg commit OCC safety + FileSystem context propagation
	{
		string ice_dir = MakeTlsTempDir("graft_local_occ");
		IcebergSchema schema;
		schema.schema_id = 0;
		int32_t next_id = 1;
		schema.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, next_id, true));
		schema.fields.push_back(IcebergField::FromDuckType("v", LogicalType::VARCHAR, next_id, false));
		schema.identifier_field_ids = {1};

		DuckDB mem_db(nullptr);
		Connection ctx_con(mem_db);

		auto created =
		    IcebergCatalogClient::CreateLocalTable(ice_dir, schema, {{{"id", Value::INTEGER(1)}, {"v", Value("init")}}},
		                                           IcebergPartitionSpec(), 2, ctx_con.context.get());
		int64_t base_snap = created.metadata.current_snapshot_id;

		// Verify AvroOcfCodec::ReadFile & IcebergMetadataCodec::ReadMetadataFile work with ClientContext.
		auto loaded_meta = IcebergMetadataCodec::ReadMetadataFile(created.metadata_location, ctx_con.context.get());
		REQUIRE(loaded_meta.current_snapshot_id == base_snap);
		auto snap = loaded_meta.FindSnapshot(base_snap);
		REQUIRE(snap);
		auto mlist = AvroOcfCodec::ReadFile(IcebergPathUtil::ResolveToLocalPath(ice_dir, snap->manifest_list),
		                                    ctx_con.context.get());
		REQUIRE(mlist.records.size() == 1);

		// Race two concurrent CommitChanges calls against the same base_snapshot_id.
		atomic<int> successes {0};
		atomic<int> occ_conflicts {0};
		auto run_commit = [&](int new_id) {
			try {
				DuckDB tdb(nullptr);
				Connection tcon(tdb);
				IcebergCatalogClient cli(IcebergUri::Parse("iceberg://" + ice_dir));
				IcebergCommitRequest req;
				req.table_name = IcebergPathUtil::BaseName(ice_dir);
				req.table_location = created.table_location;
				req.base_snapshot_id = base_snap;
				req.base_schema_id = 0;
				req.pk_columns = {"id"};
				req.orig_upstream_columns = {"id", "v"};
				IcebergCommitRowChange ch;
				ch.kind = IcebergCommitRowChange::Kind::INSERT;
				ch.pk_key = "[\"" + to_string(new_id) + "\"]";
				ch.new_row_vals = {{"id", Value::INTEGER(new_id)}, {"v", Value("concurrent")}};
				req.row_changes.push_back(std::move(ch));
				cli.CommitChanges(req, tcon.context.get());
				successes.fetch_add(1);
			} catch (const TransactionException &) {
				occ_conflicts.fetch_add(1);
			}
		};

		std::thread t1(run_commit, 10);
		std::thread t2(run_commit, 20);
		t1.join();
		t2.join();
		REQUIRE(successes.load() == 1);
		REQUIRE(occ_conflicts.load() == 1);

		IcebergCatalogClient verify_cli(IcebergUri::Parse("iceberg://" + ice_dir));
		auto after = verify_cli.LoadTable("default", IcebergPathUtil::BaseName(ice_dir), "", "", ctx_con.context.get());
		REQUIRE(after.metadata.current_snapshot_id != base_snap);
		REQUIRE(after.metadata.snapshots.size() == 2);

		auto fs = FileSystem::CreateLocal();
		if (fs->DirectoryExists(ice_dir)) {
			fs->RemoveDirectory(ice_dir);
		}
	}

	// 5. Verify GRAFTCOW magic header & __graft internal schema on branched store
	{
		string db_path = TestCreatePath("test_graft_magic_schema.db");
		TestDeleteFile(db_path);
		TestDeleteFile(db_path + ".wal");
		{
			DuckDB db(db_path);
			Connection con(db);
			REQUIRE_NO_FAIL(*con.Query("CREATE TABLE t (id INT PRIMARY KEY);"));
			REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'init';"));
		}
		std::ifstream in(db_path, std::ios::binary);
		REQUIRE(in.is_open());
		string raw_header(16384, '\0');
		in.read(&raw_header[0], static_cast<std::streamsize>(raw_header.size()));
		// DatabaseHeader writes GRAFT_BRANCH_MAGIC (0x4752414654434F57ULL = "GRAFTCOW") little-endian ("WOCTFARG")
		const string le_magic = "WOCTFARG";
		REQUIRE(raw_header.find(le_magic) != string::npos);

		TestDeleteFile(db_path);
		TestDeleteFile(db_path + ".wal");
	}
}
