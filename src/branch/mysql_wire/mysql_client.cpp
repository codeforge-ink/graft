#include "duckdb/branch/mysql_wire/mysql_client.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {

MysqlClient::MysqlClient(UpstreamConnectionParams params_p) : params(std::move(params_p)) {
}

MysqlClient::~MysqlClient() {
	Close();
}

bool MysqlClient::IsConnected() const {
	return connected && sock.IsValid();
}

bool MysqlClient::IsTlsActive() const {
	return sock.IsTlsActive();
}

bool MysqlClient::IsSocketHealthy() const {
	return IsConnected() && !sock.IsIdleReadableOrClosed();
}

void MysqlClient::Close() {
	if (connected && sock.IsValid()) {
		try {
			vector<uint8_t> quit_pkt {MysqlCmd::QUIT};
			uint8_t seq = 0;
			sock.SendMysqlPacket(quit_pkt, seq);
		} catch (...) {
		}
	}
	sock.Close();
	connected = false;
}

const UpstreamDialect &MysqlClient::Dialect() const {
	return GetMysqlUpstreamDialect();
}

void MysqlClient::Connect() {
	Close();
	try {
		sock = MysqlSocket::Connect(params.host, params.port);
		PerformHandshake();
		connected = true;
		Query("SET SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'NO_BACKSLASH_ESCAPES', ''), time_zone = '+00:00'");
	} catch (...) {
		Close();
		throw;
	}
}

vector<uint8_t> MysqlClient::ComputePluginAuthResponse(const string &plugin, const string &password,
                                                       const vector<uint8_t> &scramble, bool tls_active) {
	if (plugin == "caching_sha2_password") {
		return MysqlAuthCrypto::ComputeCachingSha2Response(password, scramble);
	}
	if (plugin == "mysql_clear_password") {
		vector<uint8_t> out(password.begin(), password.end());
		out.push_back(0);
		return out;
	}
	if (plugin == "sha256_password") {
		if (password.empty()) {
			return {};
		}
		if (tls_active) {
			vector<uint8_t> out(password.begin(), password.end());
			out.push_back(0);
			return out;
		}
		// Trigger public key request on non-TLS connection by sending 0x01.
		return {0x01};
	}
	// Default: mysql_native_password
	return MysqlAuthCrypto::ComputeNativePasswordResponse(password, scramble);
}

void MysqlClient::PerformHandshake() {
	// 1. Read Server Initial HandshakeV10 packet (seq_id == 0).
	uint8_t seq_id = 0;
	auto greeting = sock.RecvMysqlPacket(seq_id);
	if (greeting.empty()) {
		throw IOException("Empty initial handshake packet from MySQL server");
	}
	if (greeting[0] == 0xFF) {
		throw IOException(MysqlWireCodec::ParseErrPacket(greeting));
	}
	idx_t pos = 0;
	uint8_t proto_ver = MysqlWireCodec::ReadUInt8(greeting, pos);
	if (proto_ver != 0x0A) {
		throw IOException("Unsupported MySQL protocol version: %u (expected 10)", proto_ver);
	}
	server_version = MysqlWireCodec::ReadNulString(greeting, pos);
	(void)MysqlWireCodec::ReadUInt32LE(greeting, pos); // connection_id

	// 8 bytes auth-plugin-data-part-1 + 1 byte filler (0x00)
	auto scramble_part1 = MysqlWireCodec::ReadBytesAsString(greeting, pos, 8);
	(void)MysqlWireCodec::ReadUInt8(greeting, pos); // filler

	uint32_t cap_low = MysqlWireCodec::ReadUInt16LE(greeting, pos);
	(void)MysqlWireCodec::ReadUInt8(greeting, pos);    // server charset
	(void)MysqlWireCodec::ReadUInt16LE(greeting, pos); // status flags
	uint32_t cap_high = MysqlWireCodec::ReadUInt16LE(greeting, pos);
	uint32_t server_caps = cap_low | (cap_high << 16);

	uint8_t auth_data_len = MysqlWireCodec::ReadUInt8(greeting, pos);
	if (pos > greeting.size() || greeting.size() - pos < 10) {
		throw IOException("Truncated MySQL HandshakeV10 reserved bytes");
	}
	pos += 10; // reserved 10 zero bytes

	vector<uint8_t> scramble(scramble_part1.begin(), scramble_part1.end());
	if ((server_caps & MysqlCap::SECURE_CONNECTION) != 0 && pos < greeting.size()) {
		idx_t part2_len = 13;
		if (auth_data_len > 8) {
			part2_len = MaxValue<idx_t>(13, static_cast<idx_t>(auth_data_len) - 8);
		}
		part2_len = MinValue<idx_t>(part2_len, greeting.size() - pos);
		auto part2 = MysqlWireCodec::ReadBytesAsString(greeting, pos, part2_len);
		// Strip trailing NUL byte from auth-plugin-data-part-2.
		while (!part2.empty() && part2.back() == '\0') {
			part2.pop_back();
		}
		scramble.insert(scramble.end(), part2.begin(), part2.end());
	}

	string active_plugin = "mysql_native_password";
	if ((server_caps & MysqlCap::PLUGIN_AUTH) != 0 && pos < greeting.size()) {
		active_plugin = MysqlWireCodec::ReadNulString(greeting, pos);
		if (active_plugin.empty()) {
			active_plugin = "mysql_native_password";
		}
	}

	// 2. Determine desired capabilities and optional TLS upgrade (CLIENT_SSL).
	string mode = StringUtil::Lower(params.sslmode);
	StringUtil::Trim(mode);
	bool want_tls = false;
	bool require_tls = false;
	bool verify_peer = false;
	bool verify_hostname = false;
	if (mode.empty() || mode == "disable" || mode == "disabled") {
		want_tls = false;
	} else if (mode == "allow" || mode == "prefer" || mode == "preferred") {
		want_tls = true;
	} else if (mode == "require" || mode == "required") {
		want_tls = true;
		require_tls = true;
	} else if (mode == "verify-ca" || mode == "verify_ca") {
		want_tls = true;
		require_tls = true;
		verify_peer = true;
	} else if (mode == "verify-full" || mode == "verify_identity") {
		want_tls = true;
		require_tls = true;
		verify_peer = true;
		verify_hostname = true;
	} else {
		throw InvalidInputException("Unsupported MySQL sslmode \"%s\"", params.sslmode);
	}

	uint32_t desired_caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::PROTOCOL_41 |
	                        MysqlCap::TRANSACTIONS | MysqlCap::SECURE_CONNECTION | MysqlCap::PLUGIN_AUTH;
	if (!params.database.empty()) {
		desired_caps |= MysqlCap::CONNECT_WITH_DB;
	}
	negotiated_caps = (desired_caps & server_caps) | MysqlCap::PROTOCOL_41 | MysqlCap::SECURE_CONNECTION;
	if (!params.database.empty()) {
		negotiated_caps |= MysqlCap::CONNECT_WITH_DB;
	}

	uint8_t next_seq = static_cast<uint8_t>(seq_id + 1);
	if (want_tls) {
		if ((server_caps & MysqlCap::SSL) == 0) {
			if (require_tls) {
				throw IOException("MySQL server does not support SSL/TLS (sslmode=%s)", mode);
			}
		} else {
			negotiated_caps |= MysqlCap::SSL;
			vector<uint8_t> ssl_req;
			MysqlWireCodec::WriteUInt32LE(ssl_req, negotiated_caps);
			MysqlWireCodec::WriteUInt32LE(ssl_req, 0x01000000);
			MysqlWireCodec::WriteUInt8(ssl_req, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
			for (idx_t i = 0; i < 23; i++) {
				ssl_req.push_back(0);
			}
			sock.SendMysqlPacket(ssl_req, next_seq);
			sock.StartTls(params.host, verify_peer, verify_hostname);
		}
	}

	auto auth_resp = ComputePluginAuthResponse(active_plugin, params.password, scramble, sock.IsTlsActive());

	vector<uint8_t> resp;
	MysqlWireCodec::WriteUInt32LE(resp, negotiated_caps);
	MysqlWireCodec::WriteUInt32LE(resp, 0x01000000); // max packet size 16MB
	MysqlWireCodec::WriteUInt8(resp, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
	for (idx_t i = 0; i < 23; i++) {
		resp.push_back(0);
	}
	MysqlWireCodec::WriteNulString(resp, params.user);

	if ((negotiated_caps & MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0) {
		MysqlWireCodec::WriteLenEncInt(resp, auth_resp.size());
		if (!auth_resp.empty()) {
			MysqlWireCodec::WriteBytes(resp, auth_resp.data(), auth_resp.size());
		}
	} else {
		MysqlWireCodec::WriteUInt8(resp, NumericCast<uint8_t>(auth_resp.size()));
		if (!auth_resp.empty()) {
			MysqlWireCodec::WriteBytes(resp, auth_resp.data(), auth_resp.size());
		}
	}

	if ((negotiated_caps & MysqlCap::CONNECT_WITH_DB) != 0) {
		MysqlWireCodec::WriteNulString(resp, params.database);
	}
	if ((negotiated_caps & MysqlCap::PLUGIN_AUTH) != 0) {
		MysqlWireCodec::WriteNulString(resp, active_plugin);
	}

	sock.SendMysqlPacket(resp, next_seq);

	// 3. Process authentication exchanges until OK (0x00) or ERR (0xFF).
	while (true) {
		uint8_t srv_seq = 0;
		auto pkt = sock.RecvMysqlPacket(srv_seq);
		if (pkt.empty()) {
			throw IOException("Empty authentication response packet from MySQL server");
		}
		uint8_t tag = pkt[0];
		if (tag == 0x00) {
			// Authentication OK!
			return;
		}
		if (tag == 0xFF) {
			throw IOException(MysqlWireCodec::ParseErrPacket(pkt));
		}
		if (tag == 0xFE) {
			// AuthSwitchRequest: 0xFE + plugin_name\0 + auth_plugin_data
			idx_t p = 1;
			active_plugin = MysqlWireCodec::ReadNulString(pkt, p);
			string new_data = MysqlWireCodec::ReadEofString(pkt, p);
			while (!new_data.empty() && new_data.back() == '\0') {
				new_data.pop_back();
			}
			scramble.assign(new_data.begin(), new_data.end());

			auto switch_resp = ComputePluginAuthResponse(active_plugin, params.password, scramble, sock.IsTlsActive());
			uint8_t send_seq = static_cast<uint8_t>(srv_seq + 1);
			sock.SendMysqlPacket(switch_resp, send_seq);
			continue;
		}
		if (tag == 0x01) {
			// AuthMoreData
			if (active_plugin == "caching_sha2_password") {
				if (pkt.size() == 2 && pkt[1] == 0x03) {
					// Fast auth succeeded; server immediately follows with OK packet.
					continue;
				}
				if (pkt.size() == 2 && pkt[1] == 0x04) {
					if (sock.IsTlsActive()) {
						vector<uint8_t> clear_pw(params.password.begin(), params.password.end());
						clear_pw.push_back(0);
						uint8_t send_seq = static_cast<uint8_t>(srv_seq + 1);
						sock.SendMysqlPacket(clear_pw, send_seq);
						continue;
					}
					// Perform full authentication via RSA public key retrieval (non-TLS TCP).
					vector<uint8_t> req_pubkey {0x02};
					uint8_t send_seq = static_cast<uint8_t>(srv_seq + 1);
					sock.SendMysqlPacket(req_pubkey, send_seq);

					uint8_t key_seq = 0;
					auto key_pkt = sock.RecvMysqlPacket(key_seq);
					if (key_pkt.empty()) {
						throw IOException("Unexpected EOF while receiving MySQL RSA public key");
					}
					if (key_pkt[0] == 0xFF) {
						throw IOException(MysqlWireCodec::ParseErrPacket(key_pkt));
					}
					if (key_pkt[0] != 0x01 || key_pkt.size() <= 1) {
						throw IOException("Unexpected MySQL RSA public key packet (tag=0x%02x)", key_pkt[0]);
					}
					string pem(reinterpret_cast<const char *>(key_pkt.data() + 1), key_pkt.size() - 1);
					auto encrypted = MysqlAuthCrypto::EncryptPasswordRsaOaepSha1(params.password, scramble, pem);
					uint8_t enc_seq = static_cast<uint8_t>(key_seq + 1);
					sock.SendMysqlPacket(encrypted, enc_seq);
					continue;
				}
			} else if (active_plugin == "sha256_password" && pkt.size() > 1) {
				string pem(reinterpret_cast<const char *>(pkt.data() + 1), pkt.size() - 1);
				auto encrypted = MysqlAuthCrypto::EncryptPasswordRsaOaepSha1(params.password, scramble, pem);
				uint8_t enc_seq = static_cast<uint8_t>(srv_seq + 1);
				sock.SendMysqlPacket(encrypted, enc_seq);
				continue;
			}
			throw IOException("Unsupported MySQL AuthMoreData state for plugin \"%s\"", active_plugin);
		}
		throw IOException("Unexpected MySQL authentication packet tag: 0x%02x", tag);
	}
}

bool MysqlClient::Ping() {
	if (!IsConnected()) {
		return false;
	}
	try {
		vector<uint8_t> pkt {MysqlCmd::PING};
		uint8_t seq = 0;
		sock.SendMysqlPacket(pkt, seq);
		uint8_t srv_seq = 0;
		auto resp = sock.RecvMysqlPacket(srv_seq);
		return !resp.empty() && resp[0] == 0x00;
	} catch (...) {
		Close();
		return false;
	}
}

void MysqlClient::DrainRemainingResults(uint8_t &srv_seq, uint16_t status_flags) {
	bool deprecate_eof = (negotiated_caps & MysqlCap::DEPRECATE_EOF) != 0;
	vector<uint8_t> pkt;
	while ((status_flags & MysqlServerStatus::MORE_RESULTS_EXISTS) != 0) {
		status_flags = 0;
		if (!sock.TryRecvMysqlPacket(pkt, srv_seq) || pkt.empty()) {
			throw IOException("Unexpected EOF while draining additional MySQL result set");
		}
		uint8_t tag = pkt[0];
		if (tag == 0xFF) {
			throw IOException(MysqlWireCodec::ParseErrPacket(pkt));
		}
		if (tag == 0x00) {
			idx_t pos = 1;
			(void)MysqlWireCodec::ReadLenEncInt(pkt, pos);
			(void)MysqlWireCodec::ReadLenEncInt(pkt, pos);
			if (pos <= pkt.size() && pkt.size() - pos >= 2) {
				status_flags = MysqlWireCodec::ReadUInt16LE(pkt, pos);
			}
			continue;
		}
		if (tag == 0xFB) {
			throw IOException("MySQL LOCAL INFILE requests are not supported by Graft");
		}
		idx_t pos = 0;
		idx_t col_count = NumericCast<idx_t>(MysqlWireCodec::ReadLenEncInt(pkt, pos));
		for (idx_t i = 0; i < col_count; i++) {
			if (!sock.TryRecvMysqlPacket(pkt, srv_seq) || pkt.empty()) {
				throw IOException("Unexpected EOF while draining MySQL column definitions");
			}
			if (pkt[0] == 0xFF) {
				throw IOException(MysqlWireCodec::ParseErrPacket(pkt));
			}
		}
		if (!deprecate_eof) {
			if (!sock.TryRecvMysqlPacket(pkt, srv_seq) || pkt.empty()) {
				throw IOException("Unexpected EOF while draining MySQL column EOF");
			}
			if (pkt[0] == 0xFF) {
				throw IOException(MysqlWireCodec::ParseErrPacket(pkt));
			}
		}
		while (true) {
			if (!sock.TryRecvMysqlPacket(pkt, srv_seq) || pkt.empty()) {
				throw IOException("Unexpected EOF while draining MySQL rows");
			}
			if (pkt[0] == 0xFF) {
				throw IOException(MysqlWireCodec::ParseErrPacket(pkt));
			}
			if (!deprecate_eof && MysqlWireCodec::IsEofPacket(pkt)) {
				if (pkt.size() >= 5) {
					idx_t epos = 3;
					status_flags = MysqlWireCodec::ReadUInt16LE(pkt, epos);
				}
				break;
			}
			if (deprecate_eof && pkt[0] == 0xFE && pkt.size() < MysqlSocket::MAX_PACKET_PAYLOAD) {
				idx_t epos = 1;
				(void)MysqlWireCodec::ReadLenEncInt(pkt, epos);
				(void)MysqlWireCodec::ReadLenEncInt(pkt, epos);
				if (epos <= pkt.size() && pkt.size() - epos >= 2) {
					status_flags = MysqlWireCodec::ReadUInt16LE(pkt, epos);
				}
				break;
			}
		}
	}
}

UpstreamQueryResult MysqlClient::Query(const string &sql) {
	if (!IsConnected()) {
		throw IOException("MySQL upstream connection is not open");
	}

	vector<uint8_t> cmd;
	cmd.reserve(1 + sql.size());
	cmd.push_back(MysqlCmd::QUERY);
	MysqlWireCodec::WriteBytes(cmd, sql.data(), sql.size());

	// Close the connection on any mid-response error so unread packets cannot desync later queries.
	struct QueryInFlightGuard {
		MysqlClient &client;
		bool active = false;
		explicit QueryInFlightGuard(MysqlClient &client_p) : client(client_p) {
		}
		~QueryInFlightGuard() {
			if (active) {
				client.Close();
			}
		}
		void Arm() {
			active = true;
		}
		void Disarm() {
			active = false;
		}
	};
	QueryInFlightGuard in_flight(*this);

	uint8_t seq = 0;
	in_flight.Arm();
	sock.SendMysqlPacket(cmd, seq);

	UpstreamQueryResult result;
	uint8_t srv_seq = 0;
	vector<uint8_t> pkt;
	if (!sock.TryRecvMysqlPacket(pkt, srv_seq)) {
		throw IOException("MySQL socket recv failed (unexpected EOF)");
	}
	if (pkt.empty()) {
		throw IOException("Empty MySQL COM_QUERY response");
	}

	uint8_t tag = pkt[0];
	if (tag == 0xFF) {
		auto err_msg = MysqlWireCodec::ParseErrPacket(pkt);
		in_flight.Disarm();
		throw IOException(err_msg);
	}
	if (tag == 0x00) {
		// OK Packet (DML / DDL / TX)
		idx_t pos = 1;
		result.affected_rows = MysqlWireCodec::ReadLenEncInt(pkt, pos);
		result.last_insert_id = MysqlWireCodec::ReadLenEncInt(pkt, pos);
		uint16_t status_flags = 0;
		if (pos <= pkt.size() && pkt.size() - pos >= 2) {
			status_flags = MysqlWireCodec::ReadUInt16LE(pkt, pos);
		}
		if ((status_flags & MysqlServerStatus::MORE_RESULTS_EXISTS) != 0) {
			DrainRemainingResults(srv_seq, status_flags);
		}
		in_flight.Disarm();
		result.command_tag = "OK";
		return result;
	}
	if (tag == 0xFB) {
		throw IOException("MySQL LOCAL INFILE requests are not supported by Graft");
	}

	// Resultset: first packet contains lenenc column count.
	idx_t pos = 0;
	idx_t col_count = NumericCast<idx_t>(MysqlWireCodec::ReadLenEncInt(pkt, pos));
	result.columns.reserve(MinValue<idx_t>(col_count, 4096));

	for (idx_t i = 0; i < col_count; i++) {
		if (!sock.TryRecvMysqlPacket(pkt, srv_seq)) {
			throw IOException("MySQL socket recv failed (unexpected EOF while reading columns)");
		}
		if (!pkt.empty() && pkt[0] == 0xFF) {
			auto err_msg = MysqlWireCodec::ParseErrPacket(pkt);
			in_flight.Disarm();
			throw IOException(err_msg);
		}
		auto def = MysqlWireCodec::ParseColumnDef41(pkt);
		UpstreamColumnDesc col;
		col.name = def.name;
		col.native_type = def.field_type;
		col.native_flags = def.flags;
		col.charset = def.charset;
		col.duck_type = MysqlWireCodec::MysqlFieldToDuckType(def.field_type, def.flags, def.charset, def.column_length,
		                                                     def.decimals);
		col.is_binary_wire = (col.duck_type.id() == LogicalTypeId::BLOB || def.field_type == MysqlFieldType::BIT);
		result.columns.push_back(std::move(col));
	}

	bool deprecate_eof = (negotiated_caps & MysqlCap::DEPRECATE_EOF) != 0;
	if (!deprecate_eof) {
		if (!sock.TryRecvMysqlPacket(pkt, srv_seq)) {
			throw IOException("MySQL socket recv failed (unexpected EOF while reading column EOF)");
		}
		if (!pkt.empty() && pkt[0] == 0xFF) {
			auto err_msg = MysqlWireCodec::ParseErrPacket(pkt);
			in_flight.Disarm();
			throw IOException(err_msg);
		}
		if (!MysqlWireCodec::IsEofPacket(pkt)) {
			throw IOException("Expected MySQL EOF packet after column definitions");
		}
	}

	// Read text resultset rows reusing a single packet buffer until EOF/OK packet.
	vector<uint8_t> row_pkt;
	uint16_t status_flags = 0;
	while (true) {
		if (!sock.TryRecvMysqlPacket(row_pkt, srv_seq)) {
			throw IOException("MySQL socket recv failed (unexpected EOF while reading rows)");
		}
		if (row_pkt.empty()) {
			throw IOException("Unexpected empty MySQL row packet");
		}
		if (row_pkt[0] == 0xFF) {
			auto err_msg = MysqlWireCodec::ParseErrPacket(row_pkt);
			in_flight.Disarm();
			throw IOException(err_msg);
		}
		if (!deprecate_eof && MysqlWireCodec::IsEofPacket(row_pkt)) {
			if (row_pkt.size() >= 5) {
				idx_t epos = 3;
				status_flags = MysqlWireCodec::ReadUInt16LE(row_pkt, epos);
			}
			break;
		}
		if (deprecate_eof && row_pkt[0] == 0xFE && row_pkt.size() < MysqlSocket::MAX_PACKET_PAYLOAD) {
			idx_t epos = 1;
			(void)MysqlWireCodec::ReadLenEncInt(row_pkt, epos);
			(void)MysqlWireCodec::ReadLenEncInt(row_pkt, epos);
			if (epos <= row_pkt.size() && row_pkt.size() - epos >= 2) {
				status_flags = MysqlWireCodec::ReadUInt16LE(row_pkt, epos);
			}
			break;
		}

		idx_t rpos = 0;
		UpstreamRow row;
		row.is_null.resize(col_count, false);
		row.values.resize(col_count);
		for (idx_t c = 0; c < col_count; c++) {
			if (rpos >= row_pkt.size()) {
				throw IOException("Truncated MySQL text row packet");
			}
			if (row_pkt[rpos] == 0xFB) {
				row.is_null[c] = true;
				rpos++;
			} else {
				row.values[c] = MysqlWireCodec::ReadLenEncString(row_pkt, rpos);
			}
		}
		result.rows.push_back(std::move(row));
	}

	if ((status_flags & MysqlServerStatus::MORE_RESULTS_EXISTS) != 0) {
		DrainRemainingResults(srv_seq, status_flags);
	}
	in_flight.Disarm();
	result.command_tag = "SELECT " + to_string(result.rows.size());
	return result;
}

vector<UpstreamTableMeta> MysqlClient::IntrospectSchema(const string &schema) {
	auto escaped_schema = MysqlWireCodec::EscapeMysqlString(schema);

	string col_sql = StringUtil::Format("SELECT c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE, "
	                                    "c.IS_NULLABLE, c.NUMERIC_PRECISION, c.NUMERIC_SCALE "
	                                    "FROM information_schema.COLUMNS c "
	                                    "JOIN information_schema.TABLES t "
	                                    "ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME "
	                                    "WHERE c.TABLE_SCHEMA = '%s' AND t.TABLE_TYPE = 'BASE TABLE' "
	                                    "ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION",
	                                    escaped_schema);
	auto col_res = Query(col_sql);

	auto parse_optional_i64 = [](bool is_null, const string &text) -> int64_t {
		if (is_null || text.empty()) {
			return -1;
		}
		return SafeParseInt64(text, "mysql_info_schema");
	};

	unordered_map<string, idx_t> table_index;
	vector<UpstreamTableMeta> tables;
	for (auto &row : col_res.rows) {
		if (row.values.size() < 7) {
			continue;
		}
		const auto &tname = row.values[0];
		auto it = table_index.find(tname);
		if (it == table_index.end()) {
			table_index[tname] = tables.size();
			UpstreamTableMeta meta;
			meta.schema_name = schema;
			meta.table_name = tname;
			tables.push_back(std::move(meta));
			it = table_index.find(tname);
		}
		UpstreamTableColumnMeta col;
		col.name = row.values[1];
		col.native_type_name = StringUtil::Lower(row.values[2]);
		auto col_type_lower = StringUtil::Lower(row.values[3]);
		int64_t prec = parse_optional_i64(row.is_null[5], row.values[5]);
		int64_t scale = parse_optional_i64(row.is_null[6], row.values[6]);
		col.duck_type = MysqlWireCodec::MysqlInfoSchemaToDuckType(col.native_type_name, col_type_lower, prec, scale);
		col.nullable = StringUtil::CIEquals(row.values[4], "YES");
		col.is_unsigned = StringUtil::Contains(col_type_lower, "unsigned");
		col.is_binary = (col.duck_type.id() == LogicalTypeId::BLOB);
		tables[it->second].columns.push_back(std::move(col));
	}

	string pk_sql = StringUtil::Format("SELECT k.TABLE_NAME, k.COLUMN_NAME "
	                                   "FROM information_schema.KEY_COLUMN_USAGE k "
	                                   "WHERE k.TABLE_SCHEMA = '%s' AND k.CONSTRAINT_NAME = 'PRIMARY' "
	                                   "ORDER BY k.TABLE_NAME, k.ORDINAL_POSITION",
	                                   escaped_schema);
	auto pk_res = Query(pk_sql);
	for (auto &row : pk_res.rows) {
		if (row.values.size() < 2) {
			continue;
		}
		auto it = table_index.find(row.values[0]);
		if (it != table_index.end()) {
			tables[it->second].primary_key_columns.push_back(row.values[1]);
		}
	}

	return tables;
}

UpstreamQueryResult MysqlClient::FetchTableRows(const string &schema, const string &table,
                                                const vector<string> &columns, const string &where_sql) {
	string col_list;
	if (columns.empty()) {
		col_list = "*";
	} else {
		for (idx_t i = 0; i < columns.size(); i++) {
			if (i > 0) {
				col_list += ", ";
			}
			col_list += MysqlWireCodec::QuoteMysqlIdent(columns[i]);
		}
	}
	string sql = StringUtil::Format("SELECT %s FROM %s", col_list, Dialect().QualifyTable(schema, table));
	if (!where_sql.empty()) {
		sql += " WHERE " + where_sql;
	}
	return Query(sql);
}

bool MysqlClient::ColumnExists(const string &schema, const string &table, const string &column) {
	auto esc_s = MysqlWireCodec::EscapeMysqlString(schema);
	auto esc_t = MysqlWireCodec::EscapeMysqlString(table);
	auto esc_c = MysqlWireCodec::EscapeMysqlString(column);
	auto res = Query(
	    StringUtil::Format("SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s' "
	                       "AND COLUMN_NAME = '%s' LIMIT 1",
	                       esc_s, esc_t, esc_c));
	return !res.rows.empty();
}

} // namespace duckdb
