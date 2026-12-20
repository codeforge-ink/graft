//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/mysql_wire/mysql_client.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"

namespace duckdb {

//! Zero-dependency MySQL 8.0 Wire Protocol v10 client
//! (mysql_native_password / caching_sha2_password fast & RSA-OAEP full auth / sha256_password / AuthSwitchRequest).
class MysqlClient final : public UpstreamClient {
public:
	explicit MysqlClient(UpstreamConnectionParams params);
	~MysqlClient() override;

	void Connect() override;
	bool IsConnected() const override;
	bool IsTlsActive() const;
	bool IsSocketHealthy() const override;
	void Close() override;
	const UpstreamDialect &Dialect() const override;

	//! Executes a Text Protocol COM_QUERY (0x03) and collects all result rows or OK metadata.
	UpstreamQueryResult Query(const string &sql) override;

	//! Sends COM_PING (0x0E) to verify connection liveness.
	bool Ping();

	//! Introspects base tables, columns (with unsigned/decimal/blob metadata), and ordered PRIMARY KEYs.
	vector<UpstreamTableMeta> IntrospectSchema(const string &schema) override;

	//! Fetches rows from a remote MySQL table with optional projection & WHERE clause pushdown.
	UpstreamQueryResult FetchTableRows(const string &schema, const string &table, const vector<string> &columns,
	                                   const string &where_sql = "") override;

	//! Checks if column exists in information_schema.COLUMNS (used for idempotent MySQL 8.0 ADD COLUMN).
	bool ColumnExists(const string &schema, const string &table, const string &column) override;

	const string &GetServerVersion() const {
		return server_version;
	}

private:
	void PerformHandshake();
	void DrainRemainingResults(uint8_t &srv_seq, uint16_t status_flags);
	static vector<uint8_t> ComputePluginAuthResponse(const string &plugin, const string &password,
	                                                 const vector<uint8_t> &scramble, bool tls_active);

private:
	UpstreamConnectionParams params;
	MysqlSocket sock;
	bool connected = false;
	string server_version;
	uint32_t negotiated_caps = 0;
};

} // namespace duckdb
