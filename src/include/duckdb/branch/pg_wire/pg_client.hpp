//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/pg_wire/pg_client.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct PgColumnDesc {
	string name;
	uint32_t type_oid = PgOid::TEXT;
	LogicalType duck_type = LogicalType::VARCHAR;
};

struct PgRow {
	vector<bool> is_null;
	vector<string> values;
};

struct PgQueryResult {
	vector<PgColumnDesc> columns;
	vector<PgRow> rows;
	string command_tag;
};

struct PgTableColumnMeta {
	string name;
	uint32_t type_oid = PgOid::TEXT;
	LogicalType duck_type = LogicalType::VARCHAR;
	bool nullable = true;
};

struct PgTableMeta {
	string schema_name;
	string table_name;
	vector<PgTableColumnMeta> columns;
	vector<string> primary_key_columns;
};

//! Zero-dependency PostgreSQL Wire Protocol v3 client (trust / cleartext / MD5 / SCRAM-SHA-256).
class PgClient {
public:
	explicit PgClient(PgConnectionParams params);
	~PgClient();

	void Connect();
	bool IsConnected() const;
	bool IsTlsActive() const;
	bool IsSocketHealthy() const;
	void Close();

	//! Executes a Simple Query ('Q') and collects all result rows.
	PgQueryResult Query(const string &sql);

	//! Introspects base tables, columns, and PRIMARY KEY columns in the given PG schema.
	vector<PgTableMeta> IntrospectSchema(const string &pg_schema);

	//! Fetches rows from a remote PG table with optional column projection and WHERE clause pushdown.
	PgQueryResult FetchTableRows(const string &pg_schema, const string &pg_table, const vector<string> &columns,
	                             const string &where_sql = "");

private:
	void NegotiateSsl(const string &mode);
	void PerformHandshake();
	void HandleMD5Auth(const uint8_t salt[4]);
	void HandleScramSha256Auth();
	static string FormatErrorResponse(const vector<uint8_t> &payload);

private:
	PgConnectionParams params;
	PgSocket sock;
	bool connected = false;
	char tx_status = 'I';
};

} // namespace duckdb
