//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/upstream/upstream_client.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parser/column_definition.hpp"

namespace duckdb {

enum class UpstreamEngineType : uint8_t { POSTGRES = 0, MYSQL = 1, ICEBERG = 2, PARQUET = 3 };

string UpstreamEngineTypeToString(UpstreamEngineType type);
UpstreamEngineType UpstreamEngineTypeFromString(const string &name);
UpstreamEngineType DetectEngineTypeFromUri(const string &conn_str);

struct UpstreamConnectionParams {
	UpstreamEngineType engine = UpstreamEngineType::POSTGRES;
	string host = "127.0.0.1";
	uint16_t port = 5432;
	string user = "postgres";
	string password;
	string database = "postgres";
	string schema = "public";
	string sslmode;
	vector<pair<string, string>> extra_params;
	string raw_uri;

	static UpstreamConnectionParams Parse(const string &conn_str);
	string ToRedactedString() const;
};

struct UpstreamColumnDesc {
	string name;
	LogicalType duck_type = LogicalType::VARCHAR;
	uint32_t native_type = 0;
	uint32_t native_flags = 0;
	uint16_t charset = 0;
	bool is_binary_wire = false;
};

struct UpstreamRow {
	vector<bool> is_null;
	vector<string> values;
};

struct UpstreamQueryResult {
	vector<UpstreamColumnDesc> columns;
	vector<UpstreamRow> rows;
	string command_tag;
	uint64_t affected_rows = 0;
	uint64_t last_insert_id = 0;
};

struct UpstreamTableColumnMeta {
	string name;
	uint32_t native_type = 0;
	//! Lower-case engine type name (e.g. "json", "year", "int4"); used to decide filter pushdown safety.
	string native_type_name;
	LogicalType duck_type = LogicalType::VARCHAR;
	bool nullable = true;
	bool is_unsigned = false;
	bool is_binary = false;
};

struct UpstreamTableMeta {
	string schema_name;
	string table_name;
	vector<UpstreamTableColumnMeta> columns;
	vector<string> primary_key_columns;
};

//! Engine-agnostic canonical value encoding for local CoW Delta JSON storage.
struct OverlayValueCodec {
	static string FormatCanonicalJsonText(const Value &val);
	static Value ParseCanonicalTextValue(const string &text, const LogicalType &target_type);
	static string BytesToHexLower(const uint8_t *data, idx_t len);
	static string HexToBytes(const string &hex);
};

//! Encapsulates engine-specific SQL dialect, type mapping, wire value parsing, and DDL/transaction semantics.
class UpstreamDialect {
public:
	virtual ~UpstreamDialect() = default;

	virtual UpstreamEngineType EngineType() const = 0;
	virtual string EngineName() const = 0;

	virtual string QuoteIdent(const string &ident) const = 0;
	virtual string QualifyTable(const string &schema, const string &table) const = 0;
	virtual string FormatLiteral(const Value &val) const = 0;
	virtual string DuckTypeToSqlType(const LogicalType &type) const = 0;
	virtual Value ParseWireValue(const string &raw, const LogicalType &target_type,
	                             optional_ptr<const UpstreamColumnDesc> col_desc = nullptr) const = 0;
	virtual string FormatColumnDefault(const ColumnDefinition &col) const;
	virtual string BuildAddColumnDdl(const string &schema, const string &table, const ColumnDefinition &col,
	                                 bool if_not_exists) const = 0;

	//! Returns true if pushing `col <op> <const>` to upstream is guaranteed not to drop rows matching DuckDB semantics.
	//! native_type is the lower-case upstream type name of the column (empty if unknown).
	virtual bool CanPushFilterOp(const LogicalType &col_type, const string &native_type,
	                             ExpressionType expr_type) const = 0;

	virtual string BeginTransactionSql() const = 0;
	virtual string CommitTransactionSql() const {
		return "COMMIT";
	}
	virtual string RollbackTransactionSql() const {
		return "ROLLBACK";
	}
	virtual bool SupportsTransactionalDdl() const = 0;
	virtual string SelectForUpdateSuffix() const = 0;
};

//! Engine-agnostic upstream database client interface used by Graft Overlay, Freeze, and Push.
//! Implementations never reconnect implicitly: a lost connection inside a transaction must surface as an error.
class UpstreamClient {
public:
	virtual ~UpstreamClient() = default;

	virtual void Connect() = 0;
	virtual bool IsConnected() const = 0;
	virtual bool IsSocketHealthy() const {
		return IsConnected();
	}
	virtual void Close() = 0;
	virtual const UpstreamDialect &Dialect() const = 0;

	virtual UpstreamQueryResult Query(const string &sql) = 0;
	virtual vector<UpstreamTableMeta> IntrospectSchema(const string &schema) = 0;
	virtual UpstreamQueryResult FetchTableRows(const string &schema, const string &table, const vector<string> &columns,
	                                           const string &where_sql = "") = 0;
	virtual bool ColumnExists(const string &schema, const string &table, const string &column) = 0;
};

struct UpstreamFactory {
	static void ValidateUriScheme(const string &conn_str);
	static unique_ptr<UpstreamClient> CreateClient(const string &conn_str);
	static const UpstreamDialect &GetDialect(UpstreamEngineType engine);
	static const UpstreamDialect &GetDialectForUri(const string &conn_str);
};

} // namespace duckdb
