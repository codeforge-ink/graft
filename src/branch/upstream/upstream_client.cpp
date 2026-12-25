#include "duckdb/branch/upstream/upstream_client.hpp"

#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/mysql_wire/mysql_client.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_wire/pg_client.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

#include <cmath>

namespace duckdb {

namespace {

bool IsHexDigit(char ch) {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F');
}

uint8_t HexNibble(char ch) {
	if (ch >= '0' && ch <= '9') {
		return static_cast<uint8_t>(ch - '0');
	}
	if (ch >= 'a' && ch <= 'f') {
		return static_cast<uint8_t>(10 + (ch - 'a'));
	}
	if (ch >= 'A' && ch <= 'F') {
		return static_cast<uint8_t>(10 + (ch - 'A'));
	}
	throw InvalidInputException("Invalid hex digit '%c' in blob payload", ch);
}

string UpstreamUrlDecode(const string &in) {
	string out;
	out.reserve(in.size());
	for (idx_t i = 0; i < in.size(); i++) {
		if (in[i] == '%' && i + 2 < in.size() && IsHexDigit(in[i + 1]) && IsHexDigit(in[i + 2])) {
			out.push_back(static_cast<char>((HexNibble(in[i + 1]) << 4) | HexNibble(in[i + 2])));
			i += 2;
			continue;
		}
		out.push_back(in[i]);
	}
	return out;
}

uint16_t ParsePort(const string &text) {
	uint16_t port = SafeParseUint16(text, "port");
	if (port == 0) {
		throw InvalidInputException("Port 0 out of range in upstream connection string");
	}
	return port;
}

bool IsSecretUpstreamParam(const string &lower_key) {
	return lower_key == "password" || lower_key == "token" || lower_key == "passfile" ||
	       StringUtil::StartsWith(lower_key, "oauth2_");
}

struct SchemeEntry {
	const char *scheme;
	UpstreamEngineType engine;
};

const SchemeEntry SUPPORTED_SCHEMES[] = {
    {"postgres", UpstreamEngineType::POSTGRES},    {"postgresql", UpstreamEngineType::POSTGRES},
    {"mysql", UpstreamEngineType::MYSQL},          {"mysql2", UpstreamEngineType::MYSQL},
    {"mariadb", UpstreamEngineType::MYSQL},        {"tidb", UpstreamEngineType::MYSQL},
    {"iceberg", UpstreamEngineType::ICEBERG},      {"iceberg+rest", UpstreamEngineType::ICEBERG},
    {"iceberg+http", UpstreamEngineType::ICEBERG}, {"iceberg+https", UpstreamEngineType::ICEBERG},
    {"parquet", UpstreamEngineType::PARQUET}};

//! Returns the lower-case URI scheme, or "" for libpq key-value strings.
string ExtractScheme(const string &conn_str) {
	auto trimmed = conn_str;
	StringUtil::Trim(trimmed);
	auto pos = trimmed.find("://");
	if (pos == string::npos) {
		return string();
	}
	return StringUtil::Lower(trimmed.substr(0, pos));
}

bool TryLookupScheme(const string &scheme, UpstreamEngineType &out_engine) {
	for (auto &entry : SUPPORTED_SCHEMES) {
		if (scheme == entry.scheme) {
			out_engine = entry.engine;
			return true;
		}
	}
	return false;
}

class PgDialect final : public UpstreamDialect {
public:
	UpstreamEngineType EngineType() const override {
		return UpstreamEngineType::POSTGRES;
	}
	string EngineName() const override {
		return "PostgreSQL";
	}
	string QuoteIdent(const string &ident) const override {
		return PgWireCodec::QuotePgIdent(ident);
	}
	string QualifyTable(const string &schema, const string &table) const override {
		if (schema.empty()) {
			return QuoteIdent(table);
		}
		return QuoteIdent(schema) + "." + QuoteIdent(table);
	}
	string FormatLiteral(const Value &val) const override {
		if (val.IsNull()) {
			return "NULL";
		}
		if (val.type().id() == LogicalTypeId::FLOAT || val.type().id() == LogicalTypeId::DOUBLE) {
			double d = val.type().id() == LogicalTypeId::FLOAT ? static_cast<double>(FloatValue::Get(val))
			                                                   : DoubleValue::Get(val);
			if (std::isnan(d)) {
				return "'NaN'::float8";
			}
			if (std::isinf(d)) {
				return d > 0 ? "'Infinity'::float8" : "'-Infinity'::float8";
			}
		}
		if (val.type().id() == LogicalTypeId::BLOB) {
			const auto &raw = StringValue::Get(val);
			return "'\\x" +
			       OverlayValueCodec::BytesToHexLower(reinterpret_cast<const uint8_t *>(raw.data()), raw.size()) +
			       "'::bytea";
		}
		return PgWireCodec::FormatPgLiteral(val);
	}
	string DuckTypeToSqlType(const LogicalType &type) const override {
		return PgWireCodec::DuckTypeToPgSqlType(type);
	}
	Value ParseWireValue(const string &raw, const LogicalType &target_type,
	                     optional_ptr<const UpstreamColumnDesc> col_desc) const override {
		(void)col_desc;
		if (target_type.id() == LogicalTypeId::BLOB && StringUtil::StartsWith(raw, "\\x")) {
			return Value::BLOB_RAW(OverlayValueCodec::HexToBytes(raw.substr(2)));
		}
		return OverlayValueCodec::ParseCanonicalTextValue(raw, target_type);
	}
	string BuildAddColumnDdl(const string &schema, const string &table, const ColumnDefinition &col,
	                         bool if_not_exists) const override {
		string clause = if_not_exists ? "ADD COLUMN IF NOT EXISTS" : "ADD COLUMN";
		return StringUtil::Format("ALTER TABLE %s %s %s %s%s", QualifyTable(schema, table), clause,
		                          QuoteIdent(col.Name().GetIdentifierName()), DuckTypeToSqlType(col.Type()),
		                          FormatColumnDefault(col));
	}
	bool CanPushFilterOp(const LogicalType &col_type, const string &native_type,
	                     ExpressionType expr_type) const override {
		(void)native_type;
		switch (col_type.id()) {
		case LogicalTypeId::BLOB:
		case LogicalTypeId::FLOAT:
			// float4 = numeric literal is evaluated as float8 in PostgreSQL and misses rows.
			return false;
		case LogicalTypeId::VARCHAR:
			// Range comparisons follow the column collation in PostgreSQL, not DuckDB's binary order.
			return expr_type == ExpressionType::COMPARE_EQUAL || expr_type == ExpressionType::COMPARE_IN ||
			       expr_type == ExpressionType::OPERATOR_IS_NULL || expr_type == ExpressionType::OPERATOR_IS_NOT_NULL;
		default:
			return true;
		}
	}
	string BeginTransactionSql() const override {
		return "BEGIN";
	}
	bool SupportsTransactionalDdl() const override {
		return true;
	}
	string SelectForUpdateSuffix() const override {
		return " FOR UPDATE";
	}
};

class PgUpstreamClient final : public UpstreamClient {
public:
	explicit PgUpstreamClient(const UpstreamConnectionParams &params_p) : client(ToPgParams(params_p)) {
	}

	void Connect() override {
		client.Connect();
	}
	bool IsConnected() const override {
		return client.IsConnected();
	}
	bool IsSocketHealthy() const override {
		return client.IsSocketHealthy();
	}
	void Close() override {
		client.Close();
	}
	const UpstreamDialect &Dialect() const override {
		return UpstreamFactory::GetDialect(UpstreamEngineType::POSTGRES);
	}

	UpstreamQueryResult Query(const string &sql) override {
		EnsureConnected();
		return ConvertResult(client.Query(sql));
	}

	vector<UpstreamTableMeta> IntrospectSchema(const string &schema) override {
		EnsureConnected();
		auto pg_tables = client.IntrospectSchema(schema);
		vector<UpstreamTableMeta> out;
		out.reserve(pg_tables.size());
		for (auto &t : pg_tables) {
			UpstreamTableMeta m;
			m.schema_name = std::move(t.schema_name);
			m.table_name = std::move(t.table_name);
			m.primary_key_columns = std::move(t.primary_key_columns);
			m.columns.reserve(t.columns.size());
			for (auto &c : t.columns) {
				UpstreamTableColumnMeta cm;
				cm.name = std::move(c.name);
				cm.native_type = c.type_oid;
				cm.duck_type = std::move(c.duck_type);
				cm.nullable = c.nullable;
				cm.is_binary = (cm.duck_type.id() == LogicalTypeId::BLOB);
				m.columns.push_back(std::move(cm));
			}
			out.push_back(std::move(m));
		}
		return out;
	}

	UpstreamQueryResult FetchTableRows(const string &schema, const string &table, const vector<string> &columns,
	                                   const string &where_sql) override {
		EnsureConnected();
		return ConvertResult(client.FetchTableRows(schema, table, columns, where_sql));
	}

	bool ColumnExists(const string &schema, const string &table, const string &column) override {
		auto esc_s = StringUtil::Replace(schema, "'", "''");
		auto esc_t = StringUtil::Replace(table, "'", "''");
		auto esc_c = StringUtil::Replace(column, "'", "''");
		auto res = Query(StringUtil::Format(
		    "SELECT 1 FROM information_schema.columns WHERE table_schema = '%s' AND table_name = '%s' "
		    "AND column_name = '%s' LIMIT 1",
		    esc_s, esc_t, esc_c));
		return !res.rows.empty();
	}

private:
	void EnsureConnected() const {
		if (!client.IsConnected()) {
			throw IOException("PostgreSQL upstream connection is not open");
		}
	}

	static PgConnectionParams ToPgParams(const UpstreamConnectionParams &p) {
		PgConnectionParams out;
		out.host = p.host;
		out.port = p.port;
		out.user = p.user;
		out.password = p.password;
		out.database = p.database;
		out.schema = p.schema;
		out.sslmode = p.sslmode;
		out.extra_params = p.extra_params;
		return out;
	}

	static UpstreamQueryResult ConvertResult(PgQueryResult pg_res) {
		UpstreamQueryResult out;
		out.command_tag = std::move(pg_res.command_tag);
		out.columns.reserve(pg_res.columns.size());
		for (auto &c : pg_res.columns) {
			UpstreamColumnDesc cd;
			cd.name = std::move(c.name);
			cd.native_type = c.type_oid;
			cd.duck_type = std::move(c.duck_type);
			cd.is_binary_wire = (cd.duck_type.id() == LogicalTypeId::BLOB);
			out.columns.push_back(std::move(cd));
		}
		out.rows.reserve(pg_res.rows.size());
		for (auto &r : pg_res.rows) {
			UpstreamRow ur;
			ur.is_null = std::move(r.is_null);
			ur.values = std::move(r.values);
			out.rows.push_back(std::move(ur));
		}
		return out;
	}

private:
	PgClient client;
};

class IcebergDialect final : public UpstreamDialect {
public:
	UpstreamEngineType EngineType() const override {
		return UpstreamEngineType::ICEBERG;
	}
	string EngineName() const override {
		return "Iceberg";
	}
	string QuoteIdent(const string &ident) const override {
		return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
	}
	string QualifyTable(const string &schema, const string &table) const override {
		if (schema.empty()) {
			return QuoteIdent(table);
		}
		return QuoteIdent(schema) + "." + QuoteIdent(table);
	}
	string FormatLiteral(const Value &val) const override {
		if (val.IsNull()) {
			return "NULL";
		}
		if (val.type().id() == LogicalTypeId::BOOLEAN) {
			return BooleanValue::Get(val) ? "TRUE" : "FALSE";
		}
		if (val.type().id() == LogicalTypeId::BLOB) {
			const auto &raw = StringValue::Get(val);
			return "X'" +
			       OverlayValueCodec::BytesToHexLower(reinterpret_cast<const uint8_t *>(raw.data()), raw.size()) + "'";
		}
		if (val.type().IsNumeric()) {
			return val.ToString();
		}
		return "'" + StringUtil::Replace(val.ToString(), "'", "''") + "'";
	}
	string DuckTypeToSqlType(const LogicalType &type) const override {
		switch (type.id()) {
		case LogicalTypeId::BOOLEAN:
			return "BOOLEAN";
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
			return "INT";
		case LogicalTypeId::BIGINT:
			return "BIGINT";
		case LogicalTypeId::FLOAT:
			return "FLOAT";
		case LogicalTypeId::DOUBLE:
			return "DOUBLE";
		case LogicalTypeId::DECIMAL:
			return type.ToString();
		case LogicalTypeId::DATE:
			return "DATE";
		case LogicalTypeId::TIME:
			return "TIME";
		case LogicalTypeId::TIMESTAMP:
			return "TIMESTAMP";
		case LogicalTypeId::TIMESTAMP_TZ:
			return "TIMESTAMPTZ";
		case LogicalTypeId::BLOB:
			return "BINARY";
		case LogicalTypeId::UUID:
			return "UUID";
		default:
			return "STRING";
		}
	}
	Value ParseWireValue(const string &raw, const LogicalType &target_type,
	                     optional_ptr<const UpstreamColumnDesc> col_desc) const override {
		return OverlayValueCodec::ParseCanonicalTextValue(raw, target_type);
	}
	string BuildAddColumnDdl(const string &schema, const string &table, const ColumnDefinition &col,
	                         bool if_not_exists) const override {
		return StringUtil::Format("ALTER TABLE %s ADD COLUMN %s%s %s", QualifyTable(schema, table),
		                          if_not_exists ? "IF NOT EXISTS " : "", QuoteIdent(col.Name().GetIdentifierName()),
		                          DuckTypeToSqlType(col.Type()));
	}
	bool CanPushFilterOp(const LogicalType &col_type, const string &native_type,
	                     ExpressionType expr_type) const override {
		return false;
	}
	string BeginTransactionSql() const override {
		return "-- Iceberg atomic snapshot patch";
	}
	bool SupportsTransactionalDdl() const override {
		return false;
	}
	string SelectForUpdateSuffix() const override {
		return "";
	}
};

class ParquetDialect final : public UpstreamDialect {
public:
	UpstreamEngineType EngineType() const override {
		return UpstreamEngineType::PARQUET;
	}
	string EngineName() const override {
		return "Parquet";
	}
	string QuoteIdent(const string &ident) const override {
		return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
	}
	string QualifyTable(const string &schema, const string &table) const override {
		if (schema.empty()) {
			return QuoteIdent(table);
		}
		return QuoteIdent(schema) + "." + QuoteIdent(table);
	}
	string FormatLiteral(const Value &val) const override {
		if (val.IsNull()) {
			return "NULL";
		}
		if (val.type().id() == LogicalTypeId::BOOLEAN) {
			return BooleanValue::Get(val) ? "TRUE" : "FALSE";
		}
		if (val.type().id() == LogicalTypeId::FLOAT || val.type().id() == LogicalTypeId::DOUBLE) {
			double d = val.type().id() == LogicalTypeId::FLOAT ? static_cast<double>(FloatValue::Get(val))
			                                                   : DoubleValue::Get(val);
			if (std::isnan(d)) {
				return "'NaN'::DOUBLE";
			}
			if (std::isinf(d)) {
				return d > 0 ? "'Infinity'::DOUBLE" : "'-Infinity'::DOUBLE";
			}
			return val.ToSQLString();
		}
		if (val.type().id() == LogicalTypeId::BLOB) {
			const auto &raw = StringValue::Get(val);
			return "'\\x" +
			       OverlayValueCodec::BytesToHexLower(reinterpret_cast<const uint8_t *>(raw.data()), raw.size()) +
			       "'::BLOB";
		}
		return val.ToSQLString();
	}
	string DuckTypeToSqlType(const LogicalType &type) const override {
		return type.ToString();
	}
	Value ParseWireValue(const string &raw, const LogicalType &target_type,
	                     optional_ptr<const UpstreamColumnDesc> col_desc) const override {
		(void)col_desc;
		return OverlayValueCodec::ParseCanonicalTextValue(raw, target_type);
	}
	string BuildAddColumnDdl(const string &schema, const string &table, const ColumnDefinition &col,
	                         bool if_not_exists) const override {
		return StringUtil::Format("ALTER TABLE %s ADD COLUMN %s%s %s%s", QualifyTable(schema, table),
		                          if_not_exists ? "IF NOT EXISTS " : "", QuoteIdent(col.Name().GetIdentifierName()),
		                          DuckTypeToSqlType(col.Type()), FormatColumnDefault(col));
	}
	bool CanPushFilterOp(const LogicalType &col_type, const string &native_type,
	                     ExpressionType expr_type) const override {
		(void)native_type;
		(void)expr_type;
		switch (col_type.id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::UHUGEINT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIME:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::UUID:
			return true;
		default:
			return false;
		}
	}
	string BeginTransactionSql() const override {
		return "-- Parquet read-only overlay";
	}
	bool SupportsTransactionalDdl() const override {
		return false;
	}
	string SelectForUpdateSuffix() const override {
		return "";
	}
};

} // namespace

//===--------------------------------------------------------------------===//
// Engine Type & Connection Params
//===--------------------------------------------------------------------===//
string UpstreamEngineTypeToString(UpstreamEngineType type) {
	switch (type) {
	case UpstreamEngineType::POSTGRES:
		return "postgres";
	case UpstreamEngineType::MYSQL:
		return "mysql";
	case UpstreamEngineType::ICEBERG:
		return "iceberg";
	case UpstreamEngineType::PARQUET:
		return "parquet";
	default:
		throw InternalException("Unsupported upstream engine type %d", static_cast<int32_t>(type));
	}
}

UpstreamEngineType UpstreamEngineTypeFromString(const string &name) {
	auto lower = StringUtil::Lower(name);
	UpstreamEngineType engine;
	if (TryLookupScheme(lower, engine)) {
		return engine;
	}
	throw InvalidInputException("Unknown upstream engine \"%s\"", name);
}

UpstreamEngineType DetectEngineTypeFromUri(const string &conn_str) {
	auto scheme = ExtractScheme(conn_str);
	UpstreamEngineType engine = UpstreamEngineType::POSTGRES;
	if (!scheme.empty()) {
		TryLookupScheme(scheme, engine);
	}
	return engine;
}

void UpstreamFactory::ValidateUriScheme(const string &conn_str) {
	auto scheme = ExtractScheme(conn_str);
	UpstreamEngineType engine;
	if (scheme.empty() || TryLookupScheme(scheme, engine)) {
		return;
	}
	throw NotImplementedException(
	    "Database engine scheme \"%s://\" is not yet supported in Graft (supported: postgres://, postgresql://, "
	    "mysql://, mariadb://, tidb://, iceberg://, iceberg+rest://, iceberg+http://, iceberg+https://, parquet://)",
	    scheme);
}

UpstreamConnectionParams UpstreamConnectionParams::Parse(const string &conn_str) {
	UpstreamConnectionParams params;
	auto trimmed = conn_str;
	StringUtil::Trim(trimmed);
	if (trimmed.empty()) {
		throw InvalidInputException("Upstream database connection string cannot be empty");
	}

	auto scheme_pos = trimmed.find("://");
	if (scheme_pos != string::npos) {
		UpstreamFactory::ValidateUriScheme(trimmed);
		params.engine = DetectEngineTypeFromUri(trimmed);
		params.raw_uri = trimmed;
		if (params.engine == UpstreamEngineType::ICEBERG) {
			auto ice = IcebergUri::Parse(trimmed);
			params.host = ice.is_rest ? ice.host : ice.local_path;
			params.port = ice.is_rest ? ice.port : 0;
			params.user = ice.user;
			params.password = ice.password;
			params.database = ice.is_rest ? (ice.warehouse.empty() ? "iceberg" : ice.warehouse)
			                              : IcebergPathUtil::BaseName(ice.local_path);
			params.schema = ice.schema;
			return params;
		}
		if (params.engine == UpstreamEngineType::PARQUET) {
			auto pq = ParquetUri::Parse(trimmed);
			params.host = pq.resolved_path;
			params.port = 0;
			params.database = IcebergPathUtil::BaseName(pq.root_dir);
			params.schema = pq.schema.empty() ? "default" : pq.schema;
			return params;
		}
		if (params.engine == UpstreamEngineType::MYSQL) {
			params.port = 3306;
			params.user = "root";
			params.database = "";
			params.schema = "";
		} else {
			params.port = 5432;
			params.user = "postgres";
			params.database = "postgres";
			params.schema = "public";
		}

		string rest = trimmed.substr(scheme_pos + 3);

		// Userinfo ends at the last '@' so that unencoded '/', '?' or '@' in passwords still parse.
		auto at_pos = rest.rfind('@');
		if (at_pos != string::npos) {
			auto userinfo = rest.substr(0, at_pos);
			rest = rest.substr(at_pos + 1);
			auto colon_pos = userinfo.find(':');
			if (colon_pos != string::npos) {
				params.user = UpstreamUrlDecode(userinfo.substr(0, colon_pos));
				params.password = UpstreamUrlDecode(userinfo.substr(colon_pos + 1));
			} else {
				params.user = UpstreamUrlDecode(userinfo);
			}
		}

		// Separate query string (?schema=...)
		string query_part;
		auto qpos = rest.find('?');
		if (qpos != string::npos) {
			query_part = rest.substr(qpos + 1);
			rest = rest.substr(0, qpos);
		}

		// Separate path (/dbname)
		auto slash_pos = rest.find('/');
		if (slash_pos != string::npos) {
			auto db_part = rest.substr(slash_pos + 1);
			if (!db_part.empty()) {
				params.database = UpstreamUrlDecode(db_part);
			}
			rest = rest.substr(0, slash_pos);
		}

		// Host & port ([v6]:port, host:port or host)
		if (!rest.empty()) {
			string port_part;
			if (rest[0] == '[') {
				auto close_pos = rest.find(']');
				if (close_pos == string::npos) {
					throw InvalidInputException("Invalid IPv6 host in upstream connection string");
				}
				params.host = rest.substr(1, close_pos - 1);
				if (close_pos + 1 < rest.size()) {
					if (rest[close_pos + 1] != ':') {
						throw InvalidInputException("Invalid host/port in upstream connection string");
					}
					port_part = rest.substr(close_pos + 2);
				}
			} else {
				auto colon_pos = rest.rfind(':');
				if (colon_pos != string::npos) {
					params.host = rest.substr(0, colon_pos);
					port_part = rest.substr(colon_pos + 1);
				} else {
					params.host = rest;
				}
			}
			if (!port_part.empty()) {
				params.port = ParsePort(port_part);
			}
		}

		// Default MySQL schema to URI database name before applying explicit ?schema= override.
		if (params.engine == UpstreamEngineType::MYSQL && params.schema.empty()) {
			params.schema = params.database;
		}

		// Parse query params
		if (!query_part.empty()) {
			for (auto &pair : StringUtil::Split(query_part, '&')) {
				auto eq = pair.find('=');
				if (eq == string::npos) {
					continue;
				}
				auto k = StringUtil::Lower(pair.substr(0, eq));
				auto v = UpstreamUrlDecode(pair.substr(eq + 1));
				if (k == "schema" && !v.empty()) {
					params.schema = v;
				} else if (k == "sslmode" && !v.empty()) {
					params.sslmode = v;
				} else if (k == "password") {
					if (params.password.empty()) {
						params.password = v;
					}
				} else if (!IsSecretUpstreamParam(k) && !v.empty()) {
					params.extra_params.emplace_back(k, v);
				}
			}
		}
		return params;
	}

	// Libpq key-value syntax defaults to PostgreSQL.
	auto pg = PgConnectionParams::Parse(trimmed);
	params.engine = UpstreamEngineType::POSTGRES;
	params.host = pg.host;
	params.port = pg.port;
	params.user = pg.user;
	params.password = pg.password;
	params.database = pg.database;
	params.schema = pg.schema;
	params.sslmode = pg.sslmode;
	params.extra_params = pg.extra_params;
	return params;
}

string UpstreamConnectionParams::ToRedactedString() const {
	if (engine == UpstreamEngineType::ICEBERG) {
		if (!raw_uri.empty()) {
			return IcebergUri::Parse(raw_uri).ToRedactedString();
		}
		return "iceberg://" + host;
	}
	if (engine == UpstreamEngineType::PARQUET) {
		if (!raw_uri.empty()) {
			return ParquetUri::Parse(raw_uri).ToRedactedString();
		}
		return "parquet://" + host;
	}
	if (engine == UpstreamEngineType::MYSQL) {
		string target_db = database.empty() ? schema : database;
		string out = StringUtil::Format("mysql://%s@%s:%u/%s", user, host, port, target_db);
		vector<string> q;
		if (!schema.empty() && schema != target_db) {
			q.push_back("schema=" + schema);
		}
		if (!sslmode.empty()) {
			q.push_back("sslmode=" + sslmode);
		}
		for (auto &kv : extra_params) {
			q.push_back(kv.first + "=" + kv.second);
		}
		if (!q.empty()) {
			out += "?" + StringUtil::Join(q, "&");
		}
		return out;
	}
	string out = StringUtil::Format("postgres://%s@%s:%u/%s?schema=%s", user, host, port, database, schema);
	if (!sslmode.empty()) {
		out += "&sslmode=" + sslmode;
	}
	for (auto &kv : extra_params) {
		out += "&" + kv.first + "=" + kv.second;
	}
	return out;
}

//===--------------------------------------------------------------------===//
// OverlayValueCodec (engine-agnostic Delta JSON serialization)
//===--------------------------------------------------------------------===//
string OverlayValueCodec::BytesToHexLower(const uint8_t *data, idx_t len) {
	static const char HEX[] = "0123456789abcdef";
	string out;
	out.reserve(len * 2);
	for (idx_t i = 0; i < len; i++) {
		out.push_back(HEX[(data[i] >> 4) & 0xF]);
		out.push_back(HEX[data[i] & 0xF]);
	}
	return out;
}

string OverlayValueCodec::HexToBytes(const string &hex) {
	if (hex.size() % 2 != 0) {
		throw InvalidInputException("Invalid hex string length (%llu)", hex.size());
	}
	string out;
	out.reserve(hex.size() / 2);
	for (idx_t i = 0; i < hex.size(); i += 2) {
		uint8_t hi = HexNibble(hex[i]);
		uint8_t lo = HexNibble(hex[i + 1]);
		out.push_back(static_cast<char>((hi << 4) | lo));
	}
	return out;
}

string OverlayValueCodec::FormatCanonicalJsonText(const Value &val) {
	if (val.type().id() == LogicalTypeId::BLOB) {
		const auto &raw = StringValue::Get(val);
		return "\\x" + BytesToHexLower(reinterpret_cast<const uint8_t *>(raw.data()), raw.size());
	}
	return val.ToString();
}

Value OverlayValueCodec::ParseCanonicalTextValue(const string &text, const LogicalType &target_type) {
	switch (target_type.id()) {
	case LogicalTypeId::VARCHAR:
		return Value(text);
	case LogicalTypeId::BLOB: {
		// Canonical form is \x + lower-case hex; anything else is DuckDB's escaped blob text (legacy deltas).
		if (StringUtil::StartsWith(text, "\\x") && text.size() % 2 == 0) {
			bool all_hex = true;
			for (idx_t i = 2; i < text.size() && all_hex; i++) {
				all_hex = IsHexDigit(text[i]);
			}
			if (all_hex) {
				return Value::BLOB_RAW(HexToBytes(text.substr(2)));
			}
		}
		return Value(text).DefaultCastAs(LogicalType::BLOB);
	}
	default:
		// DuckDB casts are locale-independent and raise ConversionException on malformed input.
		return Value(text).DefaultCastAs(target_type);
	}
}

//===--------------------------------------------------------------------===//
// UpstreamDialect Base Helpers & Factory
//===--------------------------------------------------------------------===//
string UpstreamDialect::FormatColumnDefault(const ColumnDefinition &col) const {
	if (!col.HasDefaultValue()) {
		return "";
	}
	auto &def_expr = col.DefaultValue();
	if (def_expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto val = def_expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		auto typed = val.IsNull() ? Value(col.Type()) : val.DefaultCastAs(col.Type());
		return " DEFAULT " + FormatLiteral(typed);
	}
	return "";
}

const UpstreamDialect &UpstreamFactory::GetDialect(UpstreamEngineType engine) {
	static const PgDialect pg_dialect;
	static const IcebergDialect iceberg_dialect;
	static const ParquetDialect parquet_dialect;
	switch (engine) {
	case UpstreamEngineType::POSTGRES:
		return pg_dialect;
	case UpstreamEngineType::MYSQL:
		return GetMysqlUpstreamDialect();
	case UpstreamEngineType::ICEBERG:
		return iceberg_dialect;
	case UpstreamEngineType::PARQUET:
		return parquet_dialect;
	default:
		throw InternalException("Unsupported upstream engine type %d", static_cast<int32_t>(engine));
	}
}

const UpstreamDialect &UpstreamFactory::GetDialectForUri(const string &conn_str) {
	return GetDialect(DetectEngineTypeFromUri(conn_str));
}

unique_ptr<UpstreamClient> UpstreamFactory::CreateClient(const string &conn_str) {
	auto params = UpstreamConnectionParams::Parse(conn_str);
	switch (params.engine) {
	case UpstreamEngineType::POSTGRES:
		return make_uniq<PgUpstreamClient>(params);
	case UpstreamEngineType::MYSQL:
		return make_uniq<MysqlClient>(params);
	default:
		throw NotImplementedException("Unsupported upstream engine");
	}
}

} // namespace duckdb
