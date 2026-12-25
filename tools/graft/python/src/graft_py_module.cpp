//===----------------------------------------------------------------------===//
//                         DuckDB / Graft Python SDK
//
// tools/graft/python/src/graft_py_module.cpp
//
//===----------------------------------------------------------------------===//

#include "graft_py_internal.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/expression/bound_parameter_data.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include <filesystem>

#ifndef GRAFT_VERSION_STRING
#define GRAFT_VERSION_STRING "dev"
#endif

namespace graft_py {

using namespace duckdb;

namespace {

//===--------------------------------------------------------------------===//
// Process-wide InstancePool
//===--------------------------------------------------------------------===//

struct InstancePoolState {
	mutex pool_lock;
	unordered_map<string, weak_ptr<GraftInstanceHolder>> entries;
};

InstancePoolState &GetInstancePool() {
	// Intentionally heap-allocated to avoid static destruction order issues during Python shutdown.
	static auto *pool = new InstancePoolState();
	return *pool;
}

string CanonicalizeStorePath(const string &path, bool &out_in_memory) {
	if (path.empty() || path == ":memory:") {
		out_in_memory = true;
		return string();
	}
	out_in_memory = false;
	std::error_code ec;
	auto abs_path = std::filesystem::absolute(std::filesystem::path(path), ec);
	if (ec) {
		return path;
	}
	auto canonical = std::filesystem::weakly_canonical(abs_path, ec);
	if (!ec) {
		return canonical.string();
	}
	return abs_path.lexically_normal().string();
}

bool HasMountedTables(Connection &con) {
	auto res = con.Query("SHOW MOUNTED TABLES;");
	return res && !res->HasError() && res->RowCount() > 0;
}

bool IsPersistentDefaultDatabase(DuckDB &db) {
	try {
		auto &db_mgr = DatabaseManager::Get(*db.instance);
		auto attached = db_mgr.GetDatabase(db_mgr.GetDefaultDatabase());
		return attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory();
	} catch (...) {
		return false;
	}
}

void HydrateCredentialCache(DuckDB &db, const std::vector<std::string> &mount_uris) {
	if (mount_uris.empty()) {
		return;
	}
	string cred_db_path;
	{
		auto &db_mgr = DatabaseManager::Get(*db.instance);
		auto attached = db_mgr.GetDatabase(db_mgr.GetDefaultDatabase());
		if (attached && attached->HasStorageManager() && !attached->GetStorageManager().InMemory()) {
			cred_db_path = attached->GetStorageManager().GetDBPath();
		}
	}
	auto cred_cache = GraftCredentialCache::GetOrCreate(*db.instance, cred_db_path);
	if (!cred_cache) {
		return;
	}
	for (const auto &uri : mount_uris) {
		if (uri.empty()) {
			continue;
		}
		auto parsed = UpstreamConnectionParams::Parse(uri);
		cred_cache->Store(parsed.ToRedactedString(), uri);
	}
}

void AllowMountedIcebergDirectories(DuckDB &db, Connection &con) {
	try {
		con.context->RunFunctionInTransaction([&]() {
			auto &db_mgr = DatabaseManager::Get(*con.context);
			auto db_name = db_mgr.GetDefaultDatabase(*con.context);
			auto attached = db_mgr.GetDatabase(*con.context, db_name);
			if (attached && attached->GetCatalog().IsDuckCatalog()) {
				auto &duck_cat = attached->GetCatalog().Cast<DuckCatalog>();
				duck_cat.ScanSchemas(*con.context, [&](SchemaCatalogEntry &schema) {
					schema.Scan(*con.context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
						if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
							return;
						}
						auto &tbl = entry.Cast<DuckTableEntry>();
						if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
							return;
						}
						auto ocfg = PgOverlayHelpers::ParseConfig(tbl);
						if (!ocfg.iceberg_table_loc.empty()) {
							auto local_loc = IcebergPathUtil::UriToLocalPath(ocfg.iceberg_table_loc);
							if (!local_loc.empty() && local_loc.find("://") == string::npos) {
								db.instance->config.AddAllowedDirectory(local_loc);
							}
						}
						if (!ocfg.parquet_path.empty() || !ocfg.parquet_root.empty()) {
							ParquetCatalogClient::AllowMountedPathInSandbox(db.instance->config, ocfg.parquet_path,
							                                                ocfg.parquet_root);
						}
					});
				});
			}
		});
	} catch (const std::exception &) {
		// Best-effort collection of mounted Iceberg directories.
	}
}

//===--------------------------------------------------------------------===//
// SQL classification mirroring GraftSessionRunner lock selection
//===--------------------------------------------------------------------===//

bool IsSqlWordChar(char c) {
	unsigned char uc = static_cast<unsigned char>(c);
	return (uc >= 'a' && uc <= 'z') || (uc >= 'A' && uc <= 'Z') || (uc >= '0' && uc <= '9') || uc == '_';
}

vector<string> ExtractUpperSqlWords(const string &sql) {
	vector<string> words;
	idx_t i = 0;
	idx_t n = sql.size();
	while (i < n) {
		char c = sql[i];
		if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' || c == '(') {
			i++;
			continue;
		}
		if (c == '-' && i + 1 < n && sql[i + 1] == '-') {
			i += 2;
			while (i < n && sql[i] != '\n') {
				i++;
			}
			continue;
		}
		if (c == '/' && i + 1 < n && sql[i + 1] == '*') {
			i += 2;
			while (i + 1 < n && !(sql[i] == '*' && sql[i + 1] == '/')) {
				i++;
			}
			i = (i + 1 < n) ? (i + 2) : n;
			continue;
		}
		if (c == '\'' || c == '"' || c == '`') {
			char quote = c;
			i++;
			while (i < n) {
				if (sql[i] == quote) {
					if (i + 1 < n && sql[i + 1] == quote) {
						i += 2;
						continue;
					}
					i++;
					break;
				}
				i++;
			}
			continue;
		}
		if (IsSqlWordChar(c)) {
			idx_t start = i;
			while (i < n && IsSqlWordChar(sql[i])) {
				i++;
			}
			words.push_back(StringUtil::Upper(sql.substr(start, i - start)));
			continue;
		}
		i++;
	}
	return words;
}

bool IsMutatingSqlKeyword(const string &word) {
	return word == "INSERT" || word == "UPDATE" || word == "DELETE" || word == "MERGE" || word == "CREATE" ||
	       word == "ALTER" || word == "DROP" || word == "TRUNCATE" || word == "COPY" || word == "EXPORT" ||
	       word == "IMPORT" || word == "ATTACH" || word == "DETACH" || word == "CHECKPOINT" || word == "VACUUM" ||
	       word == "ANALYZE" || word == "CALL" || word == "BEGIN" || word == "START" || word == "COMMIT" ||
	       word == "ROLLBACK" || word == "SET" || word == "USE" || word == "MOUNT" || word == "FREEZE" ||
	       word == "PUSH" || word == "RESET" || word == "CREATE_BRANCH" || word == "USE_BRANCH" ||
	       word == "COMMIT_BRANCH" || word == "DROP_BRANCH" || word == "RESET_BRANCH" || word == "BRANCH_GC" ||
	       word == "MERGE_BRANCH" || word == "MOUNT_SOURCE" || word == "FREEZE_TABLE" || word == "PUSH_BRANCH" ||
	       word == "SET_TABLE_KEY" || word == "EXPORT_BRANCH_PARQUET" || word == "EXPORT_BRANCH_ICEBERG";
}

bool SqlMayChangeBranchState(const string &sql) {
	static constexpr const char *KEYWORD = "BRANCH";
	static constexpr idx_t KEYWORD_LEN = 6;
	if (sql.size() >= KEYWORD_LEN) {
		for (idx_t i = 0; i + KEYWORD_LEN <= sql.size(); i++) {
			idx_t k = 0;
			while (k < KEYWORD_LEN && StringUtil::CharacterToUpper(sql[i + k]) == KEYWORD[k]) {
				k++;
			}
			if (k == KEYWORD_LEN) {
				return true;
			}
		}
	}
	auto words = ExtractUpperSqlWords(sql);
	for (const auto &w : words) {
		if (w == "MOUNT" || w == "MOUNT_SOURCE" || w == "FREEZE" || w == "FREEZE_TABLE") {
			return true;
		}
	}
	return false;
}

bool SqlMayMutateActiveBranch(const string &sql) {
	auto words = ExtractUpperSqlWords(sql);
	if (words.empty()) {
		return false;
	}
	const auto &first = words[0];
	if (first != "SELECT" && first != "SHOW" && first != "DESCRIBE" && first != "DESC" && first != "SUMMARIZE" &&
	    first != "EXPLAIN" && first != "VALUES" && first != "WITH" && first != "FROM") {
		return true;
	}
	for (const auto &w : words) {
		if (IsMutatingSqlKeyword(w)) {
			return true;
		}
	}
	return false;
}

//! Initializes a session on target_branch, creating it from base_branch if create_branch is requested.
void InitializeSessionOnBranchLocked(GraftInstanceHolder &holder, GraftSessionState &session,
                                     const string &target_branch, bool create_branch, const string &base_branch) {
	string init_err = holder.runner.InitSession(session, target_branch);
	if (init_err.empty()) {
		return;
	}
	if (!create_branch || target_branch.empty() || holder.is_in_memory) {
		throw GraftCppError(init_err);
	}
	string base_err = holder.runner.InitSession(session, base_branch);
	if (!base_err.empty()) {
		throw GraftCppError(base_err);
	}
	string create_sql = string("CREATE BRANCH ") + SQLQuotedIdentifier(target_branch) + ";";
	auto create_res = holder.runner.ExecuteQuery(session, create_sql);
	if (!create_res || create_res->HasError()) {
		throw GraftCppError(create_res ? create_res->GetError() : "Failed to create branch");
	}
	string sw_err = holder.runner.SwitchBranch(session, target_branch);
	if (!sw_err.empty()) {
		throw GraftCppError(sw_err);
	}
}

//! Converts a Python Decimal to a DuckDB DECIMAL Value.
Value PyDecimalToDuckDBValue(nb::handle obj) {
	if (!nb::cast<bool>(obj.attr("is_finite")())) {
		throw nb::value_error("Non-finite Decimal values (NaN/Infinity) are not supported as SQL parameters");
	}
	nb::object tup_obj = obj.attr("as_tuple")();
	int32_t sign = nb::cast<int32_t>(tup_obj.attr("sign"));
	nb::tuple digits = nb::cast<nb::tuple>(tup_obj.attr("digits"));
	int64_t exponent = nb::cast<int64_t>(tup_obj.attr("exponent"));

	int64_t scale_i64 = exponent < 0 ? -exponent : 0;
	int64_t trailing_zeros = exponent > 0 ? exponent : 0;
	int64_t num_digits = static_cast<int64_t>(digits.size()) + trailing_zeros;
	int64_t width_i64 = MaxValue<int64_t>(num_digits, MaxValue<int64_t>(scale_i64, 1));

	if (width_i64 > Decimal::MAX_WIDTH_DECIMAL || scale_i64 > Decimal::MAX_WIDTH_DECIMAL) {
		throw nb::value_error("Decimal precision exceeds DuckDB maximum (38 digits)");
	}
	uint8_t width = static_cast<uint8_t>(width_i64);
	uint8_t scale = static_cast<uint8_t>(scale_i64);

	hugeint_t unscaled(0);
	for (idx_t i = 0; i < digits.size(); i++) {
		int64_t d = nb::cast<int64_t>(digits[i]);
		unscaled = Hugeint::Multiply(unscaled, hugeint_t(10));
		unscaled = Hugeint::Add(unscaled, hugeint_t(d));
	}
	for (int64_t i = 0; i < trailing_zeros; i++) {
		unscaled = Hugeint::Multiply(unscaled, hugeint_t(10));
	}
	if (sign != 0) {
		Hugeint::NegateInPlace(unscaled);
	}

	if (width <= Decimal::MAX_WIDTH_INT16) {
		return Value::DECIMAL(Hugeint::Cast<int16_t>(unscaled), width, scale);
	}
	if (width <= Decimal::MAX_WIDTH_INT32) {
		return Value::DECIMAL(Hugeint::Cast<int32_t>(unscaled), width, scale);
	}
	if (width <= Decimal::MAX_WIDTH_INT64) {
		return Value::DECIMAL(Hugeint::Cast<int64_t>(unscaled), width, scale);
	}
	return Value::DECIMAL(unscaled, width, scale);
}

} // namespace

//===--------------------------------------------------------------------===//
// Python -> DuckDB Value conversion
//===--------------------------------------------------------------------===//

Value PyObjectToDuckDBValue(nb::handle obj) {
	if (!obj || obj.is_none()) {
		return Value(LogicalType::SQLNULL);
	}
	if (nb::isinstance<nb::bool_>(obj)) {
		return Value::BOOLEAN(nb::cast<bool>(obj));
	}
	if (nb::isinstance<nb::int_>(obj)) {
		int overflow = 0;
		long long signed_val = PyLong_AsLongLongAndOverflow(obj.ptr(), &overflow);
		if (!PyErr_Occurred() && overflow == 0) {
			return Value::BIGINT(static_cast<int64_t>(signed_val));
		}
		PyErr_Clear();
		if (overflow > 0) {
			unsigned long long unsigned_val = PyLong_AsUnsignedLongLong(obj.ptr());
			if (!PyErr_Occurred()) {
				return Value::UBIGINT(static_cast<uint64_t>(unsigned_val));
			}
			PyErr_Clear();
		}
		string s = nb::cast<string>(nb::str(obj));
		return Value(s).DefaultCastAs(LogicalType::HUGEINT);
	}
	if (nb::isinstance<nb::float_>(obj)) {
		return Value::DOUBLE(nb::cast<double>(obj));
	}
	if (nb::isinstance<nb::str>(obj)) {
		return Value(nb::cast<string>(obj));
	}
	if (nb::isinstance<nb::bytes>(obj)) {
		char *buf = nullptr;
		Py_ssize_t len = 0;
		if (PyBytes_AsStringAndSize(obj.ptr(), &buf, &len) != 0) {
			throw nb::python_error();
		}
		return Value::BLOB(const_data_ptr_cast(buf), static_cast<idx_t>(len));
	}
	if (nb::isinstance<nb::bytearray>(obj)) {
		char *buf = PyByteArray_AsString(obj.ptr());
		Py_ssize_t len = PyByteArray_Size(obj.ptr());
		if (!buf || len < 0) {
			throw nb::python_error();
		}
		return Value::BLOB(const_data_ptr_cast(buf), static_cast<idx_t>(len));
	}

	nb::module_ dt_mod = nb::module_::import_("datetime");
	if (nb::isinstance(obj, dt_mod.attr("datetime"))) {
		nb::object tzinfo = obj.attr("tzinfo");
		nb::object target = nb::borrow(obj);
		bool is_tz_aware = !tzinfo.is_none();
		if (is_tz_aware) {
			target = obj.attr("astimezone")(dt_mod.attr("timezone").attr("utc"));
		}
		int32_t year = nb::cast<int32_t>(target.attr("year"));
		int32_t month = nb::cast<int32_t>(target.attr("month"));
		int32_t day = nb::cast<int32_t>(target.attr("day"));
		int32_t hour = nb::cast<int32_t>(target.attr("hour"));
		int32_t min = nb::cast<int32_t>(target.attr("minute"));
		int32_t sec = nb::cast<int32_t>(target.attr("second"));
		int32_t micros = nb::cast<int32_t>(target.attr("microsecond"));
		date_t d = Date::FromDate(year, month, day);
		dtime_t t = Time::FromTime(hour, min, sec, micros);
		timestamp_t ts = Timestamp::FromDatetime(d, t);
		if (is_tz_aware) {
			return Value::TIMESTAMPTZ(timestamp_tz_t(ts.value));
		}
		return Value::TIMESTAMP(ts);
	}
	if (nb::isinstance(obj, dt_mod.attr("date"))) {
		int32_t year = nb::cast<int32_t>(obj.attr("year"));
		int32_t month = nb::cast<int32_t>(obj.attr("month"));
		int32_t day = nb::cast<int32_t>(obj.attr("day"));
		return Value::DATE(year, month, day);
	}
	if (nb::isinstance(obj, dt_mod.attr("time"))) {
		int32_t hour = nb::cast<int32_t>(obj.attr("hour"));
		int32_t min = nb::cast<int32_t>(obj.attr("minute"));
		int32_t sec = nb::cast<int32_t>(obj.attr("second"));
		int32_t micros = nb::cast<int32_t>(obj.attr("microsecond"));
		return Value::TIME(hour, min, sec, micros);
	}
	if (nb::isinstance(obj, dt_mod.attr("timedelta"))) {
		int32_t days = nb::cast<int32_t>(obj.attr("days"));
		int64_t seconds = nb::cast<int64_t>(obj.attr("seconds"));
		int64_t micros = nb::cast<int64_t>(obj.attr("microseconds"));
		return Value::INTERVAL(0, days, seconds * 1000000LL + micros);
	}

	nb::module_ dec_mod = nb::module_::import_("decimal");
	if (nb::isinstance(obj, dec_mod.attr("Decimal"))) {
		return PyDecimalToDuckDBValue(obj);
	}

	nb::module_ uuid_mod = nb::module_::import_("uuid");
	if (nb::isinstance(obj, uuid_mod.attr("UUID"))) {
		return Value::UUID(nb::cast<string>(nb::str(obj)));
	}

	if (nb::isinstance<nb::list>(obj) || nb::isinstance<nb::tuple>(obj)) {
		nb::sequence seq = nb::borrow<nb::sequence>(obj);
		vector<Value> elems;
		LogicalType child_type = LogicalType::SQLNULL;
		for (nb::handle item : seq) {
			Value v = PyObjectToDuckDBValue(item);
			if (!v.IsNull() && child_type.id() == LogicalTypeId::SQLNULL) {
				child_type = v.type();
			}
			elems.push_back(std::move(v));
		}
		for (auto &v : elems) {
			if (v.IsNull()) {
				v = Value(child_type);
			} else if (v.type() != child_type && child_type.id() != LogicalTypeId::SQLNULL) {
				v = v.DefaultCastAs(child_type);
			}
		}
		return Value::LIST(child_type, std::move(elems));
	}

	string type_name = nb::cast<string>(nb::str(obj.type()));
	throw nb::type_error(("Unsupported SQL parameter type: " + type_name).c_str());
}

//===--------------------------------------------------------------------===//
// GraftInstanceHolder
//===--------------------------------------------------------------------===//

GraftInstanceHolder::GraftInstanceHolder(string canonical_key_p, string display_path_p, bool is_in_memory_p,
                                         bool sandbox_p)
    : canonical_key(std::move(canonical_key_p)), display_path(std::move(display_path_p)), is_in_memory(is_in_memory_p),
      sandbox(sandbox_p), db(is_in_memory_p ? nullptr : canonical_key.c_str()),
      arrow_registry(make_shared_ptr<ArrowRegistry>()) {
	InstallArrowReplacementScan(db, arrow_registry);
}

GraftInstanceHolder::~GraftInstanceHolder() {
	if (!registered_in_pool || canonical_key.empty()) {
		return;
	}
	auto &pool = GetInstancePool();
	lock_guard<mutex> guard(pool.pool_lock);
	auto it = pool.entries.find(canonical_key);
	if (it != pool.entries.end() && it->second.expired()) {
		pool.entries.erase(it);
	}
}

void GraftInstanceHolder::ApplyMountsAndSandbox(const std::vector<std::string> &mount_uris, const string &mount_schema,
                                                bool enable_sandbox) {
	std::unique_lock<std::shared_mutex> guard(exec_lock);
	Connection con(db);

	if (!mount_uris.empty()) {
		HydrateCredentialCache(db, mount_uris);
		if (!HasMountedTables(con)) {
			bool mounted_any = false;
			for (const auto &uri : mount_uris) {
				if (uri.empty()) {
					continue;
				}
				string mount_sql = "MOUNT '" + StringUtil::Replace(uri, "'", "''") + "'";
				if (!mount_schema.empty()) {
					mount_sql += " SCHEMA '" + StringUtil::Replace(mount_schema, "'", "''") + "'";
				}
				mount_sql += ";";
				auto mres = con.Query(mount_sql);
				if (!mres || mres->HasError()) {
					throw GraftCppError("Failed to mount upstream database: " +
					                    (mres ? mres->GetError() : string("unknown error")));
				}
				mounted_any = true;
			}
			if (mounted_any && IsPersistentDefaultDatabase(db)) {
				auto cres = con.Query("COMMIT BRANCH 'initial upstream mount';");
				if (!cres || cres->HasError()) {
					throw GraftCppError("Failed to commit initial mount: " +
					                    (cres ? cres->GetError() : string("unknown error")));
				}
			}
		}
	}

	if (enable_sandbox) {
		AllowMountedIcebergDirectories(db, con);
		if (con.context && con.context->client_data) {
			con.context->client_data->graft_sandbox_mode = true;
		}
		if (Settings::Get<EnableExternalAccessSetting>(*db.instance)) {
			auto ext_res = con.Query("SET enable_external_access = false;");
			if (!ext_res || ext_res->HasError()) {
				throw GraftCppError("Failed to enable sandbox external access lock: " +
				                    (ext_res ? ext_res->GetError() : string("unknown error")));
			}
			auto lock_res = con.Query("SET lock_configuration = true;");
			if (!lock_res || lock_res->HasError()) {
				throw GraftCppError("Failed to lock sandbox configuration: " +
				                    (lock_res ? lock_res->GetError() : string("unknown error")));
			}
		}
		runner.SetSandboxMode(true);
		sandbox = true;
	}
}

shared_ptr<GraftInstanceHolder> GraftInstanceHolder::Acquire(const string &path,
                                                             const std::vector<std::string> &mount_uris,
                                                             const string &mount_schema, bool sandbox) {
	bool in_memory = false;
	string canonical_key = CanonicalizeStorePath(path, in_memory);
	string display_path = in_memory ? ":memory:" : path;

	if (in_memory) {
		auto holder = make_shared_ptr<GraftInstanceHolder>(string(), display_path, true, false);
		holder->ApplyMountsAndSandbox(mount_uris, mount_schema, sandbox);
		return holder;
	}

	auto &pool = GetInstancePool();
	// Declared before pool_lock so any destructor runs after pool_lock is released.
	shared_ptr<GraftInstanceHolder> existing;
	shared_ptr<GraftInstanceHolder> created;
	{
		lock_guard<mutex> guard(pool.pool_lock);
		auto it = pool.entries.find(canonical_key);
		if (it != pool.entries.end()) {
			existing = it->second.lock();
			if (!existing) {
				pool.entries.erase(it);
			}
		}
		if (!existing) {
			created = make_shared_ptr<GraftInstanceHolder>(canonical_key, display_path, false, false);
			created->ApplyMountsAndSandbox(mount_uris, mount_schema, sandbox);
			created->registered_in_pool = true;
			pool.entries.emplace(canonical_key, weak_ptr<GraftInstanceHolder>(created));
			return created;
		}
	}

	if (existing->sandbox != sandbox) {
		if (existing->sandbox) {
			throw GraftCppError("Cannot open non-sandboxed connection to an already sandboxed Graft store: " +
			                    display_path);
		}
		throw GraftCppError("Cannot enable sandbox mode on an already open non-sandboxed Graft store "
		                    "(close existing connections first): " +
		                    display_path);
	}
	if (!mount_uris.empty()) {
		std::unique_lock<std::shared_mutex> exec_guard(existing->exec_lock);
		HydrateCredentialCache(existing->db, mount_uris);
	}
	return existing;
}

//===--------------------------------------------------------------------===//
// GraftPyConnection
//===--------------------------------------------------------------------===//

GraftPyConnection::GraftPyConnection(shared_ptr<GraftInstanceHolder> holder_p, unique_ptr<GraftSessionState> session_p)
    : holder(std::move(holder_p)), session(std::move(session_p)) {
}

GraftPyConnection::~GraftPyConnection() {
	try {
		Close();
	} catch (...) {
	}
}

void GraftPyConnection::EnsureOpen() const {
	if (closed || !holder || !session) {
		throw std::runtime_error("Connection is closed");
	}
}

std::unique_ptr<GraftPyConnection> GraftPyConnection::Open(const std::string &path, const std::string &branch,
                                                           bool create_branch,
                                                           const std::vector<std::string> &mount_uris,
                                                           const std::string &mount_schema, bool sandbox) {
	nb::gil_scoped_release release;
	try {
		auto holder = GraftInstanceHolder::Acquire(path, mount_uris, mount_schema, sandbox);
		auto session = make_uniq<GraftSessionState>(holder->db, holder->AllocateSessionId());
		{
			std::unique_lock<std::shared_mutex> guard(holder->exec_lock);
			InitializeSessionOnBranchLocked(*holder, *session, branch, create_branch, string());
		}
		return std::make_unique<GraftPyConnection>(std::move(holder), std::move(session));
	} catch (const GraftCppError &) {
		throw;
	} catch (const std::exception &ex) {
		throw GraftCppError(ex.what());
	}
}

std::unique_ptr<GraftPyConnection> GraftPyConnection::Clone(std::optional<std::string> branch, bool create_branch) {
	EnsureOpen();
	auto shared_holder = holder;

	nb::gil_scoped_release release;
	try {
		auto new_session = make_uniq<GraftSessionState>(shared_holder->db, shared_holder->AllocateSessionId());
		{
			std::unique_lock<std::shared_mutex> guard(shared_holder->exec_lock);
			string base_branch = session->session_branch;
			string target_branch = branch.has_value() ? *branch : base_branch;
			InitializeSessionOnBranchLocked(*shared_holder, *new_session, target_branch, create_branch, base_branch);
		}
		return std::make_unique<GraftPyConnection>(std::move(shared_holder), std::move(new_session));
	} catch (const GraftCppError &) {
		throw;
	} catch (const std::exception &ex) {
		throw GraftCppError(ex.what());
	}
}

void GraftPyConnection::UseBranch(const string &branch_name) {
	EnsureOpen();
	nb::gil_scoped_release release;
	std::unique_lock<std::shared_mutex> guard(holder->exec_lock);
	string err = holder->runner.SwitchBranch(*session, branch_name);
	if (!err.empty()) {
		throw GraftCppError(err);
	}
}

string GraftPyConnection::Branch() const {
	EnsureOpen();
	nb::gil_scoped_release release;
	std::shared_lock<std::shared_mutex> guard(holder->exec_lock);
	return session->session_branch;
}

void GraftPyConnection::RegisterArrow(const string &name, nb::handle obj) {
	EnsureOpen();
	if (name.empty()) {
		throw nb::value_error("Registered table name cannot be empty");
	}
	if (!nb::hasattr(obj, "__arrow_c_stream__") && !nb::hasattr(obj, "__arrow_c_array__")) {
		throw nb::type_error(
		    "Object must implement the Arrow PyCapsule Interface (__arrow_c_stream__ or __arrow_c_array__)");
	}
	auto source = make_shared_ptr<PyArrowSourceHolder>(obj);
	holder->arrow_registry->Register(session->con.context.get(), name, std::move(source));
}

void GraftPyConnection::Unregister(const string &name) {
	EnsureOpen();
	if (name.empty()) {
		return;
	}
	holder->arrow_registry->Unregister(session->con.context.get(), name);
}

void GraftPyConnection::Close() {
	if (closed) {
		return;
	}
	closed = true;
	if (holder && session && session->con.context) {
		holder->arrow_registry->ClearContext(session->con.context.get());
	}
	auto old_session = std::move(session);
	auto old_holder = std::move(holder);
	if (Py_IsInitialized()) {
		nb::gil_scoped_release release;
		old_session.reset();
		old_holder.reset();
	} else {
		old_session.reset();
		old_holder.reset();
	}
}

std::unique_ptr<GraftPyResult> GraftPyConnection::Execute(const std::string &sql, nb::handle params, idx_t batch_size) {
	EnsureOpen();

	enum class ParamsMode : uint8_t { NONE, POSITIONAL, NAMED };
	ParamsMode mode = ParamsMode::NONE;
	vector<Value> positional_values;
	identifier_map_t<BoundParameterData> named_values;

	if (params && !params.is_none()) {
		if (nb::isinstance<nb::dict>(params)) {
			nb::dict dict_params = nb::borrow<nb::dict>(params);
			for (auto kv : dict_params) {
				if (!nb::isinstance<nb::str>(kv.first)) {
					throw nb::type_error("Named parameter keys must be strings");
				}
				string key = nb::cast<string>(kv.first);
				if (key.size() > 1 && key[0] == '$') {
					key = key.substr(1);
				}
				if (key.empty()) {
					throw nb::value_error("Named parameter key cannot be empty");
				}
				named_values[Identifier(key)] = BoundParameterData(PyObjectToDuckDBValue(kv.second));
			}
			if (!named_values.empty()) {
				mode = ParamsMode::NAMED;
			}
		} else if (nb::isinstance<nb::str>(params) || nb::isinstance<nb::bytes>(params) ||
		           nb::isinstance<nb::bytearray>(params)) {
			throw nb::type_error("params must be a sequence (list/tuple) or dict, not str/bytes");
		} else if (nb::isinstance<nb::sequence>(params)) {
			nb::sequence seq = nb::borrow<nb::sequence>(params);
			for (nb::handle item : seq) {
				positional_values.push_back(PyObjectToDuckDBValue(item));
			}
			if (!positional_values.empty()) {
				mode = ParamsMode::POSITIONAL;
			}
		} else {
			throw nb::type_error("params must be None, a sequence (list/tuple), or a dict");
		}
	}

	nb::gil_scoped_release release;
	try {
		bool change_branch = SqlMayChangeBranchState(sql);
		bool exclusive = change_branch || SqlMayMutateActiveBranch(sql);

		unique_ptr<QueryResult> raw_res;
		auto run_query = [&]() {
			if (mode == ParamsMode::NONE) {
				raw_res = holder->runner.ExecuteQuery(*session, sql);
				return;
			}
			if (mode == ParamsMode::POSITIONAL) {
				auto stmt = holder->runner.Prepare(*session, sql);
				if (!stmt || stmt->HasError()) {
					throw GraftCppError(stmt ? stmt->GetError() : "Failed to prepare SQL statement");
				}
				raw_res = holder->runner.ExecutePrepared(*session, *stmt, positional_values);
				return;
			}
			// Named parameter execution under our outer reader-writer lock.
			if (exclusive && !session->session_branch.empty() && GraftSessionRunner::IsAutoCommit(*session)) {
				auto cur_branch = GraftSessionRunner::GetActiveBranchName(session->con);
				if (cur_branch != session->session_branch) {
					auto sw = holder->runner.ExecuteQuery(
					    *session, string("USE BRANCH ") + SQLQuotedIdentifier(session->session_branch) + ";");
					if (!sw || sw->HasError()) {
						throw GraftCppError(sw ? sw->GetError() : "Failed to activate session branch");
					}
				}
			}
			if (session->con.context && session->con.context->client_data) {
				session->con.context->client_data->session_branch = session->session_branch;
			}
			auto stmt = holder->runner.Prepare(*session, sql);
			if (!stmt || stmt->HasError()) {
				throw GraftCppError(stmt ? stmt->GetError() : "Failed to prepare SQL statement");
			}
			raw_res = stmt->Execute(named_values);
			if (raw_res && !raw_res->HasError()) {
				raw_res->Complete();
			}
			if (exclusive && change_branch && raw_res && !raw_res->HasError()) {
				auto new_branch = GraftSessionRunner::GetActiveBranchName(session->con);
				if (!new_branch.empty()) {
					session->session_branch = new_branch;
					if (session->con.context && session->con.context->client_data) {
						session->con.context->client_data->session_branch = new_branch;
					}
				}
			}
		};

		if (exclusive) {
			std::unique_lock<std::shared_mutex> guard(holder->exec_lock);
			run_query();
		} else {
			std::shared_lock<std::shared_mutex> guard(holder->exec_lock);
			run_query();
		}

		if (!raw_res) {
			throw GraftCppError("Query execution returned no result");
		}
		// Walk multi-statement chains, surfacing any error and returning the final QueryResult.
		unique_ptr<QueryResult> final_res = std::move(raw_res);
		while (true) {
			if (final_res->HasError()) {
				throw GraftCppError(final_res->GetError());
			}
			if (!final_res->next) {
				break;
			}
			final_res = std::move(final_res->next);
		}
		return std::make_unique<GraftPyResult>(std::move(final_res), session->con.context, holder, batch_size);
	} catch (const GraftCppError &) {
		throw;
	} catch (const std::exception &ex) {
		throw GraftCppError(ex.what());
	}
}

} // namespace graft_py

//===--------------------------------------------------------------------===//
// nanobind Module Definition
//===--------------------------------------------------------------------===//

NB_MODULE(_graft_core, m) {
	m.doc() = "Low-level C++ nanobind extension for Graft (DuckDB 2.0 CoW branching + zero-copy Arrow)";
	m.attr("__version__") = GRAFT_VERSION_STRING;

	nb::exception<graft_py::GraftCppError>(m, "GraftError", PyExc_RuntimeError);

	nb::class_<graft_py::GraftPyResult>(m, "Result")
	    .def("__arrow_c_schema__", &graft_py::GraftPyResult::ArrowCSchema)
	    .def("__arrow_c_stream__", &graft_py::GraftPyResult::ArrowCStream,
	         nb::arg("requested_schema").none() = nb::none())
	    .def("next_arrow_batch", &graft_py::GraftPyResult::NextArrowBatch, nb::arg("batch_size") = 0)
	    .def("fetchall", &graft_py::GraftPyResult::FetchAll)
	    .def("fetchone", &graft_py::GraftPyResult::FetchOne)
	    .def("close", &graft_py::GraftPyResult::Close)
	    .def_prop_ro("columns", &graft_py::GraftPyResult::Columns)
	    .def_prop_ro("column_types", &graft_py::GraftPyResult::ColumnTypes)
	    .def_prop_ro("row_count", &graft_py::GraftPyResult::RowCount)
	    .def_prop_ro("rows_changed", &graft_py::GraftPyResult::RowsChanged)
	    .def_prop_ro("is_row_producing", &graft_py::GraftPyResult::IsRowProducing);

	nb::class_<graft_py::GraftPyConnection>(m, "Connection")
	    .def("execute", &graft_py::GraftPyConnection::Execute, nb::arg("sql"), nb::arg("params").none() = nb::none(),
	         nb::arg("batch_size") = 65536)
	    .def("use_branch", &graft_py::GraftPyConnection::UseBranch, nb::arg("name"))
	    .def("clone", &graft_py::GraftPyConnection::Clone, nb::arg("branch").none() = nb::none(),
	         nb::arg("create_branch") = false)
	    .def("register_arrow", &graft_py::GraftPyConnection::RegisterArrow, nb::arg("name"), nb::arg("obj"))
	    .def("unregister", &graft_py::GraftPyConnection::Unregister, nb::arg("name"))
	    .def("close", &graft_py::GraftPyConnection::Close)
	    .def_prop_ro("branch", &graft_py::GraftPyConnection::Branch)
	    .def_prop_ro("is_closed", &graft_py::GraftPyConnection::IsClosed)
	    .def_prop_ro("sandbox", &graft_py::GraftPyConnection::Sandbox)
	    .def_prop_ro("path", &graft_py::GraftPyConnection::Path);

	m.def("connect", &graft_py::GraftPyConnection::Open, nb::arg("path") = ":memory:", nb::arg("branch") = "main",
	      nb::arg("create_branch") = false, nb::arg("mount") = std::vector<std::string> {},
	      nb::arg("mount_schema") = "", nb::arg("sandbox") = false);
}
