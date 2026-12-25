#include "pg_overlay_internal.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/index/prolly_index.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/branch/upstream/upstream_pool.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// PgOverlayManager: MOUNT PG / FREEZE TABLE / SHOW PG TABLES
//===--------------------------------------------------------------------===//
namespace detail {

static SingleFileStorageManager &GetBranchableStorage(ClientContext &context) {
	auto &db_manager = DatabaseManager::Get(context);
	auto db_name = db_manager.GetDefaultDatabase(context);
	auto db = db_manager.GetDatabase(context, db_name);
	if (!db || !db->HasStorageManager()) {
		throw InvalidInputException("Default database \"%s\" does not support PG overlay mounting",
		                            db_name.GetIdentifierName());
	}
	return db->GetStorageManager().Cast<SingleFileStorageManager>();
}

static string FormatRedactedSourceUri(const string &conn_str) {
	if (conn_str.empty()) {
		return "";
	}
	try {
		return UpstreamConnectionParams::Parse(conn_str).ToRedactedString();
	} catch (const std::exception &) {
		return "";
	}
}

static void EnsureOverlaySchemaExists(Catalog &catalog, CatalogTransaction tx) {
	CreateSchemaInfo schema_info;
	schema_info.SetQualifiedName(QualifiedName({Identifier(PgOverlayTagKeys::SCHEMA_NAME)}, Identifier()));
	schema_info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(tx, schema_info);
}

} // namespace detail

vector<PgMountTableResult> PgOverlayManager::MountPg(ClientContext &context, const string &conn_str,
                                                     const string &schema_override, const string &table_filter) {
	if (context.client_data && context.client_data->graft_sandbox_mode) {
		throw PermissionException("MOUNT is disabled in sandbox mode");
	}
	UpstreamFactory::ValidateUriScheme(conn_str);
	auto params = UpstreamConnectionParams::Parse(conn_str);
	if (!schema_override.empty()) {
		params.schema = schema_override;
	}
	if (params.engine == UpstreamEngineType::MYSQL && params.schema.empty()) {
		throw InvalidInputException(
		    "MySQL MOUNT requires a database name in the URI (e.g., mysql://user:pass@host:3306/dbname) or an "
		    "explicit SCHEMA '<dbname>' clause");
	}
	string redacted_uri = detail::FormatRedactedSourceUri(conn_str);
	if (redacted_uri.empty()) {
		redacted_uri = params.ToRedactedString();
	}

	struct ExtraIcebergMountMeta {
		string table_loc;
		string metadata_loc;
		int64_t snapshot_id = -1;
		int32_t schema_id = 0;
		string ref;
	};
	struct ExtraParquetMountMeta {
		string source_path;
		string root_dir;
		bool hive_enabled = false;
		vector<string> hive_columns;
		unordered_map<string, string> hive_types;
		bool union_by_name = true;
	};
	vector<UpstreamTableMeta> up_tables;
	vector<ExtraIcebergMountMeta> iceberg_extras;
	vector<ExtraParquetMountMeta> parquet_extras;

	if (params.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(conn_str);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded_tables = ice_client.IntrospectTables(schema_override, table_filter, &context);
		for (auto &lt : loaded_tables) {
			auto snap = lt.metadata.ResolveSnapshot(ice_uri.snapshot_id, ice_uri.ref);
			const auto &schema = snap ? lt.metadata.GetSchemaById(snap->schema_id) : lt.metadata.GetCurrentSchema();

			UpstreamTableMeta utm;
			utm.schema_name = lt.namespace_name;
			utm.table_name = lt.table_name;
			for (auto &f : schema.fields) {
				UpstreamTableColumnMeta cm;
				cm.name = f.name;
				cm.native_type_name = f.iceberg_type;
				cm.duck_type = f.duck_type;
				cm.nullable = !f.required;
				utm.columns.push_back(std::move(cm));
			}

			if (!ice_uri.key_columns.empty()) {
				for (auto &kc : ice_uri.key_columns) {
					auto f = schema.FindFieldByName(kc);
					if (!f) {
						throw InvalidInputException("Iceberg MOUNT key column \"%s\" not found in table \"%s\"", kc,
						                            lt.table_name);
					}
					utm.primary_key_columns.push_back(f->name);
				}
			} else {
				utm.primary_key_columns = schema.GetIdentifierColumnNames();
			}

			ExtraIcebergMountMeta ex;
			ex.table_loc = lt.table_location;
			ex.metadata_loc = lt.metadata_location;
			ex.snapshot_id = snap ? snap->snapshot_id : -1;
			ex.schema_id = schema.schema_id;
			ex.ref = ice_uri.ref;

			up_tables.push_back(std::move(utm));
			iceberg_extras.push_back(std::move(ex));
		}
	} else if (params.engine == UpstreamEngineType::PARQUET) {
		auto pq_uri = ParquetUri::Parse(conn_str);
		ParquetCatalogClient pq_client(pq_uri);
		auto loaded_tables = pq_client.IntrospectTables(context, schema_override, table_filter);
		for (auto &lt : loaded_tables) {
			UpstreamTableMeta utm;
			utm.schema_name = lt.schema_name;
			utm.table_name = lt.table_name;
			utm.columns = std::move(lt.columns);
			utm.primary_key_columns = std::move(lt.primary_key_columns);

			ExtraParquetMountMeta ex;
			ex.source_path = lt.source_path;
			ex.root_dir = lt.root_dir;
			ex.hive_enabled = lt.hive_enabled;
			ex.hive_columns = std::move(lt.hive_columns);
			ex.hive_types = std::move(lt.hive_types);
			ex.union_by_name = lt.union_by_name;

			up_tables.push_back(std::move(utm));
			parquet_extras.push_back(std::move(ex));
		}
	} else {
		up_tables = UpstreamConnectionPool::ExecuteReadOnly(
		    context, conn_str, [&](UpstreamClient &client) { return client.IntrospectSchema(params.schema); });
	}

	auto &storage = detail::GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot MOUNT on read-only database \"%s\"", db.GetName());
	}
	if (!redacted_uri.empty() && redacted_uri != conn_str) {
		if (auto cred_cache = GraftCredentialCache::GetOrCreate(context)) {
			cred_cache->Store(redacted_uri, conn_str);
		}
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	detail::EnsureOverlaySchemaExists(catalog, tx);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	auto pgbranch_schema =
	    catalog.GetSchema(tx, Identifier(PgOverlayTagKeys::SCHEMA_NAME), OnEntryNotFound::THROW_EXCEPTION);

	vector<PgMountTableResult> results;
	for (idx_t tbl_idx = 0; tbl_idx < up_tables.size(); tbl_idx++) {
		auto &up_tbl = up_tables[tbl_idx];
		if (!table_filter.empty() && !StringUtil::CIEquals(up_tbl.table_name, table_filter)) {
			continue;
		}
		if (up_tbl.columns.empty()) {
			continue;
		}

		// 1. Create the user-facing overlay table entry in main schema (0 rows copied!).
		auto create_info = make_uniq<CreateTableInfo>(*main_schema, Identifier(up_tbl.table_name));
		create_info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		vector<string> up_col_names;
		vector<string> up_native_types;
		for (auto &col : up_tbl.columns) {
			create_info->columns.AddColumn(ColumnDefinition(Identifier(col.name), col.duck_type));
			up_col_names.push_back(col.name);
			up_native_types.push_back(col.native_type_name.empty() ? "?" : StringUtil::Lower(col.native_type_name));
		}
		create_info->tags[PgOverlayTagKeys::IS_OVERLAY] = "1";
		create_info->tags[PgOverlayTagKeys::IS_FROZEN] = "0";
		create_info->tags[PgOverlayTagKeys::ENGINE] = UpstreamEngineTypeToString(params.engine);
		create_info->tags[PgOverlayTagKeys::CONN_STR] = redacted_uri;
		create_info->tags[PgOverlayTagKeys::PG_SCHEMA] = up_tbl.schema_name;
		create_info->tags[PgOverlayTagKeys::PG_TABLE] = up_tbl.table_name;
		create_info->tags[PgOverlayTagKeys::PK_COLS] = detail::SerializeTagStringList(up_tbl.primary_key_columns);
		create_info->tags[PgOverlayTagKeys::PG_COLS] = detail::SerializeTagStringList(up_col_names);
		create_info->tags[PgOverlayTagKeys::NATIVE_TYPES] = detail::SerializeTagStringList(up_native_types);
		if (params.engine == UpstreamEngineType::ICEBERG && tbl_idx < iceberg_extras.size()) {
			auto &ex = iceberg_extras[tbl_idx];
			create_info->tags[PgOverlayTagKeys::ICEBERG_TABLE_LOC] = ex.table_loc;
			create_info->tags[PgOverlayTagKeys::ICEBERG_METADATA_LOC] = ex.metadata_loc;
			create_info->tags[PgOverlayTagKeys::ICEBERG_SNAPSHOT_ID] = to_string(ex.snapshot_id);
			create_info->tags[PgOverlayTagKeys::ICEBERG_SCHEMA_ID] = to_string(ex.schema_id);
			if (!ex.ref.empty()) {
				create_info->tags[PgOverlayTagKeys::ICEBERG_REF] = ex.ref;
			}
		} else if (params.engine == UpstreamEngineType::PARQUET && tbl_idx < parquet_extras.size()) {
			auto &ex = parquet_extras[tbl_idx];
			create_info->tags[PgOverlayTagKeys::PARQUET_PATH] = ex.source_path;
			create_info->tags[PgOverlayTagKeys::PARQUET_ROOT] = ex.root_dir;
			create_info->tags[PgOverlayTagKeys::PARQUET_HIVE_MODE] = ex.hive_enabled ? "1" : "0";
			if (!ex.hive_columns.empty()) {
				create_info->tags[PgOverlayTagKeys::PARQUET_HIVE_COLS] =
				    detail::SerializeTagStringList(ex.hive_columns);
			}
			auto ht_json = ParquetCatalogClient::SerializeHiveTypesJson(ex.hive_types);
			if (!ht_json.empty()) {
				create_info->tags[PgOverlayTagKeys::PARQUET_HIVE_TYPES] = std::move(ht_json);
			}
			create_info->tags[PgOverlayTagKeys::PARQUET_UNION_BY_NAME] = ex.union_by_name ? "1" : "0";
		}

		auto binder = Binder::CreateBinder(context);
		auto bound_info = binder->BindCreateTableInfo(std::move(create_info), *main_schema);
		catalog.CreateTable(tx, *bound_info);

		// 2. Create the per-table CoW delta log table in __graft schema.
		auto delta_info = make_uniq<CreateTableInfo>(*pgbranch_schema,
		                                             Identifier(PgOverlayHelpers::DeltaTableName(up_tbl.table_name)));
		delta_info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("seq"), LogicalType::BIGINT));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("pk_key"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("op"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("base_row_hash"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("row_json"), LogicalType::VARCHAR));
		delta_info->columns.AddColumn(ColumnDefinition(Identifier("base_row_json"), LogicalType::VARCHAR));
		auto bound_delta = binder->BindCreateTableInfo(std::move(delta_info), *pgbranch_schema);
		catalog.CreateTable(tx, *bound_delta);

		PgMountTableResult r;
		r.table_name = up_tbl.table_name;
		r.pg_schema = up_tbl.schema_name;
		r.pg_table = up_tbl.table_name;
		r.column_count = up_tbl.columns.size();
		r.pk_columns = StringUtil::Join(up_tbl.primary_key_columns, ",");
		r.is_frozen = false;
		r.source_engine = UpstreamEngineTypeToString(params.engine);
		r.source_uri = redacted_uri;
		results.push_back(std::move(r));
	}

	return results;
}

idx_t PgOverlayManager::FreezeTable(ClientContext &context, const string &table_name) {
	auto &storage = detail::GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot FREEZE TABLE on read-only database \"%s\"", db.GetName());
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::INSERT_DATA |
	                                                     DatabaseModificationType::ALTER_TABLE);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(table_name));
	auto entry = main_schema->LookupEntry(tx, lookup);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		throw CatalogException("Table \"%s\" does not exist", table_name);
	}
	auto &table = entry->Cast<DuckTableEntry>();
	if (!PgOverlayHelpers::IsPgOverlayTable(table)) {
		throw InvalidInputException("Table \"%s\" is not a mounted overlay table", table_name);
	}
	if (!PgOverlayHelpers::IsLivePgOverlay(table)) {
		return 0; // Already frozen
	}

	auto cfg = PgOverlayHelpers::ParseConfig(table);
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(catalog, &context, cfg.local_table_name);
	auto &columns = table.GetColumns();

	unordered_map<string, Value> col_defaults;
	for (auto &col : columns.Physical()) {
		col_defaults[col.Name().GetIdentifierName()] = detail::EvaluateOverlayColumnDefault(context, col);
	}

	// Fetch all live upstream rows and merge with delta_map, then materialize into table's native columnar DataTable.
	auto &dt = table.GetStorage();
	LocalAppendState append_state;
	vector<unique_ptr<BoundConstraint>> empty_constraints;
	dt.InitializeLocalAppend(append_state, table, context, empty_constraints);

	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), table.GetTypes());
	idx_t total_rows = 0;

	auto flush_chunk = [&]() {
		if (chunk.size() > 0) {
			dt.LocalAppend(append_state, table, context, chunk, false);
			chunk.Reset();
		}
	};

	auto append_row_map = [&](const unordered_map<string, Value> &row_vals) {
		idx_t r = chunk.size();
		for (idx_t c = 0; c < columns.PhysicalColumnCount(); c++) {
			auto &col = columns.GetColumn(PhysicalIndex(c));
			const auto &cname = col.Name().GetIdentifierName();
			auto vit = row_vals.find(cname);
			detail::WriteOverlayValueToVector(chunk.data[c], r,
			                                  vit != row_vals.end() ? vit->second : col_defaults[cname]);
		}
		chunk.SetChildCardinality(r + 1);
		total_rows++;
		if (chunk.size() == STANDARD_VECTOR_SIZE) {
			flush_chunk();
		}
	};

	string effective_conn = cfg.conn_str;
	if (auto cred_cache = GraftCredentialCache::GetOrCreate(context)) {
		effective_conn = cred_cache->Resolve(cfg.conn_str);
	}

	if (cfg.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(effective_conn);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded = ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, cfg.iceberg_metadata_loc, cfg.iceberg_table_loc,
		                                   &context);
		vector<column_t> empty_cids;
		auto &diag_state = GraftContextDiagnosticsState::Get(context);
		IcebergScanEngine::ScanSnapshot(
		    context, loaded.metadata, cfg.iceberg_snapshot_id, cfg.iceberg_ref, cfg.pg_columns, columns, empty_cids,
		    nullptr,
		    [&](unordered_map<string, Value> &row_vals, const string &, int64_t) {
			    string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
			    if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
				    return;
			    }
			    append_row_map(row_vals);
		    },
		    &diag_state.last_iceberg_scan_stats);
	} else if (cfg.engine == UpstreamEngineType::PARQUET) {
		vector<column_t> empty_cids;
		IcebergSnapshotScanResult scan_result;
		auto &diag_state = GraftContextDiagnosticsState::Get(context);
		ParquetScanEngine::AcquireDatasetForScan(context, cfg, cfg.pg_columns, columns, empty_cids, nullptr, "",
		                                         scan_result, &diag_state.last_parquet_scan_stats);
		if (scan_result.collection && scan_result.collection->Count() > 0) {
			vector<string> canon_names;
			canon_names.reserve(scan_result.column_names.size());
			for (auto &cn : scan_result.column_names) {
				if (columns.ColumnExists(Identifier(cn))) {
					canon_names.push_back(columns.GetColumn(Identifier(cn)).Name().GetIdentifierName());
				} else {
					canon_names.push_back(cn);
				}
			}
			for (auto &src_chunk : scan_result.collection->Chunks()) {
				for (idx_t r = 0; r < src_chunk.size(); r++) {
					unordered_map<string, Value> row_vals;
					row_vals.reserve(canon_names.size());
					for (idx_t c = 0; c < canon_names.size() && c < src_chunk.ColumnCount(); c++) {
						row_vals[canon_names[c]] = src_chunk.GetValue(c, r);
					}
					string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
					if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
						continue;
					}
					append_row_map(row_vals);
				}
			}
		}
	} else {
		const auto &dialect = UpstreamFactory::GetDialect(cfg.engine);
		auto up_res = UpstreamConnectionPool::ExecuteReadOnly(context, effective_conn, [&](UpstreamClient &client) {
			return client.FetchTableRows(cfg.pg_schema, cfg.pg_table, cfg.pg_columns);
		});

		auto col_map = PgOverlayHelpers::MapUpstreamColumns(up_res, columns);
		for (auto &up_row : up_res.rows) {
			unordered_map<string, Value> row_vals;
			PgOverlayHelpers::ParseUpstreamRow(dialect, up_res, col_map, up_row, row_vals);
			string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
			if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
				continue;
			}
			append_row_map(row_vals);
		}
	}

	for (auto &key : delta_map.insertion_order) {
		auto &st = delta_map.entries.at(key);
		if (st.is_deleted) {
			continue;
		}
		auto row_vals = PgOverlayHelpers::DeserializeRowJson(st.latest_row_json, columns);
		append_row_map(row_vals);
	}
	flush_chunk();
	dt.FinalizeLocalAppend(append_state);

	// Flip table to frozen so all subsequent reads & DML execute 100% natively in DuckDB CoW storage.
	table.tags[PgOverlayTagKeys::IS_FROZEN] = "1";
	// Build a branch-native Prolly index (PK mode on graft_pk, or CONTENT_MULTISET if keyless) for O(|Δ| log N)
	// DIFF/MERGE.
	GraftProllyIndex::EnsureTableHasProllyIndex(table, &context, /*force_rebuild=*/true);
	return total_rows;
}

PgMountTableResult PgOverlayManager::SetTableKey(ClientContext &context, const string &table_name,
                                                 const string &key_cols_csv) {
	auto &storage = detail::GetBranchableStorage(context);
	auto &db = storage.GetAttached();
	if (db.IsReadOnly()) {
		throw InvalidInputException("Cannot set table key on read-only database \"%s\"", db.GetName());
	}
	MetaTransaction::Get(context).ModifyDatabase(db, DatabaseModificationType::ALTER_TABLE);
	auto &catalog = db.GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);

	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(table_name));
	auto entry = main_schema->LookupEntry(tx, lookup);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		throw CatalogException("Table \"%s\" does not exist", table_name);
	}
	auto &table = entry->Cast<DuckTableEntry>();
	if (!PgOverlayHelpers::IsPgOverlayTable(table)) {
		throw InvalidInputException("Table \"%s\" is not a mounted overlay table", table_name);
	}

	vector<string> resolved_keys;
	auto &columns = table.GetColumns();
	for (auto raw_col : StringUtil::Split(key_cols_csv, ',')) {
		StringUtil::Trim(raw_col);
		if (raw_col.empty()) {
			continue;
		}
		if (!columns.ColumnExists(Identifier(raw_col))) {
			throw InvalidInputException("Key column \"%s\" does not exist in mounted table \"%s\"", raw_col,
			                            table_name);
		}
		resolved_keys.push_back(columns.GetColumn(Identifier(raw_col)).Name().GetIdentifierName());
	}
	if (resolved_keys.empty()) {
		throw InvalidInputException("set_table_key requires at least one key column name");
	}

	table.tags[PgOverlayTagKeys::PK_COLS] = detail::SerializeTagStringList(resolved_keys);
	if (!PgOverlayHelpers::IsLivePgOverlay(table)) {
		// Frozen table: rebuild Prolly index on the new key columns immediately.
		GraftProllyIndex::EnsureTableHasProllyIndex(table, &context, /*force_rebuild=*/true);
	}
	auto cfg = PgOverlayHelpers::ParseConfig(table);
	PgMountTableResult r;
	r.table_name = cfg.local_table_name;
	r.pg_schema = cfg.pg_schema;
	r.pg_table = cfg.pg_table;
	r.column_count = columns.PhysicalColumnCount();
	r.pk_columns = StringUtil::Join(cfg.pk_columns, ",");
	r.is_frozen = cfg.is_frozen;
	r.source_engine = UpstreamEngineTypeToString(cfg.engine);
	r.source_uri = detail::FormatRedactedSourceUri(cfg.conn_str);
	return r;
}

vector<PgMountTableResult> PgOverlayManager::ListPgTables(ClientContext &context) {
	vector<PgMountTableResult> results;
	auto &storage = detail::GetBranchableStorage(context);
	auto &catalog = storage.GetAttached().GetCatalog().Cast<DuckCatalog>();
	auto tx = catalog.GetCatalogTransaction(context);
	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
	if (!main_schema) {
		return results;
	}
	main_schema->Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
		if (entry.type != CatalogType::TABLE_ENTRY) {
			return;
		}
		auto &tbl = entry.Cast<DuckTableEntry>();
		if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
			return;
		}
		auto cfg = PgOverlayHelpers::ParseConfig(tbl);
		PgMountTableResult r;
		r.table_name = cfg.local_table_name;
		r.pg_schema = cfg.pg_schema;
		r.pg_table = cfg.pg_table;
		r.column_count = tbl.GetColumns().PhysicalColumnCount();
		r.pk_columns = StringUtil::Join(cfg.pk_columns, ",");
		r.is_frozen = cfg.is_frozen;
		r.source_engine = UpstreamEngineTypeToString(cfg.engine);
		r.source_uri = detail::FormatRedactedSourceUri(cfg.conn_str);
		results.push_back(std::move(r));
	});
	std::sort(results.begin(), results.end(),
	          [](const PgMountTableResult &a, const PgMountTableResult &b) { return a.table_name < b.table_name; });
	return results;
}

//===--------------------------------------------------------------------===//
// SQL Table Functions: mount_source / freeze_table / mounted_tables / etc.
//===--------------------------------------------------------------------===//
namespace detail {

struct MountPgBindData : public TableFunctionData {
	string conn_str;
	string schema_override;
	string table_filter;
};

struct MountPgState : public GlobalTableFunctionState {
	vector<PgMountTableResult> rows;
	idx_t offset = 0;
};

static void AppendMountResultColumns(vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_schema");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_table");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("column_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pk_columns");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("is_frozen");
	return_types.emplace_back(LogicalType::BOOLEAN);
	names.emplace_back("source_engine");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_uri");
	return_types.emplace_back(LogicalType::VARCHAR);
}

static unique_ptr<FunctionData> MountPgBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<MountPgBindData>();
	data->conn_str = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->schema_override = input.inputs[1].GetValue<string>();
	}
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	AppendMountResultColumns(return_types, names);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> MountPgInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<MountPgBindData>();
	auto state = make_uniq<MountPgState>();
	state->rows = PgOverlayManager::MountPg(context, bind.conn_str, bind.schema_override, bind.table_filter);
	return std::move(state);
}

static void EmitMountRows(MountPgState &state, DataChunk &output) {
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto sch_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto src_tbl_w = FlatVector::Writer<string_t>(output.data[2], count);
		auto col_cnt_w = FlatVector::Writer<uint64_t>(output.data[3], count);
		auto pk_w = FlatVector::Writer<string_t>(output.data[4], count);
		auto frozen_w = FlatVector::Writer<bool>(output.data[5], count);
		auto eng_w = FlatVector::Writer<string_t>(output.data[6], count);
		auto uri_w = FlatVector::Writer<string_t>(output.data[7], count);
		for (idx_t i = 0; i < count; i++) {
			const auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			sch_w.WriteValue(string_t(r.pg_schema));
			src_tbl_w.WriteValue(string_t(r.pg_table));
			col_cnt_w.WriteValue(r.column_count);
			pk_w.WriteValue(string_t(r.pk_columns));
			frozen_w.WriteValue(r.is_frozen);
			eng_w.WriteValue(string_t(r.source_engine));
			uri_w.WriteValue(string_t(r.source_uri));
		}
	}
	output.CheckCardinality(count);
}

static void MountPgExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	EmitMountRows(data_p.global_state->Cast<MountPgState>(), output);
}

static unique_ptr<FunctionData> ListPgTablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	AppendMountResultColumns(return_types, names);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> ListPgTablesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<MountPgState>();
	state->rows = PgOverlayManager::ListPgTables(context);
	return std::move(state);
}

struct FreezeBindData : public TableFunctionData {
	string table_name;
};

struct FreezeState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> FreezeBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<FreezeBindData>();
	data->table_name = input.inputs[0].GetValue<string>();
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("frozen_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> FreezeInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<FreezeState>();
}

static void FreezeExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<FreezeState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &bind = data_p.bind_data->Cast<FreezeBindData>();
	auto rows = PgOverlayManager::FreezeTable(context, bind.table_name);
	FlatVector::Writer<string_t>(output.data[0], 1).WriteValue(string_t(bind.table_name));
	FlatVector::Writer<uint64_t>(output.data[1], 1).WriteValue(rows);
	output.CheckCardinality(1);
}

struct SetKeyBindData : public TableFunctionData {
	string table_name;
	string key_cols;
};

static unique_ptr<FunctionData> SetKeyBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<SetKeyBindData>();
	data->table_name = input.inputs[0].GetValue<string>();
	data->key_cols = input.inputs[1].GetValue<string>();
	AppendMountResultColumns(return_types, names);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> SetKeyInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<SetKeyBindData>();
	auto state = make_uniq<MountPgState>();
	state->rows.push_back(PgOverlayManager::SetTableKey(context, bind.table_name, bind.key_cols));
	return std::move(state);
}

struct IcebergStatsState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> IcebergStatsBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("total_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pruned_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("scanned_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("position_delete_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("equality_delete_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("rows_deleted_by_pos");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("rows_deleted_by_eq");
	return_types.emplace_back(LogicalType::UBIGINT);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> IcebergStatsInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<IcebergStatsState>();
}

static void IcebergStatsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<IcebergStatsState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &st = GraftContextDiagnosticsState::Get(context).last_iceberg_scan_stats;
	FlatVector::Writer<uint64_t>(output.data[0], 1).WriteValue(st.total_data_files);
	FlatVector::Writer<uint64_t>(output.data[1], 1).WriteValue(st.pruned_data_files);
	FlatVector::Writer<uint64_t>(output.data[2], 1).WriteValue(st.scanned_data_files);
	FlatVector::Writer<uint64_t>(output.data[3], 1).WriteValue(st.position_delete_files);
	FlatVector::Writer<uint64_t>(output.data[4], 1).WriteValue(st.equality_delete_files);
	FlatVector::Writer<uint64_t>(output.data[5], 1).WriteValue(st.rows_deleted_by_pos);
	FlatVector::Writer<uint64_t>(output.data[6], 1).WriteValue(st.rows_deleted_by_eq);
	output.CheckCardinality(1);
}

static unique_ptr<FunctionData> ParquetStatsBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("total_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pruned_by_hive");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("pruned_by_stats");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("scanned_data_files");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("used_snapshot_cache");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return nullptr;
}

static void ParquetStatsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<IcebergStatsState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &st = GraftContextDiagnosticsState::Get(context).last_parquet_scan_stats;
	FlatVector::Writer<uint64_t>(output.data[0], 1).WriteValue(st.total_data_files);
	FlatVector::Writer<uint64_t>(output.data[1], 1).WriteValue(st.pruned_by_hive);
	FlatVector::Writer<uint64_t>(output.data[2], 1).WriteValue(st.pruned_by_stats);
	FlatVector::Writer<uint64_t>(output.data[3], 1).WriteValue(st.scanned_data_files);
	FlatVector::Writer<bool>(output.data[4], 1).WriteValue(st.used_snapshot_cache);
	output.CheckCardinality(1);
}

} // namespace detail

void PgOverlayManager::RegisterFunctions(BuiltinFunctions &set) {
	TableFunctionSet mount_set("mount_source");
	mount_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR}, detail::MountPgExecute, detail::MountPgBind, detail::MountPgInit));
	mount_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, detail::MountPgExecute,
	                                    detail::MountPgBind, detail::MountPgInit));
	mount_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                    detail::MountPgExecute, detail::MountPgBind, detail::MountPgInit));
	set.AddFunction(mount_set);

	TableFunction freeze_fn("freeze_table", {LogicalType::VARCHAR}, detail::FreezeExecute, detail::FreezeBind,
	                        detail::FreezeInit);
	set.AddFunction(freeze_fn);

	TableFunction list_fn("mounted_tables", {}, detail::MountPgExecute, detail::ListPgTablesBind,
	                      detail::ListPgTablesInit);
	set.AddFunction(list_fn);

	TableFunction set_key_fn("set_table_key", {LogicalType::VARCHAR, LogicalType::VARCHAR}, detail::MountPgExecute,
	                         detail::SetKeyBind, detail::SetKeyInit);
	set.AddFunction(set_key_fn);

	TableFunction ice_stats_fn("graft_iceberg_scan_stats", {}, detail::IcebergStatsExecute, detail::IcebergStatsBind,
	                           detail::IcebergStatsInit);
	set.AddFunction(ice_stats_fn);

	TableFunction pq_stats_fn("graft_parquet_scan_stats", {}, detail::ParquetStatsExecute, detail::ParquetStatsBind,
	                          detail::IcebergStatsInit);
	set.AddFunction(pq_stats_fn);
}

} // namespace duckdb
