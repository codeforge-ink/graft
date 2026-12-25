#include "duckdb/branch/branch_diff_merge.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/branch_types.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/index/prolly_index.hpp"
#include "duckdb/branch/parquet/parquet_overlay.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/branch/upstream/upstream_pool.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "yyjson.hpp"

#include <algorithm>
#include <set>

namespace duckdb {

namespace {

static SingleFileStorageManager &GetBranchStorage(ClientContext &context) {
	auto &db_manager = DatabaseManager::Get(context);
	auto db_name = db_manager.GetDefaultDatabase(context);
	auto db = db_manager.GetDatabase(context, db_name);
	if (!db || !db->HasStorageManager() || db->GetStorageManager().InMemory()) {
		throw InvalidInputException("Database \"%s\" is not a persistent branchable DuckDB database",
		                            db_name.GetIdentifierName());
	}
	return db->GetStorageManager().Cast<SingleFileStorageManager>();
}

struct ResolvedRefCatalog {
	shared_ptr<DuckCatalog> snapshot_owner;
	optional_ptr<DuckCatalog> catalog;
	optional_ptr<ClientContext> scan_context;
	branch_commit_id_t commit_id = INVALID_BRANCH_COMMIT_ID;
	bool is_active_live = false;
};

static ResolvedRefCatalog ResolveCatalogForRef(ClientContext &context, SingleFileStorageManager &storage,
                                               const string &ref_name) {
	auto &bm = storage.GetBranchManager();
	if (!bm.IsBranched()) {
		throw InvalidInputException("Database is not initialized for branching");
	}
	ResolvedRefCatalog res;
	auto active = bm.GetActiveBranch();
	string effective_head = (context.client_data && !context.client_data->session_branch.empty())
	                            ? context.client_data->session_branch
	                            : active;
	if (ref_name == active || (StringUtil::CIEquals(ref_name, "HEAD") && effective_head == active)) {
		res.catalog = &storage.GetAttached().GetCatalog().Cast<DuckCatalog>();
		res.scan_context = &context;
		res.commit_id = bm.GetActiveHeadCommitId();
		res.is_active_live = true;
		return res;
	}
	branch_commit_id_t cid = INVALID_BRANCH_COMMIT_ID;
	if (!bm.TryResolveRef(context, ref_name, cid)) {
		throw InvalidInputException("Branch or commit ref \"%s\" does not exist", ref_name);
	}
	res.snapshot_owner = bm.GetSnapshotCatalog(cid);
	res.catalog = res.snapshot_owner.get();
	res.scan_context = nullptr;
	res.commit_id = cid;
	res.is_active_live = false;
	return res;
}

static void ValidateNoUnsupportedSchemas(DuckCatalog &catalog, optional_ptr<ClientContext> context,
                                         const string &op_name) {
	auto check_schema = [&](SchemaCatalogEntry &schema) {
		if (schema.internal) {
			return;
		}
		const auto &sname = schema.name.GetIdentifierName();
		if (StringUtil::CIEquals(sname, "main") || StringUtil::CIEquals(sname, "__graft") ||
		    StringUtil::CIEquals(sname, "__pgbranch")) {
			return;
		}
		throw NotImplementedException(
		    "%s across non-default schema \"%s\" is not yet supported; only schema \"main\" is supported", op_name,
		    sname);
	};
	if (context) {
		catalog.ScanSchemas(*context, check_schema);
	} else {
		catalog.ScanSchemas(check_schema);
	}
}

static unordered_map<string, optional_ptr<DuckTableEntry>> ListMainTables(DuckCatalog &catalog,
                                                                          optional_ptr<ClientContext> context) {
	unordered_map<string, optional_ptr<DuckTableEntry>> tables;
	CatalogTransaction tx = context ? catalog.GetCatalogTransaction(*context)
	                                : CatalogTransaction::GetSystemTransaction(catalog.GetDatabase());
	auto main_schema = catalog.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::RETURN_NULL);
	if (!main_schema) {
		return tables;
	}
	auto collect = [&](CatalogEntry &entry) {
		if (entry.internal || entry.type != CatalogType::TABLE_ENTRY) {
			return;
		}
		auto &tbl = entry.Cast<DuckTableEntry>();
		tables[tbl.name.GetIdentifierName()] = &tbl;
	};
	if (context) {
		main_schema->Scan(*context, CatalogType::TABLE_ENTRY, collect);
	} else {
		main_schema->Scan(CatalogType::TABLE_ENTRY, collect);
	}
	return tables;
}

static vector<string> ExtractNativePkColumns(const DuckTableEntry &table) {
	vector<string> pk_cols;
	auto &columns = table.GetColumns();
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type == ConstraintType::UNIQUE) {
			auto &uc = constraint->Cast<UniqueConstraint>();
			if (uc.IsPrimaryKey()) {
				for (auto idx : uc.GetLogicalIndexes(columns)) {
					pk_cols.push_back(columns.GetColumn(idx).Name().GetIdentifierName());
				}
				break;
			}
		}
	}
	return pk_cols;
}

static vector<string> ExtractTablePkColumns(const DuckTableEntry &table) {
	auto pk_cols = ExtractNativePkColumns(table);
	if (!pk_cols.empty()) {
		return pk_cols;
	}
	if (PgOverlayHelpers::IsPgOverlayTable(table)) {
		return PgOverlayHelpers::ParseConfig(table).pk_columns;
	}
	return {};
}

static bool SupportsNativeMergeType(const LogicalType &type) {
	switch (type.id()) {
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
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::UUID:
	case LogicalTypeId::INTERVAL:
		return true;
	default:
		return false;
	}
}

static Value EvaluateAddedColumnDefault(const ColumnDefinition &col, const string &op_name) {
	if (!col.HasDefaultValue()) {
		return Value(col.Type());
	}
	auto &def_expr = col.DefaultValue();
	if (def_expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
		throw NotImplementedException("%s does not support added column \"%s\" with non-constant default expression",
		                              op_name, col.Name().GetIdentifierName());
	}
	auto val = def_expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	return val.IsNull() ? Value(col.Type()) : val.DefaultCastAs(col.Type());
}

struct NativeTableRow {
	string pk_key;
	unordered_map<string, Value> col_values;
	string row_json;
};

struct NativeTableSnapshot {
	vector<string> pk_cols;
	vector<string> col_names;
	unordered_map<string, LogicalType> col_types;
	unordered_map<string, NativeTableRow> rows;
	vector<string> row_order;
};

static NativeTableSnapshot ScanNativeTableAsRowMap(DuckCatalog &catalog, optional_ptr<ClientContext> context,
                                                   DuckTableEntry &table, const string &op_name) {
	NativeTableSnapshot snap;
	const auto &tname = table.name.GetIdentifierName();
	snap.pk_cols = ExtractTablePkColumns(table);
	if (snap.pk_cols.empty()) {
		throw NotImplementedException("%s requires a PRIMARY KEY on table \"%s\"", op_name, tname);
	}

	auto &columns = table.GetColumns();
	auto &dt = table.GetStorage();
	idx_t ncols = columns.PhysicalColumnCount();
	vector<StorageIndex> col_ids;
	col_ids.reserve(ncols);
	snap.col_names.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		auto &col = columns.GetColumn(PhysicalIndex(c));
		const auto &cname = col.Name().GetIdentifierName();
		if (!SupportsNativeMergeType(col.Type())) {
			throw NotImplementedException("%s does not support column \"%s\" of type %s in table \"%s\"", op_name,
			                              cname, col.Type().ToString(), tname);
		}
		snap.col_types.emplace(cname, col.Type());
		snap.col_names.push_back(cname);
		col_ids.emplace_back(c);
	}
	if (ncols == 0) {
		return snap;
	}

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), table.GetTypes());

	auto scan_into = [&](ClientContext &scan_ctx, DuckTransaction &tx) {
		TableScanState scan_state;
		dt.InitializeScan(scan_ctx, tx, scan_state, col_ids);
		while (true) {
			chunk.Reset();
			dt.Scan(tx, chunk, scan_state);
			if (chunk.size() == 0) {
				break;
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				NativeTableRow row;
				for (idx_t c = 0; c < ncols; c++) {
					row.col_values.emplace(snap.col_names[c], chunk.GetValue(c, r));
				}
				row.pk_key = PgOverlayHelpers::ComputePkKey(snap.pk_cols, row.col_values);
				row.row_json = PgOverlayHelpers::SerializeRowJson(snap.col_names, row.col_values);
				if (snap.rows.find(row.pk_key) == snap.rows.end()) {
					snap.row_order.push_back(row.pk_key);
				}
				snap.rows[row.pk_key] = std::move(row);
			}
		}
	};

	if (context) {
		auto &tx = DuckTransaction::Get(*context, catalog.GetAttached());
		scan_into(*context, tx);
	} else {
		Connection conn(Connection::CreateInternal(catalog.GetDatabase()));
		conn.context->transaction.BeginTransaction();
		conn.context->transaction.SetReadOnly();
		auto &tx = DuckTransaction::Get(*conn.context, catalog.GetAttached());
		scan_into(*conn.context, tx);
		conn.context->transaction.Rollback(nullptr);
	}
	return snap;
}

static string BuildNativePkParamWhere(const vector<string> &pk_cols, const unordered_map<string, Value> &row_vals,
                                      vector<Value> &params) {
	vector<string> parts;
	parts.reserve(pk_cols.size());
	for (auto &pk : pk_cols) {
		auto it = row_vals.find(pk);
		if (it == row_vals.end() || it->second.IsNull()) {
			parts.push_back(SQLQuotedIdentifier::ToString(pk) + " IS NULL");
		} else {
			params.push_back(it->second);
			parts.push_back(StringUtil::Format("%s = $%llu", SQLQuotedIdentifier::ToString(pk),
			                                   static_cast<unsigned long long>(params.size())));
		}
	}
	return StringUtil::Join(parts, " AND ");
}

static unordered_map<string, string> ScanNativeTableAsJsonMap(DuckCatalog &catalog, optional_ptr<ClientContext> context,
                                                              DuckTableEntry &table) {
	unordered_map<string, string> rows;
	auto &columns = table.GetColumns();
	auto &dt = table.GetStorage();
	idx_t ncols = columns.PhysicalColumnCount();
	if (ncols == 0) {
		return rows;
	}

	vector<StorageIndex> col_ids;
	vector<string> col_names;
	col_ids.reserve(ncols);
	col_names.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		col_ids.emplace_back(c);
		col_names.push_back(columns.GetColumn(PhysicalIndex(c)).Name().GetIdentifierName());
	}
	auto pk_cols = ExtractTablePkColumns(table);

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), table.GetTypes());

	auto scan_into = [&](ClientContext &scan_ctx, DuckTransaction &tx) {
		TableScanState scan_state;
		dt.InitializeScan(scan_ctx, tx, scan_state, col_ids);
		while (true) {
			chunk.Reset();
			dt.Scan(tx, chunk, scan_state);
			if (chunk.size() == 0) {
				break;
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				unordered_map<string, Value> row_vals;
				for (idx_t c = 0; c < ncols; c++) {
					row_vals[col_names[c]] = chunk.GetValue(c, r);
				}
				string json = PgOverlayHelpers::SerializeRowJson(col_names, row_vals);
				string key = pk_cols.empty() ? PgOverlayHelpers::ComputeRowHash(col_names, row_vals)
				                             : PgOverlayHelpers::ComputePkKey(pk_cols, row_vals);
				rows[key] = std::move(json);
			}
		}
	};

	if (context) {
		auto &tx = DuckTransaction::Get(*context, catalog.GetAttached());
		scan_into(*context, tx);
	} else {
		Connection conn(Connection::CreateInternal(catalog.GetDatabase()));
		conn.context->transaction.BeginTransaction();
		conn.context->transaction.SetReadOnly();
		auto &tx = DuckTransaction::Get(*conn.context, catalog.GetAttached());
		scan_into(*conn.context, tx);
		conn.context->transaction.Rollback(nullptr);
	}
	return rows;
}

static NativeTableSnapshot PopulateNativeSnapshotMeta(DuckTableEntry &table, const string &op_name) {
	NativeTableSnapshot snap;
	const auto &tname = table.name.GetIdentifierName();
	snap.pk_cols = ExtractTablePkColumns(table);
	if (snap.pk_cols.empty()) {
		throw NotImplementedException("%s requires a PRIMARY KEY on table \"%s\"", op_name, tname);
	}
	auto &columns = table.GetColumns();
	idx_t ncols = columns.PhysicalColumnCount();
	snap.col_names.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		auto &col = columns.GetColumn(PhysicalIndex(c));
		const auto &cname = col.Name().GetIdentifierName();
		if (!SupportsNativeMergeType(col.Type())) {
			throw NotImplementedException("%s does not support column \"%s\" of type %s in table \"%s\"", op_name,
			                              cname, col.Type().ToString(), tname);
		}
		snap.col_types.emplace(cname, col.Type());
		snap.col_names.push_back(cname);
	}
	return snap;
}

static bool ArePkTypesCompatible(const DuckTableEntry &a, const DuckTableEntry &b, const vector<string> &pk_cols) {
	auto &cols_a = a.GetColumns();
	auto &cols_b = b.GetColumns();
	for (const auto &pk : pk_cols) {
		if (!cols_a.ColumnExists(Identifier(pk)) || !cols_b.ColumnExists(Identifier(pk))) {
			return false;
		}
		if (cols_a.GetColumn(Identifier(pk)).Type() != cols_b.GetColumn(Identifier(pk)).Type()) {
			return false;
		}
	}
	return true;
}

static unordered_map<row_t, NativeTableRow> FetchNativeRowsById(DuckCatalog &catalog,
                                                                optional_ptr<ClientContext> context,
                                                                DuckTableEntry &table, const vector<string> &pk_cols,
                                                                const vector<row_t> &row_ids) {
	unordered_map<row_t, NativeTableRow> out;
	auto &columns = table.GetColumns();
	idx_t ncols = columns.PhysicalColumnCount();
	if (ncols == 0 || row_ids.empty()) {
		return out;
	}

	vector<row_t> sorted_rids = row_ids;
	std::sort(sorted_rids.begin(), sorted_rids.end());
	sorted_rids.erase(std::unique(sorted_rids.begin(), sorted_rids.end()), sorted_rids.end());

	vector<StorageIndex> col_ids;
	vector<LogicalType> fetch_types;
	vector<string> col_names;
	col_ids.reserve(ncols + 1);
	fetch_types.reserve(ncols + 1);
	col_names.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		auto &col = columns.GetColumn(PhysicalIndex(c));
		col_ids.emplace_back(c);
		fetch_types.push_back(col.Type());
		col_names.push_back(col.Name().GetIdentifierName());
	}
	col_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	fetch_types.push_back(LogicalType::ROW_TYPE);

	auto &dt = table.GetStorage();
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), fetch_types);

	auto fetch_with_tx = [&](DuckTransaction &tx) {
		idx_t pos = 0;
		while (pos < sorted_rids.size()) {
			idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, sorted_rids.size() - pos);
			Vector rid_vec(LogicalType::ROW_TYPE);
			auto rid_data = FlatVector::GetDataMutable<row_t>(rid_vec);
			for (idx_t i = 0; i < batch; i++) {
				rid_data[i] = sorted_rids[pos + i];
			}
			chunk.Reset();
			ColumnFetchState fetch_state;
			dt.Fetch(tx, chunk, col_ids, rid_vec, batch, fetch_state);
			for (idx_t r = 0; r < chunk.size(); r++) {
				row_t rid = chunk.GetValue(ncols, r).GetValue<row_t>();
				NativeTableRow row;
				for (idx_t c = 0; c < ncols; c++) {
					row.col_values.emplace(col_names[c], chunk.GetValue(c, r));
				}
				row.row_json = PgOverlayHelpers::SerializeRowJson(col_names, row.col_values);
				row.pk_key = pk_cols.empty() ? PgOverlayHelpers::ComputeRowHash(col_names, row.col_values)
				                             : PgOverlayHelpers::ComputePkKey(pk_cols, row.col_values);
				out.emplace(rid, std::move(row));
			}
			pos += batch;
		}
	};

	if (context) {
		auto &tx = DuckTransaction::Get(*context, catalog.GetAttached());
		fetch_with_tx(tx);
	} else {
		Connection conn(Connection::CreateInternal(catalog.GetDatabase()));
		conn.context->transaction.BeginTransaction();
		conn.context->transaction.SetReadOnly();
		auto &tx = DuckTransaction::Get(*conn.context, catalog.GetAttached());
		fetch_with_tx(tx);
		conn.context->transaction.Rollback(nullptr);
	}
	return out;
}

static bool TryProllyDiffNativeTables(const string &tname, ResolvedRefCatalog &from_cat, DuckTableEntry &from_tbl,
                                      ResolvedRefCatalog &to_cat, DuckTableEntry &to_tbl,
                                      vector<BranchDiffRow> &diffs) {
	if ((from_cat.is_active_live && from_cat.scan_context && !from_cat.scan_context->transaction.IsAutoCommit()) ||
	    (to_cat.is_active_live && to_cat.scan_context && !to_cat.scan_context->transaction.IsAutoCommit())) {
		return false;
	}
	// Require matching table schema so identical row_hash guarantees identical JSON representation.
	if (ProllyKeyCodec::ComputeSchemaFingerprint(from_tbl.GetColumns()) !=
	    ProllyKeyCodec::ComputeSchemaFingerprint(to_tbl.GetColumns())) {
		return false;
	}

	auto from_pk_cols = ExtractTablePkColumns(from_tbl);
	auto to_pk_cols = ExtractTablePkColumns(to_tbl);
	if (from_pk_cols != to_pk_cols || !ArePkTypesCompatible(from_tbl, to_tbl, from_pk_cols)) {
		return false;
	}

	auto from_entry = GraftProllyIndex::FindBranchProllyEntry(from_tbl.GetStorage());
	auto to_entry = GraftProllyIndex::FindBranchProllyEntry(to_tbl.GetStorage());
	if (!from_entry || !to_entry) {
		return false;
	}

	// Same live table/index entry (e.g., DIFF('main', 'main')): O(1) empty diff.
	if (from_entry.get() == to_entry.get()) {
		return true;
	}

	if (from_cat.is_active_live) {
		auto wh = from_entry->GetWriteHandle<GraftProllyIndex>();
		wh->SyncPendingRows(from_tbl, from_cat.scan_context);
	}
	if (to_cat.is_active_live) {
		auto wh = to_entry->GetWriteHandle<GraftProllyIndex>();
		wh->SyncPendingRows(to_tbl, to_cat.scan_context);
	}

	vector<ProllyDiffItem> prolly_diffs;
	ProllyMode mode = ProllyMode::PK;
	{
		auto from_rh = from_entry->GetReadHandle<GraftProllyIndex>();
		auto to_rh = to_entry->GetReadHandle<GraftProllyIndex>();
		if (from_rh->GetMode() != to_rh->GetMode()) {
			return false;
		}
		mode = from_rh->GetMode();
		if (mode == ProllyMode::PK) {
			if (from_pk_cols.empty() || from_rh->GetColumnIds() != to_rh->GetColumnIds() ||
			    from_rh->GetColumnIds().size() != from_pk_cols.size()) {
				return false;
			}
		} else {
			if (!from_pk_cols.empty()) {
				return false;
			}
		}
		auto from_eff = from_rh->GetEffectiveSnapshot();
		auto to_eff = to_rh->GetEffectiveSnapshot();
		prolly_diffs = ProllyTree::Diff(*from_eff.store, from_eff.root, *to_eff.store, to_eff.root);
	}
	if (prolly_diffs.empty()) {
		return true;
	}

	vector<row_t> from_rids;
	vector<row_t> to_rids;
	for (const auto &item : prolly_diffs) {
		if (item.kind == ProllyDiffKind::DELETED || item.kind == ProllyDiffKind::MODIFIED) {
			from_rids.push_back(item.from_row_id);
		}
		if (item.kind == ProllyDiffKind::ADDED || item.kind == ProllyDiffKind::MODIFIED) {
			to_rids.push_back(item.to_row_id);
		}
	}

	auto from_rows = FetchNativeRowsById(*from_cat.catalog, from_cat.scan_context, from_tbl, from_pk_cols, from_rids);
	auto to_rows = FetchNativeRowsById(*to_cat.catalog, to_cat.scan_context, to_tbl, to_pk_cols, to_rids);

	vector<BranchDiffRow> table_diffs;
	table_diffs.reserve(prolly_diffs.size());
	for (const auto &item : prolly_diffs) {
		idx_t emit_count = (mode == ProllyMode::CONTENT_MULTISET) ? MaxValue<idx_t>(1, item.count) : 1;
		if (item.kind == ProllyDiffKind::ADDED) {
			auto it = to_rows.find(item.to_row_id);
			if (it == to_rows.end()) {
				continue;
			}
			for (idx_t i = 0; i < emit_count; i++) {
				BranchDiffRow r;
				r.table_name = tname;
				r.diff_type = "ADDED";
				r.pk_key = it->second.pk_key;
				r.from_is_null = true;
				r.to_row = it->second.row_json;
				table_diffs.push_back(std::move(r));
			}
		} else if (item.kind == ProllyDiffKind::DELETED) {
			auto it = from_rows.find(item.from_row_id);
			if (it == from_rows.end()) {
				continue;
			}
			for (idx_t i = 0; i < emit_count; i++) {
				BranchDiffRow r;
				r.table_name = tname;
				r.diff_type = "DELETED";
				r.pk_key = it->second.pk_key;
				r.from_row = it->second.row_json;
				r.to_is_null = true;
				table_diffs.push_back(std::move(r));
			}
		} else {
			auto fit = from_rows.find(item.from_row_id);
			auto tit = to_rows.find(item.to_row_id);
			if (fit == from_rows.end() || tit == to_rows.end()) {
				continue;
			}
			if (fit->second.row_json == tit->second.row_json) {
				continue;
			}
			BranchDiffRow r;
			r.table_name = tname;
			r.diff_type = "MODIFIED";
			r.pk_key = tit->second.pk_key;
			r.from_row = fit->second.row_json;
			r.to_row = tit->second.row_json;
			table_diffs.push_back(std::move(r));
		}
	}

	std::sort(table_diffs.begin(), table_diffs.end(), [](const BranchDiffRow &a, const BranchDiffRow &b) {
		if (a.pk_key != b.pk_key) {
			return a.pk_key < b.pk_key;
		}
		return a.diff_type < b.diff_type;
	});
	for (auto &r : table_diffs) {
		diffs.push_back(std::move(r));
	}
	return true;
}

// Effective per-PK delta state relative to PG base (treats local INSERT + DELETE as no-op).
enum class EffectiveDeltaKind : uint8_t { UNCHANGED = 0, DELETED = 1, ROW = 2 };

struct EffectiveDeltaState {
	EffectiveDeltaKind kind = EffectiveDeltaKind::UNCHANGED;
	string row_json;
	string orig_base_hash;
	string orig_base_json;

	bool SameValue(const EffectiveDeltaState &other) const {
		if (kind != other.kind) {
			return false;
		}
		if (kind == EffectiveDeltaKind::ROW) {
			return row_json == other.row_json;
		}
		return true;
	}
};

static EffectiveDeltaState GetEffectiveDelta(const PgOverlayDeltaMap &map, const string &pk_key) {
	EffectiveDeltaState res;
	auto it = map.entries.find(pk_key);
	if (it == map.entries.end()) {
		return res;
	}
	auto &st = it->second;
	if (st.is_deleted && st.orig_base_hash.empty()) {
		// Inserted locally then deleted locally: net zero change relative to PG.
		return res;
	}
	res.orig_base_hash = st.orig_base_hash;
	res.orig_base_json = st.orig_base_json;
	if (st.is_deleted) {
		res.kind = EffectiveDeltaKind::DELETED;
	} else {
		res.kind = EffectiveDeltaKind::ROW;
		res.row_json = st.latest_row_json;
	}
	return res;
}

static string FormatLocalDuckDefaultSql(const ColumnDefinition &col) {
	if (!col.HasDefaultValue()) {
		return "";
	}
	auto &def_expr = col.DefaultValue();
	if (def_expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto val = def_expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		auto typed = val.IsNull() ? Value(col.Type()) : val.DefaultCastAs(col.Type());
		return " DEFAULT " + typed.ToSQLString();
	}
	return "";
}

static string BuildPkWhereClause(const UpstreamDialect &dialect, const vector<string> &pk_cols,
                                 const unordered_map<string, Value> &row_vals) {
	vector<string> parts;
	parts.reserve(pk_cols.size());
	for (auto &pk : pk_cols) {
		auto it = row_vals.find(pk);
		if (it == row_vals.end() || it->second.IsNull()) {
			parts.push_back(dialect.QuoteIdent(pk) + " IS NULL");
		} else {
			parts.push_back(dialect.QuoteIdent(pk) + " = " + dialect.FormatLiteral(it->second));
		}
	}
	return StringUtil::Join(parts, " AND ");
}

static string BuildOccWhereClause(const UpstreamDialect &dialect, const vector<string> &pk_cols,
                                  const vector<string> &pg_cols, const unordered_map<string, Value> &base_vals) {
	vector<string> parts;
	unordered_set<string> emitted;
	for (auto &pk : pk_cols) {
		emitted.insert(pk);
		auto it = base_vals.find(pk);
		if (it == base_vals.end() || it->second.IsNull()) {
			parts.push_back(dialect.QuoteIdent(pk) + " IS NULL");
		} else {
			parts.push_back(dialect.QuoteIdent(pk) + " = " + dialect.FormatLiteral(it->second));
		}
	}
	for (auto &col : pg_cols) {
		if (emitted.count(col)) {
			continue;
		}
		auto it = base_vals.find(col);
		if (it == base_vals.end()) {
			continue;
		}
		if (it->second.IsNull()) {
			parts.push_back(dialect.QuoteIdent(col) + " IS NULL");
		} else {
			parts.push_back(dialect.QuoteIdent(col) + " = " + dialect.FormatLiteral(it->second));
		}
	}
	return StringUtil::Join(parts, " AND ");
}

static unordered_map<string, Value> ParseSingleUpstreamRow(const UpstreamDialect &dialect,
                                                           const UpstreamQueryResult &res, const ColumnList &columns) {
	unordered_map<string, Value> row_vals;
	if (res.rows.empty()) {
		return row_vals;
	}
	auto col_map = PgOverlayHelpers::MapUpstreamColumns(res, columns);
	PgOverlayHelpers::ParseUpstreamRow(dialect, res, col_map, res.rows[0], row_vals);
	return row_vals;
}

} // namespace

//===--------------------------------------------------------------------===//
// DIFF(from_ref, to_ref [, table_name])
//===--------------------------------------------------------------------===//
vector<BranchDiffRow> BranchDiffMergeManager::DiffBranches(ClientContext &context, const string &from_ref,
                                                           const string &to_ref, const string &table_filter) {
	auto &storage = GetBranchStorage(context);
	auto from_cat = ResolveCatalogForRef(context, storage, from_ref);
	auto to_cat = ResolveCatalogForRef(context, storage, to_ref);

	auto from_tables = ListMainTables(*from_cat.catalog, from_cat.scan_context);
	auto to_tables = ListMainTables(*to_cat.catalog, to_cat.scan_context);

	std::set<string> all_table_names;
	for (auto &kv : from_tables) {
		all_table_names.insert(kv.first);
	}
	for (auto &kv : to_tables) {
		all_table_names.insert(kv.first);
	}

	vector<BranchDiffRow> diffs;
	for (auto &tname : all_table_names) {
		if (!table_filter.empty() && !StringUtil::CIEquals(tname, table_filter)) {
			continue;
		}
		auto fit = from_tables.find(tname);
		auto tit = to_tables.find(tname);
		optional_ptr<DuckTableEntry> from_tbl = fit != from_tables.end() ? fit->second : nullptr;
		optional_ptr<DuckTableEntry> to_tbl = tit != to_tables.end() ? tit->second : nullptr;

		bool from_overlay = from_tbl && PgOverlayHelpers::IsLivePgOverlay(*from_tbl);
		bool to_overlay = to_tbl && PgOverlayHelpers::IsLivePgOverlay(*to_tbl);

		if (from_overlay || to_overlay) {
			// Fast O(|Delta|) diff without scanning upstream PostgreSQL.
			PgOverlayDeltaMap from_delta =
			    from_overlay ? PgOverlayHelpers::ReadDeltaMap(*from_cat.catalog, from_cat.scan_context, tname)
			                 : PgOverlayDeltaMap();
			PgOverlayDeltaMap to_delta =
			    to_overlay ? PgOverlayHelpers::ReadDeltaMap(*to_cat.catalog, to_cat.scan_context, tname)
			               : PgOverlayDeltaMap();

			std::set<string> all_keys;
			for (auto &kv : from_delta.entries) {
				all_keys.insert(kv.first);
			}
			for (auto &kv : to_delta.entries) {
				all_keys.insert(kv.first);
			}

			for (auto &pk : all_keys) {
				auto fs = GetEffectiveDelta(from_delta, pk);
				auto ts = GetEffectiveDelta(to_delta, pk);
				if (fs.SameValue(ts)) {
					continue;
				}
				BranchDiffRow row;
				row.table_name = tname;
				row.pk_key = pk;

				auto base_repr = [&](const EffectiveDeltaState &other) -> string {
					if (!other.orig_base_json.empty()) {
						return other.orig_base_json;
					}
					if (!other.orig_base_hash.empty()) {
						return "{\"_pg_base_hash\":\"" + other.orig_base_hash + "\"}";
					}
					return "";
				};

				if (fs.kind == EffectiveDeltaKind::UNCHANGED && ts.kind == EffectiveDeltaKind::ROW) {
					if (ts.orig_base_hash.empty()) {
						row.diff_type = "ADDED";
						row.from_is_null = true;
						row.to_row = ts.row_json;
					} else {
						row.diff_type = "MODIFIED";
						row.from_row = base_repr(ts);
						row.from_is_null = row.from_row.empty();
						row.to_row = ts.row_json;
					}
				} else if (fs.kind == EffectiveDeltaKind::UNCHANGED && ts.kind == EffectiveDeltaKind::DELETED) {
					row.diff_type = "DELETED";
					row.from_row = base_repr(ts);
					row.from_is_null = row.from_row.empty();
					row.to_is_null = true;
				} else if (fs.kind == EffectiveDeltaKind::ROW && ts.kind == EffectiveDeltaKind::UNCHANGED) {
					if (fs.orig_base_hash.empty()) {
						row.diff_type = "DELETED";
						row.from_row = fs.row_json;
						row.to_is_null = true;
					} else {
						row.diff_type = "MODIFIED";
						row.from_row = fs.row_json;
						row.to_row = base_repr(fs);
						row.to_is_null = row.to_row.empty();
					}
				} else if (fs.kind == EffectiveDeltaKind::DELETED && ts.kind == EffectiveDeltaKind::UNCHANGED) {
					row.diff_type = "ADDED";
					row.from_is_null = true;
					row.to_row = base_repr(fs);
					row.to_is_null = row.to_row.empty();
				} else if (fs.kind == EffectiveDeltaKind::DELETED && ts.kind == EffectiveDeltaKind::ROW) {
					row.diff_type = "ADDED";
					row.from_is_null = true;
					row.to_row = ts.row_json;
				} else if (fs.kind == EffectiveDeltaKind::ROW && ts.kind == EffectiveDeltaKind::DELETED) {
					row.diff_type = "DELETED";
					row.from_row = fs.row_json;
					row.to_is_null = true;
				} else {
					row.diff_type = "MODIFIED";
					row.from_row = fs.row_json;
					row.to_row = ts.row_json;
				}
				diffs.push_back(std::move(row));
			}
		} else {
			// Native or frozen DuckDB table: prefer O(|Delta| log N) Prolly Tree diff when available.
			if (from_tbl && to_tbl && TryProllyDiffNativeTables(tname, from_cat, *from_tbl, to_cat, *to_tbl, diffs)) {
				continue;
			}
			// Fallback: compare materialized row maps locally (e.g., table added/dropped, schema changed, explicit TX).
			auto from_rows = from_tbl ? ScanNativeTableAsJsonMap(*from_cat.catalog, from_cat.scan_context, *from_tbl)
			                          : unordered_map<string, string>();
			auto to_rows = to_tbl ? ScanNativeTableAsJsonMap(*to_cat.catalog, to_cat.scan_context, *to_tbl)
			                      : unordered_map<string, string>();

			std::set<string> all_keys;
			for (auto &kv : from_rows) {
				all_keys.insert(kv.first);
			}
			for (auto &kv : to_rows) {
				all_keys.insert(kv.first);
			}
			for (auto &pk : all_keys) {
				auto frow = from_rows.find(pk);
				auto trow = to_rows.find(pk);
				if (frow == from_rows.end() && trow != to_rows.end()) {
					BranchDiffRow r;
					r.table_name = tname;
					r.diff_type = "ADDED";
					r.pk_key = pk;
					r.from_is_null = true;
					r.to_row = trow->second;
					diffs.push_back(std::move(r));
				} else if (frow != from_rows.end() && trow == to_rows.end()) {
					BranchDiffRow r;
					r.table_name = tname;
					r.diff_type = "DELETED";
					r.pk_key = pk;
					r.from_row = frow->second;
					r.to_is_null = true;
					diffs.push_back(std::move(r));
				} else if (frow != from_rows.end() && trow != to_rows.end() && frow->second != trow->second) {
					BranchDiffRow r;
					r.table_name = tname;
					r.diff_type = "MODIFIED";
					r.pk_key = pk;
					r.from_row = frow->second;
					r.to_row = trow->second;
					diffs.push_back(std::move(r));
				}
			}
		}
	}
	return diffs;
}

//===--------------------------------------------------------------------===//
// LCA-based PK 3-Way MERGE BRANCH
//===--------------------------------------------------------------------===//
BranchMergeResult BranchDiffMergeManager::MergeBranch(ClientContext &context, const string &source_branch,
                                                      const string &strategy_in) {
	auto strategy = StringUtil::Lower(strategy_in.empty() ? "abort" : strategy_in);
	if (strategy != "abort" && strategy != "ours" && strategy != "theirs") {
		throw InvalidInputException("Invalid merge strategy \"%s\"; expected 'abort', 'ours', or 'theirs'",
		                            strategy_in);
	}

	auto &storage = GetBranchStorage(context);
	auto &db = storage.GetAttached();
	auto &bm = storage.GetBranchManager();
	bm.InitializeBranching(context);

	if (!context.transaction.IsAutoCommit()) {
		throw TransactionException("Cannot MERGE BRANCH inside an explicit transaction");
	}

	auto target_branch = bm.GetActiveBranch();
	if (source_branch == target_branch) {
		throw InvalidInputException("Cannot merge branch \"%s\" into itself", source_branch);
	}

	branch_commit_id_t theirs_commit_id = INVALID_BRANCH_COMMIT_ID;
	if (!bm.TryResolveRef(context, source_branch, theirs_commit_id)) {
		throw InvalidInputException("Source branch \"%s\" does not exist", source_branch);
	}

	// Ensure uncommitted working edits on target branch are safely captured as a commit first.
	bm.CommitBranch(context, "Pre-merge checkpoint on " + target_branch, "system");
	auto ours_commit_id = bm.GetActiveHeadCommitId();
	auto lca_commit_id = bm.FindLCA(ours_commit_id, theirs_commit_id);
	if (lca_commit_id == INVALID_BRANCH_COMMIT_ID) {
		throw InvalidInputException("Branches \"%s\" and \"%s\" have no common ancestor", target_branch, source_branch);
	}

	BranchMergeResult result;
	result.source_branch = source_branch;
	result.target_branch = target_branch;
	result.lca_commit_id = lca_commit_id;

	if (lca_commit_id == theirs_commit_id) {
		result.merge_commit_id = ours_commit_id;
		result.status = "UP_TO_DATE";
		GraftContextDiagnosticsState::Get(context).last_merge_conflicts.clear();
		return result;
	}

	auto base_cat = bm.GetSnapshotCatalog(lca_commit_id);
	auto theirs_cat = bm.GetSnapshotCatalog(theirs_commit_id);
	auto ours_cat = bm.GetSnapshotCatalog(ours_commit_id);

	ValidateNoUnsupportedSchemas(*base_cat, nullptr, "MERGE BRANCH");
	ValidateNoUnsupportedSchemas(*ours_cat, nullptr, "MERGE BRANCH");
	ValidateNoUnsupportedSchemas(*theirs_cat, nullptr, "MERGE BRANCH");

	auto base_tables = ListMainTables(*base_cat, nullptr);
	auto ours_tables = ListMainTables(*ours_cat, nullptr);
	auto theirs_tables = ListMainTables(*theirs_cat, nullptr);

	struct PlannedDeltaWrite {
		string table_name;
		string pk_key;
		string op;
		string base_hash;
		string row_json;
		string base_json;
	};
	struct PlannedNativeWrite {
		string table_name;
		string sql;
		vector<Value> params;
	};
	vector<string> planned_ddl;
	vector<PlannedDeltaWrite> planned_writes;
	vector<PlannedNativeWrite> planned_native_writes;
	vector<BranchMergeConflict> conflicts;

	std::set<string> all_table_names;
	for (auto &kv : base_tables) {
		all_table_names.insert(kv.first);
	}
	for (auto &kv : ours_tables) {
		all_table_names.insert(kv.first);
	}
	for (auto &kv : theirs_tables) {
		all_table_names.insert(kv.first);
	}

	for (auto &tname : all_table_names) {
		auto bit = base_tables.find(tname);
		auto oit = ours_tables.find(tname);
		auto tit = theirs_tables.find(tname);
		optional_ptr<DuckTableEntry> base_tbl = bit != base_tables.end() ? bit->second : nullptr;
		optional_ptr<DuckTableEntry> ours_tbl_ptr = oit != ours_tables.end() ? oit->second : nullptr;
		optional_ptr<DuckTableEntry> theirs_tbl_ptr = tit != theirs_tables.end() ? tit->second : nullptr;

		if (!ours_tbl_ptr && theirs_tbl_ptr) {
			throw NotImplementedException(
			    "MERGE BRANCH does not yet support tables added or dropped across branches (table \"%s\")", tname);
		}
		if (base_tbl && ours_tbl_ptr && !theirs_tbl_ptr) {
			throw NotImplementedException("MERGE BRANCH does not yet support dropping table \"%s\" across branches",
			                              tname);
		}
		if (!ours_tbl_ptr || !theirs_tbl_ptr) {
			continue;
		}

		auto &ours_tbl = *ours_tbl_ptr;
		auto &theirs_tbl = *theirs_tbl_ptr;
		bool ours_live = PgOverlayHelpers::IsLivePgOverlay(ours_tbl);
		bool theirs_live = PgOverlayHelpers::IsLivePgOverlay(theirs_tbl);
		bool base_live = base_tbl && PgOverlayHelpers::IsLivePgOverlay(*base_tbl);
		if (ours_live != theirs_live || (base_tbl && base_live != ours_live)) {
			throw NotImplementedException(
			    "MERGE BRANCH cannot merge across overlay/frozen/native state changes for table \"%s\"", tname);
		}

		if (ours_live) {
			// 1. Schema evolution: carry forward columns added in theirs that do not exist in ours.
			auto &ours_cols = ours_tbl.GetColumns();
			for (auto &tcol : theirs_tbl.GetColumns().Physical()) {
				const auto &cname = tcol.Name().GetIdentifierName();
				if (!ours_cols.ColumnExists(Identifier(cname))) {
					string ddl = StringUtil::Format(
					    "ALTER TABLE \"main\".%s ADD COLUMN %s %s%s;", SQLQuotedIdentifier::ToString(tname),
					    SQLQuotedIdentifier::ToString(cname), tcol.Type().ToString(), FormatLocalDuckDefaultSql(tcol));
					planned_ddl.push_back(std::move(ddl));
				}
			}

			// 2. Three-way PK delta merge (Base = LCA, Ours = target, Theirs = source).
			PgOverlayDeltaMap base_delta =
			    base_tbl ? PgOverlayHelpers::ReadDeltaMap(*base_cat, nullptr, tname) : PgOverlayDeltaMap();
			PgOverlayDeltaMap ours_delta = PgOverlayHelpers::ReadDeltaMap(*ours_cat, nullptr, tname);
			PgOverlayDeltaMap theirs_delta = PgOverlayHelpers::ReadDeltaMap(*theirs_cat, nullptr, tname);

			std::set<string> all_keys;
			for (auto &e : base_delta.entries) {
				all_keys.insert(e.first);
			}
			for (auto &e : ours_delta.entries) {
				all_keys.insert(e.first);
			}
			for (auto &e : theirs_delta.entries) {
				all_keys.insert(e.first);
			}

			auto queue_take_theirs = [&](const string &pk, const EffectiveDeltaState &ts) {
				PlannedDeltaWrite w;
				w.table_name = tname;
				w.pk_key = pk;
				w.base_hash = ts.orig_base_hash;
				w.base_json = ts.orig_base_json;
				if (ts.kind == EffectiveDeltaKind::DELETED) {
					w.op = "DELETE";
					w.row_json = "";
				} else if (ts.kind == EffectiveDeltaKind::ROW) {
					w.op = ts.orig_base_hash.empty() ? "INSERT" : "UPDATE";
					w.row_json = ts.row_json;
				} else {
					if (!ts.orig_base_json.empty()) {
						w.op = "UPDATE";
						w.row_json = ts.orig_base_json;
					} else {
						w.op = "DELETE";
						w.row_json = "";
					}
				}
				planned_writes.push_back(std::move(w));
			};

			auto format_state = [](const EffectiveDeltaState &s) -> string {
				if (s.kind == EffectiveDeltaKind::DELETED) {
					return "<DELETED>";
				}
				if (s.kind == EffectiveDeltaKind::ROW) {
					return s.row_json;
				}
				return !s.orig_base_json.empty() ? s.orig_base_json : "<PG_BASE>";
			};

			for (auto &pk : all_keys) {
				auto bs = GetEffectiveDelta(base_delta, pk);
				auto os = GetEffectiveDelta(ours_delta, pk);
				auto ts = GetEffectiveDelta(theirs_delta, pk);

				bool ours_changed = !os.SameValue(bs);
				bool theirs_changed = !ts.SameValue(bs);
				if (!theirs_changed) {
					continue;
				}
				if (!ours_changed) {
					queue_take_theirs(pk, ts);
					continue;
				}
				if (os.SameValue(ts)) {
					continue;
				}

				BranchMergeConflict c;
				c.table_name = tname;
				c.pk_key = pk;
				c.base_row = format_state(bs);
				c.ours_row = format_state(os);
				c.theirs_row = format_state(ts);

				if (strategy == "abort") {
					c.resolution = "UNRESOLVED";
					conflicts.push_back(std::move(c));
				} else if (strategy == "ours") {
					c.resolution = "OURS";
					conflicts.push_back(std::move(c));
				} else {
					c.resolution = "THEIRS";
					conflicts.push_back(std::move(c));
					queue_take_theirs(pk, ts);
				}
			}
			continue;
		}

		// Native or frozen DuckDB table 3-way PK merge.
		auto ours_snap = PopulateNativeSnapshotMeta(ours_tbl, "MERGE BRANCH");
		auto theirs_snap = PopulateNativeSnapshotMeta(theirs_tbl, "MERGE BRANCH");
		if (ours_snap.pk_cols != theirs_snap.pk_cols) {
			throw NotImplementedException("MERGE BRANCH does not support PRIMARY KEY changes on table \"%s\"", tname);
		}
		NativeTableSnapshot base_snap;
		if (base_tbl) {
			base_snap = PopulateNativeSnapshotMeta(*base_tbl, "MERGE BRANCH");
			if (base_snap.pk_cols != ours_snap.pk_cols) {
				throw NotImplementedException("MERGE BRANCH does not support PRIMARY KEY changes on table \"%s\"",
				                              tname);
			}
			for (auto &bcol : base_tbl->GetColumns().Physical()) {
				const auto &cname = bcol.Name().GetIdentifierName();
				auto oit_col = ours_snap.col_types.find(cname);
				auto tit_col = theirs_snap.col_types.find(cname);
				if (oit_col == ours_snap.col_types.end() || tit_col == theirs_snap.col_types.end()) {
					throw NotImplementedException("MERGE BRANCH does not support dropped column \"%s\" on table \"%s\"",
					                              cname, tname);
				}
				if (oit_col->second != bcol.Type() || tit_col->second != bcol.Type()) {
					throw NotImplementedException(
					    "MERGE BRANCH does not support altered column type on \"%s\" in table \"%s\"", cname, tname);
				}
			}
		}

		auto &ours_cols = ours_tbl.GetColumns();
		unordered_map<string, Value> added_in_ours_defaults;
		unordered_map<string, Value> added_in_theirs_defaults;
		unordered_set<string> pk_set(ours_snap.pk_cols.begin(), ours_snap.pk_cols.end());

		for (auto &ocol : ours_cols.Physical()) {
			const auto &cname = ocol.Name().GetIdentifierName();
			if (base_snap.col_types.find(cname) == base_snap.col_types.end()) {
				added_in_ours_defaults.emplace(cname, EvaluateAddedColumnDefault(ocol, "MERGE BRANCH"));
			}
		}
		for (auto &tcol : theirs_tbl.GetColumns().Physical()) {
			const auto &cname = tcol.Name().GetIdentifierName();
			auto oit_col = ours_snap.col_types.find(cname);
			if (oit_col != ours_snap.col_types.end() && oit_col->second != tcol.Type()) {
				throw NotImplementedException(
				    "MERGE BRANCH does not support altered column type on \"%s\" in table \"%s\"", cname, tname);
			}
			if (base_snap.col_types.find(cname) == base_snap.col_types.end()) {
				added_in_theirs_defaults.emplace(cname, EvaluateAddedColumnDefault(tcol, "MERGE BRANCH"));
			}
			if (oit_col == ours_snap.col_types.end()) {
				string ddl = StringUtil::Format(
				    "ALTER TABLE \"main\".%s ADD COLUMN %s %s%s;", SQLQuotedIdentifier::ToString(tname),
				    SQLQuotedIdentifier::ToString(cname), tcol.Type().ToString(), FormatLocalDuckDefaultSql(tcol));
				planned_ddl.push_back(std::move(ddl));
			}
		}

		bool has_non_null_added_default = false;
		for (const auto &kv : added_in_ours_defaults) {
			if (!kv.second.IsNull()) {
				has_non_null_added_default = true;
				break;
			}
		}
		for (const auto &kv : added_in_theirs_defaults) {
			if (!kv.second.IsNull()) {
				has_non_null_added_default = true;
				break;
			}
		}

		// Try O(|Delta_theirs| log N) Prolly Tree 3-way merge when all branches have compatible PK Prolly indexes.
		bool used_prolly_merge = false;
		if (!has_non_null_added_default && ArePkTypesCompatible(ours_tbl, theirs_tbl, ours_snap.pk_cols) &&
		    (!base_tbl || ArePkTypesCompatible(*base_tbl, ours_tbl, ours_snap.pk_cols))) {
			auto ours_entry = GraftProllyIndex::FindBranchProllyEntry(ours_tbl.GetStorage());
			auto theirs_entry = GraftProllyIndex::FindBranchProllyEntry(theirs_tbl.GetStorage());
			shared_ptr<IndexEntry> base_entry =
			    base_tbl ? GraftProllyIndex::FindBranchProllyEntry(base_tbl->GetStorage()) : nullptr;

			if (ours_entry && theirs_entry && (!base_tbl || base_entry)) {
				GraftProllyIndex::EffectiveSnapshot ours_eff;
				GraftProllyIndex::EffectiveSnapshot theirs_eff;
				GraftProllyIndex::EffectiveSnapshot base_eff;
				bool modes_ok = true;
				{
					auto rh = ours_entry->GetReadHandle<GraftProllyIndex>();
					if (rh->GetMode() != ProllyMode::PK || rh->GetColumnIds().size() != ours_snap.pk_cols.size()) {
						modes_ok = false;
					} else {
						ours_eff = rh->GetEffectiveSnapshot();
					}
				}
				if (modes_ok) {
					auto rh = theirs_entry->GetReadHandle<GraftProllyIndex>();
					if (rh->GetMode() != ProllyMode::PK || rh->GetColumnIds().size() != theirs_snap.pk_cols.size()) {
						modes_ok = false;
					} else {
						theirs_eff = rh->GetEffectiveSnapshot();
					}
				}
				if (modes_ok && base_entry) {
					auto rh = base_entry->GetReadHandle<GraftProllyIndex>();
					if (rh->GetMode() != ProllyMode::PK || rh->GetColumnIds().size() != base_snap.pk_cols.size()) {
						modes_ok = false;
					} else {
						base_eff = rh->GetEffectiveSnapshot();
					}
				}

				if (modes_ok) {
					InMemoryProllyNodeStore empty_store;
					ProllyRootInfo empty_root;
					empty_root.mode = ProllyMode::PK;
					const IProllyNodeStore &b_store = base_entry ? *base_eff.store : empty_store;
					const ProllyRootInfo &b_root = base_entry ? base_eff.root : empty_root;

					auto diff_theirs = ProllyTree::Diff(b_store, b_root, *theirs_eff.store, theirs_eff.root);
					if (!diff_theirs.empty()) {
						vector<row_t> base_rids;
						vector<row_t> theirs_rids;
						vector<row_t> ours_rids;
						for (const auto &item : diff_theirs) {
							if (item.kind == ProllyDiffKind::DELETED || item.kind == ProllyDiffKind::MODIFIED) {
								base_rids.push_back(item.from_row_id);
							}
							if (item.kind == ProllyDiffKind::ADDED || item.kind == ProllyDiffKind::MODIFIED) {
								theirs_rids.push_back(item.to_row_id);
							}
							ProllyLeafEntry ours_leaf;
							if (ProllyTree::Lookup(*ours_eff.store, ours_eff.root, item.key, ours_leaf)) {
								ours_rids.push_back(ours_leaf.row_id);
							}
						}
						if (base_tbl && !base_rids.empty()) {
							auto fetched =
							    FetchNativeRowsById(*base_cat, nullptr, *base_tbl, base_snap.pk_cols, base_rids);
							for (auto &kv : fetched) {
								string pk = kv.second.pk_key;
								base_snap.rows[pk] = std::move(kv.second);
							}
						}
						if (!theirs_rids.empty()) {
							auto fetched =
							    FetchNativeRowsById(*theirs_cat, nullptr, theirs_tbl, theirs_snap.pk_cols, theirs_rids);
							for (auto &kv : fetched) {
								string pk = kv.second.pk_key;
								theirs_snap.rows[pk] = std::move(kv.second);
							}
						}
						if (!ours_rids.empty()) {
							auto fetched =
							    FetchNativeRowsById(*ours_cat, nullptr, ours_tbl, ours_snap.pk_cols, ours_rids);
							for (auto &kv : fetched) {
								string pk = kv.second.pk_key;
								ours_snap.rows[pk] = std::move(kv.second);
							}
						}
					}
					used_prolly_merge = true;
				}
			}
		}

		if (!used_prolly_merge) {
			ours_snap = ScanNativeTableAsRowMap(*ours_cat, nullptr, ours_tbl, "MERGE BRANCH");
			theirs_snap = ScanNativeTableAsRowMap(*theirs_cat, nullptr, theirs_tbl, "MERGE BRANCH");
			if (base_tbl) {
				base_snap = ScanNativeTableAsRowMap(*base_cat, nullptr, *base_tbl, "MERGE BRANCH");
			}
		}

		vector<string> effective_non_pk_cols;
		unordered_set<string> seen_effective;
		for (auto &cname : ours_snap.col_names) {
			if (!pk_set.count(cname) && seen_effective.insert(cname).second) {
				effective_non_pk_cols.push_back(cname);
			}
		}
		for (auto &cname : theirs_snap.col_names) {
			if (!pk_set.count(cname) && seen_effective.insert(cname).second) {
				effective_non_pk_cols.push_back(cname);
			}
		}

		std::set<string> all_pks;
		for (auto &kv : base_snap.rows) {
			all_pks.insert(kv.first);
		}
		for (auto &kv : ours_snap.rows) {
			all_pks.insert(kv.first);
		}
		for (auto &kv : theirs_snap.rows) {
			all_pks.insert(kv.first);
		}

		string q_table = StringUtil::Format("\"main\".%s", SQLQuotedIdentifier::ToString(tname));

		auto queue_native_insert = [&](const NativeTableRow &row) {
			PlannedNativeWrite w;
			w.table_name = tname;
			vector<string> col_list;
			vector<string> ph_list;
			for (auto &cname : theirs_snap.col_names) {
				col_list.push_back(SQLQuotedIdentifier::ToString(cname));
				w.params.push_back(row.col_values.at(cname));
				ph_list.push_back(StringUtil::Format("$%llu", static_cast<unsigned long long>(w.params.size())));
			}
			w.sql = StringUtil::Format("INSERT INTO %s (%s) VALUES (%s);", q_table, StringUtil::Join(col_list, ", "),
			                           StringUtil::Join(ph_list, ", "));
			planned_native_writes.push_back(std::move(w));
		};

		auto queue_native_delete = [&](const NativeTableRow &row) {
			PlannedNativeWrite w;
			w.table_name = tname;
			string where_sql = BuildNativePkParamWhere(ours_snap.pk_cols, row.col_values, w.params);
			w.sql = StringUtil::Format("DELETE FROM %s WHERE %s;", q_table, where_sql);
			planned_native_writes.push_back(std::move(w));
		};

		auto queue_native_update = [&](const NativeTableRow &target_row, const vector<string> &cols_to_set) {
			if (cols_to_set.empty()) {
				return;
			}
			PlannedNativeWrite w;
			w.table_name = tname;
			vector<string> set_parts;
			for (auto &cname : cols_to_set) {
				auto vit = target_row.col_values.find(cname);
				if (vit == target_row.col_values.end()) {
					continue;
				}
				w.params.push_back(vit->second);
				set_parts.push_back(StringUtil::Format("%s = $%llu", SQLQuotedIdentifier::ToString(cname),
				                                       static_cast<unsigned long long>(w.params.size())));
			}
			if (set_parts.empty()) {
				return;
			}
			string where_sql = BuildNativePkParamWhere(ours_snap.pk_cols, target_row.col_values, w.params);
			w.sql =
			    StringUtil::Format("UPDATE %s SET %s WHERE %s;", q_table, StringUtil::Join(set_parts, ", "), where_sql);
			planned_native_writes.push_back(std::move(w));
		};

		auto row_changed_from_base = [&](const NativeTableRow &row, const NativeTableRow &base_row,
		                                 const unordered_map<string, Value> &added_defaults) -> bool {
			for (auto &cname : base_snap.col_names) {
				if (!Value::NotDistinctFrom(row.col_values.at(cname), base_row.col_values.at(cname))) {
					return true;
				}
			}
			for (auto &kv : added_defaults) {
				auto vit = row.col_values.find(kv.first);
				if (vit != row.col_values.end() && !Value::NotDistinctFrom(vit->second, kv.second)) {
					return true;
				}
			}
			return false;
		};

		for (auto &pk : all_pks) {
			auto bit_r = base_snap.rows.find(pk);
			auto oit_r = ours_snap.rows.find(pk);
			auto tit_r = theirs_snap.rows.find(pk);
			const NativeTableRow *b_row = bit_r != base_snap.rows.end() ? &bit_r->second : nullptr;
			const NativeTableRow *o_row = oit_r != ours_snap.rows.end() ? &oit_r->second : nullptr;
			const NativeTableRow *t_row = tit_r != theirs_snap.rows.end() ? &tit_r->second : nullptr;

			if (!b_row) {
				if (!t_row) {
					continue;
				}
				if (!o_row) {
					queue_native_insert(*t_row);
					continue;
				}
				// Both branches inserted the same PK since LCA.
				bool differs = false;
				vector<string> cols_to_set;
				for (auto &cname : effective_non_pk_cols) {
					auto ov_it = o_row->col_values.find(cname);
					auto tv_it = t_row->col_values.find(cname);
					if (ov_it != o_row->col_values.end() && tv_it != t_row->col_values.end()) {
						if (!Value::NotDistinctFrom(ov_it->second, tv_it->second)) {
							differs = true;
							cols_to_set.push_back(cname);
						}
					} else if (tv_it != t_row->col_values.end()) {
						auto def_it = added_in_theirs_defaults.find(cname);
						Value def_v = def_it != added_in_theirs_defaults.end() ? def_it->second : Value();
						if (!Value::NotDistinctFrom(tv_it->second, def_v)) {
							cols_to_set.push_back(cname);
						}
					}
				}
				if (!differs) {
					queue_native_update(*t_row, cols_to_set);
					continue;
				}
				BranchMergeConflict c;
				c.table_name = tname;
				c.pk_key = pk;
				c.base_row = "<MISSING>";
				c.ours_row = o_row->row_json;
				c.theirs_row = t_row->row_json;
				if (strategy == "abort") {
					c.resolution = "UNRESOLVED";
					conflicts.push_back(std::move(c));
				} else if (strategy == "ours") {
					c.resolution = "OURS";
					conflicts.push_back(std::move(c));
				} else {
					c.resolution = "THEIRS";
					conflicts.push_back(std::move(c));
					queue_native_update(*t_row, cols_to_set);
				}
				continue;
			}

			// Row existed at LCA.
			if (!o_row && !t_row) {
				continue;
			}
			if (!o_row && t_row) {
				if (!row_changed_from_base(*t_row, *b_row, added_in_theirs_defaults)) {
					continue;
				}
				BranchMergeConflict c;
				c.table_name = tname;
				c.pk_key = pk;
				c.base_row = b_row->row_json;
				c.ours_row = "<DELETED>";
				c.theirs_row = t_row->row_json;
				if (strategy == "abort") {
					c.resolution = "UNRESOLVED";
					conflicts.push_back(std::move(c));
				} else if (strategy == "ours") {
					c.resolution = "OURS";
					conflicts.push_back(std::move(c));
				} else {
					c.resolution = "THEIRS";
					conflicts.push_back(std::move(c));
					queue_native_insert(*t_row);
				}
				continue;
			}
			if (o_row && !t_row) {
				if (!row_changed_from_base(*o_row, *b_row, added_in_ours_defaults)) {
					queue_native_delete(*o_row);
					continue;
				}
				BranchMergeConflict c;
				c.table_name = tname;
				c.pk_key = pk;
				c.base_row = b_row->row_json;
				c.ours_row = o_row->row_json;
				c.theirs_row = "<DELETED>";
				if (strategy == "abort") {
					c.resolution = "UNRESOLVED";
					conflicts.push_back(std::move(c));
				} else if (strategy == "ours") {
					c.resolution = "OURS";
					conflicts.push_back(std::move(c));
				} else {
					c.resolution = "THEIRS";
					conflicts.push_back(std::move(c));
					queue_native_delete(*o_row);
				}
				continue;
			}

			// Row present in base, ours, and theirs: column-wise 3-way merge.
			bool has_conflict = false;
			vector<string> non_conflict_theirs_cols;
			vector<string> all_theirs_changed_cols;
			for (auto &cname : effective_non_pk_cols) {
				auto bv_it = b_row->col_values.find(cname);
				auto ov_it = o_row->col_values.find(cname);
				auto tv_it = t_row->col_values.find(cname);
				if (bv_it != b_row->col_values.end()) {
					bool ours_c = !Value::NotDistinctFrom(ov_it->second, bv_it->second);
					bool theirs_c = !Value::NotDistinctFrom(tv_it->second, bv_it->second);
					if (!theirs_c) {
						continue;
					}
					all_theirs_changed_cols.push_back(cname);
					if (!ours_c) {
						non_conflict_theirs_cols.push_back(cname);
					} else if (!Value::NotDistinctFrom(ov_it->second, tv_it->second)) {
						has_conflict = true;
					}
				} else if (ov_it != o_row->col_values.end() && tv_it != t_row->col_values.end()) {
					// Both branches added the same column name independently.
					auto odef = added_in_ours_defaults.find(cname);
					Value base_def = odef != added_in_ours_defaults.end() ? odef->second : Value();
					bool ours_c = !Value::NotDistinctFrom(ov_it->second, base_def);
					bool theirs_c = !Value::NotDistinctFrom(tv_it->second, base_def);
					if (!theirs_c) {
						continue;
					}
					all_theirs_changed_cols.push_back(cname);
					if (!ours_c) {
						non_conflict_theirs_cols.push_back(cname);
					} else if (!Value::NotDistinctFrom(ov_it->second, tv_it->second)) {
						has_conflict = true;
					}
				} else if (tv_it != t_row->col_values.end()) {
					// Column added only in theirs: after ADD COLUMN, ours has default value.
					auto tdef = added_in_theirs_defaults.find(cname);
					Value base_def = tdef != added_in_theirs_defaults.end() ? tdef->second : Value();
					if (!Value::NotDistinctFrom(tv_it->second, base_def)) {
						all_theirs_changed_cols.push_back(cname);
						non_conflict_theirs_cols.push_back(cname);
					}
				}
			}

			if (!has_conflict) {
				queue_native_update(*t_row, non_conflict_theirs_cols);
				continue;
			}

			BranchMergeConflict c;
			c.table_name = tname;
			c.pk_key = pk;
			c.base_row = b_row->row_json;
			c.ours_row = o_row->row_json;
			c.theirs_row = t_row->row_json;
			if (strategy == "abort") {
				c.resolution = "UNRESOLVED";
				conflicts.push_back(std::move(c));
			} else if (strategy == "ours") {
				c.resolution = "OURS";
				conflicts.push_back(std::move(c));
			} else {
				c.resolution = "THEIRS";
				conflicts.push_back(std::move(c));
				queue_native_update(*t_row, all_theirs_changed_cols);
			}
		}
	}

	GraftContextDiagnosticsState::Get(context).last_merge_conflicts = conflicts;

	result.conflict_count = conflicts.size();
	if (strategy == "abort" && !conflicts.empty()) {
		result.merge_commit_id = ours_commit_id;
		result.applied_changes = 0;
		result.status = "CONFLICT";
		return result;
	}

	// Apply planned DDL, native DML, and delta records atomically inside a single transaction.
	if (!planned_ddl.empty() || !planned_writes.empty() || !planned_native_writes.empty()) {
		Connection merge_conn(Connection::CreateInternal(db.GetDatabase()));
		auto q_use = merge_conn.Query("USE " + SQLQuotedIdentifier::ToString(db.GetName().GetIdentifierName()) + ";");
		if (q_use->HasError()) {
			throw InternalException("Merge failed to select database \"%s\": %s", db.GetName().GetIdentifierName(),
			                        q_use->GetError());
		}
		merge_conn.BeginTransaction();
		try {
			for (auto &ddl : planned_ddl) {
				auto res = merge_conn.Query(ddl);
				if (res->HasError()) {
					throw InternalException("Merge failed executing DDL (%s): %s", ddl, res->GetError());
				}
			}
			for (auto &nw : planned_native_writes) {
				auto prep = merge_conn.Prepare(nw.sql);
				if (prep->HasError()) {
					throw InternalException("Merge failed preparing DML (%s): %s", nw.sql, prep->GetError());
				}
				auto res = prep->Execute(nw.params);
				if (res->HasError()) {
					throw InternalException("Merge failed executing DML (%s): %s", nw.sql, res->GetError());
				}
			}
			if (!planned_writes.empty()) {
				auto &live_cat = db.GetCatalog().Cast<DuckCatalog>();
				MetaTransaction::Get(*merge_conn.context).ModifyDatabase(db, DatabaseModificationType::INSERT_DATA);
				auto tx = live_cat.GetCatalogTransaction(*merge_conn.context);
				auto main_schema =
				    live_cat.GetSchema(tx, Identifier::DefaultSchema(), OnEntryNotFound::THROW_EXCEPTION);

				unordered_map<string, int64_t> next_seq_by_table;
				for (auto &w : planned_writes) {
					EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, Identifier(w.table_name));
					auto entry = main_schema->LookupEntry(tx, lookup);
					if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
						continue;
					}
					auto &tbl = entry->Cast<DuckTableEntry>();
					auto seq_it = next_seq_by_table.find(w.table_name);
					if (seq_it == next_seq_by_table.end()) {
						auto dm = PgOverlayHelpers::ReadDeltaMap(live_cat, merge_conn.context.get(), w.table_name);
						next_seq_by_table[w.table_name] = dm.max_seq + 1;
						seq_it = next_seq_by_table.find(w.table_name);
					}
					PgOverlayHelpers::AppendDeltaRecord(*merge_conn.context, tbl, seq_it->second++, w.pk_key, w.op,
					                                    w.base_hash, w.row_json, w.base_json);
				}
			}
			merge_conn.Commit();
		} catch (...) {
			if (merge_conn.context->transaction.HasActiveTransaction()) {
				merge_conn.Rollback();
			}
			throw;
		}
	}

	// Commit the outer auto-commit tx so merge_conn's UpdateInfo cleanup drains before CommitMerge checkpoints.
	if (context.transaction.HasActiveTransaction() && context.transaction.IsAutoCommit()) {
		auto active_q = context.transaction.GetActiveQuery();
		context.transaction.ResetActiveQuery();
		context.transaction.Commit();
		context.transaction.BeginTransaction();
		context.transaction.SetReadOnly();
		context.transaction.SetActiveQuery(active_q);
	}

	auto merge_msg =
	    StringUtil::Format("Merge branch '%s' into '%s' (strategy=%s)", source_branch, target_branch, strategy);
	auto merge_commit = bm.CommitMerge(context, merge_msg, theirs_commit_id, "merge");

	result.merge_commit_id = merge_commit.commit_id;
	result.applied_changes = planned_ddl.size() + planned_writes.size() + planned_native_writes.size();
	result.status = "MERGED";
	return result;
}

vector<BranchMergeConflict> BranchDiffMergeManager::GetLastMergeConflicts(ClientContext &context) {
	return GraftContextDiagnosticsState::Get(context).last_merge_conflicts;
}

//===--------------------------------------------------------------------===//
// EXPORT PATCH FROM <from_ref> TO <to_ref> [TABLE '<tbl>']
//===--------------------------------------------------------------------===//
vector<BranchPatchStatement> BranchDiffMergeManager::ExportPatch(ClientContext &context, const string &from_ref,
                                                                 const string &to_ref, const string &table_filter) {
	auto &storage = GetBranchStorage(context);
	auto from_cat = ResolveCatalogForRef(context, storage, from_ref);
	auto to_cat = ResolveCatalogForRef(context, storage, to_ref);

	auto from_tables = ListMainTables(*from_cat.catalog, from_cat.scan_context);
	auto to_tables = ListMainTables(*to_cat.catalog, to_cat.scan_context);

	ValidateNoUnsupportedSchemas(*from_cat.catalog, from_cat.scan_context, "EXPORT PATCH");
	ValidateNoUnsupportedSchemas(*to_cat.catalog, to_cat.scan_context, "EXPORT PATCH");

	vector<BranchPatchStatement> ddl_stmts;
	vector<BranchPatchStatement> dml_stmts;
	bool has_engine = false;
	UpstreamEngineType patch_engine = UpstreamEngineType::POSTGRES;

	std::set<string> all_names;
	for (auto &kv : from_tables) {
		all_names.insert(kv.first);
	}
	for (auto &kv : to_tables) {
		all_names.insert(kv.first);
	}

	for (auto &tname : all_names) {
		if (!table_filter.empty() && !StringUtil::CIEquals(tname, table_filter)) {
			continue;
		}
		auto fit = from_tables.find(tname);
		auto tit = to_tables.find(tname);
		if (fit == from_tables.end() || tit == to_tables.end()) {
			throw NotImplementedException(
			    "EXPORT PATCH does not yet support tables added or dropped across refs (table \"%s\")", tname);
		}
		auto &from_tbl = *fit->second;
		auto &to_tbl = *tit->second;
		bool from_live = PgOverlayHelpers::IsLivePgOverlay(from_tbl);
		bool to_live = PgOverlayHelpers::IsLivePgOverlay(to_tbl);
		if (from_live != to_live) {
			throw NotImplementedException(
			    "EXPORT PATCH cannot export across overlay/frozen/native state changes for table \"%s\"", tname);
		}

		for (auto &fcol : from_tbl.GetColumns().Physical()) {
			const auto &fname = fcol.Name().GetIdentifierName();
			if (!to_tbl.GetColumns().ColumnExists(Identifier(fname))) {
				throw NotImplementedException("EXPORT PATCH does not support dropped column \"%s\" on table \"%s\"",
				                              fname, tname);
			}
			if (to_tbl.GetColumns().GetColumn(Identifier(fname)).Type() != fcol.Type()) {
				throw NotImplementedException(
				    "EXPORT PATCH does not support altered column type on \"%s\" in table \"%s\"", fname, tname);
			}
		}

		if (!to_live) {
			bool is_overlay_meta = PgOverlayHelpers::IsPgOverlayTable(to_tbl);
			PgOverlayTableConfig cfg;
			if (is_overlay_meta) {
				cfg = PgOverlayHelpers::ParseConfig(to_tbl);
			} else {
				cfg.engine = UpstreamEngineType::POSTGRES;
				cfg.pg_table = tname;
			}
			const auto &dialect = UpstreamFactory::GetDialect(cfg.engine);
			string qualified_tbl = !cfg.pg_schema.empty() ? dialect.QualifyTable(cfg.pg_schema, cfg.pg_table)
			                                              : dialect.QuoteIdent(cfg.pg_table);

			auto from_snap = PopulateNativeSnapshotMeta(from_tbl, "EXPORT PATCH");
			auto to_snap = PopulateNativeSnapshotMeta(to_tbl, "EXPORT PATCH");
			if (from_snap.pk_cols != to_snap.pk_cols) {
				throw NotImplementedException("EXPORT PATCH does not support PRIMARY KEY changes on table \"%s\"",
				                              tname);
			}

			vector<BranchPatchStatement> table_ddls;
			vector<BranchPatchStatement> table_dmls;

			unordered_set<string> from_col_set(from_snap.col_names.begin(), from_snap.col_names.end());
			unordered_map<string, Value> added_defaults;
			bool has_non_null_added_default = false;
			for (auto &tcol : to_tbl.GetColumns().Physical()) {
				const auto &cname = tcol.Name().GetIdentifierName();
				if (!from_col_set.count(cname)) {
					auto def_val = EvaluateAddedColumnDefault(tcol, "EXPORT PATCH");
					if (!def_val.IsNull()) {
						has_non_null_added_default = true;
					}
					added_defaults.emplace(cname, std::move(def_val));
					BranchPatchStatement stmt;
					stmt.table_name = tname;
					stmt.stmt_type = "DDL";
					stmt.sql = dialect.BuildAddColumnDdl(cfg.pg_schema, cfg.pg_table, tcol, true) + ";";
					table_ddls.push_back(std::move(stmt));
				}
			}

			bool in_explicit_tx =
			    (from_cat.is_active_live && from_cat.scan_context &&
			     !from_cat.scan_context->transaction.IsAutoCommit()) ||
			    (to_cat.is_active_live && to_cat.scan_context && !to_cat.scan_context->transaction.IsAutoCommit());
			bool used_prolly_export = false;
			if (!in_explicit_tx && !has_non_null_added_default &&
			    ArePkTypesCompatible(from_tbl, to_tbl, from_snap.pk_cols)) {
				auto from_entry = GraftProllyIndex::FindBranchProllyEntry(from_tbl.GetStorage());
				auto to_entry = GraftProllyIndex::FindBranchProllyEntry(to_tbl.GetStorage());
				if (from_entry && to_entry) {
					if (from_entry.get() == to_entry.get()) {
						used_prolly_export = true;
					} else {
						if (from_cat.is_active_live) {
							auto wh = from_entry->GetWriteHandle<GraftProllyIndex>();
							wh->SyncPendingRows(from_tbl, from_cat.scan_context);
						}
						if (to_cat.is_active_live) {
							auto wh = to_entry->GetWriteHandle<GraftProllyIndex>();
							wh->SyncPendingRows(to_tbl, to_cat.scan_context);
						}
						GraftProllyIndex::EffectiveSnapshot from_eff;
						GraftProllyIndex::EffectiveSnapshot to_eff;
						bool modes_ok = true;
						{
							auto rh = from_entry->GetReadHandle<GraftProllyIndex>();
							if (rh->GetMode() != ProllyMode::PK ||
							    rh->GetColumnIds().size() != from_snap.pk_cols.size()) {
								modes_ok = false;
							} else {
								from_eff = rh->GetEffectiveSnapshot();
							}
						}
						if (modes_ok) {
							auto rh = to_entry->GetReadHandle<GraftProllyIndex>();
							if (rh->GetMode() != ProllyMode::PK ||
							    rh->GetColumnIds().size() != to_snap.pk_cols.size()) {
								modes_ok = false;
							} else {
								to_eff = rh->GetEffectiveSnapshot();
							}
						}
						if (modes_ok) {
							auto prolly_diffs =
							    ProllyTree::Diff(*from_eff.store, from_eff.root, *to_eff.store, to_eff.root);
							if (!prolly_diffs.empty()) {
								vector<row_t> from_rids;
								vector<row_t> to_rids;
								for (const auto &item : prolly_diffs) {
									if (item.kind == ProllyDiffKind::DELETED || item.kind == ProllyDiffKind::MODIFIED) {
										from_rids.push_back(item.from_row_id);
									}
									if (item.kind == ProllyDiffKind::ADDED || item.kind == ProllyDiffKind::MODIFIED) {
										to_rids.push_back(item.to_row_id);
									}
								}
								auto fetched_from = FetchNativeRowsById(*from_cat.catalog, from_cat.scan_context,
								                                        from_tbl, from_snap.pk_cols, from_rids);
								auto fetched_to = FetchNativeRowsById(*to_cat.catalog, to_cat.scan_context, to_tbl,
								                                      to_snap.pk_cols, to_rids);
								for (const auto &item : prolly_diffs) {
									if (item.kind == ProllyDiffKind::DELETED || item.kind == ProllyDiffKind::MODIFIED) {
										auto fit = fetched_from.find(item.from_row_id);
										if (fit != fetched_from.end()) {
											string pk = fit->second.pk_key;
											if (from_snap.rows.find(pk) == from_snap.rows.end()) {
												from_snap.row_order.push_back(pk);
											}
											from_snap.rows[pk] = std::move(fit->second);
										}
									}
									if (item.kind == ProllyDiffKind::ADDED || item.kind == ProllyDiffKind::MODIFIED) {
										auto tit = fetched_to.find(item.to_row_id);
										if (tit != fetched_to.end()) {
											string pk = tit->second.pk_key;
											if (to_snap.rows.find(pk) == to_snap.rows.end()) {
												to_snap.row_order.push_back(pk);
											}
											to_snap.rows[pk] = std::move(tit->second);
										}
									}
								}
							}
							used_prolly_export = true;
						}
					}
				}
			}

			if (!used_prolly_export) {
				from_snap = ScanNativeTableAsRowMap(*from_cat.catalog, from_cat.scan_context, from_tbl, "EXPORT PATCH");
				to_snap = ScanNativeTableAsRowMap(*to_cat.catalog, to_cat.scan_context, to_tbl, "EXPORT PATCH");
			}

			unordered_set<string> pk_set(to_snap.pk_cols.begin(), to_snap.pk_cols.end());
			for (auto &pk : from_snap.row_order) {
				if (to_snap.rows.find(pk) == to_snap.rows.end()) {
					auto &frow = from_snap.rows.at(pk);
					string where_sql =
					    BuildOccWhereClause(dialect, to_snap.pk_cols, from_snap.col_names, frow.col_values);
					BranchPatchStatement stmt;
					stmt.table_name = tname;
					stmt.stmt_type = "DELETE";
					stmt.sql = StringUtil::Format("DELETE FROM %s WHERE %s;", qualified_tbl, where_sql);
					table_dmls.push_back(std::move(stmt));
				}
			}
			for (auto &pk : to_snap.row_order) {
				auto &trow = to_snap.rows.at(pk);
				auto fit_r = from_snap.rows.find(pk);
				if (fit_r == from_snap.rows.end()) {
					vector<string> cols_sql;
					vector<string> vals_sql;
					for (auto &cname : to_snap.col_names) {
						cols_sql.push_back(dialect.QuoteIdent(cname));
						vals_sql.push_back(dialect.FormatLiteral(trow.col_values.at(cname)));
					}
					BranchPatchStatement stmt;
					stmt.table_name = tname;
					stmt.stmt_type = "INSERT";
					stmt.sql = StringUtil::Format("INSERT INTO %s (%s) VALUES (%s);", qualified_tbl,
					                              StringUtil::Join(cols_sql, ", "), StringUtil::Join(vals_sql, ", "));
					table_dmls.push_back(std::move(stmt));
					continue;
				}
				auto &frow = fit_r->second;
				vector<string> set_parts;
				for (auto &cname : to_snap.col_names) {
					if (pk_set.count(cname)) {
						continue;
					}
					const Value &tv = trow.col_values.at(cname);
					auto fv_it = frow.col_values.find(cname);
					Value base_v = fv_it != frow.col_values.end() ? fv_it->second : added_defaults.at(cname);
					if (!Value::NotDistinctFrom(tv, base_v)) {
						set_parts.push_back(dialect.QuoteIdent(cname) + " = " + dialect.FormatLiteral(tv));
					}
				}
				if (!set_parts.empty()) {
					string where_sql =
					    BuildOccWhereClause(dialect, to_snap.pk_cols, from_snap.col_names, frow.col_values);
					BranchPatchStatement stmt;
					stmt.table_name = tname;
					stmt.stmt_type = "UPDATE";
					stmt.sql = StringUtil::Format("UPDATE %s SET %s WHERE %s;", qualified_tbl,
					                              StringUtil::Join(set_parts, ", "), where_sql);
					table_dmls.push_back(std::move(stmt));
				}
			}

			if (table_ddls.empty() && table_dmls.empty()) {
				continue;
			}
			if (!has_engine) {
				has_engine = true;
				patch_engine = cfg.engine;
			} else if (patch_engine != cfg.engine) {
				throw InvalidInputException(
				    "Cannot EXPORT PATCH across multiple upstream engines (%s and %s) in a single script; specify a "
				    "TABLE filter",
				    UpstreamFactory::GetDialect(patch_engine).EngineName(), dialect.EngineName());
			}
			for (auto &s : table_ddls) {
				ddl_stmts.push_back(std::move(s));
			}
			for (auto &s : table_dmls) {
				dml_stmts.push_back(std::move(s));
			}
			continue;
		}

		auto cfg = PgOverlayHelpers::ParseConfig(to_tbl);
		const auto &dialect = UpstreamFactory::GetDialect(cfg.engine);
		string qualified_tbl = dialect.QualifyTable(cfg.pg_schema, cfg.pg_table);

		vector<BranchPatchStatement> table_ddls;
		vector<BranchPatchStatement> table_dmls;

		// 1. Schema evolution DDL for columns added beyond the mounted upstream columns.
		unordered_set<string> pg_col_set(cfg.pg_columns.begin(), cfg.pg_columns.end());
		unordered_set<string> from_col_set;
		for (auto &fc : from_tbl.GetColumns().Physical()) {
			from_col_set.insert(fc.Name().GetIdentifierName());
		}
		vector<string> active_col_names;
		for (auto &col : to_tbl.GetColumns().Physical()) {
			const auto &cname = col.Name().GetIdentifierName();
			active_col_names.push_back(cname);
			if (!pg_col_set.count(cname) && !from_col_set.count(cname)) {
				BranchPatchStatement stmt;
				stmt.table_name = tname;
				stmt.stmt_type = "DDL";
				stmt.sql = dialect.BuildAddColumnDdl(cfg.pg_schema, cfg.pg_table, col, true) + ";";
				table_ddls.push_back(std::move(stmt));
			}
		}

		// 2. Row-level DML with OCC WHERE guards.
		PgOverlayDeltaMap from_delta = PgOverlayHelpers::ReadDeltaMap(*from_cat.catalog, from_cat.scan_context, tname);
		PgOverlayDeltaMap to_delta = PgOverlayHelpers::ReadDeltaMap(*to_cat.catalog, to_cat.scan_context, tname);

		auto &columns = to_tbl.GetColumns();
		unordered_set<string> pk_set(cfg.pk_columns.begin(), cfg.pk_columns.end());

		for (auto &pk : to_delta.insertion_order) {
			auto fs = GetEffectiveDelta(from_delta, pk);
			auto ts = GetEffectiveDelta(to_delta, pk);
			if (fs.SameValue(ts) || ts.kind == EffectiveDeltaKind::UNCHANGED) {
				continue;
			}
			if (ts.kind == EffectiveDeltaKind::DELETED) {
				if (ts.orig_base_hash.empty()) {
					continue;
				}
				auto base_vals = PgOverlayHelpers::DeserializeRowJson(ts.orig_base_json, columns);
				string where_sql = BuildOccWhereClause(dialect, cfg.pk_columns, cfg.pg_columns, base_vals);
				BranchPatchStatement stmt;
				stmt.table_name = tname;
				stmt.stmt_type = "DELETE";
				stmt.sql = StringUtil::Format("DELETE FROM %s WHERE %s;", qualified_tbl, where_sql);
				table_dmls.push_back(std::move(stmt));
			} else if (ts.orig_base_hash.empty()) {
				// Pure local INSERT.
				auto row_vals = PgOverlayHelpers::DeserializeRowJson(ts.row_json, columns);
				vector<string> cols_sql;
				vector<string> vals_sql;
				for (auto &cname : active_col_names) {
					auto vit = row_vals.find(cname);
					if (vit == row_vals.end()) {
						continue;
					}
					cols_sql.push_back(dialect.QuoteIdent(cname));
					vals_sql.push_back(dialect.FormatLiteral(vit->second));
				}
				BranchPatchStatement stmt;
				stmt.table_name = tname;
				stmt.stmt_type = "INSERT";
				stmt.sql = StringUtil::Format("INSERT INTO %s (%s) VALUES (%s);", qualified_tbl,
				                              StringUtil::Join(cols_sql, ", "), StringUtil::Join(vals_sql, ", "));
				table_dmls.push_back(std::move(stmt));
			} else {
				// UPDATE of an existing upstream row with full OCC WHERE guard.
				auto new_vals = PgOverlayHelpers::DeserializeRowJson(ts.row_json, columns);
				auto base_vals = ts.orig_base_json.empty()
				                     ? new_vals
				                     : PgOverlayHelpers::DeserializeRowJson(ts.orig_base_json, columns);
				vector<string> set_parts;
				for (auto &cname : active_col_names) {
					if (pk_set.count(cname)) {
						continue;
					}
					auto vit = new_vals.find(cname);
					if (vit == new_vals.end()) {
						continue;
					}
					set_parts.push_back(dialect.QuoteIdent(cname) + " = " + dialect.FormatLiteral(vit->second));
				}
				if (set_parts.empty()) {
					continue;
				}
				string where_sql = BuildOccWhereClause(dialect, cfg.pk_columns, cfg.pg_columns, base_vals);
				BranchPatchStatement stmt;
				stmt.table_name = tname;
				stmt.stmt_type = "UPDATE";
				stmt.sql = StringUtil::Format("UPDATE %s SET %s WHERE %s;", qualified_tbl,
				                              StringUtil::Join(set_parts, ", "), where_sql);
				table_dmls.push_back(std::move(stmt));
			}
		}

		if (table_ddls.empty() && table_dmls.empty()) {
			continue;
		}
		if (!has_engine) {
			has_engine = true;
			patch_engine = cfg.engine;
		} else if (patch_engine != cfg.engine) {
			throw InvalidInputException(
			    "Cannot EXPORT PATCH across multiple upstream engines (%s and %s) in a single script; specify a TABLE "
			    "filter",
			    UpstreamFactory::GetDialect(patch_engine).EngineName(), dialect.EngineName());
		}
		for (auto &s : table_ddls) {
			ddl_stmts.push_back(std::move(s));
		}
		for (auto &s : table_dmls) {
			dml_stmts.push_back(std::move(s));
		}
	}

	vector<BranchPatchStatement> out;
	if (!has_engine || (ddl_stmts.empty() && dml_stmts.empty())) {
		return out;
	}
	const auto &patch_dialect = UpstreamFactory::GetDialect(patch_engine);
	idx_t seq = 1;
	if (patch_engine == UpstreamEngineType::ICEBERG || patch_engine == UpstreamEngineType::PARQUET) {
		for (auto &s : ddl_stmts) {
			s.seq = seq++;
			out.push_back(std::move(s));
		}
		for (auto &s : dml_stmts) {
			s.seq = seq++;
			out.push_back(std::move(s));
		}
		return out;
	}
	string begin_tx_sql = patch_dialect.BeginTransactionSql() + ";";
	if (patch_dialect.SupportsTransactionalDdl()) {
		out.push_back({seq++, "", "TX", begin_tx_sql});
		for (auto &s : ddl_stmts) {
			s.seq = seq++;
			out.push_back(std::move(s));
		}
		for (auto &s : dml_stmts) {
			s.seq = seq++;
			out.push_back(std::move(s));
		}
		out.push_back({seq++, "", "TX", "COMMIT;"});
		return out;
	}

	// Non-transactional DDL engines (MySQL): emit DDL before START TRANSACTION to avoid implicit commits mid-TX.
	for (auto &s : ddl_stmts) {
		s.seq = seq++;
		out.push_back(std::move(s));
	}
	if (!dml_stmts.empty()) {
		out.push_back({seq++, "", "TX", begin_tx_sql});
		for (auto &s : dml_stmts) {
			s.seq = seq++;
			out.push_back(std::move(s));
		}
		out.push_back({seq++, "", "TX", "COMMIT;"});
	}
	return out;
}

//===--------------------------------------------------------------------===//
// Shared Push Work Planning (used by PUSH BRANCH and DRY RUN PUSH)
//===--------------------------------------------------------------------===//
namespace {

enum class PlannedDmlKind : uint8_t { INSERT, UPDATE, DELETE_ROW };

struct PlannedDdlCol {
	string col_name;
	string sql;
};

struct PlannedDmlOp {
	PlannedDmlKind kind;
	string pk;
	string orig_base_hash;
	string pk_where;
	unordered_map<string, Value> row_vals;
};

struct PushWorkItem {
	string table_name;
	PgOverlayTableConfig cfg;
	optional_ptr<DuckTableEntry> table;
	vector<PlannedDdlCol> ddl_cols;
	vector<string> active_cols;
	vector<PlannedDmlOp> dml_ops;
};

struct PushWorkPlan {
	ResolvedRefCatalog target_cat;
	vector<string> conn_order;
	unordered_map<string, vector<PushWorkItem>> groups;
};

static PushWorkPlan BuildPushWorkPlan(ClientContext &context, const string &branch_ref,
                                      const string &write_conn_override, const string &table_filter) {
	PushWorkPlan plan;
	auto &storage = GetBranchStorage(context);
	plan.target_cat = ResolveCatalogForRef(context, storage, branch_ref);
	auto tables = ListMainTables(*plan.target_cat.catalog, plan.target_cat.scan_context);

	if (!write_conn_override.empty()) {
		UpstreamFactory::ValidateUriScheme(write_conn_override);
	}
	auto override_engine =
	    write_conn_override.empty() ? UpstreamEngineType::POSTGRES : DetectEngineTypeFromUri(write_conn_override);
	if (!write_conn_override.empty() && override_engine == UpstreamEngineType::PARQUET) {
		throw InvalidInputException(
		    "Cannot PUSH to read-only parquet:// target; original Parquet files are never modified. "
		    "Use EXPORT BRANCH %s TO PARQUET '<out_path>' or EXPORT BRANCH %s TO ICEBERG '<iceberg_dir>' instead.",
		    branch_ref, branch_ref);
	}

	std::set<string> sorted_names;
	for (auto &kv : tables) {
		sorted_names.insert(kv.first);
	}

	for (auto &tname : sorted_names) {
		if (!table_filter.empty() && !StringUtil::CIEquals(tname, table_filter)) {
			continue;
		}
		auto &tbl = *tables.at(tname);
		if (!PgOverlayHelpers::IsLivePgOverlay(tbl)) {
			continue;
		}
		auto cfg = PgOverlayHelpers::ParseConfig(tbl);
		const auto &item_dialect = UpstreamFactory::GetDialect(cfg.engine);
		auto delta = PgOverlayHelpers::ReadDeltaMap(*plan.target_cat.catalog, plan.target_cat.scan_context, tname);
		auto &columns = tbl.GetColumns();

		PushWorkItem item;
		item.table_name = tname;
		item.cfg = cfg;
		item.table = &tbl;

		unordered_set<string> pg_col_set(cfg.pg_columns.begin(), cfg.pg_columns.end());
		for (auto &col : columns.Physical()) {
			const auto &cname = col.Name().GetIdentifierName();
			item.active_cols.push_back(cname);
			if (!pg_col_set.count(cname)) {
				PlannedDdlCol pd;
				pd.col_name = cname;
				pd.sql = item_dialect.BuildAddColumnDdl(cfg.pg_schema, cfg.pg_table, col, true);
				item.ddl_cols.push_back(std::move(pd));
			}
		}

		for (auto &pk : delta.insertion_order) {
			auto st = GetEffectiveDelta(delta, pk);
			if (st.kind == EffectiveDeltaKind::UNCHANGED) {
				continue;
			}
			if (cfg.engine == UpstreamEngineType::PARQUET) {
				throw InvalidInputException(
				    "Cannot PUSH read-only Parquet overlay table \"%s\"; original Parquet files are never modified. "
				    "Use EXPORT BRANCH %s TO PARQUET '<out_path>' TABLE %s or EXPORT BRANCH %s TO ICEBERG "
				    "'<iceberg_dir>' TABLE %s instead.",
				    tname, branch_ref, tname, branch_ref, tname);
			}
			if (!cfg.HasPrimaryKey()) {
				throw InvalidInputException("Cannot PUSH overlay table \"%s\" without a PRIMARY KEY", tname);
			}
			PlannedDmlOp op;
			op.pk = pk;
			op.orig_base_hash = st.orig_base_hash;
			if (st.kind == EffectiveDeltaKind::DELETED) {
				op.kind = PlannedDmlKind::DELETE_ROW;
				op.row_vals = PgOverlayHelpers::DeserializeRowJson(st.orig_base_json, columns);
				op.pk_where = BuildPkWhereClause(item_dialect, cfg.pk_columns, op.row_vals);
			} else if (st.orig_base_hash.empty()) {
				op.kind = PlannedDmlKind::INSERT;
				op.row_vals = PgOverlayHelpers::DeserializeRowJson(st.row_json, columns);
				op.pk_where = BuildPkWhereClause(item_dialect, cfg.pk_columns, op.row_vals);
			} else {
				op.kind = PlannedDmlKind::UPDATE;
				op.row_vals = PgOverlayHelpers::DeserializeRowJson(st.row_json, columns);
				auto base_vals = st.orig_base_json.empty()
				                     ? op.row_vals
				                     : PgOverlayHelpers::DeserializeRowJson(st.orig_base_json, columns);
				op.pk_where = BuildPkWhereClause(item_dialect, cfg.pk_columns, base_vals);
			}
			item.dml_ops.push_back(std::move(op));
		}

		if (cfg.engine == UpstreamEngineType::PARQUET &&
		    (!table_filter.empty() || !item.dml_ops.empty() || !item.ddl_cols.empty())) {
			throw InvalidInputException(
			    "Cannot PUSH read-only Parquet overlay table \"%s\"; original Parquet files are never modified. "
			    "Use EXPORT BRANCH %s TO PARQUET '<out_path>' TABLE %s or EXPORT BRANCH %s TO ICEBERG '<iceberg_dir>' "
			    "TABLE %s instead.",
			    tname, branch_ref, tname, branch_ref, tname);
		}

		if (item.dml_ops.empty() && item.ddl_cols.empty()) {
			continue;
		}
		if (!write_conn_override.empty() && override_engine != cfg.engine) {
			throw InvalidInputException(
			    "Cannot PUSH %s overlay table \"%s\" to %s target URI; specify a matching URI or TABLE filter",
			    item_dialect.EngineName(), tname, UpstreamFactory::GetDialect(override_engine).EngineName());
		}

		string raw_conn = write_conn_override.empty() ? cfg.conn_str : write_conn_override;
		string target_conn = raw_conn;
		if (auto cred_cache = GraftCredentialCache::GetOrCreate(context)) {
			target_conn = cred_cache->Resolve(raw_conn);
		}
		if (plan.groups.find(target_conn) == plan.groups.end()) {
			plan.conn_order.push_back(target_conn);
		}
		plan.groups[target_conn].push_back(std::move(item));
	}

	return plan;
}

static string SerializeDryRunConflictsJson(const vector<BranchPushDriftConflict> &conflicts) {
	auto *doc = duckdb_yyjson::yyjson_mut_doc_new(nullptr);
	auto *arr = duckdb_yyjson::yyjson_mut_arr(doc);
	duckdb_yyjson::yyjson_mut_doc_set_root(doc, arr);
	for (auto &c : conflicts) {
		auto *obj = duckdb_yyjson::yyjson_mut_obj(doc);
		duckdb_yyjson::yyjson_mut_obj_add_strcpy(doc, obj, "op", c.op.c_str());
		duckdb_yyjson::yyjson_mut_obj_add_strcpy(doc, obj, "pk_key", c.pk_key.c_str());
		duckdb_yyjson::yyjson_mut_obj_add_strcpy(doc, obj, "reason", c.reason.c_str());
		duckdb_yyjson::yyjson_mut_arr_append(arr, obj);
	}
	char *raw = duckdb_yyjson::yyjson_mut_write(doc, 0, nullptr);
	string out = raw ? string(raw) : "[]";
	if (raw) {
		free(raw);
	}
	duckdb_yyjson::yyjson_mut_doc_free(doc);
	return out;
}

} // namespace

//===--------------------------------------------------------------------===//
// PUSH BRANCH <branch_ref> [TO '<conn_str>'] [TABLE '<tbl>']
//===--------------------------------------------------------------------===//
vector<BranchPushTableResult> BranchDiffMergeManager::PushBranchToPg(ClientContext &context, const string &branch_ref,
                                                                     const string &write_conn_override,
                                                                     const string &table_filter) {
	if (context.client_data && context.client_data->graft_sandbox_mode) {
		throw PermissionException("PUSH BRANCH is disabled in Graft sandbox mode");
	}
	auto plan = BuildPushWorkPlan(context, branch_ref, write_conn_override, table_filter);
	auto &conn_order = plan.conn_order;
	auto &groups = plan.groups;

	vector<BranchPushTableResult> results;
	if (conn_order.empty()) {
		return results;
	}

	for (auto &target_conn : conn_order) {
		auto &items = groups.at(target_conn);
		if (!items.empty() && items[0].cfg.engine == UpstreamEngineType::ICEBERG) {
			auto ice_target_uri = IcebergUri::Parse(target_conn);
			IcebergCatalogClient ice_client(ice_target_uri);
			for (auto &item : items) {
				auto &cfg = item.cfg;
				auto &columns = item.table->GetColumns();
				unordered_set<string> orig_col_set(cfg.pg_columns.begin(), cfg.pg_columns.end());

				IcebergCommitRequest req;
				req.namespace_name = cfg.pg_schema;
				req.table_name = cfg.pg_table;
				req.table_location = write_conn_override.empty() ? cfg.iceberg_table_loc : "";
				if (!write_conn_override.empty() && !ice_target_uri.ref.empty()) {
					req.target_ref = ice_target_uri.ref;
				} else if (!cfg.iceberg_ref.empty()) {
					req.target_ref = cfg.iceberg_ref;
				} else {
					req.target_ref = "main";
				}
				req.base_snapshot_id = cfg.iceberg_snapshot_id;
				req.base_schema_id = cfg.iceberg_schema_id;
				req.pk_columns = cfg.pk_columns;
				req.orig_upstream_columns = cfg.pg_columns;

				unordered_map<string, Value> col_defaults;
				for (auto &col : columns.Physical()) {
					const auto &cname = col.Name().GetIdentifierName();
					req.active_columns.push_back(col.Copy());
					if (!orig_col_set.count(cname)) {
						req.added_columns.push_back(col.Copy());
					}
					if (col.HasDefaultValue() && col.DefaultValue().GetExpressionClass() == ExpressionClass::CONSTANT) {
						auto dv = col.DefaultValue().Cast<ConstantExpression>().GetLiteral().ToValue();
						col_defaults[cname] = dv.IsNull() ? Value(col.Type()) : dv.DefaultCastAs(col.Type());
					} else {
						col_defaults[cname] = Value(col.Type());
					}
				}

				for (auto &op : item.dml_ops) {
					IcebergCommitRowChange ch;
					ch.pk_key = op.pk;
					ch.orig_base_hash = op.orig_base_hash;
					if (op.kind == PlannedDmlKind::DELETE_ROW) {
						ch.kind = IcebergCommitRowChange::Kind::DELETE_ROW;
						ch.orig_base_vals = op.row_vals;
					} else {
						ch.kind = (op.kind == PlannedDmlKind::INSERT) ? IcebergCommitRowChange::Kind::INSERT
						                                              : IcebergCommitRowChange::Kind::UPDATE;
						ch.new_row_vals = op.row_vals;
						for (auto &col : columns.Physical()) {
							const auto &cname = col.Name().GetIdentifierName();
							if (ch.new_row_vals.find(cname) == ch.new_row_vals.end()) {
								ch.new_row_vals[cname] = col_defaults[cname];
							}
						}
					}
					req.row_changes.push_back(std::move(ch));
				}

				auto commit_res = ice_client.CommitChanges(req, &context);
				BranchPushTableResult res;
				res.table_name = item.table_name;
				res.inserted_rows = commit_res.inserted_rows;
				res.updated_rows = commit_res.updated_rows;
				res.deleted_rows = commit_res.deleted_rows;
				res.ddl_statements = commit_res.ddl_statements;
				res.status = "PUSHED";
				results.push_back(std::move(res));
			}
			continue;
		}

		auto lease = UpstreamConnectionPool::Acquire(context, target_conn);
		auto *client = &lease.Client();
		const auto &dialect = lease.Dialect();

		auto build_select_list = [&](const vector<string> &cols) {
			vector<string> quoted;
			quoted.reserve(cols.size());
			for (auto &c : cols) {
				quoted.push_back(dialect.QuoteIdent(c));
			}
			return StringUtil::Join(quoted, ", ");
		};

		auto verify_occ_op = [&](const PushWorkItem &item, const string &qualified_tbl, const string &select_list,
		                         const PlannedDmlOp &op, const string &lock_suffix) {
			auto &cfg = item.cfg;
			auto &columns = item.table->GetColumns();
			auto live_res = client->Query(StringUtil::Format("SELECT %s FROM %s WHERE %s%s", select_list, qualified_tbl,
			                                                 op.pk_where, lock_suffix));
			if (op.kind == PlannedDmlKind::INSERT) {
				if (!live_res.rows.empty()) {
					throw TransactionException(
					    "OCC conflict pushing INSERT on \"%s\" (pk=%s): primary key already exists upstream in %s",
					    item.table_name, op.pk, dialect.EngineName());
				}
				return;
			}
			const char *op_name = op.kind == PlannedDmlKind::DELETE_ROW ? "DELETE" : "UPDATE";
			if (live_res.rows.empty()) {
				throw TransactionException("OCC conflict pushing %s on \"%s\" (pk=%s): row was deleted upstream in %s",
				                           op_name, item.table_name, op.pk, dialect.EngineName());
			}
			auto live_vals = ParseSingleUpstreamRow(dialect, live_res, columns);
			auto live_hash = PgOverlayHelpers::ComputeRowHash(cfg.pg_columns, live_vals);
			if (!op.orig_base_hash.empty() && live_hash != op.orig_base_hash) {
				throw TransactionException(
				    "OCC conflict pushing %s on \"%s\" (pk=%s): row was concurrently modified upstream in %s", op_name,
				    item.table_name, op.pk, dialect.EngineName());
			}
		};

		auto apply_dml_for_item = [&](const PushWorkItem &item, BranchPushTableResult &res, const string &lock_suffix) {
			auto &cfg = item.cfg;
			string qualified_tbl = dialect.QualifyTable(cfg.pg_schema, cfg.pg_table);
			string select_list = build_select_list(cfg.pg_columns);
			unordered_set<string> pk_set(cfg.pk_columns.begin(), cfg.pk_columns.end());

			for (auto &op : item.dml_ops) {
				verify_occ_op(item, qualified_tbl, select_list, op, lock_suffix);

				if (op.kind == PlannedDmlKind::DELETE_ROW) {
					client->Query(StringUtil::Format("DELETE FROM %s WHERE %s", qualified_tbl, op.pk_where));
					res.deleted_rows++;
				} else if (op.kind == PlannedDmlKind::INSERT) {
					vector<string> cols_sql;
					vector<string> vals_sql;
					for (auto &cname : item.active_cols) {
						auto vit = op.row_vals.find(cname);
						if (vit == op.row_vals.end()) {
							continue;
						}
						cols_sql.push_back(dialect.QuoteIdent(cname));
						vals_sql.push_back(dialect.FormatLiteral(vit->second));
					}
					client->Query(StringUtil::Format("INSERT INTO %s (%s) VALUES (%s)", qualified_tbl,
					                                 StringUtil::Join(cols_sql, ", "),
					                                 StringUtil::Join(vals_sql, ", ")));
					res.inserted_rows++;
				} else {
					vector<string> set_parts;
					for (auto &cname : item.active_cols) {
						if (pk_set.count(cname)) {
							continue;
						}
						auto vit = op.row_vals.find(cname);
						if (vit == op.row_vals.end()) {
							continue;
						}
						set_parts.push_back(dialect.QuoteIdent(cname) + " = " + dialect.FormatLiteral(vit->second));
					}
					if (!set_parts.empty()) {
						client->Query(StringUtil::Format("UPDATE %s SET %s WHERE %s", qualified_tbl,
						                                 StringUtil::Join(set_parts, ", "), op.pk_where));
						res.updated_rows++;
					}
				}
			}
		};

		if (dialect.SupportsTransactionalDdl()) {
			// Transactional DDL (PostgreSQL): execute DDL + OCC-checked DML in one atomic transaction.
			lease.MarkDirty();
			client->Query(dialect.BeginTransactionSql());
			vector<BranchPushTableResult> group_results;
			try {
				for (auto &item : items) {
					BranchPushTableResult res;
					res.table_name = item.table_name;
					for (auto &ddl : item.ddl_cols) {
						client->Query(ddl.sql);
						res.ddl_statements++;
					}
					apply_dml_for_item(item, res, dialect.SelectForUpdateSuffix());
					res.status = "PUSHED";
					group_results.push_back(std::move(res));
				}
				client->Query(dialect.CommitTransactionSql());
				lease.MarkClean();
			} catch (...) {
				try {
					client->Query(dialect.RollbackTransactionSql());
				} catch (...) {
					// Best-effort rollback on connection/transaction error.
				}
				throw;
			}
			for (auto &r : group_results) {
				results.push_back(std::move(r));
			}
		} else {
			// Non-transactional DDL (MySQL):
			// 1. Filter idempotent DDL via ColumnExists.
			// 2. Run a complete pre-flight OCC check BEFORE executing any DDL so conflicts never mutate upstream
			// schema.
			// 3. Apply DDL, then run all DML inside START TRANSACTION with SELECT ... FOR UPDATE secondary OCC checks.
			vector<vector<PlannedDdlCol>> filtered_ddls(items.size());
			bool has_any_ddl = false;
			for (idx_t i = 0; i < items.size(); i++) {
				for (auto &ddl : items[i].ddl_cols) {
					if (!client->ColumnExists(items[i].cfg.pg_schema, items[i].cfg.pg_table, ddl.col_name)) {
						filtered_ddls[i].push_back(ddl);
						has_any_ddl = true;
					}
				}
			}

			if (has_any_ddl) {
				for (auto &item : items) {
					string qualified_tbl = dialect.QualifyTable(item.cfg.pg_schema, item.cfg.pg_table);
					string select_list = build_select_list(item.cfg.pg_columns);
					for (auto &op : item.dml_ops) {
						verify_occ_op(item, qualified_tbl, select_list, op, "");
					}
				}
			}

			lease.MarkDirty();
			vector<BranchPushTableResult> group_results(items.size());
			idx_t applied_ddl_count = 0;
			for (idx_t i = 0; i < items.size(); i++) {
				group_results[i].table_name = items[i].table_name;
				for (auto &ddl : filtered_ddls[i]) {
					client->Query(ddl.sql);
					group_results[i].ddl_statements++;
					applied_ddl_count++;
				}
			}

			client->Query(dialect.BeginTransactionSql());
			try {
				for (idx_t i = 0; i < items.size(); i++) {
					apply_dml_for_item(items[i], group_results[i], dialect.SelectForUpdateSuffix());
					group_results[i].status = "PUSHED";
				}
				client->Query(dialect.CommitTransactionSql());
				lease.MarkClean();
			} catch (const TransactionException &ex) {
				try {
					client->Query(dialect.RollbackTransactionSql());
				} catch (...) {
					// Best-effort rollback on connection/transaction error.
				}
				if (applied_ddl_count > 0) {
					throw TransactionException(
					    "%s (note: %llu non-transactional DDL statement(s) were already applied on %s)",
					    ErrorData(ex).RawMessage(), applied_ddl_count, dialect.EngineName());
				}
				throw;
			} catch (...) {
				try {
					client->Query(dialect.RollbackTransactionSql());
				} catch (...) {
					// Best-effort rollback on connection/transaction error.
				}
				throw;
			}
			for (auto &r : group_results) {
				results.push_back(std::move(r));
			}
		}
	}

	return results;
}

//===--------------------------------------------------------------------===//
// Read-Only OCC Dry-Run Push Preflight (Zero Upstream Writes)
//===--------------------------------------------------------------------===//
vector<BranchDryRunPushResult> BranchDiffMergeManager::DryRunPushBranch(ClientContext &context,
                                                                        const string &branch_ref,
                                                                        const string &write_conn_override,
                                                                        const string &table_filter) {
	if (context.client_data && context.client_data->graft_sandbox_mode && !write_conn_override.empty()) {
		throw PermissionException("DRY RUN PUSH with a custom target URI is disabled in Graft sandbox mode");
	}
	auto plan = BuildPushWorkPlan(context, branch_ref, write_conn_override, table_filter);
	auto &conn_order = plan.conn_order;
	auto &groups = plan.groups;

	vector<BranchDryRunPushResult> results;
	if (conn_order.empty()) {
		return results;
	}

	for (auto &target_conn : conn_order) {
		auto &items = groups.at(target_conn);
		if (!items.empty() && items[0].cfg.engine == UpstreamEngineType::ICEBERG) {
			auto ice_target_uri = IcebergUri::Parse(target_conn);
			IcebergCatalogClient ice_client(ice_target_uri);
			for (auto &item : items) {
				auto &cfg = item.cfg;
				BranchDryRunPushResult res;
				res.table_name = item.table_name;
				res.engine = UpstreamEngineTypeToString(cfg.engine);

				string target_ref;
				if (!write_conn_override.empty() && !ice_target_uri.ref.empty()) {
					target_ref = ice_target_uri.ref;
				} else if (!cfg.iceberg_ref.empty()) {
					target_ref = cfg.iceberg_ref;
				} else {
					target_ref = "main";
				}

				string table_loc_hint = write_conn_override.empty() ? cfg.iceberg_table_loc : "";
				auto loaded = ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, "", table_loc_hint, &context);
				const auto &meta = loaded.metadata;

				bool ref_existed = false;
				int64_t current_ref_snap = -1;
				if (target_ref == "main") {
					current_ref_snap = meta.current_snapshot_id;
					ref_existed = (meta.current_snapshot_id >= 0) || (meta.refs.find("main") != meta.refs.end());
				} else {
					auto rit = meta.refs.find(target_ref);
					if (rit != meta.refs.end()) {
						ref_existed = true;
						current_ref_snap = rit->second.snapshot_id;
					} else {
						if (cfg.iceberg_snapshot_id >= 0 && !meta.FindSnapshot(cfg.iceberg_snapshot_id)) {
							res.conflicts.push_back({item.table_name, "SNAPSHOT", "",
							                         StringUtil::Format("base snapshot %lld no longer exists upstream",
							                                            cfg.iceberg_snapshot_id)});
						}
						current_ref_snap = cfg.iceberg_snapshot_id;
					}
				}

				if (ref_existed && current_ref_snap != cfg.iceberg_snapshot_id) {
					res.conflicts.push_back(
					    {item.table_name, "SNAPSHOT", "",
					     StringUtil::Format("upstream snapshot on ref \"%s\" changed from %lld to %lld", target_ref,
					                        cfg.iceberg_snapshot_id, current_ref_snap)});
				}

				const auto &active_schema = meta.GetCurrentSchema();
				for (auto &ddl : item.ddl_cols) {
					if (!active_schema.FindFieldByName(ddl.col_name)) {
						res.ddl_statements++;
					}
				}
				if (!item.ddl_cols.empty() && meta.current_schema_id != cfg.iceberg_schema_id) {
					res.conflicts.push_back({item.table_name, "SCHEMA", "",
					                         StringUtil::Format("upstream schema-id changed from %d to %d",
					                                            cfg.iceberg_schema_id, meta.current_schema_id)});
				}

				if (!item.dml_ops.empty()) {
					const auto &part_spec = meta.GetDefaultPartitionSpec();
					for (auto &pf : part_spec.fields) {
						string tr = StringUtil::Lower(pf.transform);
						if (tr != "identity" && tr != "void") {
							res.conflicts.push_back(
							    {item.table_name, "DDL", "",
							     StringUtil::Format("unsupported non-identity partition transform \"%s\"",
							                        pf.transform)});
						}
					}

					unordered_set<string> touched_pks;
					touched_pks.reserve(item.dml_ops.size());
					for (auto &op : item.dml_ops) {
						touched_pks.insert(op.pk);
					}

					unordered_map<string, string> live_row_hashes;
					int64_t scan_snap_id = current_ref_snap >= 0 ? current_ref_snap : cfg.iceberg_snapshot_id;
					if (scan_snap_id >= 0 && meta.FindSnapshot(scan_snap_id)) {
						auto scan_snap = meta.FindSnapshot(scan_snap_id);
						const auto &scan_schema =
						    scan_snap ? meta.GetSchemaById(scan_snap->schema_id) : meta.GetCurrentSchema();
						ColumnList scan_col_list;
						for (auto &f : scan_schema.fields) {
							scan_col_list.AddColumn(ColumnDefinition(Identifier(f.name), f.duck_type));
						}
						vector<string> fetch_cols;
						for (auto &c : cfg.pg_columns) {
							if (scan_schema.FindFieldByName(c)) {
								fetch_cols.push_back(c);
							}
						}
						if (!fetch_cols.empty()) {
							vector<column_t> all_cids;
							IcebergScanEngine::ScanSnapshot(
							    context, meta, scan_snap_id, "", fetch_cols, scan_col_list, all_cids, nullptr,
							    [&](unordered_map<string, Value> &row_vals, const string &, int64_t) {
								    string pk = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
								    if (touched_pks.count(pk)) {
									    live_row_hashes[pk] =
									        PgOverlayHelpers::ComputeRowHash(cfg.pg_columns, row_vals);
								    }
							    });
						}
					}

					for (auto &op : item.dml_ops) {
						if (op.kind == PlannedDmlKind::INSERT) {
							res.inserted_rows++;
							if (live_row_hashes.find(op.pk) != live_row_hashes.end()) {
								res.conflicts.push_back({item.table_name, "INSERT", op.pk,
								                         "primary key already exists upstream in Iceberg"});
							}
						} else if (op.kind == PlannedDmlKind::DELETE_ROW) {
							res.deleted_rows++;
							auto bit = live_row_hashes.find(op.pk);
							if (bit == live_row_hashes.end()) {
								res.conflicts.push_back({item.table_name, "DELETE", op.pk,
								                         "row not found in live upstream Iceberg snapshot"});
							} else if (!op.orig_base_hash.empty() && bit->second != op.orig_base_hash) {
								res.conflicts.push_back({item.table_name, "DELETE", op.pk,
								                         "row was concurrently modified upstream in Iceberg"});
							}
						} else {
							res.updated_rows++;
							auto bit = live_row_hashes.find(op.pk);
							if (bit == live_row_hashes.end()) {
								res.conflicts.push_back({item.table_name, "UPDATE", op.pk,
								                         "row not found in live upstream Iceberg snapshot"});
							} else if (!op.orig_base_hash.empty() && bit->second != op.orig_base_hash) {
								res.conflicts.push_back({item.table_name, "UPDATE", op.pk,
								                         "row was concurrently modified upstream in Iceberg"});
							}
						}
					}
				}

				res.conflict_count = res.conflicts.size();
				res.status = res.conflicts.empty() ? "READY" : "CONFLICT";
				res.details = SerializeDryRunConflictsJson(res.conflicts);
				results.push_back(std::move(res));
			}
			continue;
		}

		// PostgreSQL & MySQL: strictly read-only preflight over pooled connection (no BEGIN, no FOR UPDATE, no writes).
		auto group_results = UpstreamConnectionPool::ExecuteReadOnly(
		    context, target_conn, [&](UpstreamClient &client) -> vector<BranchDryRunPushResult> {
			    const auto &dialect = UpstreamFactory::GetDialect(items[0].cfg.engine);
			    vector<BranchDryRunPushResult> local_out;
			    local_out.reserve(items.size());
			    for (auto &item : items) {
				    auto &cfg = item.cfg;
				    auto &columns = item.table->GetColumns();
				    BranchDryRunPushResult res;
				    res.table_name = item.table_name;
				    res.engine = UpstreamEngineTypeToString(cfg.engine);

				    for (auto &ddl : item.ddl_cols) {
					    if (!client.ColumnExists(cfg.pg_schema, cfg.pg_table, ddl.col_name)) {
						    res.ddl_statements++;
					    }
				    }

				    string qualified_tbl = dialect.QualifyTable(cfg.pg_schema, cfg.pg_table);
				    vector<string> quoted_cols;
				    quoted_cols.reserve(cfg.pg_columns.size());
				    for (auto &c : cfg.pg_columns) {
					    quoted_cols.push_back(dialect.QuoteIdent(c));
				    }
				    string select_list = StringUtil::Join(quoted_cols, ", ");

				    for (auto &op : item.dml_ops) {
					    auto live_res = client.Query(
					        StringUtil::Format("SELECT %s FROM %s WHERE %s", select_list, qualified_tbl, op.pk_where));
					    if (op.kind == PlannedDmlKind::INSERT) {
						    res.inserted_rows++;
						    if (!live_res.rows.empty()) {
							    res.conflicts.push_back({item.table_name, "INSERT", op.pk,
							                             StringUtil::Format("primary key already exists upstream in %s",
							                                                dialect.EngineName())});
						    }
					    } else {
						    const char *op_name = op.kind == PlannedDmlKind::DELETE_ROW ? "DELETE" : "UPDATE";
						    if (op.kind == PlannedDmlKind::DELETE_ROW) {
							    res.deleted_rows++;
						    } else {
							    res.updated_rows++;
						    }
						    if (live_res.rows.empty()) {
							    res.conflicts.push_back(
							        {item.table_name, op_name, op.pk,
							         StringUtil::Format("row was deleted upstream in %s", dialect.EngineName())});
						    } else {
							    auto live_vals = ParseSingleUpstreamRow(dialect, live_res, columns);
							    auto live_hash = PgOverlayHelpers::ComputeRowHash(cfg.pg_columns, live_vals);
							    if (!op.orig_base_hash.empty() && live_hash != op.orig_base_hash) {
								    res.conflicts.push_back(
								        {item.table_name, op_name, op.pk,
								         StringUtil::Format("row was concurrently modified upstream in %s",
								                            dialect.EngineName())});
							    }
						    }
					    }
				    }

				    res.conflict_count = res.conflicts.size();
				    res.status = res.conflicts.empty() ? "READY" : "CONFLICT";
				    res.details = SerializeDryRunConflictsJson(res.conflicts);
				    local_out.push_back(std::move(res));
			    }
			    return local_out;
		    });
		for (auto &r : group_results) {
			results.push_back(std::move(r));
		}
	}

	return results;
}

//===--------------------------------------------------------------------===//
// EXPORT BRANCH <ref> TO PARQUET / ICEBERG '<output_path>' [TABLE '<tbl>'] [PARTITION BY (...)]
//===--------------------------------------------------------------------===//
namespace {

static string SqlQuoteExportIdent(const string &ident) {
	return "\"" + StringUtil::Replace(ident, "\"", "\"\"") + "\"";
}

static string SqlEscapeExportStr(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

static string ResolveExportOutputPath(ClientContext &context, const string &raw_out) {
	string trimmed = raw_out;
	StringUtil::Trim(trimmed);
	if (trimmed.empty()) {
		throw InvalidInputException("EXPORT BRANCH output path cannot be empty");
	}
	string norm = IcebergPathUtil::UriToLocalPath(trimmed);
	if (norm.find("://") != string::npos) {
		return norm;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	string canon = fs.CanonicalizePath(norm);
	return IcebergPathUtil::UriToLocalPath(canon);
}

static string CanonicalizeOverlapTarget(ClientContext &context, const string &path_in) {
	if (path_in.empty()) {
		return "";
	}
	string norm = IcebergPathUtil::UriToLocalPath(path_in);
	if (norm.empty()) {
		return "";
	}
	if (norm.find("://") == string::npos) {
		auto &fs = FileSystem::GetFileSystem(context);
		norm = IcebergPathUtil::UriToLocalPath(fs.CanonicalizePath(norm));
	}
	return IcebergPathUtil::CanonicalizePathKey(norm);
}

static bool CanonicalPathsOverlap(ClientContext &context, const string &a_in, const string &b_in) {
	string a = CanonicalizeOverlapTarget(context, a_in);
	string b = CanonicalizeOverlapTarget(context, b_in);
	if (a.empty() || b.empty()) {
		return false;
	}
	if (a == "/" || b == "/") {
		return true;
	}
	return a == b || StringUtil::StartsWith(a, b + "/") || StringUtil::StartsWith(b, a + "/");
}

static void
ValidateExportOutputNotOverlappingMountedParquet(ClientContext &context, const string &abs_output,
                                                 const unordered_map<string, optional_ptr<DuckTableEntry>> &tables) {
	for (auto &kv : tables) {
		auto &tbl = *kv.second;
		if (!PgOverlayHelpers::IsPgOverlayTable(tbl)) {
			continue;
		}
		auto cfg = PgOverlayHelpers::ParseConfig(tbl);
		if (cfg.engine != UpstreamEngineType::PARQUET) {
			continue;
		}
		string mount_base =
		    !cfg.parquet_path.empty() ? ParquetCatalogClient::ComputeMountBasePath(cfg.parquet_path) : cfg.parquet_root;
		if (CanonicalPathsOverlap(context, abs_output, mount_base)) {
			throw InvalidInputException(
			    "Refusing to export into mounted read-only Parquet source path \"%s\" (mounted table \"%s\"); choose a "
			    "separate output directory",
			    abs_output, kv.first);
		}
	}
}

static void ValidateSafeExportTableFilename(const string &tname) {
	if (tname.empty() || tname == "." || tname == ".." || tname.find('/') != string::npos ||
	    tname.find('\\') != string::npos) {
		throw InvalidInputException("Cannot export table \"%s\": table name contains unsupported path characters",
		                            tname);
	}
}

static void StageUncommittedActiveTableIntoTemp(ClientContext &context, SingleFileStorageManager &storage,
                                                DuckCatalog &catalog, DuckTableEntry &tbl, Connection &internal_conn,
                                                const string &tmp_tbl) {
	auto &columns = tbl.GetColumns();
	idx_t ncols = columns.PhysicalColumnCount();
	vector<string> col_defs;
	vector<string> col_names;
	col_defs.reserve(ncols);
	col_names.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		auto &col = columns.GetColumn(PhysicalIndex(c));
		const auto &cname = col.Name().GetIdentifierName();
		col_names.push_back(cname);
		col_defs.push_back(SqlQuoteExportIdent(cname) + " " + col.Type().ToString());
	}
	auto create_res = internal_conn.Query("CREATE TEMP TABLE " + SqlQuoteExportIdent(tmp_tbl) + " (" +
	                                      StringUtil::Join(col_defs, ", ") + ");");
	if (create_res->HasError()) {
		throw IOException("Failed to create temporary staging table for EXPORT BRANCH: %s", create_res->GetError());
	}

	Appender appender(internal_conn, Identifier(TEMP_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(tmp_tbl));
	if (!PgOverlayHelpers::IsLivePgOverlay(tbl)) {
		auto &dt = tbl.GetStorage();
		vector<StorageIndex> col_ids;
		col_ids.reserve(ncols);
		for (idx_t c = 0; c < ncols; c++) {
			col_ids.emplace_back(c);
		}
		DataChunk chunk;
		chunk.Initialize(Allocator::Get(context), tbl.GetTypes());
		auto &tx = DuckTransaction::Get(context, storage.GetAttached());
		TableScanState scan_state;
		dt.InitializeScan(context, tx, scan_state, col_ids);
		while (true) {
			chunk.Reset();
			dt.Scan(tx, chunk, scan_state);
			if (chunk.size() == 0) {
				break;
			}
			appender.AppendDataChunk(chunk);
		}
		appender.Close();
		return;
	}

	// Live overlay table inside an explicit transaction: merge base dataset + uncommitted delta map.
	auto cfg = PgOverlayHelpers::ParseConfig(tbl);
	auto delta_map = PgOverlayHelpers::ReadDeltaMap(catalog, &context, cfg.local_table_name);
	unordered_map<string, Value> col_defaults;
	for (auto &col : columns.Physical()) {
		const auto &cname = col.Name().GetIdentifierName();
		if (col.HasDefaultValue() && col.DefaultValue().GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto dv = col.DefaultValue().Cast<ConstantExpression>().GetLiteral().ToValue();
			col_defaults[cname] = dv.IsNull() ? Value(col.Type()) : dv.DefaultCastAs(col.Type());
		} else {
			col_defaults[cname] = Value(col.Type());
		}
	}

	auto append_row_map = [&](const unordered_map<string, Value> &row_vals) {
		appender.BeginRow();
		for (idx_t c = 0; c < ncols; c++) {
			auto &col = columns.GetColumn(PhysicalIndex(c));
			const auto &cname = col.Name().GetIdentifierName();
			auto vit = row_vals.find(cname);
			Value v = (vit != row_vals.end()) ? vit->second : col_defaults[cname];
			if (!v.IsNull() && v.type() != col.Type()) {
				v = v.DefaultCastAs(col.Type());
			}
			appender.Append(v);
		}
		appender.EndRow();
	};

	string effective_conn = cfg.conn_str;
	if (auto cred_cache = GraftCredentialCache::GetOrCreate(context)) {
		effective_conn = cred_cache->Resolve(cfg.conn_str);
	}

	if (cfg.engine == UpstreamEngineType::PARQUET) {
		vector<column_t> empty_cids;
		IcebergSnapshotScanResult scan_result;
		ParquetScanEngine::AcquireDatasetForScan(context, cfg, cfg.pg_columns, columns, empty_cids, nullptr, "",
		                                         scan_result);
		if (scan_result.collection && scan_result.collection->Count() > 0) {
			vector<string> canon_names;
			canon_names.reserve(scan_result.column_names.size());
			for (auto &cn : scan_result.column_names) {
				canon_names.push_back(columns.ColumnExists(Identifier(cn))
				                          ? columns.GetColumn(Identifier(cn)).Name().GetIdentifierName()
				                          : cn);
			}
			for (auto &src_chunk : scan_result.collection->Chunks()) {
				for (idx_t r = 0; r < src_chunk.size(); r++) {
					unordered_map<string, Value> row_vals;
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
	} else if (cfg.engine == UpstreamEngineType::ICEBERG) {
		auto ice_uri = IcebergUri::Parse(effective_conn);
		IcebergCatalogClient ice_client(ice_uri);
		auto loaded = ice_client.LoadTable(cfg.pg_schema, cfg.pg_table, cfg.iceberg_metadata_loc, cfg.iceberg_table_loc,
		                                   &context);
		vector<column_t> empty_cids;
		IcebergScanEngine::ScanSnapshot(
		    context, loaded.metadata, cfg.iceberg_snapshot_id, cfg.iceberg_ref, cfg.pg_columns, columns, empty_cids,
		    nullptr, [&](unordered_map<string, Value> &row_vals, const string &, int64_t) {
			    string pk_key = PgOverlayHelpers::ComputePkKey(cfg.pk_columns, row_vals);
			    if (!pk_key.empty() && delta_map.entries.find(pk_key) != delta_map.entries.end()) {
				    return;
			    }
			    append_row_map(row_vals);
		    });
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
	appender.Close();
}

static idx_t CountParquetFileRows(Connection &conn, const string &parquet_path) {
	auto res = conn.Query("SELECT CAST(COALESCE(SUM(num_rows), 0) AS BIGINT) FROM parquet_file_metadata(" +
	                      SqlEscapeExportStr(parquet_path) + ");");
	if (res->HasError()) {
		throw IOException("Failed to read exported Parquet metadata for \"%s\": %s", parquet_path, res->GetError());
	}
	for (auto &chunk : res->Collection().Chunks()) {
		if (chunk.size() > 0) {
			auto vals = chunk.data[0].Values<int64_t>();
			if (vals[0].IsValid() && vals[0].GetValue() > 0) {
				return static_cast<idx_t>(vals[0].GetValue());
			}
		}
	}
	return 0;
}

static vector<BranchExportResult> ExportBranchInternal(ClientContext &context, const string &branch_ref,
                                                       const string &output_path, const string &table_filter,
                                                       const vector<string> &partition_cols, bool to_iceberg) {
	if (context.client_data && context.client_data->graft_sandbox_mode) {
		throw PermissionException("EXPORT BRANCH is disabled in Graft sandbox mode");
	}
	auto &storage = GetBranchStorage(context);
	auto target_cat = ResolveCatalogForRef(context, storage, branch_ref);
	ValidateNoUnsupportedSchemas(*target_cat.catalog, target_cat.scan_context, "EXPORT BRANCH");
	auto tables = ListMainTables(*target_cat.catalog, target_cat.scan_context);

	string abs_output = ResolveExportOutputPath(context, output_path);
	ValidateExportOutputNotOverlappingMountedParquet(context, abs_output, tables);
	if (!target_cat.is_active_live) {
		auto &active_cat = storage.GetAttached().GetCatalog().Cast<DuckCatalog>();
		auto active_tables = ListMainTables(active_cat, &context);
		ValidateExportOutputNotOverlappingMountedParquet(context, abs_output, active_tables);
	}

	vector<string> target_names;
	for (auto &kv : tables) {
		if (!table_filter.empty() && !StringUtil::CIEquals(kv.first, table_filter)) {
			continue;
		}
		target_names.push_back(kv.first);
	}
	std::sort(target_names.begin(), target_names.end());

	if (!table_filter.empty() && target_names.empty()) {
		throw CatalogException("Table \"%s\" does not exist on branch or commit \"%s\"", table_filter, branch_ref);
	}

	vector<BranchExportResult> results;
	if (target_names.empty()) {
		return results;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	Connection internal_conn(Connection::CreateInternal(*context.db));
	string db_name = storage.GetAttached().GetName().GetIdentifierName();
	bool single_table_mode = !table_filter.empty();
	bool need_tx_staging = target_cat.is_active_live && !context.transaction.IsAutoCommit();

	for (auto &tname : target_names) {
		auto &tbl = *tables.at(tname);
		auto &columns = tbl.GetColumns();

		// Resolve partition columns (explicit PARTITION BY, or auto-inherit Hive columns for Iceberg upgrade).
		vector<string> eff_part_cols;
		unordered_set<string> seen_part_lower;
		if (!partition_cols.empty()) {
			for (auto &raw_pc : partition_cols) {
				string pc = raw_pc;
				StringUtil::Trim(pc);
				if (pc.empty()) {
					continue;
				}
				if (!columns.ColumnExists(Identifier(pc))) {
					throw InvalidInputException("Partition column \"%s\" does not exist in table \"%s\"", pc, tname);
				}
				string resolved_pc = columns.GetColumn(Identifier(pc)).Name().GetIdentifierName();
				if (!seen_part_lower.insert(StringUtil::Lower(resolved_pc)).second) {
					throw InvalidInputException("Duplicate partition column \"%s\" in PARTITION BY", resolved_pc);
				}
				eff_part_cols.push_back(std::move(resolved_pc));
			}
		} else if (to_iceberg && PgOverlayHelpers::IsPgOverlayTable(tbl)) {
			auto cfg = PgOverlayHelpers::ParseConfig(tbl);
			if (cfg.engine == UpstreamEngineType::PARQUET && cfg.parquet_hive_partitioning) {
				for (auto &hc : cfg.parquet_hive_columns) {
					if (columns.ColumnExists(Identifier(hc))) {
						string resolved_hc = columns.GetColumn(Identifier(hc)).Name().GetIdentifierName();
						if (seen_part_lower.insert(StringUtil::Lower(resolved_hc)).second) {
							eff_part_cols.push_back(std::move(resolved_hc));
						}
					}
				}
			}
		}

		vector<string> select_cols;
		select_cols.reserve(columns.PhysicalColumnCount());
		for (auto &col : columns.Physical()) {
			select_cols.push_back(SqlQuoteExportIdent(col.Name().GetIdentifierName()));
		}
		string select_list = StringUtil::Join(select_cols, ", ");

		string tmp_tbl;
		string source_select_sql;
		if (need_tx_staging) {
			RandomEngine rng;
			tmp_tbl =
			    "__graft_export_tmp_" + StringUtil::Replace(UUID::ToString(UUID::GenerateRandomUUID(rng)), "-", "_");
			StageUncommittedActiveTableIntoTemp(context, storage, *target_cat.catalog, tbl, internal_conn, tmp_tbl);
			source_select_sql = StringUtil::Format("SELECT %s FROM %s", select_list, SqlQuoteExportIdent(tmp_tbl));
		} else {
			string qualified = SqlQuoteExportIdent(db_name) + ".\"main\"." + SqlQuoteExportIdent(tname);
			if (target_cat.is_active_live) {
				source_select_sql = StringUtil::Format("SELECT %s FROM %s", select_list, qualified);
			} else {
				source_select_sql = StringUtil::Format("SELECT %s FROM %s AT (COMMIT => %llu)", select_list, qualified,
				                                       target_cat.commit_id);
			}
		}

		struct TempTableDropGuard {
			Connection &c;
			string name;
			~TempTableDropGuard() {
				if (!name.empty()) {
					c.Query("DROP TABLE IF EXISTS " + SqlQuoteExportIdent(name) + ";");
				}
			}
		} drop_guard {internal_conn, tmp_tbl};

		BranchExportResult res;
		res.table_name = tname;
		res.format = to_iceberg ? "ICEBERG" : "PARQUET";
		res.partition_columns = StringUtil::Join(eff_part_cols, ",");
		res.status = "EXPORTED";

		if (!to_iceberg) {
			auto lower_out = StringUtil::Lower(abs_output);
			bool out_is_parquet_file =
			    single_table_mode && eff_part_cols.empty() &&
			    (StringUtil::EndsWith(lower_out, ".parquet") || StringUtil::EndsWith(lower_out, ".pq"));
			if (eff_part_cols.empty()) {
				string target_file;
				if (out_is_parquet_file) {
					target_file = abs_output;
					string parent = IcebergPathUtil::ParentDir(target_file);
					if (!parent.empty() && parent.find("://") == string::npos) {
						fs.CreateDirectoriesRecursive(parent);
					}
				} else {
					ValidateSafeExportTableFilename(tname);
					if (abs_output.find("://") == string::npos) {
						fs.CreateDirectoriesRecursive(abs_output);
					}
					target_file = IcebergPathUtil::JoinPath(abs_output, tname + ".parquet");
				}
				string copy_sql = StringUtil::Format("COPY (%s) TO %s (FORMAT PARQUET);", source_select_sql,
				                                     SqlEscapeExportStr(target_file));
				auto copy_res = internal_conn.Query(copy_sql);
				if (copy_res->HasError()) {
					throw IOException("Failed to export table \"%s\" to Parquet \"%s\": %s", tname, target_file,
					                  copy_res->GetError());
				}
				res.output_path = target_file;
				res.exported_rows = CountParquetFileRows(internal_conn, target_file);
				res.files_written = 1;
			} else {
				if (!single_table_mode) {
					ValidateSafeExportTableFilename(tname);
				}
				string target_dir = single_table_mode ? abs_output : IcebergPathUtil::JoinPath(abs_output, tname);
				unordered_set<string> pre_existing_files;
				if (target_dir.find("://") == string::npos) {
					if (fs.DirectoryExists(target_dir)) {
						for (auto &ef : ParquetCatalogClient::DiscoverFiles(target_dir, target_dir, &context)) {
							pre_existing_files.insert(ef.canonical_path);
						}
					} else {
						fs.CreateDirectoriesRecursive(target_dir);
					}
				}
				vector<string> quoted_pcols;
				quoted_pcols.reserve(eff_part_cols.size());
				for (auto &pc : eff_part_cols) {
					quoted_pcols.push_back(SqlQuoteExportIdent(pc));
				}
				string copy_sql = StringUtil::Format(
				    "COPY (%s) TO %s (FORMAT PARQUET, PARTITION_BY (%s), FILENAME_PATTERN 'part_{uuid}', "
				    "OVERWRITE_OR_IGNORE true);",
				    source_select_sql, SqlEscapeExportStr(target_dir), StringUtil::Join(quoted_pcols, ", "));
				auto copy_res = internal_conn.Query(copy_sql);
				if (copy_res->HasError()) {
					throw IOException("Failed to export partitioned table \"%s\" to Parquet \"%s\": %s", tname,
					                  target_dir, copy_res->GetError());
				}
				auto written = ParquetCatalogClient::DiscoverFiles(target_dir, target_dir, &context);
				idx_t total_rows = 0;
				idx_t new_files = 0;
				for (auto &wf : written) {
					if (pre_existing_files.count(wf.canonical_path)) {
						continue;
					}
					total_rows += CountParquetFileRows(internal_conn, wf.path);
					new_files++;
				}
				res.output_path = target_dir;
				res.exported_rows = total_rows;
				res.files_written = new_files;
			}
		} else {
			if (!single_table_mode) {
				ValidateSafeExportTableFilename(tname);
			}
			string target_table_dir = single_table_mode ? abs_output : IcebergPathUtil::JoinPath(abs_output, tname);
			auto pk_cols = ExtractTablePkColumns(tbl);
			unordered_set<string> lower_pk_set;
			for (auto &pk : pk_cols) {
				lower_pk_set.insert(StringUtil::Lower(pk));
			}

			IcebergSchema schema;
			schema.schema_id = 0;
			int32_t next_field_id = 1;
			for (auto &col : columns.Physical()) {
				const auto &cname = col.Name().GetIdentifierName();
				bool is_valid_id_type = !col.Type().IsNested() && col.Type().id() != LogicalTypeId::FLOAT &&
				                        col.Type().id() != LogicalTypeId::DOUBLE;
				bool is_id_field = is_valid_id_type && lower_pk_set.count(StringUtil::Lower(cname)) > 0;
				schema.fields.push_back(IcebergField::FromDuckType(cname, col.Type(), next_field_id, is_id_field));
			}
			for (auto &pk : pk_cols) {
				auto f = schema.FindFieldByName(pk);
				if (f && f->required) {
					schema.identifier_field_ids.push_back(f->id);
				}
			}

			IcebergPartitionSpec part_spec;
			part_spec.spec_id = 0;
			int32_t part_field_id = 1000;
			for (auto &pc : eff_part_cols) {
				auto f = schema.FindFieldByName(pc);
				if (!f) {
					throw InvalidInputException("Partition column \"%s\" not found in Iceberg schema for \"%s\"", pc,
					                            tname);
				}
				IcebergPartitionField pf;
				pf.source_id = f->id;
				pf.field_id = part_field_id++;
				pf.name = f->name;
				pf.transform = "identity";
				part_spec.fields.push_back(std::move(pf));
			}

			auto ice_res = IcebergCatalogClient::CreateLocalTableFromSql(
			    internal_conn, target_table_dir, source_select_sql, schema, part_spec, 2, &context);
			res.output_path = target_table_dir;
			res.exported_rows = ice_res.exported_rows;
			res.files_written = ice_res.files_written;
		}

		results.push_back(std::move(res));
	}

	return results;
}

} // namespace

vector<BranchExportResult> BranchDiffMergeManager::ExportBranchToParquet(ClientContext &context,
                                                                         const string &branch_ref,
                                                                         const string &output_path,
                                                                         const string &table_filter,
                                                                         const vector<string> &partition_cols) {
	return ExportBranchInternal(context, branch_ref, output_path, table_filter, partition_cols, false);
}

vector<BranchExportResult> BranchDiffMergeManager::ExportBranchToIceberg(ClientContext &context,
                                                                         const string &branch_ref,
                                                                         const string &output_path,
                                                                         const string &table_filter,
                                                                         const vector<string> &partition_cols) {
	return ExportBranchInternal(context, branch_ref, output_path, table_filter, partition_cols, true);
}

//===--------------------------------------------------------------------===//
// SQL Table Functions: diff / merge_branch / merge_conflicts / export_patch / push_branch_to_pg
//===--------------------------------------------------------------------===//
namespace {

// --- diff(from_ref, to_ref [, table_name]) ---
struct DiffBindData : public TableFunctionData {
	string from_ref;
	string to_ref;
	string table_filter;
};

struct DiffState : public GlobalTableFunctionState {
	vector<BranchDiffRow> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> DiffBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<DiffBindData>();
	data->from_ref = input.inputs[0].GetValue<string>();
	data->to_ref = input.inputs[1].GetValue<string>();
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("diff_type");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("pk_key");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("from_row");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("to_row");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> DiffInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<DiffBindData>();
	auto state = make_uniq<DiffState>();
	state->rows = BranchDiffMergeManager::DiffBranches(context, bind.from_ref, bind.to_ref, bind.table_filter);
	return std::move(state);
}

static void DiffExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<DiffState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto diff_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto pk_w = FlatVector::Writer<string_t>(output.data[2], count);
		auto from_w = FlatVector::Writer<string_t>(output.data[3], count);
		auto to_w = FlatVector::Writer<string_t>(output.data[4], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			diff_w.WriteValue(string_t(r.diff_type));
			pk_w.WriteValue(string_t(r.pk_key));
			if (r.from_is_null) {
				from_w.WriteNull();
			} else {
				from_w.WriteValue(string_t(r.from_row));
			}
			if (r.to_is_null) {
				to_w.WriteNull();
			} else {
				to_w.WriteValue(string_t(r.to_row));
			}
		}
	}
	output.CheckCardinality(count);
}

// --- merge_branch(source_branch [, strategy]) ---
struct MergeBindData : public TableFunctionData {
	string source_branch;
	string strategy = "abort";
};

struct MergeState : public GlobalTableFunctionState {
	bool done = false;
};

static unique_ptr<FunctionData> MergeBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<MergeBindData>();
	data->source_branch = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->strategy = input.inputs[1].GetValue<string>();
	}
	names.emplace_back("source_branch");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("target_branch");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("lca_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("merge_commit_id");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("applied_changes");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("conflict_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("status");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> MergeInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<MergeState>();
}

static void MergeExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<MergeState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &bind = data_p.bind_data->Cast<MergeBindData>();
	auto r = BranchDiffMergeManager::MergeBranch(context, bind.source_branch, bind.strategy);
	FlatVector::Writer<string_t>(output.data[0], 1).WriteValue(string_t(r.source_branch));
	FlatVector::Writer<string_t>(output.data[1], 1).WriteValue(string_t(r.target_branch));
	FlatVector::Writer<uint64_t>(output.data[2], 1).WriteValue(r.lca_commit_id);
	FlatVector::Writer<uint64_t>(output.data[3], 1).WriteValue(r.merge_commit_id);
	FlatVector::Writer<uint64_t>(output.data[4], 1).WriteValue(r.applied_changes);
	FlatVector::Writer<uint64_t>(output.data[5], 1).WriteValue(r.conflict_count);
	FlatVector::Writer<string_t>(output.data[6], 1).WriteValue(string_t(r.status));
	output.CheckCardinality(1);
}

// --- merge_conflicts() ---
struct ConflictsState : public GlobalTableFunctionState {
	vector<BranchMergeConflict> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> ConflictsBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("pk_key");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("base_row");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("ours_row");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("theirs_row");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("resolution");
	return_types.emplace_back(LogicalType::VARCHAR);
	return nullptr;
}

static unique_ptr<GlobalTableFunctionState> ConflictsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<ConflictsState>();
	state->rows = BranchDiffMergeManager::GetLastMergeConflicts(context);
	return std::move(state);
}

static void ConflictsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<ConflictsState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto pk_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto base_w = FlatVector::Writer<string_t>(output.data[2], count);
		auto ours_w = FlatVector::Writer<string_t>(output.data[3], count);
		auto theirs_w = FlatVector::Writer<string_t>(output.data[4], count);
		auto res_w = FlatVector::Writer<string_t>(output.data[5], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			pk_w.WriteValue(string_t(r.pk_key));
			base_w.WriteValue(string_t(r.base_row));
			ours_w.WriteValue(string_t(r.ours_row));
			theirs_w.WriteValue(string_t(r.theirs_row));
			res_w.WriteValue(string_t(r.resolution));
		}
	}
	output.CheckCardinality(count);
}

// --- export_patch(from_ref, to_ref [, table_name]) ---
struct PatchState : public GlobalTableFunctionState {
	vector<BranchPatchStatement> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> PatchBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<DiffBindData>();
	data->from_ref = input.inputs[0].GetValue<string>();
	data->to_ref = input.inputs[1].GetValue<string>();
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	names.emplace_back("seq");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("stmt_type");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("sql");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> PatchInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<DiffBindData>();
	auto state = make_uniq<PatchState>();
	state->rows = BranchDiffMergeManager::ExportPatch(context, bind.from_ref, bind.to_ref, bind.table_filter);
	return std::move(state);
}

static void PatchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<PatchState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto seq_w = FlatVector::Writer<uint64_t>(output.data[0], count);
		auto tbl_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto type_w = FlatVector::Writer<string_t>(output.data[2], count);
		auto sql_w = FlatVector::Writer<string_t>(output.data[3], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			seq_w.WriteValue(r.seq);
			tbl_w.WriteValue(string_t(r.table_name));
			type_w.WriteValue(string_t(r.stmt_type));
			sql_w.WriteValue(string_t(r.sql));
		}
	}
	output.CheckCardinality(count);
}

// --- push_branch_to_pg(branch_ref [, write_conn [, table_name]]) ---
struct PushBindData : public TableFunctionData {
	string branch_ref;
	string write_conn;
	string table_filter;
};

struct PushState : public GlobalTableFunctionState {
	vector<BranchPushTableResult> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> PushBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<PushBindData>();
	data->branch_ref = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->write_conn = input.inputs[1].GetValue<string>();
	}
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("inserted_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("updated_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("deleted_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("ddl_statements");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("status");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> PushInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PushBindData>();
	auto state = make_uniq<PushState>();
	state->rows = BranchDiffMergeManager::PushBranchToPg(context, bind.branch_ref, bind.write_conn, bind.table_filter);
	return std::move(state);
}

static void PushExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<PushState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto ins_w = FlatVector::Writer<uint64_t>(output.data[1], count);
		auto upd_w = FlatVector::Writer<uint64_t>(output.data[2], count);
		auto del_w = FlatVector::Writer<uint64_t>(output.data[3], count);
		auto ddl_w = FlatVector::Writer<uint64_t>(output.data[4], count);
		auto st_w = FlatVector::Writer<string_t>(output.data[5], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			ins_w.WriteValue(r.inserted_rows);
			upd_w.WriteValue(r.updated_rows);
			del_w.WriteValue(r.deleted_rows);
			ddl_w.WriteValue(r.ddl_statements);
			st_w.WriteValue(string_t(r.status));
		}
	}
	output.CheckCardinality(count);
}

// --- dry_run_push_branch(branch_ref [, write_conn [, table_name]]) ---
struct DryRunPushState : public GlobalTableFunctionState {
	vector<BranchDryRunPushResult> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> DryRunPushBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = make_uniq<PushBindData>();
	data->branch_ref = input.inputs[0].GetValue<string>();
	if (input.inputs.size() >= 2 && !input.inputs[1].IsNull()) {
		data->write_conn = input.inputs[1].GetValue<string>();
	}
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("engine");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("inserted_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("updated_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("deleted_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("ddl_statements");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("conflict_count");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("status");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("details");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<GlobalTableFunctionState> DryRunPushInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PushBindData>();
	auto state = make_uniq<DryRunPushState>();
	state->rows =
	    BranchDiffMergeManager::DryRunPushBranch(context, bind.branch_ref, bind.write_conn, bind.table_filter);
	return std::move(state);
}

static void DryRunPushExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<DryRunPushState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto eng_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto ins_w = FlatVector::Writer<uint64_t>(output.data[2], count);
		auto upd_w = FlatVector::Writer<uint64_t>(output.data[3], count);
		auto del_w = FlatVector::Writer<uint64_t>(output.data[4], count);
		auto ddl_w = FlatVector::Writer<uint64_t>(output.data[5], count);
		auto conf_w = FlatVector::Writer<uint64_t>(output.data[6], count);
		auto st_w = FlatVector::Writer<string_t>(output.data[7], count);
		auto det_w = FlatVector::Writer<string_t>(output.data[8], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			eng_w.WriteValue(string_t(r.engine));
			ins_w.WriteValue(r.inserted_rows);
			upd_w.WriteValue(r.updated_rows);
			del_w.WriteValue(r.deleted_rows);
			ddl_w.WriteValue(r.ddl_statements);
			conf_w.WriteValue(r.conflict_count);
			st_w.WriteValue(string_t(r.status));
			det_w.WriteValue(string_t(r.details));
		}
	}
	output.CheckCardinality(count);
}

// --- export_branch_parquet / export_branch_iceberg(branch_ref, output_path [, table_name [, partition_by_csv]]) ---
struct ExportBranchBindData : public TableFunctionData {
	string branch_ref;
	string output_path;
	string table_filter;
	vector<string> partition_cols;
	bool to_iceberg = false;
};

struct ExportBranchState : public GlobalTableFunctionState {
	vector<BranchExportResult> rows;
	idx_t offset = 0;
};

static unique_ptr<FunctionData> ExportBranchBindCommon(ClientContext &context, TableFunctionBindInput &input,
                                                       vector<LogicalType> &return_types, vector<Identifier> &names,
                                                       bool to_iceberg) {
	auto data = make_uniq<ExportBranchBindData>();
	data->branch_ref = input.inputs[0].GetValue<string>();
	data->output_path = input.inputs[1].GetValue<string>();
	data->to_iceberg = to_iceberg;
	if (input.inputs.size() >= 3 && !input.inputs[2].IsNull()) {
		data->table_filter = input.inputs[2].GetValue<string>();
	}
	if (input.inputs.size() >= 4 && !input.inputs[3].IsNull()) {
		for (auto col : StringUtil::Split(input.inputs[3].GetValue<string>(), ',')) {
			StringUtil::Trim(col);
			if (!col.empty()) {
				data->partition_cols.push_back(std::move(col));
			}
		}
	}
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("format");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("output_path");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("exported_rows");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("files_written");
	return_types.emplace_back(LogicalType::UBIGINT);
	names.emplace_back("partition_columns");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("status");
	return_types.emplace_back(LogicalType::VARCHAR);
	return std::move(data);
}

static unique_ptr<FunctionData> ExportBranchParquetBind(ClientContext &context, TableFunctionBindInput &input,
                                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	return ExportBranchBindCommon(context, input, return_types, names, false);
}

static unique_ptr<FunctionData> ExportBranchIcebergBind(ClientContext &context, TableFunctionBindInput &input,
                                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	return ExportBranchBindCommon(context, input, return_types, names, true);
}

static unique_ptr<GlobalTableFunctionState> ExportBranchInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<ExportBranchBindData>();
	auto state = make_uniq<ExportBranchState>();
	if (bind.to_iceberg) {
		state->rows = BranchDiffMergeManager::ExportBranchToIceberg(context, bind.branch_ref, bind.output_path,
		                                                            bind.table_filter, bind.partition_cols);
	} else {
		state->rows = BranchDiffMergeManager::ExportBranchToParquet(context, bind.branch_ref, bind.output_path,
		                                                            bind.table_filter, bind.partition_cols);
	}
	return std::move(state);
}

static void ExportBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<ExportBranchState>();
	idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.offset);
	if (count == 0) {
		return;
	}
	{
		auto tbl_w = FlatVector::Writer<string_t>(output.data[0], count);
		auto fmt_w = FlatVector::Writer<string_t>(output.data[1], count);
		auto out_w = FlatVector::Writer<string_t>(output.data[2], count);
		auto rows_w = FlatVector::Writer<uint64_t>(output.data[3], count);
		auto files_w = FlatVector::Writer<uint64_t>(output.data[4], count);
		auto part_w = FlatVector::Writer<string_t>(output.data[5], count);
		auto st_w = FlatVector::Writer<string_t>(output.data[6], count);
		for (idx_t i = 0; i < count; i++) {
			auto &r = state.rows[state.offset++];
			tbl_w.WriteValue(string_t(r.table_name));
			fmt_w.WriteValue(string_t(r.format));
			out_w.WriteValue(string_t(r.output_path));
			rows_w.WriteValue(r.exported_rows);
			files_w.WriteValue(r.files_written);
			part_w.WriteValue(string_t(r.partition_columns));
			st_w.WriteValue(string_t(r.status));
		}
	}
	output.CheckCardinality(count);
}

} // namespace

void BranchDiffMergeManager::RegisterFunctions(BuiltinFunctions &set) {
	TableFunctionSet diff_set("diff");
	diff_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, DiffExecute, DiffBind, DiffInit));
	diff_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, DiffExecute,
	                                   DiffBind, DiffInit));
	set.AddFunction(diff_set);

	TableFunctionSet branch_diff_set("branch_diff");
	branch_diff_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, DiffExecute, DiffBind, DiffInit));
	branch_diff_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                          DiffExecute, DiffBind, DiffInit));
	set.AddFunction(branch_diff_set);

	TableFunctionSet merge_set("merge_branch");
	merge_set.AddFunction(TableFunction({LogicalType::VARCHAR}, MergeExecute, MergeBind, MergeInit));
	merge_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, MergeExecute, MergeBind, MergeInit));
	set.AddFunction(merge_set);

	TableFunction conflicts_fn("merge_conflicts", {}, ConflictsExecute, ConflictsBind, ConflictsInit);
	set.AddFunction(conflicts_fn);

	TableFunctionSet patch_set("export_patch");
	patch_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, PatchExecute, PatchBind, PatchInit));
	patch_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                    PatchExecute, PatchBind, PatchInit));
	set.AddFunction(patch_set);

	TableFunctionSet push_set("push_branch");
	push_set.AddFunction(TableFunction({LogicalType::VARCHAR}, PushExecute, PushBind, PushInit));
	push_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, PushExecute, PushBind, PushInit));
	push_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, PushExecute,
	                                   PushBind, PushInit));
	set.AddFunction(push_set);

	TableFunctionSet dry_run_push_set("dry_run_push_branch");
	dry_run_push_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR}, DryRunPushExecute, DryRunPushBind, DryRunPushInit));
	dry_run_push_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, DryRunPushExecute, DryRunPushBind, DryRunPushInit));
	dry_run_push_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                           DryRunPushExecute, DryRunPushBind, DryRunPushInit));
	set.AddFunction(dry_run_push_set);

	TableFunctionSet export_pq_set("export_branch_parquet");
	export_pq_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, ExportBranchExecute,
	                                        ExportBranchParquetBind, ExportBranchInit));
	export_pq_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                        ExportBranchExecute, ExportBranchParquetBind, ExportBranchInit));
	export_pq_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                  ExportBranchExecute, ExportBranchParquetBind, ExportBranchInit));
	set.AddFunction(export_pq_set);

	TableFunctionSet export_ice_set("export_branch_iceberg");
	export_ice_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR}, ExportBranchExecute,
	                                         ExportBranchIcebergBind, ExportBranchInit));
	export_ice_set.AddFunction(TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                         ExportBranchExecute, ExportBranchIcebergBind, ExportBranchInit));
	export_ice_set.AddFunction(
	    TableFunction({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                  ExportBranchExecute, ExportBranchIcebergBind, ExportBranchInit));
	set.AddFunction(export_ice_set);
}

} // namespace duckdb
