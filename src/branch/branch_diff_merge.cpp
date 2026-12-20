#include "duckdb/branch/branch_diff_merge.hpp"

#include "duckdb/branch/branch_manager.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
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
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <algorithm>
#include <set>

namespace duckdb {

namespace {

// Stores conflicts produced by the most recent MERGE BRANCH invocation for merge_conflicts().
mutex g_merge_conflict_lock;
vector<BranchMergeConflict> g_last_merge_conflicts;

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
	if (ref_name == active || StringUtil::CIEquals(ref_name, "HEAD")) {
		res.catalog = &storage.GetAttached().GetCatalog().Cast<DuckCatalog>();
		res.scan_context = &context;
		res.commit_id = bm.GetActiveHeadCommitId();
		res.is_active_live = true;
		return res;
	}
	branch_commit_id_t cid = INVALID_BRANCH_COMMIT_ID;
	if (!bm.TryResolveRef(ref_name, cid)) {
		throw InvalidInputException("Branch or commit ref \"%s\" does not exist", ref_name);
	}
	res.snapshot_owner = bm.GetSnapshotCatalog(cid);
	res.catalog = res.snapshot_owner.get();
	res.scan_context = nullptr;
	res.commit_id = cid;
	res.is_active_live = false;
	return res;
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
	auto pk_cols = ExtractNativePkColumns(table);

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
			// Native or frozen DuckDB table: compare materialized row maps locally.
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
	if (!bm.TryResolveRef(source_branch, theirs_commit_id)) {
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
		{
			lock_guard<mutex> guard(g_merge_conflict_lock);
			g_last_merge_conflicts.clear();
		}
		return result;
	}

	auto base_cat = bm.GetSnapshotCatalog(lca_commit_id);
	auto theirs_cat = bm.GetSnapshotCatalog(theirs_commit_id);
	auto ours_cat = bm.GetSnapshotCatalog(ours_commit_id);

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
	vector<string> planned_ddl;
	vector<PlannedDeltaWrite> planned_writes;
	vector<BranchMergeConflict> conflicts;

	for (auto &kv : theirs_tables) {
		const auto &tname = kv.first;
		auto &theirs_tbl = *kv.second;
		if (!PgOverlayHelpers::IsLivePgOverlay(theirs_tbl)) {
			continue;
		}
		auto oit = ours_tables.find(tname);
		if (oit == ours_tables.end() || !PgOverlayHelpers::IsLivePgOverlay(*oit->second)) {
			continue;
		}
		auto &ours_tbl = *oit->second;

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
		    base_tables.count(tname) ? PgOverlayHelpers::ReadDeltaMap(*base_cat, nullptr, tname) : PgOverlayDeltaMap();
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
				// Theirs reverted to PG base while ours kept base -> no-op; if ours had local change
				// and strategy == 'theirs', delete if local insert or write base_json back.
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
				// Convergent identical change on both branches.
				continue;
			}

			// True 3-way conflict on primary key.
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
	}

	{
		lock_guard<mutex> guard(g_merge_conflict_lock);
		g_last_merge_conflicts = conflicts;
	}

	result.conflict_count = conflicts.size();
	if (strategy == "abort" && !conflicts.empty()) {
		result.merge_commit_id = ours_commit_id;
		result.applied_changes = 0;
		result.status = "CONFLICT";
		return result;
	}

	// Apply planned DDL and delta records atomically via an internal connection so context stays clean for checkpoint.
	if (!planned_ddl.empty() || !planned_writes.empty()) {
		Connection merge_conn(Connection::CreateInternal(db.GetDatabase()));
		auto q_use = merge_conn.Query("USE " + SQLQuotedIdentifier::ToString(db.GetName().GetIdentifierName()) + ";");
		if (q_use->HasError()) {
			throw InternalException("Merge failed to select database \"%s\": %s", db.GetName().GetIdentifierName(),
			                        q_use->GetError());
		}
		for (auto &ddl : planned_ddl) {
			auto res = merge_conn.Query(ddl);
			if (res->HasError()) {
				throw InternalException("Merge failed executing DDL (%s): %s", ddl, res->GetError());
			}
		}
		if (!planned_writes.empty()) {
			merge_conn.BeginTransaction();
			try {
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
				merge_conn.Commit();
			} catch (...) {
				merge_conn.Rollback();
				throw;
			}
		}
	}

	auto merge_msg =
	    StringUtil::Format("Merge branch '%s' into '%s' (strategy=%s)", source_branch, target_branch, strategy);
	auto merge_commit = bm.CommitMerge(context, merge_msg, theirs_commit_id, "merge");

	result.merge_commit_id = merge_commit.commit_id;
	result.applied_changes = planned_ddl.size() + planned_writes.size();
	result.status = "MERGED";
	return result;
}

vector<BranchMergeConflict> BranchDiffMergeManager::GetLastMergeConflicts() {
	lock_guard<mutex> guard(g_merge_conflict_lock);
	return g_last_merge_conflicts;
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

	vector<BranchPatchStatement> ddl_stmts;
	vector<BranchPatchStatement> dml_stmts;
	bool has_engine = false;
	UpstreamEngineType patch_engine = UpstreamEngineType::POSTGRES;

	std::set<string> target_names;
	for (auto &kv : to_tables) {
		target_names.insert(kv.first);
	}

	for (auto &tname : target_names) {
		if (!table_filter.empty() && !StringUtil::CIEquals(tname, table_filter)) {
			continue;
		}
		auto &to_tbl = *to_tables.at(tname);
		if (!PgOverlayHelpers::IsLivePgOverlay(to_tbl)) {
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
		auto fit = from_tables.find(tname);
		if (fit != from_tables.end()) {
			for (auto &fc : fit->second->GetColumns().Physical()) {
				from_col_set.insert(fc.Name().GetIdentifierName());
			}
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
		PgOverlayDeltaMap from_delta =
		    (fit != from_tables.end() && PgOverlayHelpers::IsLivePgOverlay(*fit->second))
		        ? PgOverlayHelpers::ReadDeltaMap(*from_cat.catalog, from_cat.scan_context, tname)
		        : PgOverlayDeltaMap();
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
	if (patch_engine == UpstreamEngineType::ICEBERG) {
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
// PUSH BRANCH <branch_ref> [TO '<conn_str>'] [TABLE '<tbl>']
//===--------------------------------------------------------------------===//
vector<BranchPushTableResult> BranchDiffMergeManager::PushBranchToPg(ClientContext &context, const string &branch_ref,
                                                                     const string &write_conn_override,
                                                                     const string &table_filter) {
	auto &storage = GetBranchStorage(context);
	auto target_cat = ResolveCatalogForRef(context, storage, branch_ref);
	auto tables = ListMainTables(*target_cat.catalog, target_cat.scan_context);

	if (!write_conn_override.empty()) {
		UpstreamFactory::ValidateUriScheme(write_conn_override);
	}
	auto override_engine =
	    write_conn_override.empty() ? UpstreamEngineType::POSTGRES : DetectEngineTypeFromUri(write_conn_override);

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

	vector<string> conn_order;
	unordered_map<string, vector<PushWorkItem>> groups;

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
		auto delta = PgOverlayHelpers::ReadDeltaMap(*target_cat.catalog, target_cat.scan_context, tname);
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

		if (item.dml_ops.empty() && item.ddl_cols.empty()) {
			continue;
		}
		if (!write_conn_override.empty() && override_engine != cfg.engine) {
			throw InvalidInputException(
			    "Cannot PUSH %s overlay table \"%s\" to %s target URI; specify a matching URI or TABLE filter",
			    item_dialect.EngineName(), tname, UpstreamFactory::GetDialect(override_engine).EngineName());
		}

		string target_conn = write_conn_override.empty() ? cfg.conn_str : write_conn_override;
		if (groups.find(target_conn) == groups.end()) {
			conn_order.push_back(target_conn);
		}
		groups[target_conn].push_back(std::move(item));
	}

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

				auto commit_res = ice_client.CommitChanges(req);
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
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &r = state.rows[state.offset++];
		output.SetValue(0, count, Value(r.table_name));
		output.SetValue(1, count, Value(r.diff_type));
		output.SetValue(2, count, Value(r.pk_key));
		output.SetValue(3, count, r.from_is_null ? Value(LogicalType::VARCHAR) : Value(r.from_row));
		output.SetValue(4, count, r.to_is_null ? Value(LogicalType::VARCHAR) : Value(r.to_row));
		count++;
	}
	output.SetChildCardinality(count);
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
	output.SetValue(0, 0, Value(r.source_branch));
	output.SetValue(1, 0, Value(r.target_branch));
	output.SetValue(2, 0, Value::UBIGINT(r.lca_commit_id));
	output.SetValue(3, 0, Value::UBIGINT(r.merge_commit_id));
	output.SetValue(4, 0, Value::UBIGINT(r.applied_changes));
	output.SetValue(5, 0, Value::UBIGINT(r.conflict_count));
	output.SetValue(6, 0, Value(r.status));
	output.SetChildCardinality(1);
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
	state->rows = BranchDiffMergeManager::GetLastMergeConflicts();
	return std::move(state);
}

static void ConflictsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<ConflictsState>();
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &r = state.rows[state.offset++];
		output.SetValue(0, count, Value(r.table_name));
		output.SetValue(1, count, Value(r.pk_key));
		output.SetValue(2, count, Value(r.base_row));
		output.SetValue(3, count, Value(r.ours_row));
		output.SetValue(4, count, Value(r.theirs_row));
		output.SetValue(5, count, Value(r.resolution));
		count++;
	}
	output.SetChildCardinality(count);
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
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &r = state.rows[state.offset++];
		output.SetValue(0, count, Value::UBIGINT(r.seq));
		output.SetValue(1, count, Value(r.table_name));
		output.SetValue(2, count, Value(r.stmt_type));
		output.SetValue(3, count, Value(r.sql));
		count++;
	}
	output.SetChildCardinality(count);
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
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &r = state.rows[state.offset++];
		output.SetValue(0, count, Value(r.table_name));
		output.SetValue(1, count, Value::UBIGINT(r.inserted_rows));
		output.SetValue(2, count, Value::UBIGINT(r.updated_rows));
		output.SetValue(3, count, Value::UBIGINT(r.deleted_rows));
		output.SetValue(4, count, Value::UBIGINT(r.ddl_statements));
		output.SetValue(5, count, Value(r.status));
		count++;
	}
	output.SetChildCardinality(count);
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
}

} // namespace duckdb
