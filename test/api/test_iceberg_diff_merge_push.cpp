#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "httplib.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "test_helpers.hpp"
#include "yyjson.hpp"

#include <chrono>

namespace duckdb {
namespace {

using namespace duckdb_yyjson;

string MakeTempDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

IcebergSchema MakeOrderSchema() {
	IcebergSchema s;
	s.schema_id = 0;
	int32_t fid = 1;
	s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
	s.fields.push_back(IcebergField::FromDuckType("customer", LogicalType::VARCHAR, fid, false));
	s.fields.push_back(IcebergField::FromDuckType("amount", LogicalType::DOUBLE, fid, false));
	s.fields.push_back(IcebergField::FromDuckType("region", LogicalType::VARCHAR, fid, false));
	s.identifier_field_ids = {1};
	return s;
}

//! Embedded Apache Iceberg REST Catalog HTTP server implementing /v1/oauth/tokens, /v1/config,
//! namespaces, tables, load table, and OCC-enforced CommitTable POST.
class EmbeddedIcebergRestCatalog {
public:
	struct TableRecord {
		string ns;
		string name;
		string table_dir;
		string metadata_location;
		IcebergTableMetadata metadata;
		int64_t version = 1;
	};

	explicit EmbeddedIcebergRestCatalog(const string &expected_client_id = "", const string &expected_secret = "",
	                                    const string &issued_token = "")
	    : client_id(expected_client_id), client_secret(expected_secret), bearer_token(issued_token) {
	}

	~EmbeddedIcebergRestCatalog() {
		Stop();
	}

	void RegisterTable(const string &ns, const string &name, const string &table_dir,
	                   const IcebergLoadedTable &loaded) {
		lock_guard<mutex> g(lock);
		TableRecord rec;
		rec.ns = ns;
		rec.name = name;
		rec.table_dir = table_dir;
		rec.metadata_location = loaded.metadata_location;
		rec.metadata = loaded.metadata;
		rec.version = 1;
		tables[ns + "." + name] = std::move(rec);
		namespaces.insert(ns);
	}

	bool CheckAuth(const duckdb_httplib::Request &req, duckdb_httplib::Response &res) const {
		if (bearer_token.empty()) {
			return true;
		}
		auto auth = req.get_header_value("Authorization");
		if (auth != "Bearer " + bearer_token) {
			res.status = 401;
			res.set_content(R"({"error":{"message":"Unauthorized","type":"NotAuthorizedException","code":401}})",
			                "application/json");
			return false;
		}
		return true;
	}

	static vector<string> SplitPath(const string &path) {
		vector<string> parts;
		for (auto &seg : StringUtil::Split(path, '/')) {
			if (!seg.empty()) {
				parts.push_back(seg);
			}
		}
		return parts;
	}

	int Start() {
		server.Post("/v1/oauth/tokens", [this](const duckdb_httplib::Request &req, duckdb_httplib::Response &res) {
			if (req.body.find("client_id=" + client_id) != string::npos &&
			    req.body.find("client_secret=" + client_secret) != string::npos) {
				res.status = 200;
				res.set_content(StringUtil::Format(R"({"access_token":"%s","token_type":"bearer"})", bearer_token),
				                "application/json");
			} else {
				res.status = 401;
				res.set_content(R"({"error":"invalid_client"})", "application/json");
			}
		});

		server.Get("/v1/config", [this](const duckdb_httplib::Request &req, duckdb_httplib::Response &res) {
			if (!CheckAuth(req, res)) {
				return;
			}
			res.status = 200;
			res.set_content(R"({"defaults":{},"overrides":{"prefix":"prod"}})", "application/json");
		});

		server.Get("/v1/prod/namespaces", [this](const duckdb_httplib::Request &req, duckdb_httplib::Response &res) {
			if (!CheckAuth(req, res)) {
				return;
			}
			lock_guard<mutex> g(lock);
			vector<string> items;
			for (auto &ns : namespaces) {
				items.push_back("[\"" + ns + "\"]");
			}
			res.status = 200;
			res.set_content("{\"namespaces\":[" + StringUtil::Join(items, ",") + "]}", "application/json");
		});

		server.Get(R"(/v1/prod/namespaces/([^/]+)/tables)", [this](const duckdb_httplib::Request &req,
		                                                           duckdb_httplib::Response &res) {
			if (!CheckAuth(req, res)) {
				return;
			}
			auto parts = SplitPath(req.path);
			string ns = parts.size() >= 4 ? parts[3] : "";
			lock_guard<mutex> g(lock);
			vector<string> idents;
			for (auto &kv : tables) {
				if (kv.second.ns == ns) {
					idents.push_back(StringUtil::Format(R"({"namespace":["%s"],"name":"%s"})", ns, kv.second.name));
				}
			}
			res.status = 200;
			res.set_content("{\"identifiers\":[" + StringUtil::Join(idents, ",") + "]}", "application/json");
		});

		server.Get(R"(/v1/prod/namespaces/([^/]+)/tables/([^/]+))", [this](const duckdb_httplib::Request &req,
		                                                                   duckdb_httplib::Response &res) {
			if (!CheckAuth(req, res)) {
				return;
			}
			auto parts = SplitPath(req.path);
			string key = (parts.size() >= 6) ? (parts[3] + "." + parts[5]) : "";
			lock_guard<mutex> g(lock);
			auto it = tables.find(key);
			if (it == tables.end()) {
				res.status = 404;
				res.set_content(R"({"error":{"message":"Table not found","code":404}})", "application/json");
				return;
			}
			string mjson = IcebergMetadataCodec::WriteMetadataJson(it->second.metadata, false);
			string body = StringUtil::Format(R"({"metadata-location":"%s","metadata":%s})",
			                                 StringUtil::Replace(it->second.metadata_location, "\\", "/"), mjson);
			res.status = 200;
			res.set_content(body, "application/json");
		});

		server.Post(R"(/v1/prod/namespaces/([^/]+)/tables/([^/]+))", [this](const duckdb_httplib::Request &req,
		                                                                    duckdb_httplib::Response &res) {
			if (!CheckAuth(req, res)) {
				return;
			}
			auto parts = SplitPath(req.path);
			string key = (parts.size() >= 6) ? (parts[3] + "." + parts[5]) : "";
			lock_guard<mutex> g(lock);
			auto it = tables.find(key);
			if (it == tables.end()) {
				res.status = 404;
				res.set_content(R"({"error":{"message":"Table not found","code":404}})", "application/json");
				return;
			}
			auto &rec = it->second;

			yyjson_doc *doc = yyjson_read(req.body.data(), req.body.size(), 0);
			if (!doc) {
				res.status = 400;
				res.set_content(R"({"error":{"message":"Bad JSON","code":400}})", "application/json");
				return;
			}
			struct DocGuard {
				yyjson_doc *d;
				~DocGuard() {
					yyjson_doc_free(d);
				}
			} guard {doc};

			yyjson_val *root = yyjson_doc_get_root(doc);
			// 1. Validate requirements atomically!
			yyjson_val *reqs = yyjson_obj_get(root, "requirements");
			if (reqs && yyjson_is_arr(reqs)) {
				idx_t idx = 0, max = 0;
				yyjson_val *rv = nullptr;
				yyjson_arr_foreach(reqs, idx, max, rv) {
					yyjson_val *tv = yyjson_obj_get(rv, "type");
					string rtype = tv && yyjson_is_str(tv) ? yyjson_get_str(tv) : "";
					if (rtype == "assert-table-uuid") {
						string u = yyjson_get_str(yyjson_obj_get(rv, "uuid"));
						if (u != rec.metadata.table_uuid) {
							res.status = 409;
							res.set_content(R"({"error":{"message":"Table UUID mismatch","code":409}})",
							                "application/json");
							return;
						}
					} else if (rtype == "assert-ref-snapshot-id") {
						string ref_name = yyjson_get_str(yyjson_obj_get(rv, "ref"));
						yyjson_val *sid_v = yyjson_obj_get(rv, "snapshot-id");
						int64_t expected_sid = (sid_v && yyjson_is_int(sid_v)) ? yyjson_get_sint(sid_v) : -1;
						int64_t actual_sid = -1;
						if (ref_name == "main") {
							actual_sid = rec.metadata.current_snapshot_id;
						} else if (rec.metadata.refs.count(ref_name)) {
							actual_sid = rec.metadata.refs.at(ref_name).snapshot_id;
						}
						if (expected_sid != actual_sid) {
							res.status = 409;
							res.set_content(
							    StringUtil::Format(
							        R"({"error":{"message":"Snapshot ref '%s' expected %lld but actual %lld","code":409}})",
							        ref_name, expected_sid, actual_sid),
							    "application/json");
							return;
						}
					} else if (rtype == "assert-current-schema-id") {
						int32_t exp_sc = static_cast<int32_t>(yyjson_get_sint(yyjson_obj_get(rv, "current-schema-id")));
						if (exp_sc != rec.metadata.current_schema_id) {
							res.status = 409;
							res.set_content(R"({"error":{"message":"Schema ID mismatch","code":409}})",
							                "application/json");
							return;
						}
					}
				}
			}

			// 2. Apply updates!
			yyjson_val *updates = yyjson_obj_get(root, "updates");
			if (updates && yyjson_is_arr(updates)) {
				idx_t idx = 0, max = 0;
				yyjson_val *uv = nullptr;
				yyjson_arr_foreach(updates, idx, max, uv) {
					string act = yyjson_get_str(yyjson_obj_get(uv, "action"));
					if (act == "add-schema") {
						yyjson_val *sv = yyjson_obj_get(uv, "schema");
						char *raw = yyjson_val_write(sv, 0, nullptr);
						string wrapped = StringUtil::Format(
						    R"({"format-version":2,"table-uuid":"x","location":"x","schemas":[%s]})", raw);
						free(raw);
						auto tmp_m = IcebergMetadataCodec::ParseMetadataJson(wrapped);
						rec.metadata.schemas.push_back(tmp_m.schemas[0]);
						yyjson_val *lcid = yyjson_obj_get(uv, "last-column-id");
						if (lcid && yyjson_is_int(lcid)) {
							rec.metadata.last_column_id = static_cast<int32_t>(yyjson_get_sint(lcid));
						}
					} else if (act == "set-current-schema") {
						rec.metadata.current_schema_id =
						    static_cast<int32_t>(yyjson_get_sint(yyjson_obj_get(uv, "schema-id")));
					} else if (act == "add-snapshot") {
						yyjson_val *sv = yyjson_obj_get(uv, "snapshot");
						char *raw = yyjson_val_write(sv, 0, nullptr);
						string wrapped = StringUtil::Format(
						    R"({"format-version":2,"table-uuid":"x","location":"x","snapshots":[%s]})", raw);
						free(raw);
						auto tmp_m = IcebergMetadataCodec::ParseMetadataJson(wrapped);
						auto snap = tmp_m.snapshots[0];
						rec.metadata.last_sequence_number =
						    MaxValue<int64_t>(rec.metadata.last_sequence_number, snap.sequence_number);
						rec.metadata.snapshots.push_back(snap);
					} else if (act == "set-snapshot-ref") {
						string ref_name = yyjson_get_str(yyjson_obj_get(uv, "ref-name"));
						int64_t sid = yyjson_get_sint(yyjson_obj_get(uv, "snapshot-id"));
						string rtype = yyjson_get_str(yyjson_obj_get(uv, "type"));
						rec.metadata.refs[ref_name] = {sid, rtype, -1, -1, -1};
						if (ref_name == "main") {
							rec.metadata.current_snapshot_id = sid;
						}
					}
				}
			}

			// Persist updated metadata.json on disk for full fidelity
			rec.version++;
			string meta_dir = IcebergPathUtil::JoinPath(rec.table_dir, "metadata");
			string new_meta_file =
			    IcebergPathUtil::JoinPath(meta_dir, StringUtil::Format("v%lld.metadata.json", rec.version));
			string mjson = IcebergMetadataCodec::WriteMetadataJson(rec.metadata, true);
			{
				auto fs = FileSystem::CreateLocal();
				auto h = fs->OpenFile(new_meta_file,
				                      FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
				fs->Write(*h, &mjson[0], static_cast<int64_t>(mjson.size()), 0);
				h->Sync();
			}
			rec.metadata_location = new_meta_file;

			string compact = IcebergMetadataCodec::WriteMetadataJson(rec.metadata, false);
			res.status = 200;
			res.set_content(StringUtil::Format(R"({"metadata-location":"%s","metadata":%s})",
			                                   StringUtil::Replace(new_meta_file, "\\", "/"), compact),
			                "application/json");
		});

		int port = server.bind_to_any_port("127.0.0.1");
		REQUIRE(port > 0);
		worker = std::thread([this]() { server.listen_after_bind(); });
		while (!server.is_running()) {
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
		return port;
	}

	void Stop() {
		if (server.is_running()) {
			server.stop();
		}
		if (worker.joinable()) {
			worker.join();
		}
	}

private:
	string client_id;
	string client_secret;
	string bearer_token;
	mutex lock;
	std::set<string> namespaces;
	unordered_map<string, TableRecord> tables;
	duckdb_httplib::Server server;
	std::thread worker;
};

} // namespace

TEST_CASE("Iceberg DIFF, LCA 3-way MERGE, merge_conflicts, and EXPORT PATCH", "[iceberg_diff_merge_push]") {
	string tbl_dir = MakeTempDir("iceberg_diff_merge");
	auto schema = MakeOrderSchema();
	IcebergCatalogClient::CreateLocalTable(tbl_dir, schema,
	                                       {{{"id", Value::INTEGER(1)},
	                                         {"customer", Value("Alice")},
	                                         {"amount", Value::DOUBLE(100.0)},
	                                         {"region", Value("US")}},
	                                        {{"id", Value::INTEGER(2)},
	                                         {"customer", Value("Bob")},
	                                         {"amount", Value::DOUBLE(200.0)},
	                                         {"region", Value("EU")}},
	                                        {{"id", Value::INTEGER(3)},
	                                         {"customer", Value("Carol")},
	                                         {"amount", Value::DOUBLE(300.0)},
	                                         {"region", Value("AP")}}});

	string store_path = TestCreatePath("iceberg_diff_merge.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders';"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'base';"));

	// Branch A: update id=1, delete id=3, insert id=4, add column discount
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH branch_a;"));
	REQUIRE_NO_FAIL(con.Query("USE BRANCH branch_a;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE orders SET amount = 150.0 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM orders WHERE id = 3;"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO orders VALUES (4, 'Dave', 400.0, 'US');"));
	REQUIRE_NO_FAIL(con.Query("ALTER TABLE orders ADD COLUMN discount DOUBLE DEFAULT 0.05;"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'branch_a edits';"));

	// Branch B (from main): conflicting update on id=1 + non-conflicting update on id=2
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH branch_b FROM main;"));
	REQUIRE_NO_FAIL(con.Query("USE BRANCH branch_b;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE orders SET amount = 199.0 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE orders SET amount = 250.0 WHERE id = 2;"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'branch_b edits';"));

	// 1. DIFF('main', 'branch_a', 'orders')
	auto diff_res = con.Query("SELECT diff_type, pk_key FROM DIFF('main', 'branch_a', 'orders') ORDER BY pk_key;");
	REQUIRE_NO_FAIL(*diff_res);
	REQUIRE(diff_res->RowCount() == 3); // id=1 MODIFIED, id=3 DELETED, id=4 ADDED

	// 2. EXPORT PATCH FROM main TO branch_a
	auto patch_res = con.Query("EXPORT PATCH FROM main TO branch_a TABLE orders;");
	REQUIRE_NO_FAIL(*patch_res);
	REQUIRE(patch_res->RowCount() == 4); // 1 DDL + 3 DML (no PG BEGIN/COMMIT wrapper)
	REQUIRE(patch_res->Collection().GetValue(2, 0).GetValue<string>() == "DDL");
	REQUIRE(patch_res->Collection().GetValue(3, 0).GetValue<string>().find("ALTER TABLE") != string::npos);

	// 3. LCA 3-way MERGE (abort on conflict on id=1)
	REQUIRE_NO_FAIL(con.Query("USE BRANCH branch_a;"));
	auto abort_res = con.Query("MERGE BRANCH branch_b;");
	REQUIRE_NO_FAIL(*abort_res);
	REQUIRE(abort_res->Collection().GetValue(5, 0).GetValue<uint64_t>() == 1);
	REQUIRE(abort_res->Collection().GetValue(6, 0).GetValue<string>() == "CONFLICT");

	auto conf_res = con.Query("SELECT table_name, pk_key, resolution FROM merge_conflicts();");
	REQUIRE_NO_FAIL(*conf_res);
	REQUIRE(conf_res->RowCount() == 1);
	REQUIRE(conf_res->Collection().GetValue(0, 0).GetValue<string>() == "orders");
	REQUIRE(conf_res->Collection().GetValue(2, 0).GetValue<string>() == "UNRESOLVED");

	// Resolve with strategy 'theirs' -> id=1 becomes 199.0, id=2 becomes 250.0, id=3 stays deleted, id=4 stays added!
	auto merge_res = con.Query("MERGE BRANCH branch_b WITH STRATEGY 'theirs';");
	REQUIRE_NO_FAIL(*merge_res);
	REQUIRE(merge_res->Collection().GetValue(6, 0).GetValue<string>() == "MERGED");

	auto merged_rows = con.Query("SELECT id, amount, discount FROM orders ORDER BY id;");
	REQUIRE_NO_FAIL(*merged_rows);
	REQUIRE(merged_rows->RowCount() == 3);
	REQUIRE(merged_rows->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(merged_rows->Collection().GetValue(1, 0).GetValue<double>() == 199.0);
	REQUIRE(merged_rows->Collection().GetValue(0, 1).GetValue<int32_t>() == 2);
	REQUIRE(merged_rows->Collection().GetValue(1, 1).GetValue<double>() == 250.0);
	REQUIRE(merged_rows->Collection().GetValue(0, 2).GetValue<int32_t>() == 4);
	REQUIRE(merged_rows->Collection().GetValue(1, 2).GetValue<double>() == 400.0);
}

TEST_CASE("Iceberg atomic PUSH BRANCH (local filesystem, OCC conflict, WAP ref, and time-travel)",
          "[iceberg_diff_merge_push]") {
	string tbl_dir = MakeTempDir("iceberg_push_local");
	auto schema = MakeOrderSchema();
	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema,
	                                                      {{{"id", Value::INTEGER(1)},
	                                                        {"customer", Value("Alice")},
	                                                        {"amount", Value::DOUBLE(100.0)},
	                                                        {"region", Value("US")}},
	                                                       {{"id", Value::INTEGER(2)},
	                                                        {"customer", Value("Bob")},
	                                                        {"amount", Value::DOUBLE(200.0)},
	                                                        {"region", Value("EU")}},
	                                                       {{"id", Value::INTEGER(3)},
	                                                        {"customer", Value("Carol")},
	                                                        {"amount", Value::DOUBLE(300.0)},
	                                                        {"region", Value("AP")}}});
	int64_t snap1_id = created.metadata.current_snapshot_id;

	string store_a = TestCreatePath("iceberg_push_a.graft");
	string store_b = TestCreatePath("iceberg_push_b.graft");
	DeleteDatabase(store_a);
	DeleteDatabase(store_b);

	DuckDB db_a(store_a);
	Connection con_a(db_a);
	REQUIRE_NO_FAIL(con_a.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders';"));
	REQUIRE_NO_FAIL(con_a.Query("COMMIT BRANCH 'mount';"));

	// Concurrently mount same snapshot in store B to test OCC conflict later.
	DuckDB db_b(store_b);
	Connection con_b(db_b);
	REQUIRE_NO_FAIL(con_b.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders';"));
	REQUIRE_NO_FAIL(con_b.Query("COMMIT BRANCH 'mount';"));
	REQUIRE_NO_FAIL(con_b.Query("CREATE BRANCH stale_exp; USE BRANCH stale_exp;"));
	REQUIRE_NO_FAIL(con_b.Query("UPDATE orders SET amount = 999.0 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con_b.Query("COMMIT BRANCH 'stale edit';"));

	// Store A: full DML + DDL on branch exp
	REQUIRE_NO_FAIL(con_a.Query("CREATE BRANCH exp; USE BRANCH exp;"));
	REQUIRE_NO_FAIL(con_a.Query("UPDATE orders SET amount = 123.5 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con_a.Query("DELETE FROM orders WHERE id = 2;"));
	REQUIRE_NO_FAIL(con_a.Query("INSERT INTO orders VALUES (4, 'Dave', 450.0, 'US');"));
	REQUIRE_NO_FAIL(con_a.Query("ALTER TABLE orders ADD COLUMN discount DOUBLE DEFAULT 0.1;"));
	REQUIRE_NO_FAIL(con_a.Query("COMMIT BRANCH 'exp ready';"));

	// 1. First test WAP push to a named Iceberg branch (?ref=staging) without touching upstream main!
	auto wap_res = con_a.Query("PUSH BRANCH exp TO 'iceberg://" + tbl_dir + "?ref=staging';");
	REQUIRE_NO_FAIL(*wap_res);
	REQUIRE(wap_res->Collection().GetValue(1, 0).GetValue<uint64_t>() == 1); // inserted
	REQUIRE(wap_res->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1); // updated
	REQUIRE(wap_res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 1); // deleted
	REQUIRE(wap_res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 1); // ddl
	REQUIRE(wap_res->Collection().GetValue(5, 0).GetValue<string>() == "PUSHED");

	// Upstream main MUST still be at snap1_id, while ref 'staging' sees the pushed changes!
	{
		IcebergCatalogClient verify_client(IcebergUri::Parse("iceberg://" + tbl_dir));
		auto latest = verify_client.LoadTable("default", "orders");
		REQUIRE(latest.metadata.current_snapshot_id == snap1_id);
		REQUIRE(latest.metadata.refs.count("staging") == 1);
		REQUIRE(latest.metadata.refs["staging"].snapshot_id != snap1_id);
	}

	// Verify fresh mount of ?ref=staging sees pushed rows and evolved column!
	{
		string check_store = TestCreatePath("iceberg_check_wap.graft");
		DeleteDatabase(check_store);
		DuckDB check_db(check_store);
		Connection c(check_db);
		REQUIRE_NO_FAIL(c.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders&ref=staging';"));
		auto r = c.Query("SELECT id, customer, amount, discount FROM orders ORDER BY id;");
		REQUIRE_NO_FAIL(*r);
		REQUIRE(r->RowCount() == 3); // ids 1, 3, 4 (id=2 deleted via Position Delete File!)
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(r->Collection().GetValue(2, 0).GetValue<double>() == 123.5);
		REQUIRE(r->Collection().GetValue(3, 0).GetValue<double>() == 0.1);
		REQUIRE(r->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);
		REQUIRE(r->Collection().GetValue(2, 1).GetValue<double>() == 300.0);
		REQUIRE(r->Collection().GetValue(3, 1).IsNull()); // Untouched old Parquet file -> NULL for evolved column
		REQUIRE(r->Collection().GetValue(0, 2).GetValue<int32_t>() == 4);
		REQUIRE(r->Collection().GetValue(2, 2).GetValue<double>() == 450.0);
		REQUIRE(r->Collection().GetValue(3, 2).GetValue<double>() == 0.1);
	}

	// 2. Now push a clean branch (no schema conflict) to main, advancing main from snap1_id -> snap_main2.
	REQUIRE_NO_FAIL(con_a.Query("CREATE BRANCH exp_main FROM main; USE BRANCH exp_main;"));
	REQUIRE_NO_FAIL(con_a.Query("UPDATE orders SET amount = 111.0 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con_a.Query("COMMIT BRANCH 'update main';"));
	auto push_main = con_a.Query("PUSH BRANCH exp_main;");
	REQUIRE_NO_FAIL(*push_main);
	REQUIRE(push_main->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1);
	REQUIRE(push_main->Collection().GetValue(5, 0).GetValue<string>() == "PUSHED");

	// 3. Store B (still pinned to snap1_id) MUST fail with OCC conflict!
	auto occ_fail = con_b.Query("PUSH BRANCH stale_exp;");
	REQUIRE(occ_fail->HasError());
	REQUIRE(occ_fail->GetError().find("OCC conflict") != string::npos);

	// 4. Historical snapshot time-travel on snap1_id STILL sees original amount = 100.0!
	{
		string tt_store = TestCreatePath("iceberg_tt.graft");
		DeleteDatabase(tt_store);
		DuckDB tt_db(tt_store);
		Connection c(tt_db);
		REQUIRE_NO_FAIL(
		    c.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders&snapshot=" + to_string(snap1_id) + "';"));
		auto r = c.Query("SELECT amount FROM orders WHERE id = 1;");
		REQUIRE_NO_FAIL(*r);
		REQUIRE(r->RowCount() == 1);
		REQUIRE(r->Collection().GetValue(0, 0).GetValue<double>() == 100.0);
	}
}

TEST_CASE("Iceberg REST Catalog end-to-end: OAuth2, MOUNT, branch DML/DDL, atomic PUSH, and 409 OCC",
          "[iceberg_diff_merge_push]") {
	string tbl_dir = MakeTempDir("iceberg_rest_orders");
	auto schema = MakeOrderSchema();
	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema,
	                                                      {{{"id", Value::INTEGER(1)},
	                                                        {"customer", Value("Alice")},
	                                                        {"amount", Value::DOUBLE(50.0)},
	                                                        {"region", Value("US")}},
	                                                       {{"id", Value::INTEGER(2)},
	                                                        {"customer", Value("Bob")},
	                                                        {"amount", Value::DOUBLE(80.0)},
	                                                        {"region", Value("EU")}}});

	EmbeddedIcebergRestCatalog rest("graft_client", "graft_secret", "tok_live_xyz");
	rest.RegisterTable("sales", "orders", tbl_dir, created);
	int port = rest.Start();

	string rest_uri = StringUtil::Format("iceberg+rest://graft_client:graft_secret@127.0.0.1:%d?warehouse=demo", port);

	string store1 = TestCreatePath("iceberg_rest_s1.graft");
	string store2 = TestCreatePath("iceberg_rest_s2.graft");
	DeleteDatabase(store1);
	DeleteDatabase(store2);

	DuckDB db1(store1);
	Connection con1(db1);
	auto m1 = con1.Query("MOUNT '" + rest_uri + "' SCHEMA 'sales';");
	REQUIRE_NO_FAIL(*m1);
	REQUIRE(m1->RowCount() == 1);
	REQUIRE(m1->Collection().GetValue(0, 0).GetValue<string>() == "orders");
	REQUIRE(m1->Collection().GetValue(1, 0).GetValue<string>() == "sales");
	REQUIRE_NO_FAIL(con1.Query("COMMIT BRANCH 'mount rest';"));

	// Concurrent client mounting the same REST snapshot
	DuckDB db2(store2);
	Connection con2(db2);
	REQUIRE_NO_FAIL(con2.Query("MOUNT '" + rest_uri + "' SCHEMA 'sales';"));
	REQUIRE_NO_FAIL(con2.Query("COMMIT BRANCH 'mount rest 2';"));
	REQUIRE_NO_FAIL(con2.Query("CREATE BRANCH c2; USE BRANCH c2;"));
	REQUIRE_NO_FAIL(con2.Query("UPDATE orders SET amount = 777.0 WHERE id = 2;"));
	REQUIRE_NO_FAIL(con2.Query("COMMIT BRANCH 'c2 edit';"));

	// Client 1 branches, edits, evolves schema, and pushes atomically to REST Catalog!
	REQUIRE_NO_FAIL(con1.Query("CREATE BRANCH promo; USE BRANCH promo;"));
	REQUIRE_NO_FAIL(con1.Query("UPDATE orders SET amount = 45.0 WHERE id = 1;"));
	REQUIRE_NO_FAIL(con1.Query("DELETE FROM orders WHERE id = 2;"));
	REQUIRE_NO_FAIL(con1.Query("INSERT INTO orders VALUES (3, 'Eve', 300.0, 'AP');"));
	REQUIRE_NO_FAIL(con1.Query("ALTER TABLE orders ADD COLUMN coupon VARCHAR DEFAULT 'WELCOME';"));
	REQUIRE_NO_FAIL(con1.Query("COMMIT BRANCH 'promo changes';"));

	auto push_res = con1.Query("PUSH BRANCH promo;");
	REQUIRE_NO_FAIL(*push_res);
	REQUIRE(push_res->Collection().GetValue(1, 0).GetValue<uint64_t>() == 1); // inserted
	REQUIRE(push_res->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1); // updated
	REQUIRE(push_res->Collection().GetValue(3, 0).GetValue<uint64_t>() == 1); // deleted
	REQUIRE(push_res->Collection().GetValue(4, 0).GetValue<uint64_t>() == 1); // ddl
	REQUIRE(push_res->Collection().GetValue(5, 0).GetValue<string>() == "PUSHED");

	// Client 2 pushing stale branch MUST receive HTTP 409 -> OCC conflict!
	auto occ_res = con2.Query("PUSH BRANCH c2;");
	REQUIRE(occ_res->HasError());
	REQUIRE(occ_res->GetError().find("OCC conflict") != string::npos);

	// Fresh Client 3 mounts from REST Catalog and verifies all pushed data & evolved column!
	{
		string store3 = TestCreatePath("iceberg_rest_s3.graft");
		DeleteDatabase(store3);
		DuckDB db3(store3);
		Connection con3(db3);
		REQUIRE_NO_FAIL(con3.Query("MOUNT '" + rest_uri + "' SCHEMA 'sales';"));
		auto rows = con3.Query("SELECT id, customer, amount, coupon FROM orders ORDER BY id;");
		REQUIRE_NO_FAIL(*rows);
		REQUIRE(rows->RowCount() == 2); // id=1 (45.0, 'WELCOME'), id=3 (300.0, 'WELCOME')
		REQUIRE(rows->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(rows->Collection().GetValue(2, 0).GetValue<double>() == 45.0);
		REQUIRE(rows->Collection().GetValue(3, 0).GetValue<string>() == "WELCOME");
		REQUIRE(rows->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);
		REQUIRE(rows->Collection().GetValue(1, 1).GetValue<string>() == "Eve");
		REQUIRE(rows->Collection().GetValue(2, 1).GetValue<double>() == 300.0);
		REQUIRE(rows->Collection().GetValue(3, 1).GetValue<string>() == "WELCOME");
	}

	rest.Stop();
}

TEST_CASE("Partitioned Iceberg table MOUNT, branch DML, and PUSH BRANCH", "[iceberg_diff_merge_push]") {
	string tbl_dir = MakeTempDir("iceberg_partitioned");
	auto schema = MakeOrderSchema();
	IcebergPartitionSpec part_spec;
	part_spec.spec_id = 0;
	part_spec.fields.push_back({4 /* region field_id */, 1000, "region", "identity"});

	IcebergCatalogClient::CreateLocalTable(tbl_dir, schema,
	                                       {{{"id", Value::INTEGER(1)},
	                                         {"customer", Value("Alice")},
	                                         {"amount", Value::DOUBLE(10.0)},
	                                         {"region", Value("US")}},
	                                        {{"id", Value::INTEGER(2)},
	                                         {"customer", Value("Bob")},
	                                         {"amount", Value::DOUBLE(20.0)},
	                                         {"region", Value("EU")}}},
	                                       part_spec);

	string store = TestCreatePath("iceberg_part.graft");
	DeleteDatabase(store);
	DuckDB db(store);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders';"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'init';"));
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH exp; USE BRANCH exp;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE orders SET amount = 25.0 WHERE id = 2;"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO orders VALUES (3, 'Cara', 30.0, 'AP');"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'part edits';"));
	auto pres = con.Query("PUSH BRANCH exp;");
	REQUIRE_NO_FAIL(*pres);
	REQUIRE(pres->Collection().GetValue(5, 0).GetValue<string>() == "PUSHED");

	string verify_store = TestCreatePath("iceberg_part_verify.graft");
	DeleteDatabase(verify_store);
	DuckDB vdb(verify_store);
	Connection vc(vdb);
	REQUIRE_NO_FAIL(vc.Query("MOUNT 'iceberg://" + tbl_dir + "?table=orders';"));
	auto res = vc.Query("SELECT id, amount, region FROM orders ORDER BY id;");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->RowCount() == 3);
	REQUIRE(res->Collection().GetValue(1, 0).GetValue<double>() == 10.0);
	REQUIRE(res->Collection().GetValue(2, 0).GetValue<string>() == "US");
	REQUIRE(res->Collection().GetValue(1, 1).GetValue<double>() == 25.0);
	REQUIRE(res->Collection().GetValue(2, 1).GetValue<string>() == "EU");
	REQUIRE(res->Collection().GetValue(1, 2).GetValue<double>() == 30.0);
	REQUIRE(res->Collection().GetValue(2, 2).GetValue<string>() == "AP");
}

} // namespace duckdb
