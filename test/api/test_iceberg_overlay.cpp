#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/iceberg/avro_ocf.hpp"
#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/branch/iceberg/iceberg_metadata.hpp"
#include "duckdb/branch/pg_overlay/pg_overlay.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/windows_undefs.hpp"
#include "miniz.hpp"
#include "test_helpers.hpp"

#include <cstring>

namespace duckdb {
namespace {

string MakeTempIcebergDir(const string &prefix) {
	RandomEngine rng;
	string base = TestCreatePath(prefix + "_" + UUID::ToString(UUID::GenerateRandomUUID(rng)).substr(0, 8));
	auto fs = FileSystem::CreateLocal();
	fs->CreateDirectoriesRecursive(base);
	return base;
}

IcebergSchema MakeProductsSchema(bool with_identifier_ids = true) {
	IcebergSchema s;
	s.schema_id = 0;
	int32_t next_id = 1;
	s.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, next_id, true));
	s.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, next_id, false));
	s.fields.push_back(IcebergField::FromDuckType("price", LogicalType::DOUBLE, next_id, false));
	s.fields.push_back(IcebergField::FromDuckType("note", LogicalType::VARCHAR, next_id, false));
	if (with_identifier_ids) {
		s.identifier_field_ids = {1};
	}
	return s;
}

//! Encodes a raw buffer as a valid Snappy literal-only stream + 4-byte BE CRC32 (Avro snappy codec format).
string BuildSnappyAvroBlock(const string &raw) {
	string out;
	// Varint uncompressed length
	uint64_t n = raw.size();
	while (n >= 0x80) {
		out.push_back(static_cast<char>((n & 0x7F) | 0x80));
		n >>= 7;
	}
	out.push_back(static_cast<char>(n));

	// Emit literals in chunks of <= 60 bytes (tag_type = 0, len_code = chunk_len - 1)
	idx_t off = 0;
	while (off < raw.size()) {
		idx_t chunk = MinValue<idx_t>(60, raw.size() - off);
		uint8_t tag = static_cast<uint8_t>((chunk - 1) << 2);
		out.push_back(static_cast<char>(tag));
		out.append(raw.data() + off, chunk);
		off += chunk;
	}

	uint32_t crc = static_cast<uint32_t>(
	    duckdb_miniz::mz_crc32(MZ_CRC32_INIT, reinterpret_cast<const unsigned char *>(raw.data()), raw.size()));
	out.push_back(static_cast<char>((crc >> 24) & 0xFF));
	out.push_back(static_cast<char>((crc >> 16) & 0xFF));
	out.push_back(static_cast<char>((crc >> 8) & 0xFF));
	out.push_back(static_cast<char>(crc & 0xFF));
	return out;
}

void WriteZigzag(string &out, int64_t v) {
	uint64_t mask = (v < 0) ? ~uint64_t(0) : uint64_t(0);
	uint64_t u = (static_cast<uint64_t>(v) << 1) ^ mask;
	while ((u & ~0x7FULL) != 0) {
		out.push_back(static_cast<char>((u & 0x7F) | 0x80));
		u >>= 7;
	}
	out.push_back(static_cast<char>(u & 0x7F));
}

void WriteAvroString(string &out, const string &s) {
	WriteZigzag(out, static_cast<int64_t>(s.size()));
	out.append(s);
}

void WriteTextFile(const string &path, const string &content) {
	auto fs = FileSystem::CreateLocal();
	auto handle = fs->OpenFile(path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW);
	string buf = content;
	if (!buf.empty()) {
		fs->Write(*handle, &buf[0], static_cast<int64_t>(buf.size()), 0);
	}
	handle->Sync();
}

} // namespace

TEST_CASE("Avro OCF roundtrip across codecs, unions, maps, arrays, and snappy", "[iceberg_overlay]") {
	const string schema_json = R"({
		"type": "record",
		"name": "test_rec",
		"namespace": "graft.test",
		"fields": [
			{"name": "b", "type": "boolean"},
			{"name": "i", "type": "int"},
			{"name": "l", "type": "long"},
			{"name": "f", "type": "float"},
			{"name": "d", "type": "double"},
			{"name": "s", "type": "string"},
			{"name": "raw", "type": "bytes"},
			{"name": "opt_str", "type": ["null", "string"], "default": null},
			{"name": "arr", "type": {"type": "array", "items": "int"}},
			{"name": "mp", "type": {"type": "map", "values": "long"}},
			{"name": "fx", "type": {"type": "fixed", "name": "f4", "size": 4}},
			{"name": "en", "type": {"type": "enum", "name": "color", "symbols": ["RED", "GREEN", "BLUE"]}}
		]
	})";

	vector<AvroValue> records;
	{
		AvroValue en;
		en.kind = AvroTypeKind::ENUM;
		en.int_val = 2;
		en.str_val = "BLUE";
		records.push_back(AvroValue::MakeRecord({
		    {"b", AvroValue::MakeBool(true)},
		    {"i", AvroValue::MakeInt(-42)},
		    {"l", AvroValue::MakeLong(NumericLimits<int64_t>::Minimum())},
		    {"f", AvroValue::MakeFloat(3.5f)},
		    {"d", AvroValue::MakeDouble(-12345.6789)},
		    {"s", AvroValue::MakeString("hello iceberg")},
		    {"raw", AvroValue::MakeBytes(string("\x00\x01\xFE\xFF", 4))},
		    {"opt_str", AvroValue::MakeString("present")},
		    {"arr", AvroValue::MakeArray({AvroValue::MakeInt(10), AvroValue::MakeInt(20)})},
		    {"mp", AvroValue::MakeMap({{"k1", AvroValue::MakeLong(100)}, {"k2", AvroValue::MakeLong(-999)}})},
		    {"fx", AvroValue::MakeFixed("ABCD")},
		    {"en", en},
		}));
	}
	{
		AvroValue en;
		en.kind = AvroTypeKind::ENUM;
		en.int_val = 0;
		en.str_val = "RED";
		records.push_back(AvroValue::MakeRecord({
		    {"b", AvroValue::MakeBool(false)},
		    {"i", AvroValue::MakeInt(0)},
		    {"l", AvroValue::MakeLong(NumericLimits<int64_t>::Maximum())},
		    {"f", AvroValue::MakeFloat(0.0f)},
		    {"d", AvroValue::MakeDouble(0.0)},
		    {"s", AvroValue::MakeString("")},
		    {"raw", AvroValue::MakeBytes("")},
		    {"opt_str", AvroValue::MakeNull()},
		    {"arr", AvroValue::MakeArray({})},
		    {"mp", AvroValue::MakeMap({})},
		    {"fx", AvroValue::MakeFixed("WXYZ")},
		    {"en", en},
		}));
	}

	unordered_map<string, string> meta = {{"format-version", "2"}, {"content", "data"}};
	for (const string &codec : vector<string> {"null", "deflate", "zstandard"}) {
		string ocf = AvroOcfCodec::WriteBuffer(schema_json, records, meta, codec);
		auto parsed = AvroOcfCodec::ReadBuffer(ocf);
		REQUIRE(parsed.codec == codec);
		REQUIRE(parsed.metadata["format-version"] == "2");
		REQUIRE(parsed.metadata["content"] == "data");
		REQUIRE(parsed.records.size() == 2);

		bool b0 = false;
		int64_t i0 = 0, l0 = 0;
		string s0, opt0, raw0;
		REQUIRE(parsed.records[0].TryGetBool("b", b0));
		REQUIRE(b0 == true);
		REQUIRE(parsed.records[0].TryGetInt("i", i0));
		REQUIRE(i0 == -42);
		REQUIRE(parsed.records[0].TryGetInt("l", l0));
		REQUIRE(l0 == NumericLimits<int64_t>::Minimum());
		REQUIRE(parsed.records[0].TryGetString("s", s0));
		REQUIRE(s0 == "hello iceberg");
		REQUIRE(parsed.records[0].TryGetString("opt_str", opt0));
		REQUIRE(opt0 == "present");
		REQUIRE(parsed.records[0].TryGetBytes("raw", raw0));
		REQUIRE(raw0 == string("\x00\x01\xFE\xFF", 4));
		REQUIRE(parsed.records[0].FindField("arr")->array_val.size() == 2);
		REQUIRE(parsed.records[0].FindField("en")->str_val == "BLUE");

		int64_t l1 = 0;
		REQUIRE(parsed.records[1].TryGetInt("l", l1));
		REQUIRE(l1 == NumericLimits<int64_t>::Maximum());
		REQUIRE(parsed.records[1].FindField("opt_str")->IsNull());
	}

	// Verify Avro snappy codec decoding + negative array block count + CRC32 validation.
	const string snappy_schema =
	    R"({"type":"record","name":"r","fields":[{"name":"nums","type":{"type":"array","items":"int"}}]})";
	string raw_rec;
	// Negative count (-2) followed by block byte size, then two ints (7 and 99), then 0 terminator.
	string arr_items;
	WriteZigzag(arr_items, 7);
	WriteZigzag(arr_items, 99);
	WriteZigzag(raw_rec, -2);
	WriteZigzag(raw_rec, static_cast<int64_t>(arr_items.size()));
	raw_rec.append(arr_items);
	WriteZigzag(raw_rec, 0);

	string snappy_block = BuildSnappyAvroBlock(raw_rec);
	string sync = "0123456789ABCDEF";

	string ocf;
	ocf.append("Obj\x01", 4);
	WriteZigzag(ocf, 2);
	WriteAvroString(ocf, "avro.schema");
	WriteAvroString(ocf, snappy_schema);
	WriteAvroString(ocf, "avro.codec");
	WriteAvroString(ocf, "snappy");
	WriteZigzag(ocf, 0);
	ocf.append(sync);
	WriteZigzag(ocf, 1);
	WriteZigzag(ocf, static_cast<int64_t>(snappy_block.size()));
	ocf.append(snappy_block);
	ocf.append(sync);

	auto decoded_snappy = AvroOcfCodec::ReadBuffer(ocf);
	REQUIRE(decoded_snappy.codec == "snappy");
	REQUIRE(decoded_snappy.records.size() == 1);
	auto *arr_f = decoded_snappy.records[0].FindField("nums").get();
	REQUIRE(arr_f != nullptr);
	REQUIRE(arr_f->array_val.size() == 2);
	REQUIRE(arr_f->array_val[0].int_val == 7);
	REQUIRE(arr_f->array_val[1].int_val == 99);

	// Corrupt CRC32 must fail cleanly.
	string bad_ocf = ocf;
	bad_ocf[bad_ocf.size() - 17] ^= 0x01;
	REQUIRE_THROWS(AvroOcfCodec::ReadBuffer(bad_ocf));

	// Verify Snappy back-reference copy including overlapping RLE copy (offset < length).
	const string rle_schema = R"({"type":"record","name":"rle","fields":[{"name":"txt","type":"string"}]})";
	string expected_str = "ABABABABAB";
	string raw_rle_rec;
	WriteAvroString(raw_rle_rec, expected_str); // 1-byte len (20 -> 0x14) + "ABABABABAB" (11 bytes total)

	string snappy_rle;
	snappy_rle.push_back(static_cast<char>(raw_rle_rec.size())); // uncompressed length = 11
	// Literal 3 bytes: length prefix + "AB" (tag = (3-1)<<2 = 0x08)
	snappy_rle.push_back(static_cast<char>(0x08));
	snappy_rle.append(raw_rle_rec.data(), 3);
	// 1-byte copy: copy 8 bytes from offset 2 -> overlapping RLE repeating "AB" 4 more times!
	// tag_type=1, len=8 => ((8-4)<<2) | 1 = 0x11, offset=2
	snappy_rle.push_back(static_cast<char>(0x11));
	snappy_rle.push_back(static_cast<char>(0x02));
	uint32_t rle_crc = static_cast<uint32_t>(duckdb_miniz::mz_crc32(
	    MZ_CRC32_INIT, reinterpret_cast<const unsigned char *>(raw_rle_rec.data()), raw_rle_rec.size()));
	snappy_rle.push_back(static_cast<char>((rle_crc >> 24) & 0xFF));
	snappy_rle.push_back(static_cast<char>((rle_crc >> 16) & 0xFF));
	snappy_rle.push_back(static_cast<char>((rle_crc >> 8) & 0xFF));
	snappy_rle.push_back(static_cast<char>(rle_crc & 0xFF));

	string rle_ocf;
	rle_ocf.append("Obj\x01", 4);
	WriteZigzag(rle_ocf, 2);
	WriteAvroString(rle_ocf, "avro.schema");
	WriteAvroString(rle_ocf, rle_schema);
	WriteAvroString(rle_ocf, "avro.codec");
	WriteAvroString(rle_ocf, "snappy");
	WriteZigzag(rle_ocf, 0);
	rle_ocf.append(sync);
	WriteZigzag(rle_ocf, 1);
	WriteZigzag(rle_ocf, static_cast<int64_t>(snappy_rle.size()));
	rle_ocf.append(snappy_rle);
	rle_ocf.append(sync);

	auto decoded_rle = AvroOcfCodec::ReadBuffer(rle_ocf);
	REQUIRE(decoded_rle.records.size() == 1);
	string got_rle;
	REQUIRE(decoded_rle.records[0].TryGetString("txt", got_rle));
	REQUIRE(got_rle == expected_str);
}

TEST_CASE("Iceberg Appendix D bounds codec and URI parsing", "[iceberg_overlay]") {
	// Primitives & logical types roundtrip
	auto check_bound = [](const Value &v, const LogicalType &t) {
		string enc = IcebergBoundsCodec::EncodeValue(v, t);
		Value dec = IcebergBoundsCodec::DecodeValue(enc, t);
		REQUIRE(!dec.IsNull());
		REQUIRE(dec == v);
	};

	check_bound(Value::BOOLEAN(true), LogicalType::BOOLEAN);
	check_bound(Value::INTEGER(-12345), LogicalType::INTEGER);
	check_bound(Value::BIGINT(9876543210123LL), LogicalType::BIGINT);
	check_bound(Value::FLOAT(1.25f), LogicalType::FLOAT);
	check_bound(Value::DOUBLE(-99.5), LogicalType::DOUBLE);
	check_bound(Value::DATE(Date::FromDate(2026, 12, 19)), LogicalType::DATE);
	check_bound(Value::TIME(Time::FromTime(14, 30, 15, 123456)), LogicalType::TIME);
	check_bound(Value::TIMESTAMP(Timestamp::FromDatetime(Date::FromDate(2026, 12, 19), Time::FromTime(8, 0, 0, 500))),
	            LogicalType::TIMESTAMP);
	check_bound(Value::DECIMAL(int64_t(123456), 10, 2), LogicalType::DECIMAL(10, 2));
	check_bound(Value::DECIMAL(int64_t(-98765), 10, 2), LogicalType::DECIMAL(10, 2));
	check_bound(Value::DECIMAL(int64_t(0), 10, 2), LogicalType::DECIMAL(10, 2));
	check_bound(Value::UUID("550e8400-e29b-41d4-a716-446655440000"), LogicalType::UUID);
	check_bound(Value("hello"), LogicalType::VARCHAR);
	check_bound(Value(""), LogicalType::VARCHAR);
	check_bound(Value::BLOB_RAW(string("\xDE\xAD\xBE\xEF", 4)), LogicalType::BLOB);

	// URI parsing & secret redaction
	auto local_u = IcebergUri::Parse("iceberg:///C:/data/my_table?snapshot=42&key=id,tenant_id");
	REQUIRE(!local_u.is_rest);
	REQUIRE(local_u.local_path == "C:/data/my_table");
	REQUIRE(local_u.snapshot_id == 42);
	REQUIRE(local_u.key_columns == vector<string>({"id", "tenant_id"}));

	auto rest_u =
	    IcebergUri::Parse("iceberg+rest://alice:supersecret@127.0.0.1:8181/prod?schema=sales&token=tok123&ref=dev");
	REQUIRE(rest_u.is_rest);
	REQUIRE(rest_u.host == "127.0.0.1");
	REQUIRE(rest_u.port == 8181);
	REQUIRE(rest_u.user == "alice");
	REQUIRE(rest_u.password == "supersecret");
	REQUIRE(rest_u.token == "tok123");
	REQUIRE(rest_u.prefix == "prod");
	REQUIRE(rest_u.schema == "sales");
	REQUIRE(rest_u.ref == "dev");
	string redacted = rest_u.ToRedactedString();
	REQUIRE(redacted.find("supersecret") == string::npos);
	REQUIRE(redacted.find("tok123") == string::npos);
}

TEST_CASE("Iceberg manifest min/max file pruning skips disjoint Parquet files", "[iceberg_overlay]") {
	string tbl_dir = MakeTempIcebergDir("iceberg_prune");
	auto schema = MakeProductsSchema(true);

	// File 1: ids 1..5
	vector<unordered_map<string, Value>> batch1;
	for (int i = 1; i <= 5; i++) {
		batch1.push_back({{"id", Value::INTEGER(i)},
		                  {"name", Value("item_" + to_string(i))},
		                  {"price", Value::DOUBLE(i * 10.0)},
		                  {"note", Value("non_null_" + to_string(i))}});
	}
	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema, batch1);

	// Append File 2 (ids 11..15) and File 3 (ids 21..25) via CommitChanges so we have 3 distinct Parquet data files.
	IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));
	auto append_batch = [&](int64_t base_snap, int start_id, int end_id) {
		IcebergCommitRequest req;
		req.namespace_name = "default";
		req.table_name = IcebergPathUtil::BaseName(tbl_dir);
		req.table_location = created.table_location;
		req.base_snapshot_id = base_snap;
		req.base_schema_id = 0;
		req.pk_columns = {"id"};
		req.orig_upstream_columns = {"id", "name", "price", "note"};
		for (int i = start_id; i <= end_id; i++) {
			IcebergCommitRowChange ch;
			ch.kind = IcebergCommitRowChange::Kind::INSERT;
			ch.new_row_vals = {{"id", Value::INTEGER(i)},
			                   {"name", Value("item_" + to_string(i))},
			                   {"price", Value::DOUBLE(i * 10.0)},
			                   {"note", Value("non_null_" + to_string(i))}};
			ch.pk_key = PgOverlayHelpers::ComputePkKey(req.pk_columns, ch.new_row_vals);
			req.row_changes.push_back(std::move(ch));
		}
		return client.CommitChanges(req);
	};

	auto c2 = append_batch(created.metadata.current_snapshot_id, 11, 15);
	auto c3 = append_batch(c2.new_snapshot_id, 21, 25);
	REQUIRE(c3.data_files_written == 1);

	string store_path = TestCreatePath("iceberg_prune_store.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

	// Filter matching only File 2 (ids 11..15)
	auto res = con.Query("SELECT id, name FROM products WHERE id = 13;");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->RowCount() == 1);
	REQUIRE(res->Collection().GetValue(0, 0).GetValue<int32_t>() == 13);

	auto stats =
	    con.Query("SELECT total_data_files, pruned_data_files, scanned_data_files FROM graft_iceberg_scan_stats();");
	REQUIRE_NO_FAIL(*stats);
	REQUIRE(stats->Collection().GetValue(0, 0).GetValue<uint64_t>() == 3);
	REQUIRE(stats->Collection().GetValue(1, 0).GetValue<uint64_t>() == 2);
	REQUIRE(stats->Collection().GetValue(2, 0).GetValue<uint64_t>() == 1);

	// Filter IS NULL on non-null column prunes all 3 files using null_value_counts == 0
	auto null_res = con.Query("SELECT count(*) FROM products WHERE note IS NULL;");
	REQUIRE_NO_FAIL(*null_res);
	REQUIRE(null_res->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
	auto null_stats = con.Query("SELECT pruned_data_files, scanned_data_files FROM graft_iceberg_scan_stats();");
	REQUIRE_NO_FAIL(*null_stats);
	REQUIRE(null_stats->Collection().GetValue(0, 0).GetValue<uint64_t>() == 3);
	REQUIRE(null_stats->Collection().GetValue(1, 0).GetValue<uint64_t>() == 0);
}

TEST_CASE("Iceberg v2 Position Deletes, Equality Deletes, and sequence number rules", "[iceberg_overlay]") {
	string tbl_dir = MakeTempIcebergDir("iceberg_v2_deletes");
	auto schema = MakeProductsSchema(true);

	// Snapshot 1 (seq=1): Data File 1 with ids 1..5
	vector<unordered_map<string, Value>> rows1;
	for (int i = 1; i <= 5; i++) {
		rows1.push_back({{"id", Value::INTEGER(i)},
		                 {"name", Value("v1_" + to_string(i))},
		                 {"price", Value::DOUBLE(i * 10.0)},
		                 {"note", Value("orig")}});
	}
	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema, rows1);

	// Snapshot 2 (seq=2): Position Delete id=2 (pos=1 in File 1) via CommitChanges DELETE
	IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));
	IcebergCommitRequest del_req;
	del_req.namespace_name = "default";
	del_req.table_name = IcebergPathUtil::BaseName(tbl_dir);
	del_req.table_location = created.table_location;
	del_req.base_snapshot_id = created.metadata.current_snapshot_id;
	del_req.base_schema_id = 0;
	del_req.pk_columns = {"id"};
	del_req.orig_upstream_columns = {"id", "name", "price", "note"};
	{
		IcebergCommitRowChange ch;
		ch.kind = IcebergCommitRowChange::Kind::DELETE_ROW;
		ch.orig_base_vals = rows1[1]; // id=2
		ch.pk_key = PgOverlayHelpers::ComputePkKey(del_req.pk_columns, rows1[1]);
		del_req.row_changes.push_back(std::move(ch));
	}
	auto snap2 = client.CommitChanges(del_req);
	REQUIRE(snap2.delete_files_written == 1);

	// Snapshot 3 (seq=3): Manually add an Iceberg v2 Equality Delete file deleting id=4 (equality_ids=[1]).
	auto loaded2 = client.LoadTable("default", IcebergPathUtil::BaseName(tbl_dir));
	auto meta = loaded2.metadata;
	string data_dir = IcebergPathUtil::JoinPath(tbl_dir, "data");
	string meta_dir = IcebergPathUtil::JoinPath(tbl_dir, "metadata");
	string eq_del_local = IcebergPathUtil::JoinPath(data_dir, "eq-del-seq3.parquet");
	{
		DuckDB scratch(nullptr);
		Connection pq(scratch);
		REQUIRE_NO_FAIL(pq.Query("COPY (SELECT 4::INTEGER AS id) TO '" + StringUtil::Replace(eq_del_local, "'", "''") +
		                         "' (FORMAT PARQUET, FIELD_IDS {'id': 1});"));
	}
	auto fs = FileSystem::CreateLocal();
	auto fh = fs->OpenFile(eq_del_local, FileOpenFlags::FILE_FLAGS_READ);
	int64_t eq_size = fs->GetFileSize(*fh);

	int64_t seq3 = meta.last_sequence_number + 1;
	int64_t snap3_id = snap2.new_snapshot_id + 100;
	IcebergManifestEntry eq_me;
	eq_me.status = IcebergManifestStatus::ADDED;
	eq_me.snapshot_id = snap3_id;
	eq_me.sequence_number = seq3;
	eq_me.file_sequence_number = seq3;
	eq_me.data_file.content = IcebergDataFileContent::EQUALITY_DELETES;
	eq_me.data_file.file_path = IcebergPathUtil::LocalPathToFileUri(eq_del_local);
	eq_me.data_file.file_format = "PARQUET";
	eq_me.data_file.record_count = 1;
	eq_me.data_file.file_size_in_bytes = eq_size;
	eq_me.data_file.equality_ids = {1};

	string eq_manifest_local = IcebergPathUtil::JoinPath(meta_dir, "eq-del-m1.avro");
	int64_t eq_mlen = IcebergManifestCodec::WriteManifestFile(eq_manifest_local, meta, schema, snap3_id,
	                                                          IcebergManifestContent::DELETES, {eq_me});

	auto prev_ml = IcebergManifestCodec::ReadManifestList(
	    IcebergPathUtil::ResolveToLocalPath(meta.location, meta.FindSnapshot(snap2.new_snapshot_id)->manifest_list));
	IcebergManifestListEntry eq_mle;
	eq_mle.manifest_path = IcebergPathUtil::LocalPathToFileUri(eq_manifest_local);
	eq_mle.manifest_length = eq_mlen;
	eq_mle.content = IcebergManifestContent::DELETES;
	eq_mle.sequence_number = seq3;
	eq_mle.min_sequence_number = seq3;
	eq_mle.added_snapshot_id = snap3_id;
	eq_mle.added_files_count = 1;
	eq_mle.added_rows_count = 1;
	prev_ml.push_back(eq_mle);

	string ml3_local = IcebergPathUtil::JoinPath(meta_dir, "snap-seq3.avro");
	IcebergManifestCodec::WriteManifestList(ml3_local, prev_ml, snap3_id, snap2.new_snapshot_id, seq3);

	IcebergSnapshot s3;
	s3.snapshot_id = snap3_id;
	s3.parent_snapshot_id = snap2.new_snapshot_id;
	s3.sequence_number = seq3;
	s3.timestamp_ms = meta.last_updated_ms + 1000;
	s3.manifest_list = IcebergPathUtil::LocalPathToFileUri(ml3_local);
	s3.schema_id = 0;
	meta.last_sequence_number = seq3;
	meta.current_snapshot_id = snap3_id;
	meta.snapshots.push_back(s3);
	meta.refs["main"] = {snap3_id, "branch", -1, -1, -1};
	WriteTextFile(IcebergPathUtil::JoinPath(meta_dir, "v3.metadata.json"),
	              IcebergMetadataCodec::WriteMetadataJson(meta));
	WriteTextFile(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "3");

	// Snapshot 4 (seq=4): Re-insert id=4 with new name "v4_reborn". Must survive seq=3 equality delete!
	IcebergCommitRequest ins_req;
	ins_req.namespace_name = "default";
	ins_req.table_name = IcebergPathUtil::BaseName(tbl_dir);
	ins_req.table_location = created.table_location;
	ins_req.base_snapshot_id = snap3_id;
	ins_req.base_schema_id = 0;
	ins_req.pk_columns = {"id"};
	ins_req.orig_upstream_columns = {"id", "name", "price", "note"};
	{
		IcebergCommitRowChange ch;
		ch.kind = IcebergCommitRowChange::Kind::INSERT;
		ch.new_row_vals = {{"id", Value::INTEGER(4)},
		                   {"name", Value("v4_reborn")},
		                   {"price", Value::DOUBLE(400.0)},
		                   {"note", Value("reborn")}};
		ch.pk_key = PgOverlayHelpers::ComputePkKey(ins_req.pk_columns, ch.new_row_vals);
		ins_req.row_changes.push_back(std::move(ch));
	}
	auto snap4 = client.CommitChanges(ins_req);
	REQUIRE(snap4.inserted_rows == 1);

	string store_path = TestCreatePath("iceberg_deletes_store.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

	auto res = con.Query("SELECT id, name, price FROM products ORDER BY id;");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->RowCount() == 4); // ids 1, 3, 4 (reborn), 5 (id=2 deleted by pos delete, old id=4 by eq delete)
	REQUIRE(res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(res->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);
	REQUIRE(res->Collection().GetValue(0, 2).GetValue<int32_t>() == 4);
	REQUIRE(res->Collection().GetValue(1, 2).GetValue<string>() == "v4_reborn");
	REQUIRE(res->Collection().GetValue(2, 2).GetValue<double>() == 400.0);
	REQUIRE(res->Collection().GetValue(0, 3).GetValue<int32_t>() == 5);

	auto st = con.Query("SELECT rows_deleted_by_pos, rows_deleted_by_eq FROM graft_iceberg_scan_stats();");
	REQUIRE_NO_FAIL(*st);
	REQUIRE(st->Collection().GetValue(0, 0).GetValue<uint64_t>() == 1);
	REQUIRE(st->Collection().GetValue(1, 0).GetValue<uint64_t>() == 1);
}

TEST_CASE("Iceberg schema evolution by field_id (column rename + column add)", "[iceberg_overlay]") {
	string tbl_dir = MakeTempIcebergDir("iceberg_schema_evo");
	auto schema0 = MakeProductsSchema(true);
	vector<unordered_map<string, Value>> rows0 = {
	    {{"id", Value::INTEGER(1)}, {"name", Value("Keyboard")}, {"price", Value::DOUBLE(99.0)}, {"note", Value("v0")}},
	};
	auto created = IcebergCatalogClient::CreateLocalTable(tbl_dir, schema0, rows0);

	// Evolve schema to schema_id=1: rename field_id=3 from "price" to "unit_price" and add field_id=5 "region".
	string meta_dir = IcebergPathUtil::JoinPath(tbl_dir, "metadata");
	auto meta = created.metadata;
	IcebergSchema schema1 = schema0;
	schema1.schema_id = 1;
	schema1.fields[2].name = "unit_price"; // Same field_id = 3!
	int32_t next_fid = meta.last_column_id + 1;
	schema1.fields.push_back(IcebergField::FromDuckType("region", LogicalType::VARCHAR, next_fid, false));
	meta.last_column_id = next_fid - 1;
	meta.current_schema_id = 1;
	meta.schemas.push_back(schema1);
	// Point snapshot 1 to schema_id 1 so readers use evolved schema against old Parquet file.
	meta.snapshots[0].schema_id = 1;
	WriteTextFile(IcebergPathUtil::JoinPath(meta_dir, "v2.metadata.json"),
	              IcebergMetadataCodec::WriteMetadataJson(meta));
	WriteTextFile(IcebergPathUtil::JoinPath(meta_dir, "version-hint.text"), "2");

	// Append a new row using the evolved schema (unit_price + region).
	IcebergCatalogClient client(IcebergUri::Parse("iceberg://" + tbl_dir));
	IcebergCommitRequest req;
	req.namespace_name = "default";
	req.table_name = IcebergPathUtil::BaseName(tbl_dir);
	req.table_location = created.table_location;
	req.base_snapshot_id = meta.current_snapshot_id;
	req.base_schema_id = 1;
	req.pk_columns = {"id"};
	req.orig_upstream_columns = {"id", "name", "unit_price", "note", "region"};
	{
		IcebergCommitRowChange ch;
		ch.kind = IcebergCommitRowChange::Kind::INSERT;
		ch.new_row_vals = {{"id", Value::INTEGER(2)},
		                   {"name", Value("Monitor")},
		                   {"unit_price", Value::DOUBLE(399.0)},
		                   {"note", Value("v1")},
		                   {"region", Value("US")}};
		ch.pk_key = PgOverlayHelpers::ComputePkKey(req.pk_columns, ch.new_row_vals);
		req.row_changes.push_back(std::move(ch));
	}
	client.CommitChanges(req);

	string store_path = TestCreatePath("iceberg_schema_evo.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=products';"));

	auto res = con.Query("SELECT id, name, unit_price, region FROM products ORDER BY id;");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->RowCount() == 2);
	REQUIRE(res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(res->Collection().GetValue(2, 0).GetValue<double>() ==
	        99.0);                                      // Mapped from old Parquet "price" via field_id=3!
	REQUIRE(res->Collection().GetValue(3, 0).IsNull()); // Missing in old Parquet file -> NULL
	REQUIRE(res->Collection().GetValue(0, 1).GetValue<int32_t>() == 2);
	REQUIRE(res->Collection().GetValue(2, 1).GetValue<double>() == 399.0);
	REQUIRE(res->Collection().GetValue(3, 1).GetValue<string>() == "US");
}

TEST_CASE("Iceberg warehouse mount, CoW branches, set_table_key, AT time-travel, FREEZE, and persistence",
          "[iceberg_overlay]") {
	string wh_dir = MakeTempIcebergDir("iceberg_warehouse");
	string prod_dir = IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(wh_dir, "analytics"), "products");
	string events_dir = IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(wh_dir, "analytics"), "events");

	auto prod_schema = MakeProductsSchema(true);
	IcebergCatalogClient::CreateLocalTable(
	    prod_dir, prod_schema,
	    {{{"id", Value::INTEGER(1)},
	      {"name", Value("Keyboard")},
	      {"price", Value::DOUBLE(100.0)},
	      {"note", Value("a")}},
	     {{"id", Value::INTEGER(2)}, {"name", Value("Mouse")}, {"price", Value::DOUBLE(50.0)}, {"note", Value("b")}}});

	// Keyless table (no identifier-field-ids) to test set_table_key()!
	IcebergSchema events_schema;
	events_schema.schema_id = 0;
	int32_t fid = 1;
	events_schema.fields.push_back(IcebergField::FromDuckType("event_id", LogicalType::BIGINT, fid, false));
	events_schema.fields.push_back(IcebergField::FromDuckType("kind", LogicalType::VARCHAR, fid, false));
	IcebergCatalogClient::CreateLocalTable(events_dir, events_schema,
	                                       {{{"event_id", Value::BIGINT(101)}, {"kind", Value("click")}},
	                                        {{"event_id", Value::BIGINT(102)}, {"kind", Value("buy")}}});

	string store_path = TestCreatePath("iceberg_wh_store.graft");
	DeleteDatabase(store_path);

	{
		DuckDB db(store_path);
		Connection con(db);

		auto mres = con.Query("MOUNT 'iceberg://" + wh_dir + "' SCHEMA 'analytics';");
		REQUIRE_NO_FAIL(*mres);
		REQUIRE(mres->RowCount() == 2);

		auto show_res = con.Query("SHOW MOUNTED TABLES;");
		REQUIRE_NO_FAIL(*show_res);
		REQUIRE(show_res->RowCount() == 2);
		REQUIRE(show_res->ColumnCount() == 8);
		REQUIRE(show_res->Collection().GetValue(6, 0).GetValue<string>() == "iceberg");
		REQUIRE(StringUtil::StartsWith(show_res->Collection().GetValue(7, 0).GetValue<string>(), "iceberg://"));

		// Keyless table refuses UPDATE until set_table_key is called.
		REQUIRE_FAIL(con.Query("UPDATE events SET kind = 'view' WHERE event_id = 101;"));
		REQUIRE_NO_FAIL(con.Query("SELECT * FROM set_table_key('events', 'event_id');"));
		REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'mount warehouse';"));

		REQUIRE_NO_FAIL(con.Query("CREATE BRANCH exp;"));
		REQUIRE_NO_FAIL(con.Query("USE BRANCH exp;"));
		REQUIRE_NO_FAIL(con.Query("UPDATE products SET price = 77.5 WHERE id = 1;"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO products VALUES (3, 'Dock', 120.0, 'new');"));
		REQUIRE_NO_FAIL(con.Query("DELETE FROM products WHERE id = 2;"));
		REQUIRE_NO_FAIL(con.Query("ALTER TABLE products ADD COLUMN discount DOUBLE DEFAULT 0.1;"));
		REQUIRE_NO_FAIL(con.Query("UPDATE events SET kind = 'purchase' WHERE event_id = 102;"));
		REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'exp edits';"));

		// Cross-branch AT (BRANCH => 'main') join!
		auto join_res = con.Query("SELECT e.id, m.price, e.price, e.discount FROM products e "
		                          "JOIN products m AT (BRANCH => 'main') ON e.id = m.id ORDER BY e.id;");
		REQUIRE_NO_FAIL(*join_res);
		REQUIRE(join_res->RowCount() == 1);
		REQUIRE(join_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(join_res->Collection().GetValue(1, 0).GetValue<double>() == 100.0);
		REQUIRE(join_res->Collection().GetValue(2, 0).GetValue<double>() == 77.5);
		REQUIRE(join_res->Collection().GetValue(3, 0).GetValue<double>() == 0.1);

		// Main branch is completely untouched.
		REQUIRE_NO_FAIL(con.Query("USE BRANCH main;"));
		auto main_cnt = con.Query("SELECT count(*), sum(price) FROM products;");
		REQUIRE_NO_FAIL(*main_cnt);
		REQUIRE(main_cnt->Collection().GetValue(0, 0).GetValue<int64_t>() == 2);
		REQUIRE(main_cnt->Collection().GetValue(1, 0).GetValue<double>() == 150.0);

		// Freeze table on exp branch -> works 100% offline.
		REQUIRE_NO_FAIL(con.Query("USE BRANCH exp;"));
		auto freeze_res = con.Query("FREEZE TABLE events;");
		REQUIRE_NO_FAIL(*freeze_res);
		REQUIRE(freeze_res->Collection().GetValue(1, 0).GetValue<uint64_t>() == 2);
		REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'froze events';"));
	}

	// Reopen persisted Graft store and verify Iceberg overlay & frozen tables survive restart.
	{
		DuckDB db(store_path);
		Connection con(db);
		auto res = con.Query("SELECT id, price, discount FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*res);
		REQUIRE(res->RowCount() == 2); // id=1 (77.5, 0.1), id=3 (120.0, 0.1)
		REQUIRE(res->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
		REQUIRE(res->Collection().GetValue(1, 0).GetValue<double>() == 77.5);
		REQUIRE(res->Collection().GetValue(2, 0).GetValue<double>() == 0.1);
		REQUIRE(res->Collection().GetValue(0, 1).GetValue<int32_t>() == 3);

		auto ev_res = con.Query("SELECT event_id, kind FROM events ORDER BY event_id;");
		REQUIRE_NO_FAIL(*ev_res);
		REQUIRE(ev_res->RowCount() == 2);
		REQUIRE(ev_res->Collection().GetValue(1, 1).GetValue<string>() == "purchase");
	}
}

TEST_CASE("Iceberg v1 metadata parsing and rich types (DECIMAL, DATE, TIMESTAMP, UUID, BLOB, LIST, STRUCT)",
          "[iceberg_overlay]") {
	// 1. Parse Iceberg format-version 1 metadata.json (single "schema" object + "partition-spec" array).
	const string v1_json = R"JSON({
		"format-version": 1,
		"table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"location": "file:///tmp/v1_table",
		"last-updated-ms": 1700000000000,
		"last-column-id": 3,
		"schema": {
			"type": "struct",
			"schema-id": 0,
			"fields": [
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "amount", "required": false, "type": "decimal(12, 2)"},
				{"id": 3, "name": "created_at", "required": false, "type": "timestamptz"}
			]
		},
		"partition-spec": [{"source-id": 1, "field-id": 1000, "name": "id_part", "transform": "identity"}],
		"properties": {"owner": "graft"},
		"current-snapshot-id": -1,
		"snapshots": []
	})JSON";
	auto v1_meta = IcebergMetadataCodec::ParseMetadataJson(v1_json);
	REQUIRE(v1_meta.format_version == 1);
	REQUIRE(v1_meta.schemas.size() == 1);
	REQUIRE(v1_meta.GetCurrentSchema().fields.size() == 3);
	REQUIRE(v1_meta.GetCurrentSchema().fields[0].duck_type == LogicalType::BIGINT);
	REQUIRE(v1_meta.GetCurrentSchema().fields[1].duck_type == LogicalType::DECIMAL(12, 2));
	REQUIRE(v1_meta.GetCurrentSchema().fields[2].duck_type == LogicalType::TIMESTAMP_TZ);
	REQUIRE(v1_meta.GetDefaultPartitionSpec().fields.size() == 1);

	// 2. Full read + branch DML + PUSH BRANCH roundtrip with rich & nested types!
	string tbl_dir = MakeTempIcebergDir("iceberg_rich_types");
	IcebergSchema rich;
	rich.schema_id = 0;
	int32_t fid = 1;
	rich.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
	rich.fields.push_back(IcebergField::FromDuckType("dec_col", LogicalType::DECIMAL(12, 2), fid, false));
	rich.fields.push_back(IcebergField::FromDuckType("date_col", LogicalType::DATE, fid, false));
	rich.fields.push_back(IcebergField::FromDuckType("ts_col", LogicalType::TIMESTAMP, fid, false));
	rich.fields.push_back(IcebergField::FromDuckType("uuid_col", LogicalType::UUID, fid, false));
	rich.fields.push_back(IcebergField::FromDuckType("blob_col", LogicalType::BLOB, fid, false));
	rich.fields.push_back(IcebergField::FromDuckType("list_col", LogicalType::LIST(LogicalType::INTEGER), fid, false));
	child_list_t<LogicalType> st_children = {{"k", LogicalType::INTEGER}, {"v", LogicalType::VARCHAR}};
	rich.fields.push_back(IcebergField::FromDuckType("struct_col", LogicalType::STRUCT(st_children), fid, false));
	rich.identifier_field_ids = {1};

	auto make_struct_val = [](int32_t k, const string &v) {
		child_list_t<Value> vals = {{"k", Value::INTEGER(k)}, {"v", Value(v)}};
		return Value::STRUCT(std::move(vals));
	};

	vector<unordered_map<string, Value>> init_rows = {{
	    {"id", Value::INTEGER(1)},
	    {"dec_col", Value::DECIMAL(int64_t(123456), 12, 2)},
	    {"date_col", Value::DATE(Date::FromDate(2026, 12, 19))},
	    {"ts_col",
	     Value::TIMESTAMP(Timestamp::FromDatetime(Date::FromDate(2026, 12, 19), Time::FromTime(10, 20, 30, 0)))},
	    {"uuid_col", Value::UUID("550e8400-e29b-41d4-a716-446655440000")},
	    {"blob_col", Value::BLOB_RAW(string("\x01\x02\xFE\xFF", 4))},
	    {"list_col", Value::LIST(LogicalType::INTEGER, {Value::INTEGER(10), Value::INTEGER(20)})},
	    {"struct_col", make_struct_val(7, "alpha")},
	}};

	IcebergCatalogClient::CreateLocalTable(tbl_dir, rich, init_rows);

	string store_path = TestCreatePath("iceberg_rich_store.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + tbl_dir + "?table=rich';"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'mount rich';"));
	REQUIRE_NO_FAIL(con.Query("CREATE BRANCH exp; USE BRANCH exp;"));
	REQUIRE_NO_FAIL(con.Query("UPDATE rich SET dec_col = -987.65, list_col = [1, 2, 3] WHERE id = 1;"));
	REQUIRE_NO_FAIL(
	    con.Query("INSERT INTO rich VALUES (2, 42.50, DATE '2026-01-01', TIMESTAMP '2026-01-01 00:00:00', "
	              "UUID '12345678-1234-5678-1234-567812345678', '\\xAABB'::BLOB, [9], {'k': 99, 'v': 'beta'});"));
	REQUIRE_NO_FAIL(con.Query("COMMIT BRANCH 'rich edits';"));
	auto pres = con.Query("PUSH BRANCH exp;");
	REQUIRE_NO_FAIL(*pres);
	REQUIRE(pres->Collection().GetValue(5, 0).GetValue<string>() == "PUSHED");

	// Read back from fresh mount!
	string verify_path = TestCreatePath("iceberg_rich_verify.graft");
	DeleteDatabase(verify_path);
	DuckDB vdb(verify_path);
	Connection vc(vdb);
	REQUIRE_NO_FAIL(vc.Query("MOUNT 'iceberg://" + tbl_dir + "?table=rich';"));
	auto res =
	    vc.Query("SELECT id, dec_col::VARCHAR, date_col::VARCHAR, uuid_col::VARCHAR, list_col::VARCHAR, struct_col.v "
	             "FROM rich ORDER BY id;");
	REQUIRE_NO_FAIL(*res);
	REQUIRE(res->RowCount() == 2);
	REQUIRE(res->Collection().GetValue(1, 0).GetValue<string>() == "-987.65");
	REQUIRE(res->Collection().GetValue(2, 0).GetValue<string>() == "2026-12-19");
	REQUIRE(res->Collection().GetValue(3, 0).GetValue<string>() == "550e8400-e29b-41d4-a716-446655440000");
	REQUIRE(res->Collection().GetValue(4, 0).GetValue<string>() == "[1, 2, 3]");
	REQUIRE(res->Collection().GetValue(5, 0).GetValue<string>() == "alpha");
	REQUIRE(res->Collection().GetValue(1, 1).GetValue<string>() == "42.50");
	REQUIRE(res->Collection().GetValue(5, 1).GetValue<string>() == "beta");
}

TEST_CASE("Iceberg overlay multi-table JOIN with projected-out join keys", "[iceberg_overlay]") {
	string wh_dir = MakeTempIcebergDir("iceberg_join_wh");

	IcebergSchema prod_schema;
	prod_schema.schema_id = 0;
	int32_t fid = 1;
	prod_schema.fields.push_back(IcebergField::FromDuckType("id", LogicalType::INTEGER, fid, true));
	prod_schema.fields.push_back(IcebergField::FromDuckType("name", LogicalType::VARCHAR, fid, false));
	prod_schema.identifier_field_ids = {1};

	IcebergSchema ord_schema;
	ord_schema.schema_id = 0;
	fid = 1;
	ord_schema.fields.push_back(IcebergField::FromDuckType("order_id", LogicalType::INTEGER, fid, true));
	ord_schema.fields.push_back(IcebergField::FromDuckType("product_id", LogicalType::INTEGER, fid, false));
	ord_schema.fields.push_back(IcebergField::FromDuckType("customer", LogicalType::VARCHAR, fid, false));
	ord_schema.identifier_field_ids = {1};

	IcebergCatalogClient::CreateLocalTable(
	    IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(wh_dir, "retail"), "products"), prod_schema,
	    {
	        {{"id", Value::INTEGER(1)}, {"name", Value("Keyboard")}},
	        {{"id", Value::INTEGER(2)}, {"name", Value("Mouse")}},
	        {{"id", Value::INTEGER(3)}, {"name", Value("Monitor")}},
	    });
	IcebergCatalogClient::CreateLocalTable(
	    IcebergPathUtil::JoinPath(IcebergPathUtil::JoinPath(wh_dir, "retail"), "orders"), ord_schema,
	    {
	        {{"order_id", Value::INTEGER(101)}, {"product_id", Value::INTEGER(1)}, {"customer", Value("Alice")}},
	        {{"order_id", Value::INTEGER(102)}, {"product_id", Value::INTEGER(2)}, {"customer", Value("Bob")}},
	        {{"order_id", Value::INTEGER(103)}, {"product_id", Value::INTEGER(1)}, {"customer", Value("Carol")}},
	    });

	string store_path = TestCreatePath("iceberg_join_store.graft");
	DeleteDatabase(store_path);
	DuckDB db(store_path);
	Connection con(db);

	REQUIRE_NO_FAIL(con.Query("MOUNT 'iceberg://" + wh_dir + "' SCHEMA 'retail';"));

	// Join keys (o.product_id, p.id) intentionally omitted from SELECT list.
	auto inner_res = con.Query("SELECT o.order_id, o.customer, p.name "
	                           "FROM orders o JOIN products p ON o.product_id = p.id ORDER BY o.order_id;");
	REQUIRE_NO_FAIL(*inner_res);
	REQUIRE(inner_res->RowCount() == 3);
	REQUIRE(inner_res->Collection().GetValue(0, 0).GetValue<int32_t>() == 101);
	REQUIRE(inner_res->Collection().GetValue(1, 0).GetValue<string>() == "Alice");
	REQUIRE(inner_res->Collection().GetValue(2, 0).GetValue<string>() == "Keyboard");
	REQUIRE(inner_res->Collection().GetValue(2, 1).GetValue<string>() == "Mouse");
	REQUIRE(inner_res->Collection().GetValue(2, 2).GetValue<string>() == "Keyboard");

	auto right_res = con.Query("SELECT o.order_id, o.customer, p.name "
	                           "FROM orders o RIGHT JOIN products p ON o.product_id = p.id "
	                           "ORDER BY o.order_id NULLS LAST;");
	REQUIRE_NO_FAIL(*right_res);
	REQUIRE(right_res->RowCount() == 4);
	REQUIRE(right_res->Collection().GetValue(0, 3).IsNull());
	REQUIRE(right_res->Collection().GetValue(2, 3).GetValue<string>() == "Monitor");

	auto full_res = con.Query("SELECT o.order_id, o.customer, p.name "
	                          "FROM orders o FULL OUTER JOIN products p ON o.product_id = p.id "
	                          "ORDER BY o.order_id NULLS LAST;");
	REQUIRE_NO_FAIL(*full_res);
	REQUIRE(full_res->RowCount() == 4);
}

} // namespace duckdb
