#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/branch/mysql_wire/mysql_client.hpp"
#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/net/tcp_socket.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "mbedtls/pk.h"
#include "mbedtls/rsa.h"
#include "mbedtls/sha1.h"
#include "test_helpers.hpp"

#include <cstring>
#include <limits>

namespace duckdb {
namespace {

// Test-only throwaway RSA-2048 keypair for deterministic MySQL 8.0 caching_sha2_password Full Auth testing.
static constexpr const char *TEST_RSA_PUB_PEM = "-----BEGIN PUBLIC KEY-----\n"
                                                "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAxxtlH/9VV23ojcZ+4oN9\n"
                                                "Rt9kkQ9BYI6rnbizkc+IYiptjVhbge4Q352psYj5ZxdKfilsrbq5nA+CJUuTx4nm\n"
                                                "9TuLix1k+vch0UK2UABHck7f84/KouoKd7pWA0883tN7E3yw6eFl7x63eVn+R2p2\n"
                                                "dgwKHllPbf8a5urfsCjpM7img5ZfHPSJ8q8D8Iyc72UXqYaeXYtRS5lGMN+hI1gG\n"
                                                "dhjCFKimbHx7oJn4vglpZgqEU+82fERoRCalrI9EHXZW9ZHIN+UgSGORISdmJRhE\n"
                                                "7NpVVMs6rzgJXEzjfTVvOX2X01Pe8lfqbu5RWkdw1CBtt+TTlfDzHTq8u5/WpIAu\n"
                                                "UwIDAQAB\n"
                                                "-----END PUBLIC KEY-----\n";

static constexpr const char *TEST_RSA_PRIV_PEM = "-----BEGIN PRIVATE KEY-----\n"
                                                 "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDHG2Uf/1VXbeiN\n"
                                                 "xn7ig31G32SRD0FgjquduLORz4hiKm2NWFuB7hDfnamxiPlnF0p+KWyturmcD4Il\n"
                                                 "S5PHieb1O4uLHWT69yHRQrZQAEdyTt/zj8qi6gp3ulYDTzze03sTfLDp4WXvHrd5\n"
                                                 "Wf5HanZ2DAoeWU9t/xrm6t+wKOkzuKaDll8c9InyrwPwjJzvZRephp5di1FLmUYw\n"
                                                 "36EjWAZ2GMIUqKZsfHugmfi+CWlmCoRT7zZ8RGhEJqWsj0Qddlb1kcg35SBIY5Eh\n"
                                                 "J2YlGETs2lVUyzqvOAlcTON9NW85fZfTU97yV+pu7lFaR3DUIG235NOV8PMdOry7\n"
                                                 "n9akgC5TAgMBAAECggEAAwgxxAj5Xbl4vx/0srJZ6Ahi2aqnzjad+mrjoSbN5uDK\n"
                                                 "hkqAKjxb2WvnN6LkWWOLaNxsoUCkrvG1g6fg+jrpX3amq1mpPgEhbLRdXl6CuATn\n"
                                                 "eCgKZ+y0eBpIUQiV3rbNuwA9GXKrQLbxCFIMgz3ly+pnBQtLIFuwJzAQc/hLhNQW\n"
                                                 "F+8Xsc7eKHGmuZIVRdX3I1N7f0dwRp7IjfqC7lMOUPLpaxiXlBdYrStcl9qkJo01\n"
                                                 "w+EzT3n1SORp3ltIgUwbqhuXtK5rlAwXi2WqD8cYsYNj6nUcM00DM/C0OkYCBJAW\n"
                                                 "dQ3Ccz5agbO6+vKaZygZA2IWw7UjxkviTypAHmM8oQKBgQD+upk5tLrwKVQlkgqZ\n"
                                                 "a6CXeh1b9oLwQAmCA1j/eBnMaeEu5Ypr8Ua8wQ/GnptO0s+FsWdY51n5PwywFjRd\n"
                                                 "eqBsPF09dV0MEyHW8SzRtHzw2yw3qJKujn9jcN6yb3LBz2KKSJ4GHhTsgy2yLZlt\n"
                                                 "fbMw9DyYieDq7ENjncQtOQ7W2QKBgQDIGb4joxQolZaXxWs5ZzvJN3XftMXMw/qv\n"
                                                 "+W/TN9DJsZwIqj3c7237RylLdlPwM3Vl/JNcICIohGjFKlL8CMVA20FqXnWLHDP6\n"
                                                 "9bJhyx2EIxn/cXkFGLb61muVWyq/OVdUC+/yOR8k5YkKORlm7SDAvsHYFdWuCxcA\n"
                                                 "GBI57eqrCwKBgQDKolndw92pyta7hG+WGD4KAgR08aa7w9VMbalQoJO1Psz5Z3Qz\n"
                                                 "5h2lbddE40sc6ypWageSe4fhdLx9H0zMyA3xzBtIFqLMRjP3Lqe+sltpppCIPjth\n"
                                                 "TM4dpt4hB/M8JeN3qci7iRaQBtJFGW0h4oq3eLLzjUs01nnNNuWmK+uYEQKBgFXY\n"
                                                 "VW5MhFV094pdM8cItul4VaWHlGRon5/nT0Y6Z+RfwiUlhCzIu1JWES1CsngWW4NJ\n"
                                                 "fJ7FWmIvjBMqOTfPO3C7n7DWnW70xogf6Et0LFGIDZs9P0IkfDvYyYbl+czX+NMh\n"
                                                 "2+r6/pWBs+0i2fcCPE70h40AsQ9dypxLt2YK3+ZJAoGAe/XCZD7G3RWaycWp1ZEw\n"
                                                 "6K2lNMtaWeeZfQIhkWEOMLrqatMd4r4LLwPGQbOWuuCph8DRCUyMO+TqMhQqDaiR\n"
                                                 "FhCbcfHNw5WqqW2ZJ8f8G8X90bMaHzSi06fED7J6JPdPUb2xZELvEpCuUeFj38Lo\n"
                                                 "DNn9L9I+f0OX/TfqVRD4c4s=\n"
                                                 "-----END PRIVATE KEY-----\n";

int TestMbedRng(void *ctx, unsigned char *buf, size_t len) {
	auto *rng = static_cast<RandomEngine *>(ctx);
	rng->RandomData(buf, len);
	return 0;
}

vector<uint8_t> TestMgf1Sha1(const uint8_t *seed, idx_t seed_len, idx_t mask_len) {
	vector<uint8_t> out;
	out.reserve(mask_len + 20);
	vector<uint8_t> buf(seed_len + 4);
	memcpy(buf.data(), seed, seed_len);
	uint32_t counter = 0;
	while (out.size() < mask_len) {
		buf[seed_len + 0] = static_cast<uint8_t>((counter >> 24) & 0xFF);
		buf[seed_len + 1] = static_cast<uint8_t>((counter >> 16) & 0xFF);
		buf[seed_len + 2] = static_cast<uint8_t>((counter >> 8) & 0xFF);
		buf[seed_len + 3] = static_cast<uint8_t>(counter & 0xFF);
		uint8_t digest[20];
		REQUIRE(mbedtls_sha1(buf.data(), buf.size(), digest) == 0);
		out.insert(out.end(), digest, digest + 20);
		counter++;
	}
	out.resize(mask_len);
	return out;
}

//! Decrypts RSA-OAEP-SHA1 ciphertext with TEST_RSA_PRIV_PEM and XOR-unscrambles the MySQL password.
string DecryptMysqlOaepPassword(const vector<uint8_t> &ciphertext, const vector<uint8_t> &scramble) {
	mbedtls_pk_context pk;
	mbedtls_pk_init(&pk);
	RandomEngine rng;
	string priv(TEST_RSA_PRIV_PEM);
	REQUIRE(mbedtls_pk_parse_key(&pk, reinterpret_cast<const unsigned char *>(priv.c_str()), priv.size() + 1, nullptr,
	                             0, TestMbedRng, &rng) == 0);
	mbedtls_rsa_context *rsa = mbedtls_pk_rsa(pk);
	idx_t k = mbedtls_rsa_get_len(rsa);
	REQUIRE(ciphertext.size() == k);

	vector<uint8_t> em(k, 0);
	REQUIRE(mbedtls_rsa_private(rsa, TestMbedRng, &rng, ciphertext.data(), em.data()) == 0);
	mbedtls_pk_free(&pk);

	constexpr idx_t h_len = 20;
	REQUIRE(em[0] == 0x00);
	idx_t db_len = k - h_len - 1;
	const uint8_t *masked_seed = em.data() + 1;
	const uint8_t *masked_db = em.data() + 1 + h_len;

	auto seed_mask = TestMgf1Sha1(masked_db, db_len, h_len);
	uint8_t seed[h_len];
	for (idx_t i = 0; i < h_len; i++) {
		seed[i] = masked_seed[i] ^ seed_mask[i];
	}
	auto db_mask = TestMgf1Sha1(seed, h_len, db_len);
	vector<uint8_t> db(db_len);
	for (idx_t i = 0; i < db_len; i++) {
		db[i] = masked_db[i] ^ db_mask[i];
	}

	uint8_t expected_lhash[h_len];
	REQUIRE(mbedtls_sha1(reinterpret_cast<const unsigned char *>(""), 0, expected_lhash) == 0);
	REQUIRE(memcmp(db.data(), expected_lhash, h_len) == 0);

	idx_t sep = h_len;
	while (sep < db_len && db[sep] == 0x00) {
		sep++;
	}
	REQUIRE(sep < db_len);
	REQUIRE(db[sep] == 0x01);
	sep++;

	string unscrambled;
	for (idx_t i = 0; sep + i < db_len; i++) {
		char ch = static_cast<char>(db[sep + i] ^ scramble[i % scramble.size()]);
		if (ch == '\0') {
			break;
		}
		unscrambled.push_back(ch);
	}
	return unscrambled;
}

enum class MockMysqlAuthMode : uint8_t {
	NATIVE_PASSWORD = 0,
	CACHING_SHA2_FAST = 1,
	CACHING_SHA2_FULL_RSA = 2,
	SWITCH_TO_CACHING_SHA2_FULL = 3
};

//! Minimal in-process MySQL 8.0 Wire Protocol v10 server supporting auth modes + rich types + CI collation simulation.
class MockMysql80Server {
public:
	explicit MockMysql80Server(MockMysqlAuthMode mode_p = MockMysqlAuthMode::CACHING_SHA2_FAST,
	                           string expected_pw_p = "secret")
	    : auth_mode(mode_p), expected_password(std::move(expected_pw_p)), listen_fd(TcpSocket::INVALID_FD), port(0),
	      running(false), write_query_count(0), saw_price_pushdown(false), saw_name_eq_pushdown(false),
	      saw_name_ne_pushdown(false), saw_session_init(false), saw_multi_results_cap(false) {
	}

	~MockMysql80Server() {
		Stop();
	}

	uint16_t Start() {
		listen_fd = TcpSocket::Listen("127.0.0.1", 0, port, 16);
		running.store(true);
		server_thread = thread([this]() { ServeLoop(); });
		return port;
	}

	void Stop() {
		if (!running.exchange(false)) {
			return;
		}
		TcpSocket::ShutdownFd(listen_fd);
		if (server_thread.joinable()) {
			server_thread.join();
		}
		TcpSocket::CloseFd(listen_fd);
	}

	idx_t GetWriteQueryCount() const {
		return write_query_count.load();
	}
	bool SawPricePushdown() const {
		return saw_price_pushdown.load();
	}
	bool SawNameEqPushdown() const {
		return saw_name_eq_pushdown.load();
	}
	bool SawNameNePushdown() const {
		return saw_name_ne_pushdown.load();
	}
	bool SawSessionInit() const {
		return saw_session_init.load();
	}
	bool SawMultiResultsCap() const {
		return saw_multi_results_cap.load();
	}
	vector<string> GetRecordedQueries() const {
		lock_guard<mutex> guard(queries_lock);
		return recorded_queries;
	}
	void ClearRecordedQueries() {
		lock_guard<mutex> guard(queries_lock);
		recorded_queries.clear();
	}

private:
	static void SendResultSet(MysqlSocket &client, uint8_t &seq_id, const vector<MysqlColumnDef41> &cols,
	                          const vector<vector<pair<bool, string>>> &rows) {
		vector<uint8_t> cnt;
		MysqlWireCodec::WriteLenEncInt(cnt, cols.size());
		client.SendMysqlPacket(cnt, seq_id);
		for (auto &c : cols) {
			client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
		}
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), seq_id);
		for (auto &r : rows) {
			vector<uint8_t> pkt;
			for (auto &cell : r) {
				if (cell.first) {
					pkt.push_back(0xFB);
				} else {
					MysqlWireCodec::WriteLenEncString(pkt, cell.second);
				}
			}
			client.SendMysqlPacket(pkt, seq_id);
		}
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, MysqlServerStatus::AUTOCOMMIT), seq_id);
	}

	static MysqlColumnDef41 MakeCol(const string &name, uint8_t ftype, uint16_t flags = 0,
	                                uint16_t charset = MysqlCharset::UTF8MB4_GENERAL_CI, uint32_t col_len = 255,
	                                uint8_t decimals = 0) {
		MysqlColumnDef41 d;
		d.name = d.org_name = name;
		d.field_type = ftype;
		d.flags = flags;
		d.charset = charset;
		d.column_length = col_len;
		d.decimals = decimals;
		return d;
	}

	void HandleQuery(MysqlSocket &client, uint8_t &seq_id, const string &sql) {
		{
			lock_guard<mutex> guard(queries_lock);
			recorded_queries.push_back(sql);
		}
		auto upper = StringUtil::Upper(sql);
		if (StringUtil::StartsWith(upper, "SET SESSION ")) {
			if (StringUtil::Contains(upper, "NO_BACKSLASH_ESCAPES") && StringUtil::Contains(upper, "TIME_ZONE")) {
				saw_session_init = true;
			}
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
			return;
		}
		if (StringUtil::Contains(upper, "INSERT ") || StringUtil::Contains(upper, "UPDATE ") ||
		    StringUtil::Contains(upper, "DELETE ") || StringUtil::Contains(upper, "ALTER ")) {
			write_query_count++;
		}
		if (StringUtil::Contains(upper, "WHERE") && StringUtil::Contains(upper, "`PRICE` > 20")) {
			saw_price_pushdown = true;
		}
		if (StringUtil::Contains(upper, "WHERE") && StringUtil::Contains(upper, "`NAME` = 'BOOK'")) {
			saw_name_eq_pushdown = true;
		}
		if (StringUtil::Contains(upper, "WHERE") && StringUtil::Contains(upper, "`NAME` <>")) {
			saw_name_ne_pushdown = true;
		}

		// 1. information_schema.COLUMNS introspection
		if (StringUtil::Contains(sql, "information_schema.COLUMNS") && StringUtil::Contains(sql, "BASE TABLE")) {
			vector<MysqlColumnDef41> cols = {MakeCol("TABLE_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("DATA_TYPE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_TYPE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("IS_NULLABLE", MysqlFieldType::VAR_STRING),
			                                 MakeCol("NUMERIC_PRECISION", MysqlFieldType::LONGLONG),
			                                 MakeCol("NUMERIC_SCALE", MysqlFieldType::LONGLONG)};
			if (StringUtil::Contains(sql, "c.TABLE_SCHEMA = 'types_db'")) {
				vector<vector<pair<bool, string>>> rows = {
				    {{false, "rich_types"},
				     {false, "id"},
				     {false, "int"},
				     {false, "int"},
				     {false, "NO"},
				     {false, "10"},
				     {false, "0"}},
				    {{false, "rich_types"},
				     {false, "flag"},
				     {false, "tinyint"},
				     {false, "tinyint(1)"},
				     {false, "YES"},
				     {false, "3"},
				     {false, "0"}},
				    {{false, "rich_types"},
				     {false, "ratio"},
				     {false, "float"},
				     {false, "float"},
				     {false, "YES"},
				     {false, "12"},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "score"},
				     {false, "double"},
				     {false, "double"},
				     {false, "YES"},
				     {false, "22"},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "doc"},
				     {false, "json"},
				     {false, "json"},
				     {false, "YES"},
				     {true, ""},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "dur"},
				     {false, "time"},
				     {false, "time(6)"},
				     {false, "YES"},
				     {true, ""},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "born"},
				     {false, "date"},
				     {false, "date"},
				     {false, "YES"},
				     {true, ""},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "yr"},
				     {false, "year"},
				     {false, "year"},
				     {false, "YES"},
				     {true, ""},
				     {true, ""}},
				    {{false, "rich_types"},
				     {false, "big_dec"},
				     {false, "decimal"},
				     {false, "decimal(42,2)"},
				     {false, "YES"},
				     {false, "42"},
				     {false, "2"}},
				    {{false, "rich_types"},
				     {false, "geom"},
				     {false, "geometry"},
				     {false, "geometry"},
				     {false, "YES"},
				     {true, ""},
				     {true, ""}},
				};
				SendResultSet(client, seq_id, cols, rows);
				return;
			}
			REQUIRE(StringUtil::Contains(sql, "c.TABLE_SCHEMA = 'shop'"));
			vector<vector<pair<bool, string>>> rows = {
			    {{false, "products"},
			     {false, "id"},
			     {false, "int"},
			     {false, "int unsigned"},
			     {false, "NO"},
			     {false, "10"},
			     {false, "0"}},
			    {{false, "products"},
			     {false, "name"},
			     {false, "varchar"},
			     {false, "varchar(120)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "products"},
			     {false, "price"},
			     {false, "decimal"},
			     {false, "decimal(12,2)"},
			     {false, "YES"},
			     {false, "12"},
			     {false, "2"}},
			    {{false, "products"},
			     {false, "active"},
			     {false, "bit"},
			     {false, "bit(1)"},
			     {false, "YES"},
			     {false, "1"},
			     {true, ""}},
			    {{false, "products"},
			     {false, "raw_sig"},
			     {false, "varbinary"},
			     {false, "varbinary(32)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "products"},
			     {false, "released"},
			     {false, "date"},
			     {false, "date"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			    {{false, "no_pk_log"},
			     {false, "msg"},
			     {false, "varchar"},
			     {false, "varchar(200)"},
			     {false, "YES"},
			     {true, ""},
			     {true, ""}},
			};
			SendResultSet(client, seq_id, cols, rows);
			return;
		}

		// 2. information_schema.KEY_COLUMN_USAGE PRIMARY KEY introspection
		if (StringUtil::Contains(sql, "information_schema.KEY_COLUMN_USAGE")) {
			vector<MysqlColumnDef41> cols = {MakeCol("TABLE_NAME", MysqlFieldType::VAR_STRING),
			                                 MakeCol("COLUMN_NAME", MysqlFieldType::VAR_STRING)};
			if (StringUtil::Contains(sql, "k.TABLE_SCHEMA = 'types_db'")) {
				SendResultSet(client, seq_id, cols, {{{false, "rich_types"}, {false, "id"}}});
			} else {
				SendResultSet(client, seq_id, cols, {{{false, "products"}, {false, "id"}}});
			}
			return;
		}

		// 2b. SELECT on `types_db`.`rich_types`
		if (StringUtil::Contains(sql, "`types_db`.`rich_types`")) {
			string geom1("\x01\x02\x03\x04", 4);
			string geom2("\x05\x06", 2);
			string geom3("\x07", 1);
			struct RichRow {
				string id;
				string flag;
				string ratio;
				string score;
				string doc;
				string dur;
				string born;
				string yr;
				string big_dec;
				string geom;
			};
			vector<RichRow> all_rows = {
			    {"1", "2", "0.1", "1.5", "{\"a\":1}", "-01:00:00", "2026-01-15", "2024",
			     "1234567890123456789012345678901234567890.12", geom1},
			    {"2", "-1", "1.5", "2.5", "{\"a\":2}", "100:00:00.5", "0000-00-00", "2025", "99.99", geom2},
			    {"3", "0", "2.5", "3.5", "{\"a\":3}", "-838:59:59", "2020-00-15", "2026", "-0.01", geom3},
			};
			auto sel_pos = sql.find("SELECT ");
			auto from_pos = sql.find(" FROM ");
			string proj = (sel_pos != string::npos && from_pos != string::npos)
			                  ? sql.substr(sel_pos + 7, from_pos - (sel_pos + 7))
			                  : "*";
			vector<string> req_cols;
			if (proj == "*") {
				req_cols = {"id", "flag", "ratio", "score", "doc", "dur", "born", "yr", "big_dec", "geom"};
			} else {
				for (auto &part : StringUtil::Split(proj, ',')) {
					auto c = part;
					StringUtil::Trim(c);
					c = StringUtil::Replace(c, "`", "");
					req_cols.push_back(c);
				}
			}
			vector<MysqlColumnDef41> cols;
			for (auto &c : req_cols) {
				if (c == "id") {
					cols.push_back(MakeCol("id", MysqlFieldType::LONG));
				} else if (c == "flag") {
					cols.push_back(MakeCol("flag", MysqlFieldType::TINY, 0, MysqlCharset::BINARY, 1, 0));
				} else if (c == "ratio") {
					cols.push_back(MakeCol("ratio", MysqlFieldType::FLOAT));
				} else if (c == "score") {
					cols.push_back(MakeCol("score", MysqlFieldType::DOUBLE));
				} else if (c == "doc") {
					cols.push_back(MakeCol("doc", MysqlFieldType::JSON));
				} else if (c == "dur") {
					cols.push_back(MakeCol("dur", MysqlFieldType::TIME, 0, MysqlCharset::BINARY, 17, 6));
				} else if (c == "born") {
					cols.push_back(MakeCol("born", MysqlFieldType::DATE));
				} else if (c == "yr") {
					cols.push_back(
					    MakeCol("yr", MysqlFieldType::YEAR, MysqlColumnFlag::UNSIGNED, MysqlCharset::BINARY, 4, 0));
				} else if (c == "big_dec") {
					cols.push_back(
					    MakeCol("big_dec", MysqlFieldType::NEWDECIMAL, 0, MysqlCharset::UTF8MB4_GENERAL_CI, 44, 2));
				} else if (c == "geom") {
					cols.push_back(
					    MakeCol("geom", MysqlFieldType::GEOMETRY, MysqlColumnFlag::BINARY, MysqlCharset::BINARY));
				}
			}
			vector<vector<pair<bool, string>>> rows;
			for (auto &r : all_rows) {
				vector<pair<bool, string>> row;
				for (auto &c : req_cols) {
					if (c == "id") {
						row.emplace_back(false, r.id);
					} else if (c == "flag") {
						row.emplace_back(false, r.flag);
					} else if (c == "ratio") {
						row.emplace_back(false, r.ratio);
					} else if (c == "score") {
						row.emplace_back(false, r.score);
					} else if (c == "doc") {
						row.emplace_back(false, r.doc);
					} else if (c == "dur") {
						row.emplace_back(false, r.dur);
					} else if (c == "born") {
						row.emplace_back(false, r.born);
					} else if (c == "yr") {
						row.emplace_back(false, r.yr);
					} else if (c == "big_dec") {
						row.emplace_back(false, r.big_dec);
					} else if (c == "geom") {
						row.emplace_back(false, r.geom);
					}
				}
				rows.push_back(std::move(row));
			}
			SendResultSet(client, seq_id, cols, rows);
			return;
		}

		// 3. SELECT on `shop`.`products`
		if (StringUtil::Contains(sql, "`shop`.`products`")) {
			string raw_bin1("\x00\xff\xfe\x42", 4);
			string raw_bin2("\x10\x20", 2);
			string bit_true("\x01", 1);
			string bit_false("\x00", 1);

			struct ProdRow {
				string id;
				string name;
				string price;
				double price_val;
				string active;
				string raw_sig;
				string released;
			};
			vector<ProdRow> all_rows = {
			    {"1", "Book", "100.50", 100.50, bit_true, raw_bin1, "2026-01-15"},
			    {"2", "book", "10.25", 10.25, bit_false, raw_bin2, "0000-00-00"},
			    {"3", "C:\\Data\\O'Brien", "50.00", 50.00, bit_true, raw_bin2, "2026-05-01"},
			};

			// Respect requested projection.
			auto sel_pos = sql.find("SELECT ");
			auto from_pos = sql.find(" FROM ");
			string proj = (sel_pos != string::npos && from_pos != string::npos)
			                  ? sql.substr(sel_pos + 7, from_pos - (sel_pos + 7))
			                  : "*";
			vector<string> req_cols;
			if (proj == "*") {
				req_cols = {"id", "name", "price", "active", "raw_sig", "released"};
			} else {
				for (auto &part : StringUtil::Split(proj, ',')) {
					auto c = part;
					StringUtil::Trim(c);
					c = StringUtil::Replace(c, "`", "");
					req_cols.push_back(c);
				}
			}

			vector<MysqlColumnDef41> cols;
			for (auto &c : req_cols) {
				if (c == "id") {
					cols.push_back(MakeCol("id", MysqlFieldType::LONG, MysqlColumnFlag::UNSIGNED));
				} else if (c == "name") {
					cols.push_back(MakeCol("name", MysqlFieldType::VAR_STRING));
				} else if (c == "price") {
					cols.push_back(
					    MakeCol("price", MysqlFieldType::NEWDECIMAL, 0, MysqlCharset::UTF8MB4_GENERAL_CI, 14, 2));
				} else if (c == "active") {
					cols.push_back(MakeCol("active", MysqlFieldType::BIT, 0, MysqlCharset::BINARY, 1, 0));
				} else if (c == "raw_sig") {
					cols.push_back(
					    MakeCol("raw_sig", MysqlFieldType::VAR_STRING, MysqlColumnFlag::BINARY, MysqlCharset::BINARY));
				} else if (c == "released") {
					cols.push_back(MakeCol("released", MysqlFieldType::DATE));
				}
			}

			vector<vector<pair<bool, string>>> rows;
			for (auto &r : all_rows) {
				if (StringUtil::Contains(upper, "`PRICE` > 20") && !(r.price_val > 20.0)) {
					continue;
				}
				// Simulate MySQL utf8mb4_0900_ai_ci case-insensitive equality returning BOTH 'Book' and 'book'!
				if (StringUtil::Contains(upper, "`NAME` = 'BOOK'") && !StringUtil::CIEquals(r.name, "Book")) {
					continue;
				}
				vector<pair<bool, string>> row;
				for (auto &c : req_cols) {
					if (c == "id") {
						row.emplace_back(false, r.id);
					} else if (c == "name") {
						row.emplace_back(false, r.name);
					} else if (c == "price") {
						row.emplace_back(false, r.price);
					} else if (c == "active") {
						row.emplace_back(false, r.active);
					} else if (c == "raw_sig") {
						row.emplace_back(false, r.raw_sig);
					} else if (c == "released") {
						row.emplace_back(false, r.released);
					}
				}
				rows.push_back(std::move(row));
			}
			SendResultSet(client, seq_id, cols, rows);
			return;
		}

		// 4. SELECT on `shop`.`no_pk_log`
		if (StringUtil::Contains(sql, "`shop`.`no_pk_log`")) {
			SendResultSet(client, seq_id, {MakeCol("msg", MysqlFieldType::VAR_STRING)}, {{{false, "mysql_event_1"}}});
			return;
		}

		// 5. Simple health query
		if (upper == "SELECT 1") {
			SendResultSet(client, seq_id, {MakeCol("1", MysqlFieldType::LONG)}, {{{false, "1"}}});
			return;
		}

		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);
	}

	bool AuthenticateClient(MysqlSocket &client) {
		vector<uint8_t> scramble = {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '1', '2',
		                            '3', '4', '5', '6', '7', '8', '9', '0', 'X', 'Y'};
		string initial_plugin = (auth_mode == MockMysqlAuthMode::NATIVE_PASSWORD ||
		                         auth_mode == MockMysqlAuthMode::SWITCH_TO_CACHING_SHA2_FULL)
		                            ? "mysql_native_password"
		                            : "caching_sha2_password";

		uint32_t caps = MysqlCap::LONG_PASSWORD | MysqlCap::LONG_FLAG | MysqlCap::CONNECT_WITH_DB |
		                MysqlCap::PROTOCOL_41 | MysqlCap::TRANSACTIONS | MysqlCap::SECURE_CONNECTION |
		                MysqlCap::PLUGIN_AUTH | MysqlCap::MULTI_RESULTS;

		vector<uint8_t> greeting;
		MysqlWireCodec::WriteUInt8(greeting, 0x0A);
		MysqlWireCodec::WriteNulString(greeting, "8.0.36-MockMySQL");
		MysqlWireCodec::WriteUInt32LE(greeting, 42);
		MysqlWireCodec::WriteBytes(greeting, scramble.data(), 8);
		MysqlWireCodec::WriteUInt8(greeting, 0x00);
		MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>(caps & 0xFFFF));
		MysqlWireCodec::WriteUInt8(greeting, static_cast<uint8_t>(MysqlCharset::UTF8MB4_GENERAL_CI));
		MysqlWireCodec::WriteUInt16LE(greeting, MysqlServerStatus::AUTOCOMMIT);
		MysqlWireCodec::WriteUInt16LE(greeting, static_cast<uint16_t>((caps >> 16) & 0xFFFF));
		MysqlWireCodec::WriteUInt8(greeting, 21);
		for (idx_t i = 0; i < 10; i++) {
			greeting.push_back(0);
		}
		MysqlWireCodec::WriteBytes(greeting, scramble.data() + 8, 12);
		MysqlWireCodec::WriteUInt8(greeting, 0x00);
		MysqlWireCodec::WriteNulString(greeting, initial_plugin);

		uint8_t seq = 0;
		client.SendMysqlPacket(greeting, seq);

		vector<uint8_t> resp;
		uint8_t cli_seq = 0;
		if (!client.TryRecvMysqlPacket(resp, cli_seq) || resp.size() < 32) {
			return false;
		}
		seq = static_cast<uint8_t>(cli_seq + 1);

		idx_t pos = 0;
		uint32_t cli_caps = MysqlWireCodec::ReadUInt32LE(resp, pos);
		if ((cli_caps & MysqlCap::MULTI_RESULTS) != 0) {
			saw_multi_results_cap = true;
		}
		pos += 4 + 1 + 23;                              // max_packet + charset + reserved
		(void)MysqlWireCodec::ReadNulString(resp, pos); // user

		string auth_bytes;
		if ((cli_caps & MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0) {
			auth_bytes = MysqlWireCodec::ReadLenEncString(resp, pos);
		} else {
			uint8_t alen = MysqlWireCodec::ReadUInt8(resp, pos);
			auth_bytes = MysqlWireCodec::ReadBytesAsString(resp, pos, alen);
		}
		vector<uint8_t> cli_auth(auth_bytes.begin(), auth_bytes.end());

		if (auth_mode == MockMysqlAuthMode::NATIVE_PASSWORD) {
			auto expected = MysqlAuthCrypto::ComputeNativePasswordResponse(expected_password, scramble);
			if (cli_auth != expected) {
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1045, "28000", "Access denied for user"), seq);
				return false;
			}
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq);
			return true;
		}

		if (auth_mode == MockMysqlAuthMode::CACHING_SHA2_FAST) {
			auto expected = MysqlAuthCrypto::ComputeCachingSha2Response(expected_password, scramble);
			if (cli_auth != expected) {
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1045, "28000", "Access denied (sha2 fast)"), seq);
				return false;
			}
			client.SendMysqlPacket({0x01, 0x03}, seq); // fast auth success
			client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq);
			return true;
		}

		if (auth_mode == MockMysqlAuthMode::SWITCH_TO_CACHING_SHA2_FULL) {
			// Send AuthSwitchRequest (0xFE) switching to caching_sha2_password with a fresh scramble.
			scramble = {'Z', 'Y', 'X', 'W', 'V', 'U', 'T', 'S', '9', '8',
			            '7', '6', '5', '4', '3', '2', '1', '0', 'A', 'B'};
			vector<uint8_t> sw;
			sw.push_back(0xFE);
			MysqlWireCodec::WriteNulString(sw, "caching_sha2_password");
			MysqlWireCodec::WriteBytes(sw, scramble.data(), scramble.size());
			sw.push_back(0x00);
			client.SendMysqlPacket(sw, seq);

			auto sw_resp = client.RecvMysqlPacket(cli_seq);
			seq = static_cast<uint8_t>(cli_seq + 1);
			auto expected_fast = MysqlAuthCrypto::ComputeCachingSha2Response(expected_password, scramble);
			if (sw_resp != expected_fast) {
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1045, "28000", "Access denied after switch"),
				                       seq);
				return false;
			}
		}

		// CACHING_SHA2_FULL_RSA (or second half of SWITCH_TO_CACHING_SHA2_FULL):
		// Tell client to perform Full Auth (0x01 0x04), send PEM RSA public key, decrypt OAEP-SHA1 ciphertext!
		client.SendMysqlPacket({0x01, 0x04}, seq);
		auto req_key = client.RecvMysqlPacket(cli_seq);
		if (req_key.size() != 1 || req_key[0] != 0x02) {
			return false;
		}
		seq = static_cast<uint8_t>(cli_seq + 1);
		vector<uint8_t> key_pkt;
		key_pkt.push_back(0x01);
		string pub(TEST_RSA_PUB_PEM);
		MysqlWireCodec::WriteBytes(key_pkt, pub.data(), pub.size());
		key_pkt.push_back(0x00); // Real MySQL 8.0 sends NUL-terminated PEM string!
		client.SendMysqlPacket(key_pkt, seq);

		auto enc_pw = client.RecvMysqlPacket(cli_seq);
		seq = static_cast<uint8_t>(cli_seq + 1);
		string decrypted = DecryptMysqlOaepPassword(enc_pw, scramble);
		if (decrypted != expected_password) {
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1045, "28000", "Access denied (RSA OAEP mismatch)"),
			                       seq);
			return false;
		}
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq);
		return true;
	}

	void HandleClient(MysqlSocket client) {
		client.SetCancelFlag(&running);
		try {
			if (!AuthenticateClient(client)) {
				return;
			}
			while (running.load()) {
				vector<uint8_t> pkt;
				uint8_t cmd_seq = 0;
				if (!client.TryRecvMysqlPacket(pkt, cmd_seq) || pkt.empty()) {
					break;
				}
				uint8_t resp_seq = static_cast<uint8_t>(cmd_seq + 1);
				if (pkt[0] == MysqlCmd::QUIT) {
					break;
				}
				if (pkt[0] == MysqlCmd::PING) {
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0),
					                       resp_seq);
					continue;
				}
				if (pkt[0] == MysqlCmd::QUERY) {
					string sql(reinterpret_cast<const char *>(pkt.data() + 1), pkt.size() - 1);
					HandleQuery(client, resp_seq, sql);
				}
			}
		} catch (...) {
		}
	}

	void ServeLoop() {
		while (running.load()) {
			auto sock = TcpSocket::Accept(listen_fd, running, 50);
			if (!sock.IsValid()) {
				break;
			}
			HandleClient(MysqlSocket(std::move(sock)));
		}
	}

	MockMysqlAuthMode auth_mode;
	string expected_password;
	intptr_t listen_fd;
	uint16_t port;
	atomic<bool> running;
	atomic<idx_t> write_query_count;
	atomic<bool> saw_price_pushdown;
	atomic<bool> saw_name_eq_pushdown;
	atomic<bool> saw_name_ne_pushdown;
	atomic<bool> saw_session_init;
	atomic<bool> saw_multi_results_cap;
	mutable mutex queries_lock;
	vector<string> recorded_queries;
	thread server_thread;
};

} // namespace
} // namespace duckdb

using namespace duckdb;

TEST_CASE("MySQL 8.0 Wire Protocol: native, caching_sha2_password fast & RSA-2048 OAEP full auth, AuthSwitch",
          "[mysql_overlay]") {
	// 1. mysql_native_password (happy path + wrong password rejection)
	{
		MockMysql80Server srv(MockMysqlAuthMode::NATIVE_PASSWORD, "s3cr3t!pw");
		uint16_t port = srv.Start();
		auto ok_params =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root:s3cr3t%%21pw@127.0.0.1:%u/shop", port));
		REQUIRE(ok_params.engine == UpstreamEngineType::MYSQL);
		REQUIRE(ok_params.schema == "shop");
		MysqlClient client(ok_params);
		// Disconnected client must throw IOException rather than implicitly connecting.
		REQUIRE(!client.IsConnected());
		REQUIRE_THROWS_AS(client.Query("SELECT 1"), IOException);
		REQUIRE(!client.IsConnected());

		client.Connect();
		REQUIRE(client.IsConnected());
		REQUIRE(srv.SawSessionInit());
		REQUIRE(!srv.SawMultiResultsCap());
		REQUIRE(client.Ping());
		auto res = client.Query("SELECT 1");
		REQUIRE(res.rows.size() == 1);
		REQUIRE(res.rows[0].values[0] == "1");
		client.Close();

		// Closed client must throw IOException rather than silently reconnecting.
		REQUIRE(!client.IsConnected());
		REQUIRE_THROWS_AS(client.Query("SELECT 1"), IOException);
		REQUIRE(!client.IsConnected());

		auto bad_params =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root:wrong@127.0.0.1:%u/shop", port));
		MysqlClient bad_client(bad_params);
		REQUIRE_THROWS_WITH(bad_client.Connect(), Catch::Contains("1045"));
		srv.Stop();
	}

	// 2. caching_sha2_password Fast Auth (0x01 0x03 -> OK)
	{
		MockMysql80Server srv(MockMysqlAuthMode::CACHING_SHA2_FAST, "MySQL8Fast!");
		uint16_t port = srv.Start();
		auto params =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root:MySQL8Fast%%21@127.0.0.1:%u/shop", port));
		MysqlClient client(params);
		client.Connect();
		REQUIRE(client.Query("SELECT 1").rows[0].values[0] == "1");
		client.Close();
		srv.Stop();
	}

	// 3. caching_sha2_password Full Auth with real RSA-2048 OAEP-SHA1 public key encryption & server private
	// decryption!
	{
		MockMysql80Server srv(MockMysqlAuthMode::CACHING_SHA2_FULL_RSA, "FullAuth#2026");
		uint16_t port = srv.Start();
		auto params = UpstreamConnectionParams::Parse(
		    StringUtil::Format("mysql://root:FullAuth%%232026@127.0.0.1:%u/shop", port));
		MysqlClient client(params);
		client.Connect();
		REQUIRE(client.Query("SELECT 1").rows[0].values[0] == "1");
		client.Close();
		srv.Stop();
	}

	// 4. AuthSwitchRequest (mysql_native_password -> caching_sha2_password Full Auth RSA-OAEP!)
	{
		MockMysql80Server srv(MockMysqlAuthMode::SWITCH_TO_CACHING_SHA2_FULL, "SwitchPw$99");
		uint16_t port = srv.Start();
		auto params =
		    UpstreamConnectionParams::Parse(StringUtil::Format("mysql://root:SwitchPw%%2499@127.0.0.1:%u/shop", port));
		MysqlClient client(params);
		client.Connect();
		REQUIRE(client.Query("SELECT 1").rows[0].values[0] == "1");
		client.Close();
		srv.Stop();
	}
}

TEST_CASE("MySQL 8.0 Overlay: MOUNT, rich types, CI collation pushdown safety, CoW isolation, and FREEZE TABLE",
          "[mysql_overlay]") {
	MockMysql80Server mock_mysql(MockMysqlAuthMode::CACHING_SHA2_FULL_RSA, "secret");
	uint16_t port = mock_mysql.Start();
	string conn_str = StringUtil::Format("mysql://readonly:secret@127.0.0.1:%u/shop", port);

	string db_path = TestCreatePath("mysql_overlay_m2.db");
	DeleteDatabase(db_path);

	{
		DuckDB db(db_path);
		Connection con(db);

		// 1. MOUNT mysql://.../shop -> default schema is 'shop' (0 rows copied)
		auto mount_res = con.Query("MOUNT '" + conn_str + "';");
		REQUIRE_NO_FAIL(*mount_res);
		REQUIRE(mount_res->RowCount() == 2);

		auto show_res = con.Query("SHOW MOUNTED TABLES;");
		REQUIRE_NO_FAIL(*show_res);
		REQUIRE(show_res->RowCount() == 2);
		REQUIRE(CHECK_COLUMN(show_res, 1, {"shop", "shop"}));

		// 2. Verify rich MySQL 8.0 types: UNSIGNED INT, DECIMAL(12,2), BIT(1), raw BLOB, backslash string, zero-date ->
		// NULL
		auto types_res =
		    con.Query("SELECT id, name, price, active, octet_length(raw_sig), released FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*types_res);
		REQUIRE(CHECK_COLUMN(types_res, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(types_res, 1, {"Book", "book", "C:\\Data\\O'Brien"}));
		REQUIRE(CHECK_COLUMN(types_res, 2,
		                     {Value::DECIMAL(10050, 12, 2), Value::DECIMAL(1025, 12, 2), Value::DECIMAL(5000, 12, 2)}));
		REQUIRE(CHECK_COLUMN(types_res, 3, {true, false, true}));
		REQUIRE(CHECK_COLUMN(types_res, 4, {4, 2, 2}));
		REQUIRE(types_res->Collection().GetValue(5, 0).ToString() == "2026-01-15");
		REQUIRE(types_res->Collection().GetValue(5, 1).IsNull()); // MySQL '0000-00-00' gracefully decoded as NULL!

		// 3. Verify numeric predicate pushdown (`price` > 20)
		auto sel_num = con.Query("SELECT id, price FROM products WHERE price > 20 ORDER BY id;");
		REQUIRE_NO_FAIL(*sel_num);
		REQUIRE(CHECK_COLUMN(sel_num, 0, {1, 3}));
		REQUIRE(mock_mysql.SawPricePushdown());

		// 4. Verify MySQL CI collation pushdown safety:
		// 4a. `name = 'Book'` pushes down (mock returns 'Book' + 'book'), local filter keeps ONLY exact 'Book'.
		auto sel_eq = con.Query("SELECT id, name FROM products WHERE name = 'Book' ORDER BY id;");
		REQUIRE_NO_FAIL(*sel_eq);
		REQUIRE(CHECK_COLUMN(sel_eq, 0, {1}));
		REQUIRE(CHECK_COLUMN(sel_eq, 1, {"Book"}));
		REQUIRE(mock_mysql.SawNameEqPushdown());

		// 4b. `name <> 'Book'` MUST NOT push down to MySQL CI collation so 'book' is NOT dropped!
		auto sel_ne = con.Query("SELECT id, name FROM products WHERE name <> 'Book' ORDER BY id;");
		REQUIRE_NO_FAIL(*sel_ne);
		REQUIRE(CHECK_COLUMN(sel_ne, 0, {2, 3}));
		REQUIRE(CHECK_COLUMN(sel_ne, 1, {"book", "C:\\Data\\O'Brien"}));
		REQUIRE(!mock_mysql.SawNameNePushdown());

		// 5. Branch CoW isolation: UPDATE, DELETE, INSERT (including binary BLOB), ALTER TABLE ADD COLUMN
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH exp;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH exp;"));

		REQUIRE_NO_FAIL(*con.Query("UPDATE products SET price = 88.88 WHERE id = 1;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 2;"));
		REQUIRE_NO_FAIL(*con.Query(
		    "INSERT INTO products VALUES (4, 'Desk\\Pro', 299.95, true, from_hex('deadbeef'), DATE '2026-06-01');"));
		REQUIRE_NO_FAIL(*con.Query("ALTER TABLE products ADD COLUMN tag VARCHAR DEFAULT 'sale';"));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'mysql exp changes';"));

		auto exp_res = con.Query("SELECT id, name, price, hex(raw_sig), tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*exp_res);
		REQUIRE(CHECK_COLUMN(exp_res, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(exp_res, 1, {"Book", "C:\\Data\\O'Brien", "Desk\\Pro"}));
		REQUIRE(CHECK_COLUMN(exp_res, 2,
		                     {Value::DECIMAL(8888, 12, 2), Value::DECIMAL(5000, 12, 2), Value::DECIMAL(29995, 12, 2)}));
		REQUIRE(CHECK_COLUMN(exp_res, 3, {"00FFFE42", "1020", "DEADBEEF"}));
		REQUIRE(CHECK_COLUMN(exp_res, 4, {"sale", "sale", "sale"}));

		// AT (BRANCH => 'main') still sees original MySQL state!
		auto main_at = con.Query("SELECT id, price FROM products AT (BRANCH => 'main') ORDER BY id;");
		REQUIRE_NO_FAIL(*main_at);
		REQUIRE(CHECK_COLUMN(main_at, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(main_at, 1,
		                     {Value::DECIMAL(10050, 12, 2), Value::DECIMAL(1025, 12, 2), Value::DECIMAL(5000, 12, 2)}));

		// Transaction ROLLBACK reverts overlay delta cleanly
		REQUIRE_NO_FAIL(*con.Query("BEGIN TRANSACTION;"));
		REQUIRE_NO_FAIL(*con.Query("DELETE FROM products WHERE id = 3;"));
		auto cnt_before_rb = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*cnt_before_rb);
		REQUIRE(CHECK_COLUMN(cnt_before_rb, 0, {2}));
		REQUIRE_NO_FAIL(*con.Query("ROLLBACK;"));
		auto cnt_after_rb = con.Query("SELECT count(*) FROM products;");
		REQUIRE_NO_FAIL(*cnt_after_rb);
		REQUIRE(CHECK_COLUMN(cnt_after_rb, 0, {3}));

		// Keyless table guardrail
		REQUIRE_NO_FAIL(*con.Query("INSERT INTO no_pk_log VALUES ('local_event_2');"));
		auto bad_del = con.Query("DELETE FROM no_pk_log;");
		REQUIRE(bad_del->HasError());
		REQUIRE(StringUtil::Contains(bad_del->GetError(), "FREEZE TABLE"));

		// Verify live MySQL received ZERO writes!
		REQUIRE(mock_mysql.GetWriteQueryCount() == 0);

		// 6. FREEZE TABLE products -> 100% offline columnar CoW!
		auto freeze_res = con.Query("FREEZE TABLE products;");
		REQUIRE_NO_FAIL(*freeze_res);
		REQUIRE(CHECK_COLUMN(freeze_res, 1, {3}));
		REQUIRE_NO_FAIL(*con.Query("COMMIT BRANCH 'frozen mysql products';"));
	}

	mock_mysql.Stop();

	{
		DuckDB db(db_path);
		Connection con(db);
		auto offline = con.Query("SELECT id, name, price, hex(raw_sig), tag FROM products ORDER BY id;");
		REQUIRE_NO_FAIL(*offline);
		REQUIRE(CHECK_COLUMN(offline, 0, {1, 3, 4}));
		REQUIRE(CHECK_COLUMN(offline, 3, {"00FFFE42", "1020", "DEADBEEF"}));
		REQUIRE(CHECK_COLUMN(offline, 4, {"sale", "sale", "sale"}));
	}

	DeleteDatabase(db_path);
}

TEST_CASE("MySQL 8.0 Type Safety, Pushdown Guardrails, Literals, and Protocol Codec", "[mysql_overlay]") {
	// 1. Type mapping consistency between wire protocol and information_schema
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("tinyint", "tinyint(1)", 3, 0) == LogicalType::TINYINT);
	REQUIRE(MysqlWireCodec::MysqlFieldToDuckType(MysqlFieldType::TINY, 0, MysqlCharset::BINARY, 1, 0) ==
	        LogicalType::TINYINT);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("year", "year", -1, -1) == LogicalType::SMALLINT);
	REQUIRE(MysqlWireCodec::MysqlFieldToDuckType(MysqlFieldType::YEAR, MysqlColumnFlag::UNSIGNED, MysqlCharset::BINARY,
	                                             4, 0) == LogicalType::SMALLINT);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("time", "time(6)", -1, -1) == LogicalType::INTERVAL);
	REQUIRE(MysqlWireCodec::MysqlFieldToDuckType(MysqlFieldType::TIME, 0, MysqlCharset::BINARY, 17, 6) ==
	        LogicalType::INTERVAL);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("decimal", "decimal(42,2)", 42, 2) == LogicalType::VARCHAR);
	REQUIRE(MysqlWireCodec::MysqlFieldToDuckType(MysqlFieldType::NEWDECIMAL, 0, MysqlCharset::UTF8MB4_GENERAL_CI, 44,
	                                             2) == LogicalType::VARCHAR);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("geometry", "geometry", -1, -1) == LogicalType::BLOB);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("point", "point", -1, -1) == LogicalType::BLOB);
	REQUIRE(MysqlWireCodec::MysqlInfoSchemaToDuckType("geomcollection", "geomcollection", -1, -1) == LogicalType::BLOB);
	REQUIRE(MysqlWireCodec::MysqlFieldToDuckType(MysqlFieldType::GEOMETRY, MysqlColumnFlag::BINARY,
	                                             MysqlCharset::BINARY, 0, 0) == LogicalType::BLOB);

	// 2. DDL type mapping and BuildAddColumnDdl TEXT vs VARCHAR(255)
	const auto &dialect = GetMysqlUpstreamDialect();
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::VARCHAR) == "TEXT");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::TIME) == "TIME(6)");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::INTERVAL) == "TIME(6)");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::TIMESTAMP) == "DATETIME(6)");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::TIMESTAMP_TZ) == "DATETIME(6)");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::HUGEINT) == "DECIMAL(39,0)");
	REQUIRE(MysqlWireCodec::DuckTypeToMysqlSqlType(LogicalType::UHUGEINT) == "DECIMAL(39,0)");

	ColumnDefinition no_def_col(Identifier("note"), LogicalType::VARCHAR);
	REQUIRE(dialect.BuildAddColumnDdl("shop", "products", no_def_col, false) ==
	        "ALTER TABLE `shop`.`products` ADD COLUMN `note` TEXT");
	ColumnDefinition with_def_col(Identifier("tag"), LogicalType::VARCHAR);
	with_def_col.SetDefaultValue(ConstantExpression::String("sale"));
	REQUIRE(dialect.BuildAddColumnDdl("shop", "products", with_def_col, false) ==
	        "ALTER TABLE `shop`.`products` ADD COLUMN `tag` VARCHAR(255) DEFAULT 'sale'");

	// 3. Literal formatting: NaN/Inf, infinite temporal, UTC TIMESTAMP_TZ, INTERVAL bounds
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::FLOAT(std::numeric_limits<float>::quiet_NaN())),
	                  NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::FLOAT(std::numeric_limits<float>::infinity())),
	                  NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())),
	                  NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::DOUBLE(-std::numeric_limits<double>::infinity())),
	                  NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::DATE(date_t::infinity())), NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::TIMESTAMP(timestamp_t::ninfinity())),
	                  NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::TIMESTAMPTZ(timestamp_tz_t::infinity())),
	                  NotImplementedException);

	auto utc_ts = Timestamp::FromString("2026-01-15 12:34:56.123456", false);
	REQUIRE(MysqlWireCodec::FormatMysqlLiteral(Value::TIMESTAMPTZ(timestamp_tz_t(utc_ts.value))) ==
	        "'2026-01-15 12:34:56.123456'");
	REQUIRE(MysqlWireCodec::FormatMysqlLiteral(Value::INTERVAL(0, 0, -3600LL * Interval::MICROS_PER_SEC)) ==
	        "'-01:00:00'");
	REQUIRE(MysqlWireCodec::FormatMysqlLiteral(
	            Value::INTERVAL(0, 0, 100LL * 3600LL * Interval::MICROS_PER_SEC + 500000LL)) == "'100:00:00.5'");
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::INTERVAL(1, 0, 0)), NotImplementedException);
	REQUIRE_THROWS_AS(MysqlWireCodec::FormatMysqlLiteral(Value::INTERVAL(0, 1, 0)), NotImplementedException);
	REQUIRE_THROWS_AS(
	    MysqlWireCodec::FormatMysqlLiteral(Value::INTERVAL(0, 0, 839LL * 3600LL * Interval::MICROS_PER_SEC)),
	    NotImplementedException);

	// 4. ParseMysqlWireValue: partial-zero dates & TIME -> INTERVAL
	REQUIRE(MysqlWireCodec::ParseMysqlWireValue("2020-00-15", LogicalType::DATE).IsNull());
	REQUIRE(MysqlWireCodec::ParseMysqlWireValue("2020-01-00", LogicalType::DATE).IsNull());
	REQUIRE(MysqlWireCodec::ParseMysqlWireValue("2020-00-15 10:20:30", LogicalType::TIMESTAMP).IsNull());
	auto neg_iv = MysqlWireCodec::ParseMysqlWireValue("-01:00:00", LogicalType::INTERVAL);
	REQUIRE(IntervalValue::Get(neg_iv).months == 0);
	REQUIRE(IntervalValue::Get(neg_iv).days == 0);
	REQUIRE(IntervalValue::Get(neg_iv).micros == -3600LL * Interval::MICROS_PER_SEC);

	// 5. CanPushFilterOp guardrails
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::VARCHAR, "", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::VARCHAR, "json", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::VARCHAR, "decimal", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::FLOAT, "float", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::INTERVAL, "time", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::SMALLINT, "year", ExpressionType::COMPARE_GREATERTHAN));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::DATE, "date", ExpressionType::OPERATOR_IS_NULL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::TIMESTAMP, "datetime", ExpressionType::OPERATOR_IS_NOT_NULL));
	REQUIRE(dialect.CanPushFilterOp(LogicalType::VARCHAR, "varchar", ExpressionType::COMPARE_EQUAL));
	REQUIRE(!dialect.CanPushFilterOp(LogicalType::VARCHAR, "varchar", ExpressionType::COMPARE_LESSTHAN));

	// 6. Protocol codec robustness: 0xFF error message, lenenc overflow, ColumnDef41 0x0C marker
	{
		vector<uint8_t> bad_ff {0xFF};
		idx_t pos = 0;
		bool caught = false;
		try {
			(void)MysqlWireCodec::ReadLenEncInt(bad_ff, pos);
		} catch (IOException &ex) {
			caught = true;
			REQUIRE(!StringUtil::Contains(ex.what(), "0xFB"));
		}
		REQUIRE(caught);

		vector<uint8_t> huge_len {0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};
		pos = 0;
		REQUIRE_THROWS_AS(MysqlWireCodec::ReadLenEncString(huge_len, pos), IOException);

		MysqlColumnDef41 def;
		def.name = "x";
		auto col_pkt = MysqlWireCodec::BuildColumnDef41(def);
		// Corrupt the 0x0C fixed-length marker (right after 6 lenenc strings: "def", "", "", "", "x", "").
		idx_t marker_pos = 4 + 1 + 1 + 1 + 2 + 1;
		REQUIRE(col_pkt[marker_pos] == 0x0C);
		col_pkt[marker_pos] = 0x0B;
		REQUIRE_THROWS_AS(MysqlWireCodec::ParseColumnDef41(col_pkt), IOException);
	}

	// 7. End-to-end Overlay queries verifying TINYINT(1), TIME/INTERVAL, zero dates, and pushdown safety
	MockMysql80Server mock_mysql(MockMysqlAuthMode::NATIVE_PASSWORD, "secret");
	uint16_t port = mock_mysql.Start();
	string conn_str = StringUtil::Format("mysql://root:secret@127.0.0.1:%u/types_db", port);

	string db_path = TestCreatePath("mysql_overlay_type_safety.db");
	DeleteDatabase(db_path);

	{
		DuckDB db(db_path);
		Connection con(db);

		REQUIRE_NO_FAIL(*con.Query("MOUNT '" + conn_str + "';"));
		REQUIRE(mock_mysql.SawSessionInit());

		// TINYINT(1) value 2/-1/0 round-trips as TINYINT (not BOOLEAN false), TIME as INTERVAL, zero/partial dates as
		// NULL, DECIMAL(42,2) as VARCHAR, GEOMETRY as BLOB, YEAR as SMALLINT.
		auto all_res = con.Query("SELECT id, flag, typeof(flag), dur::VARCHAR, typeof(dur), born, yr, typeof(yr), "
		                         "big_dec, typeof(big_dec), octet_length(geom), typeof(geom) "
		                         "FROM rich_types ORDER BY id;");
		REQUIRE_NO_FAIL(*all_res);
		REQUIRE(CHECK_COLUMN(all_res, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(all_res, 1, {2, -1, 0}));
		REQUIRE(CHECK_COLUMN(all_res, 2, {"TINYINT", "TINYINT", "TINYINT"}));
		REQUIRE(CHECK_COLUMN(all_res, 3, {"-01:00:00", "100:00:00.5", "-838:59:59"}));
		REQUIRE(CHECK_COLUMN(all_res, 4, {"INTERVAL", "INTERVAL", "INTERVAL"}));
		REQUIRE(all_res->Collection().GetValue(5, 0).ToString() == "2026-01-15");
		REQUIRE(all_res->Collection().GetValue(5, 1).IsNull());
		REQUIRE(all_res->Collection().GetValue(5, 2).IsNull());
		REQUIRE(CHECK_COLUMN(all_res, 6, {2024, 2025, 2026}));
		REQUIRE(CHECK_COLUMN(all_res, 7, {"SMALLINT", "SMALLINT", "SMALLINT"}));
		REQUIRE(CHECK_COLUMN(all_res, 8, {"1234567890123456789012345678901234567890.12", "99.99", "-0.01"}));
		REQUIRE(CHECK_COLUMN(all_res, 9, {"VARCHAR", "VARCHAR", "VARCHAR"}));
		REQUIRE(CHECK_COLUMN(all_res, 10, {4, 2, 1}));
		REQUIRE(CHECK_COLUMN(all_res, 11, {"BLOB", "BLOB", "BLOB"}));

		auto saw_where_on_rich_types = [&]() -> bool {
			for (const auto &q : mock_mysql.GetRecordedQueries()) {
				if (StringUtil::Contains(q, "`types_db`.`rich_types`") &&
				    StringUtil::Contains(StringUtil::Upper(q), " WHERE ")) {
					return true;
				}
			}
			return false;
		};

		// Positive control: INT equality IS pushed down.
		mock_mysql.ClearRecordedQueries();
		auto int_eq = con.Query("SELECT id FROM rich_types WHERE id = 1;");
		REQUIRE_NO_FAIL(*int_eq);
		REQUIRE(CHECK_COLUMN(int_eq, 0, {1}));
		REQUIRE(saw_where_on_rich_types());

		// FLOAT equality MUST NOT be pushed down.
		mock_mysql.ClearRecordedQueries();
		auto flt_eq = con.Query("SELECT id FROM rich_types WHERE ratio = 0.1::FLOAT;");
		REQUIRE_NO_FAIL(*flt_eq);
		REQUIRE(CHECK_COLUMN(flt_eq, 0, {1}));
		REQUIRE(!saw_where_on_rich_types());

		// JSON equality MUST NOT be pushed down.
		mock_mysql.ClearRecordedQueries();
		auto json_eq = con.Query("SELECT id FROM rich_types WHERE doc = '{\"a\":1}';");
		REQUIRE_NO_FAIL(*json_eq);
		REQUIRE(CHECK_COLUMN(json_eq, 0, {1}));
		REQUIRE(!saw_where_on_rich_types());

		// DATE IS NULL MUST NOT be pushed down so zero/partial-zero dates are not dropped.
		mock_mysql.ClearRecordedQueries();
		auto date_null = con.Query("SELECT id FROM rich_types WHERE born IS NULL ORDER BY id;");
		REQUIRE_NO_FAIL(*date_null);
		REQUIRE(CHECK_COLUMN(date_null, 0, {2, 3}));
		REQUIRE(!saw_where_on_rich_types());

		// NaN filter MUST NOT be pushed down and evaluates locally without crashing.
		mock_mysql.ClearRecordedQueries();
		auto nan_eq = con.Query("SELECT id FROM rich_types WHERE score = 'NaN'::DOUBLE;");
		REQUIRE_NO_FAIL(*nan_eq);
		REQUIRE(nan_eq->RowCount() == 0);
		REQUIRE(!saw_where_on_rich_types());

		mock_mysql.ClearRecordedQueries();
		auto nan_lt = con.Query("SELECT id FROM rich_types WHERE score < 'NaN'::DOUBLE ORDER BY id;");
		REQUIRE_NO_FAIL(*nan_lt);
		REQUIRE(CHECK_COLUMN(nan_lt, 0, {1, 2, 3}));
		REQUIRE(!saw_where_on_rich_types());

		// TIME/INTERVAL and YEAR predicates MUST NOT be pushed down.
		mock_mysql.ClearRecordedQueries();
		auto iv_eq = con.Query("SELECT id FROM rich_types WHERE dur = CAST('100:00:00.5' AS INTERVAL);");
		REQUIRE_NO_FAIL(*iv_eq);
		REQUIRE(CHECK_COLUMN(iv_eq, 0, {2}));
		REQUIRE(!saw_where_on_rich_types());

		mock_mysql.ClearRecordedQueries();
		auto yr_gt = con.Query("SELECT id FROM rich_types WHERE yr > 2024 ORDER BY id;");
		REQUIRE_NO_FAIL(*yr_gt);
		REQUIRE(CHECK_COLUMN(yr_gt, 0, {2, 3}));
		REQUIRE(!saw_where_on_rich_types());

		// Verify TINYINT(1) = 2 and INTERVAL '-01:00:00' / '100:00:00.5' survive CoW Delta mutations cleanly.
		REQUIRE_NO_FAIL(*con.Query("CREATE BRANCH t_cow;"));
		REQUIRE_NO_FAIL(*con.Query("USE BRANCH t_cow;"));
		REQUIRE_NO_FAIL(
		    *con.Query("UPDATE rich_types SET flag = 2, dur = CAST('100:00:00.5' AS INTERVAL) WHERE id = 3;"));
		auto cow_res = con.Query("SELECT id, flag, dur::VARCHAR FROM rich_types ORDER BY id;");
		REQUIRE_NO_FAIL(*cow_res);
		REQUIRE(CHECK_COLUMN(cow_res, 0, {1, 2, 3}));
		REQUIRE(CHECK_COLUMN(cow_res, 1, {2, -1, 2}));
		REQUIRE(CHECK_COLUMN(cow_res, 2, {"-01:00:00", "100:00:00.5", "100:00:00.5"}));
	}

	mock_mysql.Stop();
	DeleteDatabase(db_path);
}
