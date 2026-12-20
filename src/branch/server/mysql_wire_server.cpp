#include "mysql_wire_server_internal.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace detail {

static bool IsPlainDmlTokens(const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end) {
	if (tok_begin >= tok_end) {
		return false;
	}
	return TokWordIEq(sql, tokens[tok_begin], "INSERT") || TokWordIEq(sql, tokens[tok_begin], "UPDATE") ||
	       TokWordIEq(sql, tokens[tok_begin], "DELETE");
}

} // namespace detail

GraftMysqlWireServer::GraftMysqlWireServer(DuckDB &db_p, GraftServerConfig config_p)
    : GraftWireServerBase(db_p, std::move(config_p)) {
}

GraftMysqlWireServer::~GraftMysqlWireServer() {
	Stop();
}

void GraftMysqlWireServer::HandleClient(TcpSocket base_client, uint32_t session_id) {
	MysqlSocket client(std::move(base_client));
	ActiveClientGuard client_guard(*this, session_id, client);
	if (!client_guard.IsActive()) {
		return;
	}

	try {
		// 1. Send MySQL Initial HandshakeV10 packet (seq_id == 0).
		std::array<uint8_t, 20> scramble {};
		RandomEngine rng;
		rng.RandomData(scramble.data(), scramble.size());
		for (auto &b : scramble) {
			// Keep scramble bytes strictly non-NUL printable ASCII [0x21..0x7E] like MySQL Server.
			b = static_cast<uint8_t>(0x21 + (b % 94));
		}

		uint8_t seq_id = 0;
		client.SendMysqlPacket(detail::BuildMysqlGreetingPacket(session_id, scramble), seq_id);

		// 2. Receive Client HandshakeResponse41 (seq_id == 1).
		vector<uint8_t> resp_pkt;
		uint8_t cli_seq = 0;
		if (!client.TryRecvMysqlPacket(resp_pkt, cli_seq) || resp_pkt.size() < 32) {
			return;
		}
		seq_id = static_cast<uint8_t>(cli_seq + 1);

		idx_t pos = 0;
		uint32_t client_caps = MysqlWireCodec::ReadUInt32LE(resp_pkt, pos);
		(void)MysqlWireCodec::ReadUInt32LE(resp_pkt, pos); // max_packet_size
		(void)MysqlWireCodec::ReadUInt8(resp_pkt, pos);    // charset
		pos += 23;                                         // reserved

		bool deprecate_eof = (client_caps & MysqlCap::DEPRECATE_EOF) != 0;
		bool allow_multi_statements = (client_caps & MysqlCap::MULTI_STATEMENTS) != 0;
		string user_name = pos < resp_pkt.size() ? MysqlWireCodec::ReadNulString(resp_pkt, pos) : "root";

		// Read auth response bytes.
		string auth_response;
		if (pos < resp_pkt.size()) {
			if ((client_caps & MysqlCap::PLUGIN_AUTH_LENENC_CLIENT_DATA) != 0) {
				auth_response = MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
			} else if ((client_caps & MysqlCap::SECURE_CONNECTION) != 0) {
				uint8_t auth_len = MysqlWireCodec::ReadUInt8(resp_pkt, pos);
				if (auth_len <= resp_pkt.size() - pos) {
					auth_response = MysqlWireCodec::ReadBytesAsString(resp_pkt, pos, auth_len);
				} else {
					client.SendMysqlPacket(
					    MysqlWireCodec::BuildErrPacket(1045, "28000", "Truncated authentication response"), seq_id);
					return;
				}
			} else {
				auth_response = MysqlWireCodec::ReadNulString(resp_pkt, pos);
			}
		}

		string raw_db;
		if ((client_caps & MysqlCap::CONNECT_WITH_DB) != 0 && pos < resp_pkt.size()) {
			raw_db = MysqlWireCodec::ReadNulString(resp_pkt, pos);
		}
		string client_auth_plugin;
		if ((client_caps & MysqlCap::PLUGIN_AUTH) != 0 && pos < resp_pkt.size()) {
			client_auth_plugin = MysqlWireCodec::ReadNulString(resp_pkt, pos);
		}

		if (!config.auth_token.empty() &&
		    !detail::VerifyMysqlNativePasswordAuth(config.auth_token, scramble, client_auth_plugin, auth_response)) {
			client.SendMysqlPacket(
			    MysqlWireCodec::BuildErrPacket(
			        1045, "28000",
			        StringUtil::Format("Access denied for user '%s'@'%s' (using password: %s)", user_name,
			                           config.listen_host, auth_response.empty() ? "NO" : "YES")),
			    seq_id);
			return;
		}

		unordered_map<string, string> connect_attrs;
		if ((client_caps & MysqlCap::CONNECT_ATTRS) != 0 && pos < resp_pkt.size()) {
			try {
				uint64_t attrs_len = MysqlWireCodec::ReadLenEncInt(resp_pkt, pos);
				idx_t remaining = resp_pkt.size() - pos;
				idx_t attrs_end = pos + MinValue<idx_t>(remaining, static_cast<idx_t>(attrs_len));
				while (pos < attrs_end) {
					string k = MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
					if (pos >= attrs_end) {
						break;
					}
					string v = MysqlWireCodec::ReadLenEncString(resp_pkt, pos);
					connect_attrs[StringUtil::Lower(k)] = std::move(v);
				}
			} catch (const std::exception &) {
				// Optional client connect attributes are malformed; continue handshake with parsed subset.
			}
		}

		// Resolve startup branch from connect_attrs["branch"] or database ("db/branch" / "db@branch").
		string current_db;
		string requested_branch = config.default_branch;
		if (!raw_db.empty()) {
			string parsed_branch;
			detail::ParseMysqlDbAndBranch(raw_db, current_db, parsed_branch);
			if (!parsed_branch.empty()) {
				requested_branch = parsed_branch;
			}
		}
		auto attr_it = connect_attrs.find("branch");
		if (attr_it != connect_attrs.end() && !attr_it->second.empty()) {
			requested_branch = attr_it->second;
		}
		if (current_db.empty()) {
			current_db = "graft";
		}

		GraftSessionState session(db, session_id);
		string init_err = runner.InitSession(session, requested_branch);
		if (!init_err.empty()) {
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", init_err), seq_id);
			return;
		}

		// Send Authentication OK packet.
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, MysqlServerStatus::AUTOCOMMIT, 0), seq_id);

		// 3. Main Command Loop.
		unordered_map<uint32_t, detail::MysqlPreparedStmt> prepared_stmts;
		uint32_t next_stmt_id = 1;
		bool session_autocommit = true;
		bool ansi_quotes = false;

		auto current_status_flags = [&]() -> uint16_t {
			uint16_t flags = session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0;
			if (!GraftSessionRunner::IsAutoCommit(session)) {
				flags |= MysqlServerStatus::IN_TRANS;
			}
			return flags;
		};

		auto maybe_begin_implicit_tx_for_dml = [&](bool is_dml) {
			if (is_dml && !session_autocommit && GraftSessionRunner::IsAutoCommit(session)) {
				(void)runner.ExecuteQuery(session, "BEGIN TRANSACTION;", config.verbose);
			}
		};

		vector<uint8_t> cmd_pkt;
		while (running.load()) {
			uint8_t cmd_seq = 0;
			if (!client.TryRecvMysqlPacket(cmd_pkt, cmd_seq) || cmd_pkt.empty()) {
				break;
			}
			uint8_t resp_seq = static_cast<uint8_t>(cmd_seq + 1);
			uint8_t cmd = cmd_pkt[0];

			if (cmd == MysqlCmd::QUIT) {
				break;
			}

			bool expects_response = (cmd != MysqlCmd::STMT_SEND_LONG_DATA && cmd != MysqlCmd::STMT_CLOSE);
			bool emitted_response = false;
			bool keep_alive = true;

			try {
				if (cmd == MysqlCmd::PING) {
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::INIT_DB) {
					string db_spec(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					string parsed_db;
					string parsed_branch;
					detail::ParseMysqlDbAndBranch(db_spec, parsed_db, parsed_branch);
					if (!parsed_branch.empty()) {
						auto err = runner.SwitchBranch(session, parsed_branch);
						if (!err.empty()) {
							emitted_response = true;
							client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", err), resp_seq);
							continue;
						}
					}
					if (!parsed_db.empty()) {
						current_db = parsed_db;
					}
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::FIELD_LIST) {
					idx_t p = 1;
					string tbl = detail::UnquoteIdent(MysqlWireCodec::ReadNulString(cmd_pkt, p));
					string q = StringUtil::Format(
					    "SELECT column_name, data_type FROM duckdb_columns() "
					    "WHERE schema_name = 'main' AND lower(table_name) = lower('%s') ORDER BY column_index;",
					    StringUtil::Replace(tbl, "'", "''"));
					auto res = runner.ExecuteQuery(session, q, config.verbose);
					if (res->HasError()) {
						auto err = detail::MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()),
						                       resp_seq);
					} else {
						emitted_response = true;
						detail::SendMysqlFieldListColumns(client, resp_seq, deprecate_eof, current_status_flags(),
						                                  current_db, tbl, *res);
					}
				} else if (cmd == MysqlCmd::QUERY) {
					string raw_sql(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					auto tokens = detail::TokenizeMysqlSql(raw_sql, ansi_quotes);
					auto stmts = detail::SplitMysqlStatements(tokens);
					if (stmts.empty()) {
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0),
						                       resp_seq);
					} else if (stmts.size() > 1 && !allow_multi_statements) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(
						        1064, "42000", "Multiple statements are disabled; enable CLIENT_MULTI_STATEMENTS"),
						    resp_seq);
					} else {
						for (idx_t si = 0; si < stmts.size(); si++) {
							emitted_response = false;
							bool has_more = (si + 1 < stmts.size());
							uint16_t extra_status = has_more ? MysqlServerStatus::MORE_RESULTS_EXISTS : 0;
							idx_t tok_begin = stmts[si].first;
							idx_t tok_end = stmts[si].second;

							auto compat = detail::TryHandleMysqlCompatQuery(
							    client, resp_seq, deprecate_eof, current_status_flags(), extra_status, runner, session,
							    current_db, session_autocommit, ansi_quotes, user_name, raw_sql, tokens, tok_begin,
							    tok_end, config.verbose, emitted_response);
							if (compat == detail::CompatStatus::HANDLED_OK) {
								continue;
							}
							if (compat == detail::CompatStatus::HANDLED_ERROR) {
								break;
							}

							string rewritten =
							    detail::RewriteMysqlTokensForDuckDb(raw_sql, tokens, tok_begin, tok_end, ansi_quotes);
							maybe_begin_implicit_tx_for_dml(
							    detail::IsPlainDmlTokens(raw_sql, tokens, tok_begin, tok_end));
							auto res = runner.ExecuteQuery(session, rewritten, config.verbose);

							bool sent_error = false;
							optional_ptr<QueryResult> last_ok;
							for (optional_ptr<QueryResult> cur = res.get(); cur; cur = cur->next.get()) {
								if (cur->HasError()) {
									auto err = detail::MapDuckErrorToMysql(cur->GetErrorType(), cur->GetError());
									emitted_response = true;
									client.SendMysqlPacket(
									    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, cur->GetError()),
									    resp_seq);
									sent_error = true;
									break;
								}
								last_ok = cur;
							}
							if (sent_error) {
								break;
							}
							if (last_ok) {
								uint16_t stmt_status = static_cast<uint16_t>(current_status_flags() | extra_status);
								emitted_response = true;
								if (GraftSessionRunner::IsRowProducingResult(*last_ok)) {
									detail::SendDuckResultAsText(client, resp_seq, deprecate_eof, stmt_status,
									                             current_db, *last_ok);
								} else {
									idx_t affected = GraftSessionRunner::ExtractAffectedRows(*last_ok);
									client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(affected, 0, stmt_status, 0),
									                       resp_seq);
								}
							}
						}
					}
				} else if (cmd == MysqlCmd::STMT_PREPARE) {
					string raw_sql(reinterpret_cast<const char *>(cmd_pkt.data() + 1), cmd_pkt.size() - 1);
					auto tokens = detail::TokenizeMysqlSql(raw_sql, ansi_quotes);
					auto stmts = detail::SplitMysqlStatements(tokens);
					if (stmts.empty()) {
						emitted_response = true;
						client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1065, "42000", "Query was empty"),
						                       resp_seq);
					} else if (stmts.size() > 1) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1064, "42000",
						                                   "Prepared statement cannot contain multiple statements"),
						    resp_seq);
					} else {
						string rewritten = detail::RewriteMysqlTokensForDuckDb(raw_sql, tokens, stmts[0].first,
						                                                       stmts[0].second, ansi_quotes);
						auto duck_stmt = runner.Prepare(session, rewritten);
						if (duck_stmt->HasError()) {
							auto err =
							    detail::MapDuckErrorToMysql(duck_stmt->GetErrorObject().Type(), duck_stmt->GetError());
							emitted_response = true;
							client.SendMysqlPacket(
							    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, duck_stmt->GetError()),
							    resp_seq);
						} else {
							detail::MysqlPreparedStmt ps;
							ps.stmt_id = next_stmt_id++;
							ps.rewritten_sql = std::move(rewritten);
							ps.num_params = NumericCast<uint16_t>(duck_stmt->GetParameterCount());
							if (duck_stmt->MetadataAvailable() &&
							    duck_stmt->GetStatementProperties().return_type == StatementReturnType::QUERY_RESULT) {
								ps.num_columns = NumericCast<uint16_t>(duck_stmt->ColumnCount());
							} else {
								ps.num_columns = 0;
							}
							ps.duck_stmt = std::move(duck_stmt);

							emitted_response = true;
							detail::SendMysqlPreparedOkAndMetadata(client, resp_seq, deprecate_eof,
							                                       current_status_flags(), current_db, ps);
							prepared_stmts[ps.stmt_id] = std::move(ps);
						}
					}
				} else if (cmd == MysqlCmd::STMT_SEND_LONG_DATA) {
					// Per MySQL wire specification, COM_STMT_SEND_LONG_DATA sends no response packet.
					if (cmd_pkt.size() >= 7) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						uint16_t param_id = MysqlWireCodec::ReadUInt16LE(cmd_pkt, p);
						auto sit = prepared_stmts.find(stmt_id);
						if (sit != prepared_stmts.end() && param_id < sit->second.num_params) {
							sit->second.long_data[param_id].append(reinterpret_cast<const char *>(cmd_pkt.data() + p),
							                                       cmd_pkt.size() - p);
						}
					}
				} else if (cmd == MysqlCmd::STMT_EXECUTE) {
					idx_t p = 1;
					uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
					(void)MysqlWireCodec::ReadUInt8(cmd_pkt, p);    // flags
					(void)MysqlWireCodec::ReadUInt32LE(cmd_pkt, p); // iteration_count

					auto sit = prepared_stmts.find(stmt_id);
					if (sit == prepared_stmts.end() || !sit->second.duck_stmt) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1243, "HY000", "Unknown prepared statement handler"),
						    resp_seq);
					} else {
						auto &ps = sit->second;
						auto long_data = std::move(ps.long_data);
						ps.long_data.clear();
						vector<Value> param_values;
						bool parse_error = false;
						if (ps.num_params > 0) {
							idx_t null_bitmap_len = (ps.num_params + 7) / 8;
							if (null_bitmap_len + 1 > cmd_pkt.size() - p) {
								emitted_response = true;
								client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(
								                           1210, "HY000", "Truncated COM_STMT_EXECUTE parameters"),
								                       resp_seq);
								parse_error = true;
							} else {
								vector<uint8_t> null_bitmap(cmd_pkt.begin() + static_cast<std::ptrdiff_t>(p),
								                            cmd_pkt.begin() +
								                                static_cast<std::ptrdiff_t>(p + null_bitmap_len));
								p += null_bitmap_len;
								uint8_t new_params_flag = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
								if (new_params_flag == 1) {
									ps.param_types.clear();
									ps.param_types.reserve(ps.num_params);
									for (uint16_t i = 0; i < ps.num_params; i++) {
										uint8_t ftype = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
										uint8_t uflag = MysqlWireCodec::ReadUInt8(cmd_pkt, p);
										ps.param_types.emplace_back(ftype, (uflag & 0x80) != 0);
									}
								}
								param_values.reserve(ps.num_params);
								for (uint16_t i = 0; i < ps.num_params; i++) {
									bool is_null = (null_bitmap[i / 8] & (1U << (i % 8))) != 0;
									if (is_null) {
										param_values.emplace_back(LogicalType::SQLNULL);
										continue;
									}
									uint8_t ftype = i < ps.param_types.size() ? ps.param_types[i].first
									                                          : MysqlFieldType::VAR_STRING;
									bool is_unsigned = i < ps.param_types.size() ? ps.param_types[i].second : false;
									auto ld_it = long_data.find(i);
									if (ld_it != long_data.end()) {
										bool use_blob = detail::IsMysqlBlobFieldType(ftype);
										if (use_blob) {
											LogicalType expected_type;
											if (ps.duck_stmt->TryGetParameterType(Identifier(to_string(i + 1)),
											                                      expected_type) &&
											    expected_type.id() == LogicalTypeId::VARCHAR &&
											    Value::StringIsValid(ld_it->second)) {
												use_blob = false;
											}
										}
										if (use_blob) {
											param_values.push_back(Value::BLOB_RAW(ld_it->second));
										} else {
											param_values.emplace_back(ld_it->second);
										}
									} else {
										param_values.push_back(
										    detail::DecodeBinaryParamToDuckValue(cmd_pkt, p, ftype, is_unsigned));
									}
								}
							}
						}

						if (!parse_error) {
							auto st = ps.duck_stmt->GetStatementType();
							bool is_dml =
							    (st == StatementType::INSERT_STATEMENT || st == StatementType::UPDATE_STATEMENT ||
							     st == StatementType::DELETE_STATEMENT);
							maybe_begin_implicit_tx_for_dml(is_dml);

							auto res = runner.ExecutePrepared(session, *ps.duck_stmt, param_values, config.verbose);
							if (res->HasError()) {
								auto err = detail::MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
								emitted_response = true;
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), resp_seq);
							} else if (GraftSessionRunner::IsRowProducingResult(*res)) {
								emitted_response = true;
								detail::SendDuckResultAsBinary(client, resp_seq, deprecate_eof, current_status_flags(),
								                               current_db, *res);
							} else {
								idx_t affected = GraftSessionRunner::ExtractAffectedRows(*res);
								emitted_response = true;
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(affected, 0, current_status_flags(), 0), resp_seq);
							}
						}
					}
				} else if (cmd == MysqlCmd::STMT_RESET) {
					if (cmd_pkt.size() >= 5) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						auto sit = prepared_stmts.find(stmt_id);
						if (sit != prepared_stmts.end()) {
							sit->second.long_data.clear();
						}
					}
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else if (cmd == MysqlCmd::STMT_CLOSE) {
					if (cmd_pkt.size() >= 5) {
						idx_t p = 1;
						uint32_t stmt_id = MysqlWireCodec::ReadUInt32LE(cmd_pkt, p);
						prepared_stmts.erase(stmt_id);
					}
					// Per MySQL wire specification, COM_STMT_CLOSE sends no response packet.
				} else if (cmd == MysqlCmd::SET_OPTION) {
					if (cmd_pkt.size() < 3) {
						emitted_response = true;
						client.SendMysqlPacket(
						    MysqlWireCodec::BuildErrPacket(1064, "42000", "Truncated COM_SET_OPTION packet"), resp_seq);
					} else {
						idx_t p = 1;
						uint16_t option = MysqlWireCodec::ReadUInt16LE(cmd_pkt, p);
						if (option == detail::MYSQL_OPTION_MULTI_STATEMENTS_ON) {
							allow_multi_statements = true;
							emitted_response = true;
							if (deprecate_eof) {
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0, true), resp_seq);
							} else {
								client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
								                       resp_seq);
							}
						} else if (option == detail::MYSQL_OPTION_MULTI_STATEMENTS_OFF) {
							allow_multi_statements = false;
							emitted_response = true;
							if (deprecate_eof) {
								client.SendMysqlPacket(
								    MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0, true), resp_seq);
							} else {
								client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, current_status_flags()),
								                       resp_seq);
							}
						} else {
							emitted_response = true;
							client.SendMysqlPacket(
							    MysqlWireCodec::BuildErrPacket(
							        1064, "42000", StringUtil::Format("Unsupported COM_SET_OPTION value: %u", option)),
							    resp_seq);
						}
					}
				} else if (cmd == MysqlCmd::RESET_CONNECTION) {
					if (!GraftSessionRunner::IsAutoCommit(session)) {
						(void)runner.ExecuteQuery(session, "ROLLBACK;", config.verbose);
					}
					session_autocommit = true;
					ansi_quotes = false;
					prepared_stmts.clear();
					emitted_response = true;
					client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, current_status_flags(), 0), resp_seq);
				} else {
					emitted_response = true;
					client.SendMysqlPacket(
					    MysqlWireCodec::BuildErrPacket(1047, "08S01",
					                                   StringUtil::Format("Unsupported MySQL command: 0x%02x", cmd)),
					    resp_seq);
				}
			} catch (const IOException &) {
				throw;
			} catch (const Exception &ex) {
				if (expects_response && !emitted_response) {
					ErrorData err(ex);
					auto mapped = detail::MapDuckErrorToMysql(err.Type(), err.Message());
					client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(mapped.code, mapped.sqlstate, err.Message()),
					                       resp_seq);
				} else if (emitted_response) {
					keep_alive = false;
				}
			} catch (const std::exception &ex) {
				if (expects_response && !emitted_response) {
					client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1105, "HY000", ex.what()), resp_seq);
				} else if (emitted_response) {
					keep_alive = false;
				}
			}

			if (!keep_alive) {
				break;
			}
		}
	} catch (const IOException &) {
		// Client disconnected or network error.
	} catch (const std::exception &) {
		// Unexpected fatal session error; close connection cleanly.
	}
}

} // namespace duckdb
