#include "mysql_wire_server_internal.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"

#include <cstring>

namespace duckdb {
namespace detail {

void SendTextResultset(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                       const vector<MysqlColumnDef41> &cols, const vector<vector<pair<bool, string>>> &rows) {
	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}
	vector<uint8_t> row_pkt;
	for (auto &row : rows) {
		row_pkt.clear();
		for (auto &cell : row) {
			if (cell.first) {
				row_pkt.push_back(0xFB);
			} else {
				MysqlWireCodec::WriteLenEncString(row_pkt, cell.second);
			}
		}
		client.SendMysqlPacket(row_pkt, seq_id);
	}
	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

void SendDuckResultAsText(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                          const string &current_db, QueryResult &qr) {
	auto &names = qr.GetNames();
	auto &types = qr.GetTypes();
	idx_t ncols = qr.ColumnCount();

	vector<MysqlColumnDef41> cols;
	cols.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		MysqlColumnDef41 def;
		def.schema = current_db;
		def.name = names[c].GetIdentifierName();
		def.org_name = def.name;
		MysqlWireCodec::DuckTypeToMysqlField(types[c], def);
		cols.push_back(std::move(def));
	}

	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}

	auto &col_data = qr.Collection();
	vector<uint8_t> row_pkt;
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			row_pkt.clear();
			for (idx_t c = 0; c < ncols; c++) {
				auto val = chunk.GetValue(c, r);
				if (val.IsNull()) {
					row_pkt.push_back(0xFB);
				} else if (val.type().id() == LogicalTypeId::BOOLEAN) {
					MysqlWireCodec::WriteLenEncString(row_pkt, BooleanValue::Get(val) ? "1" : "0");
				} else if (val.type().id() == LogicalTypeId::BLOB) {
					const auto &blob = StringValue::Get(val);
					MysqlWireCodec::WriteLenEncString(row_pkt, blob);
				} else {
					MysqlWireCodec::WriteLenEncString(row_pkt, val.ToString());
				}
			}
			client.SendMysqlPacket(row_pkt, seq_id);
		}
	}

	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

static void AppendBinaryRowValue(vector<uint8_t> &buf, const Value &val, const MysqlColumnDef41 &def) {
	switch (def.field_type) {
	case MysqlFieldType::TINY: {
		if (val.type().id() == LogicalTypeId::BOOLEAN) {
			MysqlWireCodec::WriteUInt8(buf, BooleanValue::Get(val) ? 1 : 0);
		} else if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt8(buf, val.DefaultCastAs(LogicalType::UTINYINT).GetValue<uint8_t>());
		} else {
			MysqlWireCodec::WriteUInt8(
			    buf, static_cast<uint8_t>(val.DefaultCastAs(LogicalType::TINYINT).GetValue<int8_t>()));
		}
		break;
	}
	case MysqlFieldType::SHORT: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt16LE(buf, val.DefaultCastAs(LogicalType::USMALLINT).GetValue<uint16_t>());
		} else {
			MysqlWireCodec::WriteUInt16LE(
			    buf, static_cast<uint16_t>(val.DefaultCastAs(LogicalType::SMALLINT).GetValue<int16_t>()));
		}
		break;
	}
	case MysqlFieldType::LONG: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, val.DefaultCastAs(LogicalType::UINTEGER).GetValue<uint32_t>());
		} else {
			MysqlWireCodec::WriteUInt32LE(
			    buf, static_cast<uint32_t>(val.DefaultCastAs(LogicalType::INTEGER).GetValue<int32_t>()));
		}
		break;
	}
	case MysqlFieldType::LONGLONG: {
		if ((def.flags & MysqlColumnFlag::UNSIGNED) != 0) {
			MysqlWireCodec::WriteUInt64LE(buf, val.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>());
		} else {
			MysqlWireCodec::WriteUInt64LE(
			    buf, static_cast<uint64_t>(val.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>()));
		}
		break;
	}
	case MysqlFieldType::FLOAT: {
		float f = val.DefaultCastAs(LogicalType::FLOAT).GetValue<float>();
		uint32_t bits = 0;
		memcpy(&bits, &f, sizeof(bits));
		MysqlWireCodec::WriteUInt32LE(buf, bits);
		break;
	}
	case MysqlFieldType::DOUBLE: {
		double d = val.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
		uint64_t bits = 0;
		memcpy(&bits, &d, sizeof(bits));
		MysqlWireCodec::WriteUInt64LE(buf, bits);
		break;
	}
	case MysqlFieldType::DATE: {
		auto d = val.DefaultCastAs(LogicalType::DATE).GetValue<date_t>();
		int32_t year = 0, month = 0, day = 0;
		Date::Convert(d, year, month, day);
		MysqlWireCodec::WriteUInt8(buf, 4);
		MysqlWireCodec::WriteUInt16LE(buf, static_cast<uint16_t>(year));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(month));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(day));
		break;
	}
	case MysqlFieldType::DATETIME:
	case MysqlFieldType::TIMESTAMP: {
		auto ts = val.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
		date_t d;
		dtime_t t;
		Timestamp::Convert(ts, d, t);
		int32_t year = 0, month = 0, day = 0, hour = 0, min = 0, sec = 0, micros = 0;
		Date::Convert(d, year, month, day);
		Time::Convert(t, hour, min, sec, micros);
		MysqlWireCodec::WriteUInt8(buf, micros != 0 ? 11 : 7);
		MysqlWireCodec::WriteUInt16LE(buf, static_cast<uint16_t>(year));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(month));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(day));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(hour));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(min));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(sec));
		if (micros != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, static_cast<uint32_t>(micros));
		}
		break;
	}
	case MysqlFieldType::TIME: {
		auto t = val.DefaultCastAs(LogicalType::TIME).GetValue<dtime_t>();
		int32_t hour = 0, min = 0, sec = 0, micros = 0;
		Time::Convert(t, hour, min, sec, micros);
		MysqlWireCodec::WriteUInt8(buf, micros != 0 ? 12 : 8);
		MysqlWireCodec::WriteUInt8(buf, 0);    // non-negative
		MysqlWireCodec::WriteUInt32LE(buf, 0); // days
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(hour));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(min));
		MysqlWireCodec::WriteUInt8(buf, static_cast<uint8_t>(sec));
		if (micros != 0) {
			MysqlWireCodec::WriteUInt32LE(buf, static_cast<uint32_t>(micros));
		}
		break;
	}
	case MysqlFieldType::BLOB: {
		const auto &blob = StringValue::Get(val);
		MysqlWireCodec::WriteLenEncString(buf, blob);
		break;
	}
	default: {
		MysqlWireCodec::WriteLenEncString(buf, val.ToString());
		break;
	}
	}
}

void SendDuckResultAsBinary(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                            const string &current_db, QueryResult &qr) {
	auto &names = qr.GetNames();
	auto &types = qr.GetTypes();
	idx_t ncols = qr.ColumnCount();

	vector<MysqlColumnDef41> cols;
	cols.reserve(ncols);
	for (idx_t c = 0; c < ncols; c++) {
		MysqlColumnDef41 def;
		def.schema = current_db;
		def.name = names[c].GetIdentifierName();
		def.org_name = def.name;
		MysqlWireCodec::DuckTypeToMysqlField(types[c], def);
		cols.push_back(std::move(def));
	}

	vector<uint8_t> col_cnt_pkt;
	MysqlWireCodec::WriteLenEncInt(col_cnt_pkt, cols.size());
	client.SendMysqlPacket(col_cnt_pkt, seq_id);

	for (auto &c : cols) {
		client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(c), seq_id);
	}
	if (!deprecate_eof) {
		uint16_t col_eof_flags = static_cast<uint16_t>(status_flags & ~MysqlServerStatus::MORE_RESULTS_EXISTS);
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, col_eof_flags), seq_id);
	}

	auto &col_data = qr.Collection();
	idx_t bitmap_bytes = (ncols + 7 + 2) / 8;
	vector<uint8_t> row_pkt;
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			row_pkt.clear();
			row_pkt.push_back(0x00); // binary row header
			idx_t bitmap_offset = row_pkt.size();
			row_pkt.resize(bitmap_offset + bitmap_bytes, 0);

			for (idx_t c = 0; c < ncols; c++) {
				auto val = chunk.GetValue(c, r);
				if (val.IsNull()) {
					idx_t bit_pos = c + 2;
					row_pkt[bitmap_offset + (bit_pos / 8)] |= static_cast<uint8_t>(1U << (bit_pos % 8));
				} else {
					AppendBinaryRowValue(row_pkt, val, cols[c]);
				}
			}
			client.SendMysqlPacket(row_pkt, seq_id);
		}
	}

	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

void SendMysqlFieldListColumns(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                               const string &current_db, const string &tbl, QueryResult &qr) {
	auto &col_data = qr.Collection();
	for (auto &chunk : col_data.Chunks()) {
		idx_t chunk_size = chunk.size();
		for (idx_t r = 0; r < chunk_size; r++) {
			MysqlColumnDef41 def;
			def.schema = current_db;
			def.table = tbl;
			def.org_table = tbl;
			def.name = chunk.GetValue(0, r).ToString();
			def.org_name = def.name;
			def.field_type = MysqlFieldType::VAR_STRING;
			auto pkt = MysqlWireCodec::BuildColumnDef41(def);
			pkt.push_back(0xFB); // default value NULL
			client.SendMysqlPacket(pkt, seq_id);
		}
	}
	if (deprecate_eof) {
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0, true), seq_id);
	} else {
		client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
	}
}

void SendMysqlPreparedOkAndMetadata(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                    const string &current_db, const MysqlPreparedStmt &ps) {
	vector<uint8_t> ok_pkt;
	MysqlWireCodec::WriteUInt8(ok_pkt, 0x00); // status OK
	MysqlWireCodec::WriteUInt32LE(ok_pkt, ps.stmt_id);
	MysqlWireCodec::WriteUInt16LE(ok_pkt, ps.num_columns);
	MysqlWireCodec::WriteUInt16LE(ok_pkt, ps.num_params);
	MysqlWireCodec::WriteUInt8(ok_pkt, 0x00); // reserved
	MysqlWireCodec::WriteUInt16LE(ok_pkt, 0); // warning_count
	client.SendMysqlPacket(ok_pkt, seq_id);

	if (ps.num_params > 0) {
		for (uint16_t i = 0; i < ps.num_params; i++) {
			MysqlColumnDef41 pdef;
			pdef.name = "?";
			LogicalType expected_type;
			if (ps.duck_stmt->TryGetParameterType(Identifier(to_string(i + 1)), expected_type) &&
			    expected_type.id() != LogicalTypeId::UNKNOWN && expected_type.id() != LogicalTypeId::ANY) {
				MysqlWireCodec::DuckTypeToMysqlField(expected_type, pdef);
			} else {
				pdef.field_type = MysqlFieldType::VAR_STRING;
			}
			client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(pdef), seq_id);
		}
		if (!deprecate_eof) {
			client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
		}
	}

	if (ps.num_columns > 0) {
		auto &names = ps.duck_stmt->GetNames();
		auto &types = ps.duck_stmt->GetTypes();
		for (uint16_t c = 0; c < ps.num_columns; c++) {
			MysqlColumnDef41 cdef;
			cdef.schema = current_db;
			cdef.name = names[c].GetIdentifierName();
			cdef.org_name = cdef.name;
			MysqlWireCodec::DuckTypeToMysqlField(types[c], cdef);
			client.SendMysqlPacket(MysqlWireCodec::BuildColumnDef41(cdef), seq_id);
		}
		if (!deprecate_eof) {
			client.SendMysqlPacket(MysqlWireCodec::BuildEofPacket(0, status_flags), seq_id);
		}
	}
}

static bool TryHandleSelectSystemVars(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof, uint16_t status_flags,
                                      const string &sql, const vector<MysqlToken> &tokens, idx_t tok_begin,
                                      idx_t tok_end, bool ansi_quotes, const string &active_branch, bool autocommit_on,
                                      bool &emitted_response) {
	if (tok_begin + 2 >= tok_end || !TokWordIEq(sql, tokens[tok_begin], "SELECT")) {
		return false;
	}
	bool saw_sysvar = false;
	idx_t expr_end = tok_end;
	for (idx_t i = tok_begin + 1; i < tok_end; i++) {
		if (TokWordIEq(sql, tokens[i], "FROM")) {
			return false;
		}
		if (TokSymbolIs(sql, tokens[i], '@') && i + 1 < tok_end && TokSymbolIs(sql, tokens[i + 1], '@')) {
			saw_sysvar = true;
		}
		if (TokWordIEq(sql, tokens[i], "LIMIT")) {
			expr_end = i;
			break;
		}
	}
	if (!saw_sysvar) {
		return false;
	}

	auto sys_vars = BuildMysqlSysVars(active_branch, autocommit_on);
	vector<MysqlColumnDef41> cols;
	vector<pair<bool, string>> row;

	idx_t idx = tok_begin + 1;
	while (idx < expr_end) {
		idx_t seg_end = idx;
		while (seg_end < expr_end && tokens[seg_end].kind != MysqlTokKind::COMMA) {
			seg_end++;
		}
		if (seg_end - idx < 3 || !TokSymbolIs(sql, tokens[idx], '@') || !TokSymbolIs(sql, tokens[idx + 1], '@')) {
			return false;
		}
		idx_t p = idx + 2;
		if (p + 2 < seg_end && TokSymbolIs(sql, tokens[p + 1], '.')) {
			p += 2; // skip scope prefix like session. or global.
		}
		if (p >= seg_end) {
			return false;
		}
		string var_name = StringUtil::Lower(UnquoteTokenValue(sql, tokens[p], ansi_quotes));
		idx_t expr_last = p;
		p++;

		string col_alias;
		if (p < seg_end) {
			if (TokWordIEq(sql, tokens[p], "AS") && p + 2 == seg_end) {
				col_alias = UnquoteTokenValue(sql, tokens[p + 1], ansi_quotes);
			} else if (p + 1 == seg_end &&
			           (tokens[p].kind == MysqlTokKind::WORD || tokens[p].kind == MysqlTokKind::BACKTICK_IDENT ||
			            tokens[p].kind == MysqlTokKind::SINGLE_STRING ||
			            tokens[p].kind == MysqlTokKind::DOUBLE_STRING)) {
				col_alias = UnquoteTokenValue(sql, tokens[p], ansi_quotes);
			} else {
				return false;
			}
		} else {
			col_alias = sql.substr(tokens[idx].start, tokens[expr_last].end - tokens[idx].start);
		}

		MysqlColumnDef41 def;
		def.name = col_alias;
		def.org_name = col_alias;
		def.field_type = MysqlFieldType::VAR_STRING;
		def.column_length = 255;
		cols.push_back(std::move(def));

		auto it = sys_vars.find(var_name);
		if (it != sys_vars.end()) {
			row.emplace_back(false, it->second);
		} else {
			row.emplace_back(false, "");
		}

		idx = (seg_end < expr_end) ? (seg_end + 1) : expr_end;
	}

	if (cols.empty()) {
		return false;
	}
	emitted_response = true;
	SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, {row});
	return true;
}

static CompatStatus TryHandleMysqlSet(MysqlSocket &client, uint8_t &seq_id, uint16_t extra_status,
                                      GraftSessionRunner &runner, GraftSessionState &session, bool &session_autocommit,
                                      bool &ansi_quotes, const string &sql, const vector<MysqlToken> &tokens,
                                      idx_t tok_begin, idx_t tok_end, bool verbose, bool &emitted_response) {
	if (tok_begin + 1 >= tok_end || !TokWordIEq(sql, tokens[tok_begin], "SET")) {
		return CompatStatus::NOT_HANDLED;
	}

	auto send_ok = [&]() -> CompatStatus {
		uint16_t flags = session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0;
		if (!GraftSessionRunner::IsAutoCommit(session)) {
			flags |= MysqlServerStatus::IN_TRANS;
		}
		flags |= extra_status;
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	};

	idx_t next = tok_begin + 1;
	// SET NAMES ... / SET CHARSET ... / SET CHARACTER SET ...
	if (TokWordIEq(sql, tokens[next], "NAMES") || TokWordIEq(sql, tokens[next], "CHARSET") ||
	    (TokWordIEq(sql, tokens[next], "CHARACTER") && next + 1 < tok_end &&
	     TokWordIEq(sql, tokens[next + 1], "SET"))) {
		return send_ok();
	}

	// SET [SESSION|LOCAL|GLOBAL] TRANSACTION ...
	{
		idx_t p = next;
		if (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL") ||
		    TokWordIEq(sql, tokens[p], "GLOBAL")) {
			p++;
		}
		if (p < tok_end && TokWordIEq(sql, tokens[p], "TRANSACTION")) {
			return send_ok();
		}
	}

	// Parse comma-separated assignments; ALL targets must be known MySQL driver system variables.
	struct SetAssignment {
		string var_name;
		idx_t rhs_begin = 0;
		idx_t rhs_end = 0;
	};
	vector<SetAssignment> assigns;
	idx_t cur = next;
	while (cur < tok_end) {
		idx_t seg_end = cur;
		int32_t paren_depth = 0;
		while (seg_end < tok_end) {
			if (TokSymbolIs(sql, tokens[seg_end], '(')) {
				paren_depth++;
			} else if (TokSymbolIs(sql, tokens[seg_end], ')')) {
				paren_depth = MaxValue<int32_t>(0, paren_depth - 1);
			} else if (paren_depth == 0 && tokens[seg_end].kind == MysqlTokKind::COMMA) {
				break;
			}
			seg_end++;
		}

		idx_t p = cur;
		if (p < seg_end && (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL"))) {
			p++;
		}
		if (p < seg_end && TokSymbolIs(sql, tokens[p], '@')) {
			// Single '@' is a MySQL user variable (e.g., SET @x = 1) -> pass through to DuckDB.
			if (p + 1 >= seg_end || !TokSymbolIs(sql, tokens[p + 1], '@')) {
				return CompatStatus::NOT_HANDLED;
			}
			p += 2;
			if (p + 2 < seg_end && TokSymbolIs(sql, tokens[p + 1], '.') &&
			    (TokWordIEq(sql, tokens[p], "SESSION") || TokWordIEq(sql, tokens[p], "LOCAL") ||
			     TokWordIEq(sql, tokens[p], "GLOBAL"))) {
				p += 2;
			}
		}
		if (p >= seg_end || (tokens[p].kind != MysqlTokKind::WORD && tokens[p].kind != MysqlTokKind::BACKTICK_IDENT)) {
			return CompatStatus::NOT_HANDLED;
		}
		string var_name = StringUtil::Lower(UnquoteTokenValue(sql, tokens[p], ansi_quotes));
		p++;
		if (p >= seg_end || !TokSymbolIs(sql, tokens[p], '=')) {
			return CompatStatus::NOT_HANDLED;
		}
		p++;
		if (p >= seg_end) {
			return CompatStatus::NOT_HANDLED;
		}
		if (!IsKnownMysqlDriverSetVar(var_name)) {
			return CompatStatus::NOT_HANDLED;
		}
		assigns.push_back({std::move(var_name), p, seg_end});
		cur = (seg_end < tok_end) ? (seg_end + 1) : tok_end;
	}

	if (assigns.empty()) {
		return CompatStatus::NOT_HANDLED;
	}

	bool has_new_ac = false;
	bool new_ac = session_autocommit;
	bool has_new_ansi_quotes = false;
	bool new_ansi_quotes = ansi_quotes;

	for (const auto &a : assigns) {
		if (a.var_name == "autocommit") {
			string rhs_val;
			if (a.rhs_begin + 1 == a.rhs_end) {
				rhs_val = StringUtil::Upper(UnquoteTokenValue(sql, tokens[a.rhs_begin], ansi_quotes));
			} else {
				rhs_val = StringUtil::Upper(
				    sql.substr(tokens[a.rhs_begin].start, tokens[a.rhs_end - 1].end - tokens[a.rhs_begin].start));
			}
			StringUtil::Trim(rhs_val);
			if (rhs_val == "1" || rhs_val == "ON" || rhs_val == "TRUE" || rhs_val == "DEFAULT") {
				new_ac = true;
			} else if (rhs_val == "0" || rhs_val == "OFF" || rhs_val == "FALSE") {
				new_ac = false;
			} else {
				emitted_response = true;
				client.SendMysqlPacket(
				    MysqlWireCodec::BuildErrPacket(
				        1231, "42000", StringUtil::Format("Variable 'autocommit' can't be set to '%s'", rhs_val)),
				    seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			has_new_ac = true;
		} else if (a.var_name == "sql_mode") {
			string mode_str;
			if (a.rhs_begin + 1 == a.rhs_end) {
				mode_str = StringUtil::Upper(UnquoteTokenValue(sql, tokens[a.rhs_begin], ansi_quotes));
			} else {
				mode_str = StringUtil::Upper(
				    sql.substr(tokens[a.rhs_begin].start, tokens[a.rhs_end - 1].end - tokens[a.rhs_begin].start));
			}
			new_ansi_quotes = StringUtil::Contains(mode_str, "ANSI_QUOTES") || mode_str == "ANSI";
			has_new_ansi_quotes = true;
		}
	}

	if (has_new_ac) {
		if (new_ac && !GraftSessionRunner::IsAutoCommit(session)) {
			auto cres = runner.ExecuteQuery(session, "COMMIT;", verbose);
			if (cres->HasError()) {
				auto err = MapDuckErrorToMysql(cres->GetErrorType(), cres->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, cres->GetError()),
				                       seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
		}
		session_autocommit = new_ac;
	}
	if (has_new_ansi_quotes) {
		ansi_quotes = new_ansi_quotes;
	}
	return send_ok();
}

static bool IsDescribeQueryKeyword(const string &sql, const MysqlToken &tok) {
	if (TokSymbolIs(sql, tok, '(')) {
		return true;
	}
	return TokWordIEq(sql, tok, "SELECT") || TokWordIEq(sql, tok, "WITH") || TokWordIEq(sql, tok, "VALUES") ||
	       TokWordIEq(sql, tok, "TABLE") || TokWordIEq(sql, tok, "FROM") || TokWordIEq(sql, tok, "PIVOT") ||
	       TokWordIEq(sql, tok, "UNPIVOT") || TokWordIEq(sql, tok, "SUMMARIZE") || TokWordIEq(sql, tok, "SHOW") ||
	       TokWordIEq(sql, tok, "EXPLAIN") || TokWordIEq(sql, tok, "CALL") || TokWordIEq(sql, tok, "PRAGMA");
}

CompatStatus TryHandleMysqlCompatQuery(MysqlSocket &client, uint8_t &seq_id, bool deprecate_eof,
                                       uint16_t base_status_flags, uint16_t extra_status, GraftSessionRunner &runner,
                                       GraftSessionState &session, string &current_db, bool &session_autocommit,
                                       bool &ansi_quotes, const string &user_name, const string &sql,
                                       const vector<MysqlToken> &tokens, idx_t tok_begin, idx_t tok_end, bool verbose,
                                       bool &emitted_response) {
	if (tok_begin >= tok_end) {
		emitted_response = true;
		client.SendMysqlPacket(
		    MysqlWireCodec::BuildOkPacket(0, 0, static_cast<uint16_t>(base_status_flags | extra_status), 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	uint16_t status_flags = static_cast<uint16_t>(base_status_flags | extra_status);
	idx_t tok_count = tok_end - tok_begin;

	// 1. Known MySQL driver session SET statements.
	if (TokWordIEq(sql, tokens[tok_begin], "SET")) {
		return TryHandleMysqlSet(client, seq_id, extra_status, runner, session, session_autocommit, ansi_quotes, sql,
		                         tokens, tok_begin, tok_end, verbose, emitted_response);
	}

	// 1b. Bare COMMIT / ROLLBACK when no DuckDB transaction is active (e.g. PyMySQL/JDBC conn.commit()).
	if ((TokWordIEq(sql, tokens[tok_begin], "COMMIT") || TokWordIEq(sql, tokens[tok_begin], "ROLLBACK")) &&
	    (tok_count == 1 || (tok_count == 2 && TokWordIEq(sql, tokens[tok_begin + 1], "WORK"))) &&
	    GraftSessionRunner::IsAutoCommit(session)) {
		uint16_t flags = static_cast<uint16_t>((session_autocommit ? MysqlServerStatus::AUTOCOMMIT : 0) | extra_status);
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	// 2. USE <db> or USE `db/branch` (never intercept USE BRANCH <name>).
	if (TokWordIEq(sql, tokens[tok_begin], "USE") && tok_count >= 2 &&
	    !TokWordIEq(sql, tokens[tok_begin + 1], "BRANCH")) {
		string db_arg = sql.substr(tokens[tok_begin + 1].start, tokens[tok_end - 1].end - tokens[tok_begin + 1].start);
		string parsed_db;
		string parsed_branch;
		ParseMysqlDbAndBranch(db_arg, parsed_db, parsed_branch);
		if (!parsed_branch.empty()) {
			auto err = runner.SwitchBranch(session, parsed_branch);
			if (!err.empty()) {
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(1049, "42000", err), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
		}
		if (!parsed_db.empty()) {
			current_db = parsed_db;
		}
		emitted_response = true;
		client.SendMysqlPacket(MysqlWireCodec::BuildOkPacket(0, 0, status_flags, 0), seq_id);
		return CompatStatus::HANDLED_OK;
	}

	// 3. SELECT @@var1, @@var2 ... (mysql CLI, JDBC Connector/J, PyMySQL, SQLAlchemy, DBeaver probes).
	if (TryHandleSelectSystemVars(client, seq_id, deprecate_eof, status_flags, sql, tokens, tok_begin, tok_end,
	                              ansi_quotes, session.session_branch, session_autocommit, emitted_response)) {
		return CompatStatus::HANDLED_OK;
	}

	auto send_single_str = [&](const string &col_name, const string &val) {
		MysqlColumnDef41 def;
		def.name = col_name;
		def.org_name = col_name;
		def.field_type = MysqlFieldType::VAR_STRING;
		def.column_length = 255;
		emitted_response = true;
		SendTextResultset(client, seq_id, deprecate_eof, status_flags, {def}, {{{false, val}}});
	};

	if (TokWordIEq(sql, tokens[tok_begin], "SELECT")) {
		auto is_call = [&](const char *fn_name, idx_t &after_call) {
			if (tok_count >= 4 && TokWordIEq(sql, tokens[tok_begin + 1], fn_name) &&
			    TokSymbolIs(sql, tokens[tok_begin + 2], '(') && TokSymbolIs(sql, tokens[tok_begin + 3], ')')) {
				after_call = tok_begin + 4;
				return true;
			}
			return false;
		};
		idx_t after = 0;
		if (is_call("VERSION", after) &&
		    (after == tok_end || (after + 2 == tok_end && TokWordIEq(sql, tokens[after], "AS") &&
		                          TokWordIEq(sql, tokens[after + 1], "VERSION")))) {
			send_single_str("VERSION()", GRAFT_MYSQL_SERVER_VERSION);
			return CompatStatus::HANDLED_OK;
		}
		if ((is_call("DATABASE", after) || is_call("SCHEMA", after)) && after == tok_end) {
			send_single_str("DATABASE()", current_db);
			return CompatStatus::HANDLED_OK;
		}
		if (((is_call("USER", after) || is_call("CURRENT_USER", after)) && after == tok_end) ||
		    (tok_count == 2 && TokWordIEq(sql, tokens[tok_begin + 1], "CURRENT_USER"))) {
			send_single_str("USER()", (user_name.empty() ? "root" : user_name) + "@localhost");
			return CompatStatus::HANDLED_OK;
		}
		return CompatStatus::NOT_HANDLED;
	}

	if (TokWordIEq(sql, tokens[tok_begin], "SHOW") && tok_count >= 2) {
		idx_t p = tok_begin + 1;
		if (tok_count == 2 && (TokWordIEq(sql, tokens[p], "DATABASES") || TokWordIEq(sql, tokens[p], "SCHEMAS"))) {
			MysqlColumnDef41 def;
			def.name = "Database";
			def.org_name = "Database";
			def.field_type = MysqlFieldType::VAR_STRING;
			emitted_response = true;
			SendTextResultset(client, seq_id, deprecate_eof, status_flags, {def},
			                  {{{false, current_db.empty() ? "graft" : current_db}}});
			return CompatStatus::HANDLED_OK;
		}

		bool is_full = false;
		if (TokWordIEq(sql, tokens[p], "FULL") && p + 1 < tok_end) {
			is_full = true;
			p++;
		}

		if (TokWordIEq(sql, tokens[p], "TABLES")) {
			string db_label = current_db.empty() ? "graft" : current_db;
			string like_clause;
			for (idx_t k = p + 1; k + 1 < tok_end; k++) {
				if (TokWordIEq(sql, tokens[k], "LIKE")) {
					string pat = UnquoteTokenValue(sql, tokens[k + 1], ansi_quotes);
					like_clause = StringUtil::Format(" AND lower(table_name) LIKE lower('%s') ESCAPE '\\'",
					                                 StringUtil::Replace(pat, "'", "''"));
					break;
				}
			}
			string q =
			    is_full ? StringUtil::Format("SELECT table_name AS \"Tables_in_%s\", 'BASE TABLE' AS \"Table_type\" "
			                                 "FROM duckdb_tables() WHERE schema_name = 'main'%s ORDER BY table_name;",
			                                 StringUtil::Replace(db_label, "\"", "\"\""), like_clause)
			            : StringUtil::Format("SELECT table_name AS \"Tables_in_%s\" "
			                                 "FROM duckdb_tables() WHERE schema_name = 'main'%s ORDER BY table_name;",
			                                 StringUtil::Replace(db_label, "\"", "\"\""), like_clause);
			auto res = runner.ExecuteQuery(session, q, verbose);
			if (res->HasError()) {
				auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			emitted_response = true;
			SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
			return CompatStatus::HANDLED_OK;
		}

		if (TokWordIEq(sql, tokens[p], "COLUMNS") && p + 2 < tok_end &&
		    (TokWordIEq(sql, tokens[p + 1], "FROM") || TokWordIEq(sql, tokens[p + 1], "IN"))) {
			idx_t tbl_idx = p + 2;
			if (tbl_idx + 2 < tok_end && TokSymbolIs(sql, tokens[tbl_idx + 1], '.')) {
				tbl_idx += 2;
			}
			string tbl = UnquoteTokenValue(sql, tokens[tbl_idx], ansi_quotes);
			string q = StringUtil::Format(
			    "SELECT column_name AS \"Field\", data_type AS \"Type\", "
			    "CASE WHEN is_nullable THEN 'YES' ELSE 'NO' END AS \"Null\", '' AS \"Key\", "
			    "column_default AS \"Default\", '' AS \"Extra\" "
			    "FROM duckdb_columns() WHERE schema_name = 'main' AND lower(table_name) = lower('%s') "
			    "ORDER BY column_index;",
			    StringUtil::Replace(tbl, "'", "''"));
			auto res = runner.ExecuteQuery(session, q, verbose);
			if (res->HasError()) {
				auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
				emitted_response = true;
				client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
				return CompatStatus::HANDLED_ERROR;
			}
			emitted_response = true;
			SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
			return CompatStatus::HANDLED_OK;
		}

		if (!is_full) {
			idx_t vp = p;
			if ((TokWordIEq(sql, tokens[vp], "SESSION") || TokWordIEq(sql, tokens[vp], "GLOBAL")) && vp + 1 < tok_end) {
				vp++;
			}
			if (TokWordIEq(sql, tokens[vp], "VARIABLES")) {
				bool has_like = false;
				string like_pattern;
				if (vp + 2 < tok_end && TokWordIEq(sql, tokens[vp + 1], "LIKE")) {
					has_like = true;
					like_pattern = UnquoteTokenValue(sql, tokens[vp + 2], ansi_quotes);
				}
				auto vars = BuildMysqlSysVars(session.session_branch, session_autocommit);
				vector<MysqlColumnDef41> cols(2);
				cols[0].name = cols[0].org_name = "Variable_name";
				cols[1].name = cols[1].org_name = "Value";
				vector<vector<pair<bool, string>>> rows;
				for (auto &kv : vars) {
					if (has_like && !SqlLikeMatchCI(kv.first, like_pattern)) {
						continue;
					}
					rows.push_back({{false, kv.first}, {false, kv.second}});
				}
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, rows);
				return CompatStatus::HANDLED_OK;
			}

			if (tok_count == 2 && (TokWordIEq(sql, tokens[p], "WARNINGS") || TokWordIEq(sql, tokens[p], "ERRORS"))) {
				vector<MysqlColumnDef41> cols(3);
				cols[0].name = cols[0].org_name = "Level";
				cols[1].name = cols[1].org_name = "Code";
				cols[2].name = cols[2].org_name = "Message";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols, {});
				return CompatStatus::HANDLED_OK;
			}

			if (tok_count == 2 && TokWordIEq(sql, tokens[p], "ENGINES")) {
				vector<MysqlColumnDef41> cols(2);
				cols[0].name = cols[0].org_name = "Engine";
				cols[1].name = cols[1].org_name = "Support";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols,
				                  {{{false, "InnoDB"}, {false, "DEFAULT"}}});
				return CompatStatus::HANDLED_OK;
			}

			if (TokWordIEq(sql, tokens[p], "COLLATION")) {
				vector<MysqlColumnDef41> cols(3);
				cols[0].name = cols[0].org_name = "Collation";
				cols[1].name = cols[1].org_name = "Charset";
				cols[2].name = cols[2].org_name = "Id";
				emitted_response = true;
				SendTextResultset(client, seq_id, deprecate_eof, status_flags, cols,
				                  {{{false, "utf8mb4_general_ci"}, {false, "utf8mb4"}, {false, "45"}},
				                   {{false, "utf8mb4_0900_ai_ci"}, {false, "utf8mb4"}, {false, "255"}}});
				return CompatStatus::HANDLED_OK;
			}
		}
		return CompatStatus::NOT_HANDLED;
	}

	// DESCRIBE / DESC <table> (never intercept DESCRIBE SELECT / WITH / VALUES / (...) / TABLE).
	if ((TokWordIEq(sql, tokens[tok_begin], "DESCRIBE") || TokWordIEq(sql, tokens[tok_begin], "DESC")) &&
	    tok_count >= 2 && !IsDescribeQueryKeyword(sql, tokens[tok_begin + 1])) {
		idx_t tbl_idx = tok_begin + 1;
		if (tbl_idx + 2 < tok_end && TokSymbolIs(sql, tokens[tbl_idx + 1], '.')) {
			tbl_idx += 2;
		}
		string tbl = UnquoteTokenValue(sql, tokens[tbl_idx], ansi_quotes);
		string q =
		    StringUtil::Format("SELECT column_name AS \"Field\", data_type AS \"Type\", "
		                       "CASE WHEN is_nullable THEN 'YES' ELSE 'NO' END AS \"Null\", '' AS \"Key\", "
		                       "column_default AS \"Default\", '' AS \"Extra\" "
		                       "FROM duckdb_columns() WHERE schema_name = 'main' AND lower(table_name) = lower('%s') "
		                       "ORDER BY column_index;",
		                       StringUtil::Replace(tbl, "'", "''"));
		auto res = runner.ExecuteQuery(session, q, verbose);
		if (res->HasError()) {
			auto err = MapDuckErrorToMysql(res->GetErrorType(), res->GetError());
			emitted_response = true;
			client.SendMysqlPacket(MysqlWireCodec::BuildErrPacket(err.code, err.sqlstate, res->GetError()), seq_id);
			return CompatStatus::HANDLED_ERROR;
		}
		emitted_response = true;
		SendDuckResultAsText(client, seq_id, deprecate_eof, status_flags, current_db, *res);
		return CompatStatus::HANDLED_OK;
	}

	return CompatStatus::NOT_HANDLED;
}

} // namespace detail
} // namespace duckdb
