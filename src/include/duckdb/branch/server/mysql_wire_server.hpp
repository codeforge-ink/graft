//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/server/mysql_wire_server.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/mysql_wire/mysql_protocol.hpp"
#include "duckdb/branch/server/graft_server_base.hpp"

namespace duckdb {

//! Lightweight MySQL 8.0 Wire Protocol v10 server exposing Graft branches to mysql CLI,
//! PyMySQL, mysql-connector-python, go-sql-driver/mysql, JDBC Connector/J, DBeaver, and AI agents.
class GraftMysqlWireServer : public GraftWireServerBase {
public:
	GraftMysqlWireServer(DuckDB &db, GraftServerConfig config);
	~GraftMysqlWireServer() override;

protected:
	void HandleClient(TcpSocket client, uint32_t session_id) override;
};

} // namespace duckdb
