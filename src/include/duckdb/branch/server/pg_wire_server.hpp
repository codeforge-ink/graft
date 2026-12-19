//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/server/pg_wire_server.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/pg_wire/pg_protocol.hpp"
#include "duckdb/branch/server/graft_server_base.hpp"

namespace duckdb {

//! Lightweight PostgreSQL Wire Protocol v3 server exposing Graft branches to psql, psycopg, DBeaver, and AI agents.
class GraftPgWireServer : public GraftWireServerBase {
public:
	GraftPgWireServer(DuckDB &db, GraftServerConfig config);
	~GraftPgWireServer() override;

protected:
	void HandleClient(TcpSocket client, uint32_t session_id) override;
};

} // namespace duckdb
