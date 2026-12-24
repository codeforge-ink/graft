//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/branch/server/mcp_server.hpp
//
// Native in-process Model Context Protocol (MCP) server for Graft supporting
// both Stdio and Streamable HTTP (2025-03-26) transports.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/server/graft_server_base.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <iosfwd>

namespace duckdb {

struct GraftMcpConfig {
	string listen_host = "127.0.0.1";
	uint16_t listen_port = 8080;
	string endpoint_path = "/mcp";
	string default_branch = "main";
	string server_version = "0.1.0";
	string auth_token;
	bool sandbox = true;
	bool verbose = false;
	idx_t max_connections = 64;
	idx_t max_sessions = 128;
	idx_t max_message_bytes = 64ULL * 1024ULL * 1024ULL;
};

struct McpHandleOutcome {
	bool has_response = false;
	bool is_initialize = false;
	string response_json;
};

//! Core in-process JSON-RPC 2.0 MCP engine sharing a single DuckDB instance,
//! GraftSessionRunner, UpstreamConnectionPool, and Iceberg ObjectCache.
class GraftMcpEngine {
public:
	GraftMcpEngine(DuckDB &db, GraftSessionRunner &runner, GraftMcpConfig config);

	//! Creates and initializes a persistent MCP session pinned to default_branch.
	unique_ptr<GraftSessionState> CreateSession(uint32_t session_id, string &out_err);

	//! Handles one raw UTF-8 JSON-RPC 2.0 message or batch array on the given session.
	McpHandleOutcome HandlePayload(GraftSessionState &session, const string &json_payload);

	//! Runs a line-delimited JSON-RPC 2.0 Stdio loop against a single persistent session.
	void ServeStdio(std::istream &in, std::ostream &out, const atomic<bool> *stop_flag = nullptr);

	const GraftMcpConfig &GetConfig() const {
		return config;
	}

private:
	DuckDB &db;
	GraftSessionRunner &runner;
	GraftMcpConfig config;
};

//! Streamable HTTP (MCP 2025-03-26) server built on GraftWireServerBase and GraftMcpEngine.
class GraftMcpHttpServer : public GraftWireServerBase {
public:
	GraftMcpHttpServer(DuckDB &db, GraftMcpConfig config);
	~GraftMcpHttpServer() override;

	const GraftMcpConfig &GetMcpConfig() const {
		return mcp_config;
	}

protected:
	void HandleClient(TcpSocket client, uint32_t session_id) override;

private:
	struct HttpSessionEntry {
		string id;
		unique_ptr<GraftSessionState> state;
		mutex session_lock;
		uint64_t last_used_seq = 0;
	};

	shared_ptr<HttpSessionEntry> RegisterHttpSession(unique_ptr<GraftSessionState> state);
	shared_ptr<HttpSessionEntry> FindHttpSession(const string &id);
	bool DeleteHttpSession(const string &id);

private:
	GraftMcpConfig mcp_config;
	GraftMcpEngine engine;
	mutex sessions_lock;
	unordered_map<string, shared_ptr<HttpSessionEntry>> sessions;
	atomic<uint32_t> next_mcp_session_num {1};
	atomic<uint64_t> access_seq {1};
};

} // namespace duckdb
