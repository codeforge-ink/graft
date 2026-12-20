//===----------------------------------------------------------------------===//
//                         DuckDB / Graft
//
// duckdb/branch/upstream/upstream_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/upstream/upstream_client.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include <utility>

namespace duckdb {

class ClientContext;
struct UpstreamPoolImpl;

struct UpstreamPoolStats {
	idx_t total_connects = 0;
	idx_t pool_hits = 0;
	idx_t pool_misses = 0;
	idx_t liveness_failures = 0;
	idx_t idle_evictions = 0;
	idx_t dirty_discards = 0;
	idx_t active_leases = 0;
	idx_t idle_connections = 0;
};

//! Move-only RAII lease for a pooled PostgreSQL/MySQL upstream client.
class PooledUpstreamClient {
public:
	PooledUpstreamClient(const PooledUpstreamClient &) = delete;
	PooledUpstreamClient &operator=(const PooledUpstreamClient &) = delete;
	PooledUpstreamClient(PooledUpstreamClient &&other) noexcept;
	PooledUpstreamClient &operator=(PooledUpstreamClient &&other) noexcept;
	~PooledUpstreamClient();

	UpstreamClient &Client();
	const UpstreamClient &Client() const;
	const UpstreamDialect &Dialect() const;
	bool WasReused() const {
		return reused;
	}
	void MarkDirty() {
		dirty = true;
	}
	void MarkClean() {
		dirty = false;
	}
	void Discard();

private:
	friend class UpstreamConnectionPool;

	PooledUpstreamClient(weak_ptr<UpstreamPoolImpl> pool_p, string pool_key_p, unique_ptr<UpstreamClient> client_p,
	                     bool reused_p);
	void Release();

private:
	weak_ptr<UpstreamPoolImpl> pool;
	string pool_key;
	unique_ptr<UpstreamClient> client;
	bool reused = false;
	bool dirty = false;
	bool discarded = false;
};

//! Per-DatabaseInstance connection pool for PostgreSQL and MySQL upstream clients.
class UpstreamConnectionPool {
public:
	static constexpr idx_t MAX_IDLE_PER_KEY = 4;
	static constexpr idx_t MAX_TOTAL_IDLE = 32;
	static constexpr int64_t IDLE_TTL_SECONDS = 60;
	static constexpr int64_t LIVENESS_PROBE_THRESHOLD_SECONDS = 5;

	static PooledUpstreamClient Acquire(ClientContext &context, const string &conn_str);
	static PooledUpstreamClient AcquireFresh(ClientContext &context, const string &conn_str);

	//! Executes fn(UpstreamClient &) using a pooled client. Retries ONCE on a fresh connection only when
	//! the acquired client was reused, fn throws IOException, and the socket disconnected (!IsConnected()).
	template <class FN>
	static auto ExecuteReadOnly(ClientContext &context, const string &conn_str, FN &&fn)
	    -> decltype(fn(std::declval<UpstreamClient &>())) {
		auto lease = Acquire(context, conn_str);
		try {
			return fn(lease.Client());
		} catch (const IOException &) {
			if (!lease.WasReused() || lease.Client().IsConnected()) {
				throw;
			}
			lease.Discard();
		}
		auto fresh_lease = AcquireFresh(context, conn_str);
		return fn(fresh_lease.Client());
	}

	static UpstreamPoolStats GetStats(ClientContext &context);
	static void ResetForTests(ClientContext &context);

private:
	static PooledUpstreamClient AcquireInternal(ClientContext &context, const string &conn_str, bool allow_reuse);
};

} // namespace duckdb
