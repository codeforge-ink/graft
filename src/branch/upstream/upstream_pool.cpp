#include "duckdb/branch/upstream/upstream_pool.hpp"

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "mbedtls_wrapper.hpp"

#include <chrono>
#include <deque>

namespace duckdb {

struct UpstreamPoolImpl {
	struct IdleEntry {
		unique_ptr<UpstreamClient> client;
		std::chrono::steady_clock::time_point last_used;
	};

	mutex pool_lock;
	unordered_map<string, std::deque<IdleEntry>> idle_by_key;
	UpstreamPoolStats stats;

	~UpstreamPoolImpl() {
		for (auto &kv : idle_by_key) {
			for (auto &entry : kv.second) {
				if (entry.client) {
					try {
						entry.client->Close();
					} catch (...) {
					}
				}
			}
		}
		idle_by_key.clear();
	}
};

namespace {

static constexpr const char *GRAFT_UPSTREAM_POOL_CACHE_KEY = "graft_upstream_pool";

class GraftUpstreamPoolCacheEntry final : public ObjectCacheEntry {
public:
	GraftUpstreamPoolCacheEntry() : impl(make_shared_ptr<UpstreamPoolImpl>()) {
	}

	static string ObjectType() {
		return "graft_upstream_pool";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// Non-evictable: lifecycle is bound to DatabaseInstance::GetObjectCache().
		return optional_idx();
	}

	shared_ptr<UpstreamPoolImpl> impl;
};

void CloseClientsSafely(vector<unique_ptr<UpstreamClient>> &clients) {
	for (auto &c : clients) {
		if (c) {
			try {
				c->Close();
			} catch (...) {
			}
		}
	}
	clients.clear();
}

void SweepExpiredIdleLocked(UpstreamPoolImpl &impl, std::chrono::steady_clock::time_point now,
                            vector<unique_ptr<UpstreamClient>> &to_close) {
	auto ttl = std::chrono::seconds(UpstreamConnectionPool::IDLE_TTL_SECONDS);
	for (auto it = impl.idle_by_key.begin(); it != impl.idle_by_key.end();) {
		auto &q = it->second;
		while (!q.empty() && (now - q.front().last_used) >= ttl) {
			to_close.push_back(std::move(q.front().client));
			q.pop_front();
			impl.stats.idle_evictions++;
		}
		if (q.empty()) {
			it = impl.idle_by_key.erase(it);
		} else {
			++it;
		}
	}
}

idx_t CountTotalIdleLocked(const UpstreamPoolImpl &impl) {
	idx_t total = 0;
	for (auto &kv : impl.idle_by_key) {
		total += kv.second.size();
	}
	return total;
}

void EvictOldestGlobalLocked(UpstreamPoolImpl &impl, vector<unique_ptr<UpstreamClient>> &to_close) {
	auto oldest_it = impl.idle_by_key.end();
	for (auto it = impl.idle_by_key.begin(); it != impl.idle_by_key.end(); ++it) {
		if (it->second.empty()) {
			continue;
		}
		if (oldest_it == impl.idle_by_key.end() || it->second.front().last_used < oldest_it->second.front().last_used) {
			oldest_it = it;
		}
	}
	if (oldest_it != impl.idle_by_key.end()) {
		to_close.push_back(std::move(oldest_it->second.front().client));
		oldest_it->second.pop_front();
		impl.stats.idle_evictions++;
		if (oldest_it->second.empty()) {
			impl.idle_by_key.erase(oldest_it);
		}
	}
}

string ComputePoolKey(const string &conn_str) {
	auto params = UpstreamConnectionParams::Parse(conn_str);
	if (params.engine != UpstreamEngineType::POSTGRES && params.engine != UpstreamEngineType::MYSQL) {
		throw NotImplementedException("UpstreamConnectionPool only supports PostgreSQL and MySQL engines");
	}
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	sha.AddString(params.password);
	char pw_hex[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT];
	sha.FinishHex(pw_hex);
	string pw_hash(pw_hex, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT);
	return StringUtil::Format("%s|%s:%u|%s|%s|%s", UpstreamEngineTypeToString(params.engine),
	                          StringUtil::Lower(params.host), params.port, params.user, params.database, pw_hash);
}

} // namespace

//===--------------------------------------------------------------------===//
// PooledUpstreamClient
//===--------------------------------------------------------------------===//
PooledUpstreamClient::PooledUpstreamClient(weak_ptr<UpstreamPoolImpl> pool_p, string pool_key_p,
                                           unique_ptr<UpstreamClient> client_p, bool reused_p)
    : pool(std::move(pool_p)), pool_key(std::move(pool_key_p)), client(std::move(client_p)), reused(reused_p) {
}

PooledUpstreamClient::PooledUpstreamClient(PooledUpstreamClient &&other) noexcept
    : pool(std::move(other.pool)), pool_key(std::move(other.pool_key)), client(std::move(other.client)),
      reused(other.reused), dirty(other.dirty), discarded(other.discarded) {
	other.client.reset();
	other.discarded = true;
}

PooledUpstreamClient &PooledUpstreamClient::operator=(PooledUpstreamClient &&other) noexcept {
	if (this != &other) {
		Release();
		pool = std::move(other.pool);
		pool_key = std::move(other.pool_key);
		client = std::move(other.client);
		reused = other.reused;
		dirty = other.dirty;
		discarded = other.discarded;
		other.client.reset();
		other.discarded = true;
	}
	return *this;
}

PooledUpstreamClient::~PooledUpstreamClient() {
	Release();
}

UpstreamClient &PooledUpstreamClient::Client() {
	if (!client) {
		throw InternalException("PooledUpstreamClient has already been released or moved");
	}
	return *client;
}

const UpstreamClient &PooledUpstreamClient::Client() const {
	if (!client) {
		throw InternalException("PooledUpstreamClient has already been released or moved");
	}
	return *client;
}

const UpstreamDialect &PooledUpstreamClient::Dialect() const {
	return Client().Dialect();
}

void PooledUpstreamClient::Discard() {
	discarded = true;
	Release();
}

void PooledUpstreamClient::Release() {
	if (!client) {
		return;
	}
	auto local_client = std::move(client);
	auto impl = pool.lock();
	if (!impl) {
		try {
			local_client->Close();
		} catch (...) {
		}
		return;
	}

	bool can_return = !discarded && !dirty && local_client->IsConnected() && local_client->IsSocketHealthy();
	if (!can_return) {
		try {
			local_client->Close();
		} catch (...) {
		}
		lock_guard<mutex> guard(impl->pool_lock);
		if (impl->stats.active_leases > 0) {
			impl->stats.active_leases--;
		}
		if (dirty) {
			impl->stats.dirty_discards++;
		}
		return;
	}

	vector<unique_ptr<UpstreamClient>> to_close;
	{
		lock_guard<mutex> guard(impl->pool_lock);
		if (impl->stats.active_leases > 0) {
			impl->stats.active_leases--;
		}
		auto now = std::chrono::steady_clock::now();
		SweepExpiredIdleLocked(*impl, now, to_close);

		auto &q = impl->idle_by_key[pool_key];
		while (q.size() >= UpstreamConnectionPool::MAX_IDLE_PER_KEY) {
			to_close.push_back(std::move(q.front().client));
			q.pop_front();
			impl->stats.idle_evictions++;
		}
		while (CountTotalIdleLocked(*impl) >= UpstreamConnectionPool::MAX_TOTAL_IDLE) {
			EvictOldestGlobalLocked(*impl, to_close);
		}
		impl->idle_by_key[pool_key].push_back({std::move(local_client), now});
	}
	CloseClientsSafely(to_close);
}

//===--------------------------------------------------------------------===//
// UpstreamConnectionPool
//===--------------------------------------------------------------------===//
PooledUpstreamClient UpstreamConnectionPool::Acquire(ClientContext &context, const string &conn_str) {
	return AcquireInternal(context, conn_str, true);
}

PooledUpstreamClient UpstreamConnectionPool::AcquireFresh(ClientContext &context, const string &conn_str) {
	return AcquireInternal(context, conn_str, false);
}

PooledUpstreamClient UpstreamConnectionPool::AcquireInternal(ClientContext &context, const string &conn_str,
                                                             bool allow_reuse) {
	auto pool_key = ComputePoolKey(conn_str);
	auto entry =
	    ObjectCache::GetObjectCache(context).GetOrCreate<GraftUpstreamPoolCacheEntry>(GRAFT_UPSTREAM_POOL_CACHE_KEY);
	auto impl = entry->impl;

	if (allow_reuse) {
		while (true) {
			unique_ptr<UpstreamClient> candidate;
			std::chrono::steady_clock::time_point last_used;
			vector<unique_ptr<UpstreamClient>> to_close;
			auto now = std::chrono::steady_clock::now();
			{
				lock_guard<mutex> guard(impl->pool_lock);
				SweepExpiredIdleLocked(*impl, now, to_close);
				auto it = impl->idle_by_key.find(pool_key);
				if (it != impl->idle_by_key.end() && !it->second.empty()) {
					candidate = std::move(it->second.back().client);
					last_used = it->second.back().last_used;
					it->second.pop_back();
					if (it->second.empty()) {
						impl->idle_by_key.erase(it);
					}
				}
			}
			CloseClientsSafely(to_close);
			if (!candidate) {
				break;
			}

			bool healthy = candidate->IsConnected() && candidate->IsSocketHealthy();
			if (healthy && (now - last_used) >= std::chrono::seconds(LIVENESS_PROBE_THRESHOLD_SECONDS)) {
				try {
					candidate->Query("SELECT 1");
					healthy = candidate->IsConnected() && candidate->IsSocketHealthy();
				} catch (...) {
					healthy = false;
				}
			}

			if (!healthy) {
				try {
					candidate->Close();
				} catch (...) {
				}
				lock_guard<mutex> guard(impl->pool_lock);
				impl->stats.liveness_failures++;
				continue;
			}

			{
				lock_guard<mutex> guard(impl->pool_lock);
				impl->stats.pool_hits++;
				impl->stats.active_leases++;
			}
			return PooledUpstreamClient(impl, std::move(pool_key), std::move(candidate), true);
		}
	}

	auto client = UpstreamFactory::CreateClient(conn_str);
	client->Connect();
	{
		lock_guard<mutex> guard(impl->pool_lock);
		impl->stats.total_connects++;
		impl->stats.pool_misses++;
		impl->stats.active_leases++;
	}
	return PooledUpstreamClient(impl, std::move(pool_key), std::move(client), false);
}

UpstreamPoolStats UpstreamConnectionPool::GetStats(ClientContext &context) {
	auto entry = ObjectCache::GetObjectCache(context).Get<GraftUpstreamPoolCacheEntry>(GRAFT_UPSTREAM_POOL_CACHE_KEY);
	if (!entry || !entry->impl) {
		return UpstreamPoolStats();
	}
	auto &impl = *entry->impl;
	lock_guard<mutex> guard(impl.pool_lock);
	auto out = impl.stats;
	out.idle_connections = CountTotalIdleLocked(impl);
	return out;
}

void UpstreamConnectionPool::ResetForTests(ClientContext &context) {
	auto entry = ObjectCache::GetObjectCache(context).Get<GraftUpstreamPoolCacheEntry>(GRAFT_UPSTREAM_POOL_CACHE_KEY);
	if (!entry || !entry->impl) {
		return;
	}
	auto &impl = *entry->impl;
	vector<unique_ptr<UpstreamClient>> to_close;
	{
		lock_guard<mutex> guard(impl.pool_lock);
		for (auto &kv : impl.idle_by_key) {
			for (auto &idle_entry : kv.second) {
				to_close.push_back(std::move(idle_entry.client));
			}
		}
		impl.idle_by_key.clear();
		idx_t active = impl.stats.active_leases;
		impl.stats = UpstreamPoolStats();
		impl.stats.active_leases = active;
	}
	CloseClientsSafely(to_close);
}

} // namespace duckdb
