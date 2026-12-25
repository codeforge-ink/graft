//===----------------------------------------------------------------------===//
//                         DuckDB / Graft Python SDK
//
// tools/graft/python/src/graft_py_internal.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/vector.h>

#include "duckdb.hpp"
#include "duckdb/branch/server/session_runner.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <atomic>
#include <optional>
#include <shared_mutex>
#include <stdexcept>

namespace nb = nanobind;

namespace duckdb {
class ArrowTypeExtensionData;
} // namespace duckdb

namespace graft_py {

//! Custom exception translated to `_graft_core.GraftError` (subclass of RuntimeError).
class GraftCppError : public std::runtime_error {
public:
	explicit GraftCppError(const std::string &msg) : std::runtime_error(msg) {
	}
};

//! GIL-safe owner of a Python Arrow producer object.
class PyArrowSourceHolder {
public:
	explicit PyArrowSourceHolder(nb::handle obj_handle);
	~PyArrowSourceHolder();

	PyArrowSourceHolder(const PyArrowSourceHolder &) = delete;
	PyArrowSourceHolder &operator=(const PyArrowSourceHolder &) = delete;

	//! Caller must hold the Python GIL.
	nb::handle GetHandle() const {
		return nb::handle(py_obj);
	}

private:
	PyObject *py_obj = nullptr;
};

//! Per-connection Arrow object registry shared with the database replacement scan.
class ArrowRegistry {
public:
	void Register(duckdb::ClientContext *context, const duckdb::string &name,
	              duckdb::shared_ptr<PyArrowSourceHolder> source);
	void Unregister(duckdb::ClientContext *context, const duckdb::string &name);
	void ClearContext(duckdb::ClientContext *context);
	duckdb::shared_ptr<PyArrowSourceHolder> Lookup(duckdb::ClientContext *context, const duckdb::string &name);

private:
	duckdb::mutex lock;
	duckdb::unordered_map<duckdb::ClientContext *,
	                      duckdb::unordered_map<duckdb::string, duckdb::shared_ptr<PyArrowSourceHolder>>>
	    entries;
};

//! Registers the Arrow replacement scan callback on a DuckDB instance.
void InstallArrowReplacementScan(duckdb::DuckDB &db, duckdb::shared_ptr<ArrowRegistry> registry);

//! Shared process-wide holder for one DuckDB instance and its GraftSessionRunner.
class GraftInstanceHolder {
public:
	GraftInstanceHolder(duckdb::string canonical_key_p, duckdb::string display_path_p, bool is_in_memory_p,
	                    bool sandbox_p);
	~GraftInstanceHolder();

	GraftInstanceHolder(const GraftInstanceHolder &) = delete;
	GraftInstanceHolder &operator=(const GraftInstanceHolder &) = delete;

	static duckdb::shared_ptr<GraftInstanceHolder> Acquire(const duckdb::string &path,
	                                                       const std::vector<std::string> &mount_uris,
	                                                       const duckdb::string &mount_schema, bool sandbox);

	uint32_t AllocateSessionId() {
		return next_session_id.fetch_add(1);
	}

	void ApplyMountsAndSandbox(const std::vector<std::string> &mount_uris, const duckdb::string &mount_schema,
	                           bool enable_sandbox);

public:
	duckdb::string canonical_key;
	duckdb::string display_path;
	bool is_in_memory = false;
	bool sandbox = false;
	bool registered_in_pool = false;
	duckdb::DuckDB db;
	duckdb::GraftSessionRunner runner;
	std::shared_mutex exec_lock;
	duckdb::shared_ptr<ArrowRegistry> arrow_registry;

private:
	std::atomic<uint32_t> next_session_id {1};
};

//! Shared state keeping a QueryResult and its ClientContext alive for Arrow streams.
struct GraftResultData {
	duckdb::unique_ptr<duckdb::QueryResult> query_result;
	duckdb::shared_ptr<duckdb::ClientContext> context;
	duckdb::shared_ptr<GraftInstanceHolder> holder;
	duckdb::vector<duckdb::LogicalType> types;
	duckdb::vector<duckdb::string> names;
	duckdb::ClientProperties client_properties;
	duckdb::unordered_map<duckdb::idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extension_types;
	bool is_row_producing = false;
};

//! Cursor streaming Arrow batches from a completed DuckDB QueryResult.
class GraftArrowCursor {
public:
	GraftArrowCursor(duckdb::shared_ptr<GraftResultData> data_p, duckdb::idx_t batch_size_p);

	void ExportSchema(ArrowSchema &out_schema);
	bool NextBatch(duckdb::idx_t requested_batch_size, ArrowArray &out_array);

	duckdb::idx_t DefaultBatchSize() const {
		return default_batch_size;
	}

private:
	void EnsureInitialized();
	bool AdvanceChunk();

private:
	duckdb::shared_ptr<GraftResultData> data;
	duckdb::idx_t default_batch_size;
	duckdb::ColumnDataScanState scan_state;
	duckdb::DataChunk current_chunk;
	duckdb::idx_t chunk_offset = 0;
	bool initialized = false;
	bool eof = false;
};

//! Python-facing query result supporting Arrow PyCapsule export and row fetching.
class GraftPyResult {
public:
	GraftPyResult(duckdb::unique_ptr<duckdb::QueryResult> query_result,
	              duckdb::shared_ptr<duckdb::ClientContext> context, duckdb::shared_ptr<GraftInstanceHolder> holder,
	              duckdb::idx_t default_batch_size);
	~GraftPyResult();

	GraftPyResult(const GraftPyResult &) = delete;
	GraftPyResult &operator=(const GraftPyResult &) = delete;

	nb::object ArrowCSchema();
	nb::object ArrowCStream(nb::object requested_schema = nb::none());
	nb::object NextArrowBatch(duckdb::idx_t batch_size = 0);

	nb::list FetchAll();
	nb::object FetchOne();
	void Close();

	const std::vector<std::string> &Columns() const {
		return column_names;
	}
	const std::vector<std::string> &ColumnTypes() const {
		return column_type_names;
	}
	duckdb::idx_t RowCount() const {
		return row_count;
	}
	duckdb::idx_t RowsChanged() const {
		return rows_changed;
	}
	bool IsRowProducing() const {
		return is_row_producing;
	}

private:
	void EnsureRowScanInitialized();
	bool AdvanceRowChunk();

private:
	duckdb::shared_ptr<GraftResultData> data;
	duckdb::shared_ptr<GraftArrowCursor> batch_cursor;
	duckdb::idx_t default_batch_size = 65536;

	std::vector<std::string> column_names;
	std::vector<std::string> column_type_names;
	duckdb::idx_t row_count = 0;
	duckdb::idx_t rows_changed = 0;
	bool is_row_producing = false;

	bool stream_consumed = false;
	bool batch_iter_started = false;
	bool closed = false;

	duckdb::ColumnDataScanState row_scan_state;
	duckdb::DataChunk row_scan_chunk;
	duckdb::idx_t row_scan_offset = 0;
	bool row_scan_initialized = false;
	bool row_scan_eof = false;
};

//! Python-facing connection pinned to a Graft branch via GraftSessionState.
class GraftPyConnection {
public:
	GraftPyConnection(duckdb::shared_ptr<GraftInstanceHolder> holder_p,
	                  duckdb::unique_ptr<duckdb::GraftSessionState> session_p);
	~GraftPyConnection();

	GraftPyConnection(const GraftPyConnection &) = delete;
	GraftPyConnection &operator=(const GraftPyConnection &) = delete;

	static std::unique_ptr<GraftPyConnection> Open(const std::string &path, const std::string &branch,
	                                               bool create_branch, const std::vector<std::string> &mount_uris,
	                                               const std::string &mount_schema, bool sandbox);

	std::unique_ptr<GraftPyConnection> Clone(std::optional<std::string> branch, bool create_branch);

	std::unique_ptr<GraftPyResult> Execute(const std::string &sql, nb::handle params, duckdb::idx_t batch_size);

	void UseBranch(const duckdb::string &branch_name);
	void RegisterArrow(const duckdb::string &name, nb::handle obj);
	void Unregister(const duckdb::string &name);
	void Close();

	duckdb::string Branch() const;
	bool IsClosed() const {
		return closed;
	}
	bool Sandbox() const {
		return holder ? holder->sandbox : false;
	}
	duckdb::string Path() const {
		return holder ? holder->display_path : duckdb::string();
	}

private:
	void EnsureOpen() const;

private:
	duckdb::shared_ptr<GraftInstanceHolder> holder;
	duckdb::unique_ptr<duckdb::GraftSessionState> session;
	bool closed = false;
};

//! Converts a Python object to a DuckDB Value (caller must hold GIL).
duckdb::Value PyObjectToDuckDBValue(nb::handle obj);

//! Converts a DuckDB Value to a Python object (caller must hold GIL).
struct PyTypeCache {
	nb::object date_cls;
	nb::object datetime_cls;
	nb::object time_cls;
	nb::object timedelta_cls;
	nb::object utc_tz;
	nb::object decimal_cls;
	nb::object uuid_cls;

	void Init();
};

nb::object DuckDBValueToPyObject(const duckdb::Value &val, const PyTypeCache &cache);

} // namespace graft_py
