//===----------------------------------------------------------------------===//
//                         DuckDB / Graft Python SDK
//
// tools/graft/python/src/graft_arrow_out.cpp
//
//===----------------------------------------------------------------------===//

#include "graft_py_internal.hpp"

#include "duckdb/common/arrow/arrow_appender.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/table/arrow/arrow_duck_schema.hpp"
#include "duckdb/main/client_context.hpp"

#include <cerrno>

namespace graft_py {

using namespace duckdb;

namespace {

void ReleaseArrowSchemaCapsule(PyObject *capsule) {
	const char *name = PyCapsule_GetName(capsule);
	auto *schema = static_cast<ArrowSchema *>(PyCapsule_GetPointer(capsule, name));
	if (!schema) {
		PyErr_Clear();
		return;
	}
	if (schema->release) {
		schema->release(schema);
	}
	delete schema;
}

void ReleaseArrowArrayCapsule(PyObject *capsule) {
	const char *name = PyCapsule_GetName(capsule);
	auto *array = static_cast<ArrowArray *>(PyCapsule_GetPointer(capsule, name));
	if (!array) {
		PyErr_Clear();
		return;
	}
	if (array->release) {
		array->release(array);
	}
	delete array;
}

void ReleaseArrowStreamCapsule(PyObject *capsule) {
	const char *name = PyCapsule_GetName(capsule);
	auto *stream = static_cast<ArrowArrayStream *>(PyCapsule_GetPointer(capsule, name));
	if (!stream) {
		PyErr_Clear();
		return;
	}
	if (stream->release) {
		stream->release(stream);
	}
	delete stream;
}

nb::object WrapArrowSchemaCapsule(unique_ptr<ArrowSchema> schema) {
	ArrowSchema *raw = schema.release();
	PyObject *cap = PyCapsule_New(raw, "arrow_schema", ReleaseArrowSchemaCapsule);
	if (!cap) {
		if (raw->release) {
			raw->release(raw);
		}
		delete raw;
		throw nb::python_error();
	}
	return nb::steal<nb::object>(cap);
}

nb::object WrapArrowArrayCapsule(unique_ptr<ArrowArray> array) {
	ArrowArray *raw = array.release();
	PyObject *cap = PyCapsule_New(raw, "arrow_array", ReleaseArrowArrayCapsule);
	if (!cap) {
		if (raw->release) {
			raw->release(raw);
		}
		delete raw;
		throw nb::python_error();
	}
	return nb::steal<nb::object>(cap);
}

nb::object WrapArrowStreamCapsule(unique_ptr<ArrowArrayStream> stream) {
	ArrowArrayStream *raw = stream.release();
	PyObject *cap = PyCapsule_New(raw, "arrow_array_stream", ReleaseArrowStreamCapsule);
	if (!cap) {
		if (raw->release) {
			raw->release(raw);
		}
		delete raw;
		throw nb::python_error();
	}
	return nb::steal<nb::object>(cap);
}

struct GraftArrowStreamPrivate {
	shared_ptr<GraftArrowCursor> cursor;
	string last_error;
};

int GraftStreamGetSchema(ArrowArrayStream *stream, ArrowSchema *out) {
	if (!stream || !stream->release || !stream->private_data || !out) {
		return EINVAL;
	}
	out->release = nullptr;
	auto &self = *static_cast<GraftArrowStreamPrivate *>(stream->private_data);
	try {
		self.cursor->ExportSchema(*out);
		self.last_error.clear();
		return 0;
	} catch (std::exception &ex) {
		try {
			self.last_error = ex.what();
		} catch (...) {
			self.last_error.clear();
		}
		return EIO;
	} catch (...) {
		self.last_error.clear();
		return EIO;
	}
}

int GraftStreamGetNext(ArrowArrayStream *stream, ArrowArray *out) {
	if (!stream || !stream->release || !stream->private_data || !out) {
		return EINVAL;
	}
	out->release = nullptr;
	auto &self = *static_cast<GraftArrowStreamPrivate *>(stream->private_data);
	try {
		self.cursor->NextBatch(0, *out);
		self.last_error.clear();
		return 0;
	} catch (std::exception &ex) {
		try {
			self.last_error = ex.what();
		} catch (...) {
			self.last_error.clear();
		}
		return EIO;
	} catch (...) {
		self.last_error.clear();
		return EIO;
	}
}

const char *GraftStreamGetLastError(ArrowArrayStream *stream) {
	if (!stream || !stream->release || !stream->private_data) {
		return nullptr;
	}
	auto &self = *static_cast<GraftArrowStreamPrivate *>(stream->private_data);
	return self.last_error.empty() ? nullptr : self.last_error.c_str();
}

void GraftStreamRelease(ArrowArrayStream *stream) {
	if (!stream || !stream->release) {
		return;
	}
	unique_ptr<GraftArrowStreamPrivate> self(static_cast<GraftArrowStreamPrivate *>(stream->private_data));
	stream->release = nullptr;
	stream->private_data = nullptr;
}

nb::object TimestampToPyDateTime(timestamp_t ts, bool with_utc, const PyTypeCache &cache) {
	if (!Value::IsFinite(ts)) {
		return nb::str(Timestamp::ToString(ts).c_str());
	}
	date_t d;
	dtime_t t;
	Timestamp::Convert(ts, d, t);
	int32_t year = 0;
	int32_t month = 0;
	int32_t day = 0;
	Date::Convert(d, year, month, day);
	if (year < 1 || year > 9999) {
		return nb::str(Timestamp::ToString(ts).c_str());
	}
	int32_t hour = 0;
	int32_t min = 0;
	int32_t sec = 0;
	int32_t micros = 0;
	Time::Convert(t, hour, min, sec, micros);
	if (with_utc) {
		return cache.datetime_cls(year, month, day, hour, min, sec, micros, cache.utc_tz);
	}
	return cache.datetime_cls(year, month, day, hour, min, sec, micros);
}

} // namespace

//===--------------------------------------------------------------------===//
// PyTypeCache & DuckDB Value -> Python conversion
//===--------------------------------------------------------------------===//

void PyTypeCache::Init() {
	nb::module_ dt_mod = nb::module_::import_("datetime");
	date_cls = dt_mod.attr("date");
	datetime_cls = dt_mod.attr("datetime");
	time_cls = dt_mod.attr("time");
	timedelta_cls = dt_mod.attr("timedelta");
	utc_tz = dt_mod.attr("timezone").attr("utc");
	decimal_cls = nb::module_::import_("decimal").attr("Decimal");
	uuid_cls = nb::module_::import_("uuid").attr("UUID");
}

nb::object DuckDBValueToPyObject(const Value &val, const PyTypeCache &cache) {
	if (val.IsNull()) {
		return nb::none();
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		return nb::bool_(BooleanValue::Get(val));
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return nb::int_(val.GetValue<int64_t>());
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return nb::int_(val.GetValue<uint64_t>());
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT: {
		string s = val.ToString();
		PyObject *py_int = PyLong_FromString(s.c_str(), nullptr, 10);
		if (!py_int) {
			throw nb::python_error();
		}
		return nb::steal<nb::object>(py_int);
	}
	case LogicalTypeId::FLOAT:
		return nb::float_(static_cast<double>(FloatValue::Get(val)));
	case LogicalTypeId::DOUBLE:
		return nb::float_(DoubleValue::Get(val));
	case LogicalTypeId::DECIMAL:
		return cache.decimal_cls(nb::str(val.ToString().c_str()));
	case LogicalTypeId::VARCHAR: {
		const auto &s = StringValue::Get(val);
		return nb::str(s.data(), s.size());
	}
	case LogicalTypeId::BLOB: {
		const auto &s = StringValue::Get(val);
		return nb::bytes(s.data(), s.size());
	}
	case LogicalTypeId::DATE: {
		date_t d = DateValue::Get(val);
		if (!Value::IsFinite(d)) {
			return nb::str(Date::ToString(d).c_str());
		}
		int32_t year = 0;
		int32_t month = 0;
		int32_t day = 0;
		Date::Convert(d, year, month, day);
		if (year < 1 || year > 9999) {
			return nb::str(Date::ToString(d).c_str());
		}
		return cache.date_cls(year, month, day);
	}
	case LogicalTypeId::TIME: {
		dtime_t t = TimeValue::Get(val);
		int32_t hour = 0;
		int32_t min = 0;
		int32_t sec = 0;
		int32_t micros = 0;
		Time::Convert(t, hour, min, sec, micros);
		return cache.time_cls(hour, min, sec, micros);
	}
	case LogicalTypeId::TIME_NS: {
		int64_t ns = val.GetValueUnsafe<dtime_ns_t>().value;
		dtime_t t(ns / 1000);
		int32_t hour = 0;
		int32_t min = 0;
		int32_t sec = 0;
		int32_t micros = 0;
		Time::Convert(t, hour, min, sec, micros);
		return cache.time_cls(hour, min, sec, micros);
	}
	case LogicalTypeId::TIMESTAMP:
		return TimestampToPyDateTime(TimestampValue::Get(val), false, cache);
	case LogicalTypeId::TIMESTAMP_SEC:
		return TimestampToPyDateTime(Timestamp::FromEpochSecondsPossiblyInfinite(TimestampSValue::Get(val).value),
		                             false, cache);
	case LogicalTypeId::TIMESTAMP_MS:
		return TimestampToPyDateTime(Timestamp::FromEpochMsPossiblyInfinite(TimestampMSValue::Get(val).value), false,
		                             cache);
	case LogicalTypeId::TIMESTAMP_NS:
		return TimestampToPyDateTime(Timestamp::FromEpochNanoSecondsPossiblyInfinite(TimestampNSValue::Get(val).value),
		                             false, cache);
	case LogicalTypeId::TIMESTAMP_TZ:
		return TimestampToPyDateTime(timestamp_t(TimestampTZValue::Get(val).value), true, cache);
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return TimestampToPyDateTime(
		    Timestamp::FromEpochNanoSecondsPossiblyInfinite(TimestampTZNSValue::Get(val).value), true, cache);
	case LogicalTypeId::INTERVAL: {
		interval_t iv = IntervalValue::Get(val);
		int64_t total_days = static_cast<int64_t>(iv.months) * 30 + static_cast<int64_t>(iv.days);
		return cache.timedelta_cls(nb::arg("days") = total_days, nb::arg("microseconds") = iv.micros);
	}
	case LogicalTypeId::UUID:
		return cache.uuid_cls(nb::str(val.ToString().c_str()));
	case LogicalTypeId::LIST: {
		const auto &children = ListValue::GetChildren(val);
		nb::list out;
		for (const auto &child : children) {
			out.append(DuckDBValueToPyObject(child, cache));
		}
		return out;
	}
	case LogicalTypeId::ARRAY: {
		const auto &children = ArrayValue::GetChildren(val);
		nb::list out;
		for (const auto &child : children) {
			out.append(DuckDBValueToPyObject(child, cache));
		}
		return out;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		const auto &children = StructValue::GetChildren(val);
		if (val.type().id() == LogicalTypeId::TUPLE || StructType::IsUnnamed(val.type())) {
			PyObject *tup = PyTuple_New(static_cast<Py_ssize_t>(children.size()));
			if (!tup) {
				throw nb::python_error();
			}
			nb::object tup_obj = nb::steal<nb::object>(tup);
			for (idx_t i = 0; i < children.size(); i++) {
				nb::object item = DuckDBValueToPyObject(children[i], cache);
				PyTuple_SetItem(tup, static_cast<Py_ssize_t>(i), item.release().ptr());
			}
			return tup_obj;
		}
		nb::dict out;
		for (idx_t i = 0; i < children.size(); i++) {
			const auto &field_name = StructType::GetChildName(val.type(), i).GetIdentifierName();
			out[nb::str(field_name.data(), field_name.size())] = DuckDBValueToPyObject(children[i], cache);
		}
		return out;
	}
	case LogicalTypeId::MAP: {
		const auto &entries = MapValue::GetChildren(val);
		nb::dict out;
		for (const auto &entry : entries) {
			const auto &kv = StructValue::GetChildren(entry);
			if (kv.size() == 2) {
				out[DuckDBValueToPyObject(kv[0], cache)] = DuckDBValueToPyObject(kv[1], cache);
			}
		}
		return out;
	}
	case LogicalTypeId::UNION:
		return DuckDBValueToPyObject(UnionValue::GetValue(val), cache);
	default: {
		string s = val.ToString();
		return nb::str(s.data(), s.size());
	}
	}
}

//===--------------------------------------------------------------------===//
// GraftArrowCursor
//===--------------------------------------------------------------------===//

GraftArrowCursor::GraftArrowCursor(shared_ptr<GraftResultData> data_p, idx_t batch_size_p)
    : data(std::move(data_p)), default_batch_size(batch_size_p > 0 ? batch_size_p : 65536) {
}

void GraftArrowCursor::ExportSchema(ArrowSchema &out_schema) {
	out_schema.release = nullptr;
	if (!data) {
		throw InvalidInputException("Arrow result has no data");
	}
	auto props = data->client_properties;
	ArrowConverter::ToArrowSchema(&out_schema, data->types, data->names, props);
	// Arrow C Data Interface specifies empty top-level struct name for RecordBatches.
	out_schema.name = "";
}

void GraftArrowCursor::EnsureInitialized() {
	if (initialized) {
		return;
	}
	initialized = true;
	if (!data || !data->query_result || data->types.empty()) {
		eof = true;
		return;
	}
	auto &collection = data->query_result->Collection();
	if (collection.Count() == 0) {
		eof = true;
		return;
	}
	collection.InitializeScan(scan_state);
	collection.InitializeScanChunk(current_chunk);
	chunk_offset = 0;
	current_chunk.Reset();
}

bool GraftArrowCursor::AdvanceChunk() {
	auto &collection = data->query_result->Collection();
	while (collection.Scan(scan_state, current_chunk)) {
		if (current_chunk.size() > 0) {
			chunk_offset = 0;
			return true;
		}
	}
	eof = true;
	return false;
}

bool GraftArrowCursor::NextBatch(idx_t requested_batch_size, ArrowArray &out_array) {
	out_array.release = nullptr;
	if (eof) {
		return false;
	}
	EnsureInitialized();
	if (eof) {
		return false;
	}

	idx_t target_batch = requested_batch_size > 0 ? requested_batch_size : default_batch_size;
	if (target_batch == 0) {
		target_batch = 65536;
	}

	if (chunk_offset >= current_chunk.size()) {
		if (!AdvanceChunk()) {
			return false;
		}
	}

	idx_t initial_cap = MinValue<idx_t>(target_batch, MaxValue<idx_t>(data->query_result->Collection().Count(), 1));
	ArrowAppender appender(data->types, initial_cap, data->client_properties, data->extension_types);
	idx_t gathered = 0;
	while (gathered < target_batch) {
		if (chunk_offset >= current_chunk.size()) {
			if (!AdvanceChunk()) {
				break;
			}
		}
		idx_t available = current_chunk.size() - chunk_offset;
		idx_t take = MinValue<idx_t>(target_batch - gathered, available);
		appender.Append(current_chunk, chunk_offset, chunk_offset + take, current_chunk.size());
		chunk_offset += take;
		gathered += take;
	}
	if (gathered == 0) {
		eof = true;
		return false;
	}
	out_array = appender.Finalize();
	return true;
}

//===--------------------------------------------------------------------===//
// GraftPyResult
//===--------------------------------------------------------------------===//

GraftPyResult::GraftPyResult(unique_ptr<QueryResult> query_result_p, shared_ptr<ClientContext> context_p,
                             shared_ptr<GraftInstanceHolder> holder_p, idx_t default_batch_size_p)
    : default_batch_size(default_batch_size_p > 0 ? default_batch_size_p : 65536) {
	data = make_shared_ptr<GraftResultData>();
	data->query_result = std::move(query_result_p);
	data->context = std::move(context_p);
	data->holder = std::move(holder_p);

	auto &qr = *data->query_result;
	is_row_producing = GraftSessionRunner::IsRowProducingResult(qr);
	data->is_row_producing = is_row_producing;

	const auto &raw_names = qr.GetNames();
	const auto &raw_types = qr.GetTypes();
	idx_t ncols = qr.ColumnCount();

	column_names.reserve(ncols);
	column_type_names.reserve(ncols);
	data->names.reserve(ncols);
	data->types = raw_types;

	for (idx_t i = 0; i < ncols; i++) {
		string col_name = raw_names[i].GetIdentifierName();
		column_names.push_back(col_name);
		data->names.push_back(std::move(col_name));
		column_type_names.push_back(raw_types[i].ToString());
	}

	if (ncols > 0) {
		row_count = qr.RowCount();
		if (qr.GetStatementProperties().return_type == StatementReturnType::CHANGED_ROWS) {
			rows_changed = GraftSessionRunner::ExtractAffectedRows(qr);
		}
	}

	if (data->context) {
		data->client_properties = data->context->GetClientProperties();
		data->extension_types = ArrowTypeExtensionData::GetExtensionTypes(*data->context, data->types);
	} else {
		data->client_properties = qr.client_properties;
	}
}

GraftPyResult::~GraftPyResult() {
	Close();
}

void GraftPyResult::Close() {
	if (closed) {
		return;
	}
	closed = true;
	auto old_cursor = std::move(batch_cursor);
	auto old_data = std::move(data);
	if (Py_IsInitialized()) {
		nb::gil_scoped_release release;
		old_cursor.reset();
		old_data.reset();
	} else {
		old_cursor.reset();
		old_data.reset();
	}
}

nb::object GraftPyResult::ArrowCSchema() {
	if (closed || !data) {
		throw std::runtime_error("Result is closed");
	}
	auto schema = make_uniq<ArrowSchema>();
	schema->Init();
	{
		nb::gil_scoped_release release;
		auto props = data->client_properties;
		ArrowConverter::ToArrowSchema(schema.get(), data->types, data->names, props);
		schema->name = "";
	}
	return WrapArrowSchemaCapsule(std::move(schema));
}

nb::object GraftPyResult::ArrowCStream(nb::object requested_schema) {
	if (!requested_schema.is_none()) {
		throw nb::value_error("requested_schema casting is not supported");
	}
	if (closed || !data) {
		throw std::runtime_error("Result is closed");
	}
	if (stream_consumed || batch_iter_started) {
		throw std::runtime_error("Arrow stream has already been consumed");
	}
	stream_consumed = true;

	auto cursor = make_shared_ptr<GraftArrowCursor>(data, default_batch_size);
	auto priv = make_uniq<GraftArrowStreamPrivate>();
	priv->cursor = std::move(cursor);

	auto stream = make_uniq<ArrowArrayStream>();
	stream->get_schema = GraftStreamGetSchema;
	stream->get_next = GraftStreamGetNext;
	stream->get_last_error = GraftStreamGetLastError;
	stream->release = GraftStreamRelease;
	stream->private_data = priv.release();

	return WrapArrowStreamCapsule(std::move(stream));
}

nb::object GraftPyResult::NextArrowBatch(idx_t batch_size) {
	if (closed || !data) {
		throw std::runtime_error("Result is closed");
	}
	if (stream_consumed) {
		throw std::runtime_error("Arrow stream has already been consumed");
	}
	batch_iter_started = true;
	if (!batch_cursor) {
		batch_cursor = make_shared_ptr<GraftArrowCursor>(data, default_batch_size);
	}

	auto schema = make_uniq<ArrowSchema>();
	schema->Init();
	auto array = make_uniq<ArrowArray>();
	array->Init();
	bool has_batch = false;

	{
		nb::gil_scoped_release release;
		has_batch = batch_cursor->NextBatch(batch_size, *array);
		if (has_batch) {
			batch_cursor->ExportSchema(*schema);
		}
	}

	if (!has_batch || !array->release) {
		if (array->release) {
			array->release(array.get());
		}
		if (schema->release) {
			schema->release(schema.get());
		}
		return nb::none();
	}

	nb::object schema_cap = WrapArrowSchemaCapsule(std::move(schema));
	nb::object array_cap = WrapArrowArrayCapsule(std::move(array));
	return nb::make_tuple(std::move(schema_cap), std::move(array_cap));
}

void GraftPyResult::EnsureRowScanInitialized() {
	if (row_scan_initialized) {
		return;
	}
	row_scan_initialized = true;
	if (!data || !data->query_result || data->types.empty()) {
		row_scan_eof = true;
		return;
	}
	auto &collection = data->query_result->Collection();
	if (collection.Count() == 0) {
		row_scan_eof = true;
		return;
	}
	collection.InitializeScan(row_scan_state);
	collection.InitializeScanChunk(row_scan_chunk);
	row_scan_offset = 0;
	row_scan_chunk.Reset();
}

bool GraftPyResult::AdvanceRowChunk() {
	auto &collection = data->query_result->Collection();
	while (collection.Scan(row_scan_state, row_scan_chunk)) {
		if (row_scan_chunk.size() > 0) {
			row_scan_offset = 0;
			return true;
		}
	}
	row_scan_eof = true;
	return false;
}

nb::object GraftPyResult::FetchOne() {
	if (closed || !data) {
		throw std::runtime_error("Result is closed");
	}
	EnsureRowScanInitialized();
	if (row_scan_eof) {
		return nb::none();
	}
	if (row_scan_offset >= row_scan_chunk.size()) {
		if (!AdvanceRowChunk()) {
			return nb::none();
		}
	}

	PyTypeCache cache;
	cache.Init();

	idx_t ncols = row_scan_chunk.ColumnCount();
	PyObject *tup = PyTuple_New(static_cast<Py_ssize_t>(ncols));
	if (!tup) {
		throw nb::python_error();
	}
	nb::object row_obj = nb::steal<nb::object>(tup);
	for (idx_t c = 0; c < ncols; c++) {
		Value val = row_scan_chunk.GetValue(c, row_scan_offset);
		nb::object py_val = DuckDBValueToPyObject(val, cache);
		PyTuple_SetItem(tup, static_cast<Py_ssize_t>(c), py_val.release().ptr());
	}
	row_scan_offset++;
	return row_obj;
}

nb::list GraftPyResult::FetchAll() {
	if (closed || !data) {
		throw std::runtime_error("Result is closed");
	}
	EnsureRowScanInitialized();
	nb::list rows;
	if (row_scan_eof) {
		return rows;
	}

	PyTypeCache cache;
	cache.Init();

	while (true) {
		if (row_scan_offset >= row_scan_chunk.size()) {
			if (!AdvanceRowChunk()) {
				break;
			}
		}
		idx_t ncols = row_scan_chunk.ColumnCount();
		idx_t chunk_size = row_scan_chunk.size();
		for (; row_scan_offset < chunk_size; row_scan_offset++) {
			PyObject *tup = PyTuple_New(static_cast<Py_ssize_t>(ncols));
			if (!tup) {
				throw nb::python_error();
			}
			nb::object row_obj = nb::steal<nb::object>(tup);
			for (idx_t c = 0; c < ncols; c++) {
				Value val = row_scan_chunk.GetValue(c, row_scan_offset);
				nb::object py_val = DuckDBValueToPyObject(val, cache);
				PyTuple_SetItem(tup, static_cast<Py_ssize_t>(c), py_val.release().ptr());
			}
			rows.append(std::move(row_obj));
		}
	}
	return rows;
}

} // namespace graft_py
