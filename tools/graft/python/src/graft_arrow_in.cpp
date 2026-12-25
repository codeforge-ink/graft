//===----------------------------------------------------------------------===//
//                         DuckDB / Graft Python SDK
//
// tools/graft/python/src/graft_arrow_in.cpp
//
//===----------------------------------------------------------------------===//

#include "graft_py_internal.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include <cerrno>
#include <cstring>

namespace graft_py {

using namespace duckdb;

//===--------------------------------------------------------------------===//
// PyArrowSourceHolder
//===--------------------------------------------------------------------===//

PyArrowSourceHolder::PyArrowSourceHolder(nb::handle obj_handle) : py_obj(obj_handle.ptr()) {
	Py_XINCREF(py_obj);
}

PyArrowSourceHolder::~PyArrowSourceHolder() {
	if (py_obj && Py_IsInitialized()) {
		nb::gil_scoped_acquire gil;
		Py_DECREF(py_obj);
	}
	py_obj = nullptr;
}

//===--------------------------------------------------------------------===//
// ArrowRegistry
//===--------------------------------------------------------------------===//

void ArrowRegistry::Register(ClientContext *context, const string &name, shared_ptr<PyArrowSourceHolder> source) {
	string key = StringUtil::Lower(name);
	shared_ptr<PyArrowSourceHolder> replaced;
	{
		lock_guard<mutex> guard(lock);
		auto &ctx_map = entries[context];
		auto it = ctx_map.find(key);
		if (it != ctx_map.end()) {
			replaced = std::move(it->second);
			it->second = std::move(source);
		} else {
			ctx_map.emplace(std::move(key), std::move(source));
		}
	}
	// Destroy replaced Python handle outside the registry lock to avoid AB-BA GIL deadlocks.
	replaced.reset();
}

void ArrowRegistry::Unregister(ClientContext *context, const string &name) {
	string key = StringUtil::Lower(name);
	shared_ptr<PyArrowSourceHolder> removed;
	{
		lock_guard<mutex> guard(lock);
		auto ctx_it = entries.find(context);
		if (ctx_it == entries.end()) {
			return;
		}
		auto it = ctx_it->second.find(key);
		if (it != ctx_it->second.end()) {
			removed = std::move(it->second);
			ctx_it->second.erase(it);
		}
		if (ctx_it->second.empty()) {
			entries.erase(ctx_it);
		}
	}
	removed.reset();
}

void ArrowRegistry::ClearContext(ClientContext *context) {
	unordered_map<string, shared_ptr<PyArrowSourceHolder>> removed;
	{
		lock_guard<mutex> guard(lock);
		auto it = entries.find(context);
		if (it != entries.end()) {
			removed = std::move(it->second);
			entries.erase(it);
		}
	}
	removed.clear();
}

shared_ptr<PyArrowSourceHolder> ArrowRegistry::Lookup(ClientContext *context, const string &name) {
	string key = StringUtil::Lower(name);
	lock_guard<mutex> guard(lock);
	auto ctx_it = entries.find(context);
	if (ctx_it == entries.end()) {
		return nullptr;
	}
	auto it = ctx_it->second.find(key);
	if (it == ctx_it->second.end()) {
		return nullptr;
	}
	return it->second;
}

namespace {

//===--------------------------------------------------------------------===//
// ArrowSchema deep copy & 1-batch ArrowArrayStream wrapper
//===--------------------------------------------------------------------===//

idx_t MeasureArrowMetadataBytes(const char *metadata) {
	if (!metadata) {
		return 0;
	}
	int32_t num_pairs = 0;
	memcpy(&num_pairs, metadata, sizeof(int32_t));
	if (num_pairs < 0) {
		return sizeof(int32_t);
	}
	idx_t offset = sizeof(int32_t);
	for (int32_t i = 0; i < num_pairs; i++) {
		int32_t key_len = 0;
		memcpy(&key_len, metadata + offset, sizeof(int32_t));
		offset += sizeof(int32_t) + static_cast<idx_t>(key_len);
		int32_t val_len = 0;
		memcpy(&val_len, metadata + offset, sizeof(int32_t));
		offset += sizeof(int32_t) + static_cast<idx_t>(val_len);
	}
	return offset;
}

struct OwnedArrowSchemaData {
	string format;
	string name;
	vector<char> metadata;
	vector<unique_ptr<ArrowSchema>> children;
	vector<ArrowSchema *> child_ptrs;
	unique_ptr<ArrowSchema> dictionary;

	~OwnedArrowSchemaData() {
		for (auto &child : children) {
			if (child && child->release) {
				child->release(child.get());
			}
		}
		if (dictionary && dictionary->release) {
			dictionary->release(dictionary.get());
		}
	}
};

void ReleaseCopiedArrowSchema(ArrowSchema *schema) {
	if (!schema || !schema->release) {
		return;
	}
	unique_ptr<OwnedArrowSchemaData> priv(static_cast<OwnedArrowSchemaData *>(schema->private_data));
	schema->release = nullptr;
	schema->private_data = nullptr;
	schema->children = nullptr;
	schema->dictionary = nullptr;
}

void DeepCopyArrowSchema(const ArrowSchema &src, ArrowSchema &dst) {
	dst = ArrowSchema {};
	if (!src.release) {
		return;
	}
	auto priv = make_uniq<OwnedArrowSchemaData>();
	if (src.format) {
		priv->format = src.format;
		dst.format = priv->format.c_str();
	}
	if (src.name) {
		priv->name = src.name;
		dst.name = priv->name.c_str();
	}
	if (src.metadata) {
		idx_t meta_bytes = MeasureArrowMetadataBytes(src.metadata);
		priv->metadata.assign(src.metadata, src.metadata + meta_bytes);
		dst.metadata = priv->metadata.data();
	}
	dst.flags = src.flags;
	dst.n_children = src.n_children;
	if (src.n_children > 0 && src.children) {
		idx_t n = NumericCast<idx_t>(src.n_children);
		priv->children.reserve(n);
		priv->child_ptrs.reserve(n);
		for (idx_t i = 0; i < n; i++) {
			auto child = make_uniq<ArrowSchema>();
			if (src.children[i]) {
				DeepCopyArrowSchema(*src.children[i], *child);
			}
			priv->child_ptrs.push_back(child.get());
			priv->children.push_back(std::move(child));
		}
		dst.children = priv->child_ptrs.data();
	}
	if (src.dictionary) {
		priv->dictionary = make_uniq<ArrowSchema>();
		DeepCopyArrowSchema(*src.dictionary, *priv->dictionary);
		dst.dictionary = priv->dictionary.get();
	}
	dst.private_data = priv.release();
	dst.release = ReleaseCopiedArrowSchema;
}

struct SingleArrayStreamState {
	ArrowSchemaWrapper schema;
	ArrowArrayWrapper array;
	bool emitted = false;
	string last_error;
};

int SingleArrayGetSchema(ArrowArrayStream *stream, ArrowSchema *out) {
	if (!stream || !stream->release || !stream->private_data || !out) {
		return EINVAL;
	}
	out->release = nullptr;
	auto &self = *static_cast<SingleArrayStreamState *>(stream->private_data);
	try {
		DeepCopyArrowSchema(self.schema.arrow_schema, *out);
		self.last_error.clear();
		return 0;
	} catch (std::exception &ex) {
		self.last_error = ex.what();
		return EIO;
	} catch (...) {
		self.last_error = "Failed to copy Arrow schema";
		return EIO;
	}
}

int SingleArrayGetNext(ArrowArrayStream *stream, ArrowArray *out) {
	if (!stream || !stream->release || !stream->private_data || !out) {
		return EINVAL;
	}
	out->release = nullptr;
	auto &self = *static_cast<SingleArrayStreamState *>(stream->private_data);
	if (self.emitted) {
		return 0;
	}
	self.emitted = true;
	self.array.MoveTo(*out);
	return 0;
}

const char *SingleArrayGetLastError(ArrowArrayStream *stream) {
	if (!stream || !stream->release || !stream->private_data) {
		return nullptr;
	}
	auto &self = *static_cast<SingleArrayStreamState *>(stream->private_data);
	return self.last_error.empty() ? nullptr : self.last_error.c_str();
}

void SingleArrayRelease(ArrowArrayStream *stream) {
	if (!stream || !stream->release) {
		return;
	}
	unique_ptr<SingleArrayStreamState> self(static_cast<SingleArrayStreamState *>(stream->private_data));
	stream->release = nullptr;
	stream->private_data = nullptr;
}

unique_ptr<ArrowArrayStreamWrapper> MakeSingleArrayStream(ArrowSchema &moved_schema, ArrowArray &moved_array) {
	auto state = make_uniq<SingleArrayStreamState>();
	state->schema.arrow_schema = moved_schema;
	moved_schema.release = nullptr;
	state->array.arrow_array = moved_array;
	moved_array.release = nullptr;

	auto wrapper = make_uniq<ArrowArrayStreamWrapper>();
	wrapper->arrow_array_stream.get_schema = SingleArrayGetSchema;
	wrapper->arrow_array_stream.get_next = SingleArrayGetNext;
	wrapper->arrow_array_stream.get_last_error = SingleArrayGetLastError;
	wrapper->arrow_array_stream.release = SingleArrayRelease;
	wrapper->arrow_array_stream.private_data = state.release();
	return wrapper;
}

//===--------------------------------------------------------------------===//
// PyArrowScanFactory
//===--------------------------------------------------------------------===//

class PyArrowScanFactory : public ArrowScanFactory {
public:
	explicit PyArrowScanFactory(shared_ptr<PyArrowSourceHolder> source_p) : source(std::move(source_p)) {
	}

	void GetSchema(ArrowSchema &out_schema) override {
		out_schema.release = nullptr;
		auto stream = AcquireStreamFromPython();
		if (!stream || !stream->arrow_array_stream.release || !stream->arrow_array_stream.get_schema) {
			throw InvalidInputException("arrow_scan: invalid ArrowArrayStream returned from Python object");
		}
		int rc = stream->arrow_array_stream.get_schema(&stream->arrow_array_stream, &out_schema);
		if (rc != 0) {
			const char *err = stream->arrow_array_stream.get_last_error
			                      ? stream->arrow_array_stream.get_last_error(&stream->arrow_array_stream)
			                      : nullptr;
			throw InvalidInputException("arrow_scan: get_schema failed: %s", err ? err : "unknown error");
		}
		if (!out_schema.release) {
			throw InvalidInputException("arrow_scan: released ArrowSchema returned from Python object");
		}
		// Stash this stream so the first ProduceStream call reuses it (supports single-use RecordBatchReader).
		lock_guard<mutex> guard(state_lock);
		pending_stream = std::move(stream);
	}

	unique_ptr<ArrowArrayStreamWrapper> ProduceStream(ArrowStreamParameters &parameters) override {
		(void)parameters;
		{
			lock_guard<mutex> guard(state_lock);
			if (pending_stream) {
				return std::move(pending_stream);
			}
		}
		return AcquireStreamFromPython();
	}

private:
	unique_ptr<ArrowArrayStreamWrapper> AcquireStreamFromPython() {
		if (!Py_IsInitialized()) {
			throw InvalidInputException("Python interpreter is not initialized");
		}
		string py_err_msg;
		unique_ptr<ArrowArrayStreamWrapper> result;
		{
			nb::gil_scoped_acquire gil;
			try {
				nb::handle obj = source->GetHandle();
				if (nb::hasattr(obj, "__arrow_c_stream__")) {
					nb::object cap = obj.attr("__arrow_c_stream__")();
					if (!PyCapsule_IsValid(cap.ptr(), "arrow_array_stream")) {
						throw InvalidInputException(
						    "Object's __arrow_c_stream__() did not return a valid 'arrow_array_stream' PyCapsule");
					}
					auto *raw = static_cast<ArrowArrayStream *>(PyCapsule_GetPointer(cap.ptr(), "arrow_array_stream"));
					if (!raw || !raw->release) {
						throw InvalidInputException(
						    "Object's __arrow_c_stream__() returned a null or already-released ArrowArrayStream");
					}
					result = make_uniq<ArrowArrayStreamWrapper>();
					result->arrow_array_stream = *raw;
					raw->release = nullptr;
					raw->private_data = nullptr;
				} else if (nb::hasattr(obj, "__arrow_c_array__")) {
					nb::object pair_obj = obj.attr("__arrow_c_array__")();
					nb::tuple pair = nb::cast<nb::tuple>(pair_obj);
					if (pair.size() != 2) {
						throw InvalidInputException("Object's __arrow_c_array__() must return a 2-tuple");
					}
					nb::handle schema_cap = pair[0];
					nb::handle array_cap = pair[1];
					if (!PyCapsule_IsValid(schema_cap.ptr(), "arrow_schema") ||
					    !PyCapsule_IsValid(array_cap.ptr(), "arrow_array")) {
						throw InvalidInputException(
						    "Object's __arrow_c_array__() did not return valid Arrow PyCapsules");
					}
					auto *raw_schema =
					    static_cast<ArrowSchema *>(PyCapsule_GetPointer(schema_cap.ptr(), "arrow_schema"));
					auto *raw_array = static_cast<ArrowArray *>(PyCapsule_GetPointer(array_cap.ptr(), "arrow_array"));
					if (!raw_schema || !raw_schema->release || !raw_array || !raw_array->release) {
						throw InvalidInputException("Object's __arrow_c_array__() returned released Arrow structs");
					}
					ArrowSchema moved_schema = *raw_schema;
					raw_schema->release = nullptr;
					raw_schema->private_data = nullptr;
					ArrowArray moved_array = *raw_array;
					raw_array->release = nullptr;
					raw_array->private_data = nullptr;
					result = MakeSingleArrayStream(moved_schema, moved_array);
				} else {
					throw InvalidInputException(
					    "Registered object does not implement __arrow_c_stream__ or __arrow_c_array__");
				}
			} catch (nb::python_error &e) {
				py_err_msg = e.what();
			}
		}
		if (!py_err_msg.empty()) {
			throw InvalidInputException("Failed to export Arrow stream from Python object: %s", py_err_msg);
		}
		return result;
	}

private:
	shared_ptr<PyArrowSourceHolder> source;
	mutex state_lock;
	unique_ptr<ArrowArrayStreamWrapper> pending_stream;
};

//===--------------------------------------------------------------------===//
// Replacement Scan Hook
//===--------------------------------------------------------------------===//

struct GraftArrowReplacementScanData : public ReplacementScanData {
	explicit GraftArrowReplacementScanData(shared_ptr<ArrowRegistry> registry_p) : registry(std::move(registry_p)) {
	}

	shared_ptr<ArrowRegistry> registry;
};

unique_ptr<TableRef> GraftArrowReplacementScan(ClientContext &context, ReplacementScanInput &input,
                                               optional_ptr<ReplacementScanData> data) {
	if (!data || !input.catalog_name.empty() || !input.schema_name.empty()) {
		return nullptr;
	}
	auto &scan_data = data->Cast<GraftArrowReplacementScanData>();
	auto source = scan_data.registry->Lookup(&context, input.table_name);
	if (!source) {
		return nullptr;
	}
	auto factory = make_shared_ptr<PyArrowScanFactory>(std::move(source));
	auto table_ref = make_uniq<TableFunctionRef>();
	// Use arrow_scan_dumb so DuckDB evaluates WHERE filters and projections accurately in C++.
	table_ref->function =
	    make_uniq<FunctionExpression>(Identifier("arrow_scan_dumb"), vector<unique_ptr<ParsedExpression>>());
	table_ref->bind_info = std::move(factory);
	return table_ref;
}

} // namespace

void InstallArrowReplacementScan(DuckDB &db, shared_ptr<ArrowRegistry> registry) {
	auto &config = DBConfig::GetConfig(*db.instance);
	config.replacement_scans.push_back(
	    ReplacementScan(GraftArrowReplacementScan, make_uniq<GraftArrowReplacementScanData>(std::move(registry))));
}

} // namespace graft_py
