//===----------------------------------------------------------------------===//
//                         DuckDB
//
// src/branch/iceberg/iceberg_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/branch/iceberg/iceberg_client.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {
namespace detail {

bool IsAsciiAlpha(char c);
bool IsHexChar(char c);
uint8_t HexVal(char c);

string IcebergUrlDecode(const string &in);
string UrlEncodeComponent(const string &in);
string EncodeRestNamespace(const string &ns);

string SqlEscapeString(const string &s);
string SqlQuoteIdent(const string &ident);

string NormalizeSlashes(string path);
string StripTrailingSlashes(string path);
bool IsRemoteIcebergUri(const string &path);

int64_t CurrentEpochMillis();
int64_t GeneratePositiveSnapshotId();
string GenerateUuidString();

FileSystem &GetIcebergFs(optional_ptr<ClientContext> context, unique_ptr<FileSystem> &fallback_local);
void WriteLocalTextFileAtomic(const string &path, const string &content, optional_ptr<ClientContext> context = nullptr);
string ReadLocalTextFile(const string &path, optional_ptr<ClientContext> context = nullptr);

} // namespace detail
} // namespace duckdb
