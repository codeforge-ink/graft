//===----------------------------------------------------------------------===//
//                         DuckDB / PGBranch
//
// duckdb/branch/branch_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

class BuiltinFunctions;

struct BranchFunctions {
	static void RegisterFunctions(BuiltinFunctions &set);
};

} // namespace duckdb
