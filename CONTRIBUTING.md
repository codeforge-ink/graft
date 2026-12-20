# Contributing to Graft

Thank you for contributing to **Graft** (`codeforge-ink/graft`)!

## Code of Conduct

This project and everyone participating in it is governed by our [Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code. Please report unacceptable behavior to the `codeforge-ink/graft` maintainers via [GitHub Security Advisories / Private Maintainer Report](https://github.com/codeforge-ink/graft/security/advisories/new).

## Reporting a Bug or Requesting a Feature

* **Search existing issues first** under [codeforge-ink/graft Issues](https://github.com/codeforge-ink/graft/issues) and [Discussions](https://github.com/codeforge-ink/graft/discussions).
* If you have found a bug, [open a new Bug Report](https://github.com/codeforge-ink/graft/issues/new/choose). Include your OS, `graft --version`, and a minimal reproducible example.
* For general questions or feature ideas, use [GitHub Discussions](https://github.com/codeforge-ink/graft/discussions).

## Pull Requests

* Fork `codeforge-ink/graft` and open a pull request against `main`—do not push directly to `main`.
* Keep pull requests focused and reasonably sized. Split large changes into clear, reviewable milestones.
* Add regression tests for bug fixes and new features (`test/sql/branch/*.test` or C++ API tests in `test/api/`).
* Run the formatter (`python scripts/format.py --check` / `make format-fix`) and verify all Graft test suites pass before submitting.
* Ensure PR descriptions clearly explain the problem, root cause, and verification steps.

## AI Policy

Use of AI coding assistants is governed by [`AI_POLICY.md`](AI_POLICY.md):

* Using AI tools as an aid for coding is welcome when **a human remains in the loop** who understands and takes full responsibility for every line submitted.
* **Autonomous agents are not allowed** to open pull requests or post AI-generated comments/reviews.
* Contributors must be able to explain their proposed changes and respond to maintainer questions in their own words.

## Building

Graft uses **CMake + Ninja** across Linux, macOS, and Windows (MSVC):

```bash
# Configure and build using cross-platform CMakePresets.json
cmake --preset reldebug
cmake --build build/reldebug --target graft unittest

# Or invoke CMake directly without presets
cmake -B build/reldebug -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DBUILD_UNITTESTS=ON -DBUILD_SHELL=ON
cmake --build build/reldebug --target graft unittest
```

Use `debug` preset (`cmake --preset debug`) for Debug builds. Avoid personal paths in `CMakePresets.json`; put local overrides in gitignored `CMakeUserPresets.json` if needed.

## Testing

### Graft SQL & C++ API Suites

```bash
# 1. Graft SQL branch tests
./build/reldebug/test/unittest "test/sql/branch/*"

# 2. All Graft C++ API suites
./build/reldebug/test/unittest "[pg_overlay],[pg_diff_merge_push],[graft_pg_server],[mysql_overlay],[mysql_diff_merge_push],[graft_mysql_server],[iceberg_overlay],[iceberg_diff_merge_push],[graft_perf],[graft_concurrency],[graft_tls]"

# 3. Core DuckDB regression smoke check (storage WAL, catalog, alter)
./build/reldebug/test/unittest "test/sql/storage/wal/*,test/sql/catalog/*,test/sql/alter/*"
```

### Python End-to-End Integration Suites

```bash
python scripts/graft/test_iceberg_integration.py
python scripts/graft/test_mysql_integration.py
python scripts/graft/test_mcp_and_cli.py
```

### Writing Tests

* Prefer sqllogictest files in `test/sql/branch/*.test` for SQL syntax, branching, DDL/DML, and error-path tests.
* Use Catch2 C++ tests in `test/api/` when testing wire servers, multi-connection concurrency, TLS, or mock upstream protocols.
* Do not add `PRAGMA enable_verification` to new `.test` files.

## Formatting & DuckDB Engineering Standards

* Use **tabs** for indentation and **spaces** for alignment; keep lines <= 120 columns.
* Run `make format-fix` (or `python3 scripts/format.py --check` with `clang-format==11.0.1`, `black>=24`, and `cmake-format`).
* New and modified vectorized code in `src/branch/**` must use the modern DuckDB Vector API (`Vector::Values<T>()` and `FlatVector::Writer<T>()`) rather than legacy `ToUnifiedFormat` / `Flatten`-for-read / `SetValue` loops.
* Avoid `std::stoi`/`stoll`/`stoul`/`stof`/`stod` in `src/branch/**`; use `SafeParse*` helpers that throw `InvalidInputException`.
* See [`AGENTS.md`](AGENTS.md) for full DuckDB C++ guidelines (smart pointers, `idx_t`, `[u]int*_t`, early returns, short comments).
