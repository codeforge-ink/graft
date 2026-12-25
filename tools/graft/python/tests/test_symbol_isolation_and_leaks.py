"""Symbol visibility audit, dual-import isolation with upstream duckdb, and refcount/RSS leak checks."""

from __future__ import annotations

import gc
import os
from pathlib import Path
import shutil
import subprocess
import sys

import polars as pl
import pyarrow as pa
import pytest

import graftdb

_DUAL_IMPORT_SCRIPT = r"""
import sys
order = sys.argv[1]
if order == "duckdb_first":
    import duckdb
    import graftdb
else:
    import graftdb
    import duckdb

import polars as pl

d_con = duckdb.connect(":memory:")
g_con = graftdb.connect(":memory:")

# Run SQL + built-in extensions (JSON) + Arrow interop simultaneously on BOTH engines
d_con.execute("CREATE TABLE d_tbl AS SELECT i, i * 3 AS v FROM range(1000) t(i);")
g_con.sql("CREATE TABLE g_tbl AS SELECT i, i * 5 AS v FROM range(1000) t(i);")

assert d_con.execute("SELECT sum(v) FROM d_tbl").fetchall() == [(1498500,)]
assert g_con.sql("SELECT sum(v) FROM g_tbl").fetchone() == (2497500,)

# Verify JSON extension works on both without symbol collision
assert d_con.execute("SELECT json_extract_string('{\"k\":\"duck\"}', '$.k')").fetchall() == [("duck",)]
assert g_con.sql("SELECT json_extract_string('{\"k\":\"graft\"}', '$.k')").fetchone() == ("graft",)

# Cross-engine Arrow zero-copy handoff: graftdb -> Polars -> duckdb -> Polars -> graftdb
g_df = g_con.sql("SELECT i, v FROM g_tbl WHERE i < 10 ORDER BY i").pl()
d_df = d_con.sql("SELECT i, v * 2 AS v2 FROM g_df ORDER BY i").pl()
with g_con.register("from_duck", d_df):
    total = g_con.sql("SELECT sum(v2) FROM from_duck").fetchone()[0]
assert total == sum(i * 5 * 2 for i in range(10))

g_con.close()
d_con.close()
print("OK:" + order)
"""


@pytest.mark.parametrize("order", ["duckdb_first", "graftdb_first"])
def test_dual_import_with_upstream_duckdb(order: str) -> None:
    """Import BOTH upstream duckdb and graftdb in both orders in fresh subprocesses and run queries on both."""
    proc = subprocess.run(
        [sys.executable, "-c", _DUAL_IMPORT_SCRIPT, order],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, (
        f"Dual import ({order}) failed with rc={proc.returncode}\n" f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
    assert f"OK:{order}" in proc.stdout


def test_zero_mandatory_runtime_dependencies() -> None:
    """Verify graftdb imports and runs SQL/branching with polars, pyarrow, and pandas completely absent."""
    script = r"""
import sys
for blocked in ("polars", "pyarrow", "pandas", "numpy"):
    sys.modules[blocked] = None

import graftdb

with graftdb.connect(":memory:") as db:
    db.sql("CREATE TABLE t (id INT, name VARCHAR);")
    db.sql("INSERT INTO t VALUES (?, ?);", [1, "zero-deps"])
    assert db.sql("SELECT id, name FROM t;").fetchall() == [(1, "zero-deps")]
    res = db.sql("SELECT id FROM t;")
    try:
        res.pl()
        raise AssertionError("Expected ImportError for .pl() without polars")
    except ImportError as exc:
        assert "polars" in str(exc).lower()
    try:
        res.arrow()
        raise AssertionError("Expected ImportError for .arrow() without pyarrow")
    except ImportError as exc:
        assert "pyarrow" in str(exc).lower()
    try:
        res.df()
        raise AssertionError("Expected ImportError for .df() without pandas")
    except ImportError as exc:
        assert "pandas" in str(exc).lower()

print("OK:ZERO_DEPS")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, f"Zero-deps check failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "OK:ZERO_DEPS" in proc.stdout


def test_dynamic_symbol_visibility_only_pyinit_exported() -> None:
    """Verify _graft_core*.so exports ONLY PyInit__graft_core (zero leaked duckdb/nanobind/jemalloc/OpenSSL symbols)."""
    so_path = Path(graftdb._graft_core.__file__)
    assert so_path.exists(), f"Extension binary not found: {so_path}"

    nm_bin = shutil.which("nm")
    readelf_bin = shutil.which("readelf")
    assert nm_bin or readelf_bin, "Neither nm nor readelf is installed on PATH"

    # Standard ELF runtime/linker boilerplate symbols that GNU ld may emit
    allowed_linker_symbols = {"_edata", "_end", "__bss_start", "_init", "_fini", "__end__"}

    if nm_bin:
        nm_proc = subprocess.run(
            [nm_bin, "-D", "--defined-only", str(so_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        exported_nm = []
        for line in nm_proc.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 3:
                sym_type, sym_name = parts[1], parts[2]
                # Strip version suffix if any (e.g. sym@@VERS)
                base_name = sym_name.split("@")[0]
                if base_name in allowed_linker_symbols:
                    continue
                # Only global/weak defined symbols (uppercase type letters in nm)
                if sym_type.isupper():
                    exported_nm.append((sym_type, base_name))

        names_nm = [name for _, name in exported_nm]
        assert "PyInit__graft_core" in names_nm, f"PyInit__graft_core missing from dynamic exports: {exported_nm}"
        unexpected_nm = [entry for entry in exported_nm if entry[1] != "PyInit__graft_core"]
        assert not unexpected_nm, f"Leaked dynamic symbols in {so_path.name} (nm -D): {unexpected_nm[:30]}"

    if readelf_bin:
        re_proc = subprocess.run(
            [readelf_bin, "--dyn-syms", "-W", str(so_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        exported_re = []
        for line in re_proc.stdout.splitlines():
            parts = line.split()
            # Columns: Num: Value Size Type Bind Vis Ndx Name
            if len(parts) >= 8 and parts[0].endswith(":"):
                bind, vis, ndx, sym_name = parts[4], parts[5], parts[6], parts[7]
                base_name = sym_name.split("@")[0]
                if ndx == "UND" or not base_name:
                    continue
                if base_name in allowed_linker_symbols:
                    continue
                if bind in ("GLOBAL", "WEAK") and vis == "DEFAULT":
                    exported_re.append((bind, base_name))

        names_re = [name for _, name in exported_re]
        assert "PyInit__graft_core" in names_re, f"PyInit__graft_core missing from readelf --dyn-syms: {exported_re}"
        unexpected_re = [entry for entry in exported_re if entry[1] != "PyInit__graft_core"]
        assert not unexpected_re, f"Leaked dynamic symbols in {so_path.name} (readelf): {unexpected_re[:30]}"


def _current_rss_bytes() -> int:
    """Read resident set size (RSS) from /proc/self/statm on Linux."""
    statm = Path("/proc/self/statm")
    if statm.exists():
        pages = int(statm.read_text(encoding="utf-8").split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    return 0


def test_refcount_and_rss_no_leaks_over_200_iterations() -> None:
    """Run 200 register -> sql -> __arrow_c_stream__ / drop -> unregister cycles and check refcounts & RSS."""
    n = 10_000
    persistent_df = pl.DataFrame(
        {
            "id": list(range(n)),
            "val": [float(i) * 0.5 for i in range(n)],
            "txt": [f"payload_{i % 50}" for i in range(n)],
        }
    )

    with graftdb.connect(":memory:") as db:
        # 1. Exact Python refcount check on persistent_df across register/scan/unregister
        gc.collect()
        baseline_rc = sys.getrefcount(persistent_df)

        for i in range(25):
            db.register("p_df", persistent_df)
            res = db.sql("SELECT id, val, txt FROM p_df WHERE id < 2000;")
            if i % 2 == 0:
                _ = pa.RecordBatchReader.from_stream(res).read_all()
            else:
                # Deliberately create the stream PyCapsule and drop it WITHOUT consuming!
                cap = res.__arrow_c_stream__()
                del cap
            del res
            db.unregister("p_df")

        gc.collect()
        after_rc = sys.getrefcount(persistent_df)
        assert after_rc == baseline_rc, f"Python refcount leak on registered DataFrame: {baseline_rc} -> {after_rc}"

        # 2. 200-iteration RSS stability check (warmup 25 iters, measure over 200 iters)
        def run_cycle(idx: int) -> None:
            df_iter = pl.DataFrame(
                {
                    "id": list(range(n)),
                    "val": [float(idx + j) for j in range(n)],
                    "txt": [f"iter_{idx}_{j % 32}" for j in range(n)],
                }
            )
            with db.register("loop_df", df_iter):
                res = db.sql("SELECT id, val, txt FROM loop_df WHERE id % 2 = 0;")
                if idx % 4 == 0:
                    # Drop unconsumed stream capsule to test capsule destructor cleanup
                    cap = res.__arrow_c_stream__()
                    del cap
                elif idx % 4 == 1:
                    out = res.pl()
                    assert out.height == n // 2
                    del out
                elif idx % 4 == 2:
                    out_pa = res.arrow()
                    assert out_pa.num_rows == n // 2
                    del out_pa
                else:
                    # Consume via RecordBatchReader
                    tbl = pa.RecordBatchReader.from_stream(res).read_all()
                    assert tbl.num_rows == n // 2
                    del tbl
                del res
            del df_iter

        for w in range(25):
            run_cycle(w)
        gc.collect()
        rss_before = _current_rss_bytes()

        for it in range(200):
            run_cycle(it + 25)
        gc.collect()
        rss_after = _current_rss_bytes()

        if rss_before > 0 and rss_after > 0:
            delta_mb = (rss_after - rss_before) / (1024 * 1024)
            # 200 iterations x ~10k rows (~50+ MB total churn); bounded RSS growth proves no native Arrow buffer leak
            assert delta_mb < 48.0, (
                f"Potential memory leak detected over 200 iterations: "
                f"RSS grew by {delta_mb:.1f} MiB ({rss_before / 1e6:.1f} -> {rss_after / 1e6:.1f} MB)"
            )
