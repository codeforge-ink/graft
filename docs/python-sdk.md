# Graft Python SDK (`graftdb`)

`graftdb` embeds Graft's single-file Copy-on-Write (CoW) branching engine and upstream overlay stack directly inside Python with **zero-copy Apache Arrow PyCapsule** data exchange and **zero mandatory runtime dependencies**.

- **Zero-copy DataFrame interop**: Read straight into **Polars** (without installing PyArrow), **PyArrow**, or **Pandas**, and stream large result sets in bounded batches via `__arrow_c_stream__` and `.batches()`.
- **Zero-copy write-back**: Register Polars `DataFrame`/`LazyFrame`, PyArrow `Table`/`RecordBatch`, Pandas `DataFrame`, or any Arrow PyCapsule producer directly in SQL (`conn.register()`, `conn.insert()`, `conn.upsert()`), scoped per connection and repeatable across multiple queries.
- **Process-wide branch concurrency**: Multiple `Connection` handles on the same `.graft` file share one in-process engine without file-lock conflicts, release the Python GIL during C++ execution, and stay pinned to independent CoW branches.
- **Safe coexistence with upstream `duckdb`**: All internal DuckDB/Graft C++ symbols are hidden (`-fvisibility=hidden`, exporting only `PyInit__graft_core`), so `import duckdb` and `import graftdb` work side by side in the same Python process.

---

## Installation

`graftdb` has **no mandatory runtime dependencies** — `polars`, `pyarrow`, and `pandas` are optional lazy integrations.

```bash
# Core SDK (zero mandatory dependencies)
pip install ./tools/graft/python

# With optional integrations
pip install "./tools/graft/python[polars]"
pip install "./tools/graft/python[arrow]"
pip install "./tools/graft/python[pandas]"
pip install "./tools/graft/python[all]"
```

See [Building from Source](#building-from-source) for reusing an existing CMake build (`build/reldebug`) for fast local rebuilds.

---

## Quickstart

```python
import graftdb

with graftdb.connect("./demo.graft") as db:
    db.sql("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR, price DOUBLE);")
    db.sql("INSERT INTO items VALUES (1, 'book', 10.0), (2, 'pen', 5.0), (3, 'lamp', 50.0);")
    db.commit("seed items")

    # Open a sibling connection on an instant O(1) Copy-on-Write branch
    with db.branch("exp_pricing", create=True) as exp:
        exp.sql("UPDATE items SET price = $price WHERE id = $id;", {"price": 12.5, "id": 1})
        exp.sql("INSERT INTO items VALUES (?, ?, ?);", [4, "mug", 8.0])
        exp.commit("pricing test")

        # Main connection remains untouched on 'main'
        assert db.branch == "main"
        assert exp.branch == "exp_pricing"

    # Delta-only DIFF between branches
    print(db.diff("main", "exp_pricing", "items").fetchall())

    # Cross-branch time-travel JOIN in a single SQL query
    delta = db.sql("""
        SELECT e.id, m.price AS main_price, e.price AS exp_price
        FROM items e AT (BRANCH => 'exp_pricing')
        JOIN items m AT (BRANCH => 'main') USING (id)
        WHERE e.price <> m.price
    """).fetchall()
    print(delta)
```

---

## Zero-Copy Arrow Read & Write-Back

### Reading Results (Polars, PyArrow, Pandas, Streaming)

`Result` implements the Arrow PyCapsule Interface (`__arrow_c_stream__` and `__arrow_c_schema__`):

```python
import graftdb

with graftdb.connect() as db:
    # Polars DataFrame — zero-copy via Arrow PyCapsule, NO PyArrow required!
    pl_df = db.sql("SELECT i, i * 2 AS doubled FROM range(100000) t(i)").pl()

    # PyArrow Table — zero-copy
    pa_tbl = db.sql("SELECT i, 'row_' || i::VARCHAR AS label FROM range(10000) t(i)").arrow()

    # Pandas DataFrame (optional Arrow-backed dtypes)
    pd_df = db.sql("SELECT 1 AS a, 'ok' AS b").df()
    pd_arrow_df = db.sql("SELECT 1 AS a, 'ok' AS b").df(arrow_backend=True)

    # Stream 250,000 rows in bounded chunks without materializing the full result
    res = db.sql("SELECT i, i::DOUBLE * 0.5 AS val FROM range(250000) t(i)")
    total = 0
    for batch in res.batches(batch_size=32768):  # pyarrow.RecordBatch by default
        total += len(batch)

    # Or stream directly into Polars DataFrames (still without PyArrow!)
    res_pl = db.sql("SELECT i FROM range(250000) t(i)")
    for chunk_df in res_pl.pl_batches(batch_size=50000):
        assert len(chunk_df) <= 50000

    # Zero-dependency native Python row fetching
    rows = db.sql("SELECT 42 AS answer, 'ready' AS status").fetchall()
```

> **Note:** An Arrow stream (`__arrow_c_stream__`) is single-consumption. Calling `.pl()`, `.arrow()`, or `__arrow_c_stream__()` twice on the same `Result` raises `RuntimeError`.

### Registering & Writing Back DataFrames

`conn.register(name, obj)` exposes any Polars `DataFrame`/`LazyFrame`, PyArrow `Table`/`RecordBatch`, Pandas `DataFrame`, or Arrow PyCapsule object as a SQL table **scoped to that connection only**:

```python
import polars as pl
import graftdb

df = pl.DataFrame({"id": [1, 2, 3], "score": [0.85, 0.42, 0.91]})

with graftdb.connect("./scores.graft") as db:
    # Context-managed registration (automatically unregistered on exit)
    with db.register("incoming", df):
        # Repeatable zero-copy scans with full DuckDB filtering & projection
        count = db.sql("SELECT count(*) FROM incoming WHERE score > 0.5").fetchone()[0]
        total = db.sql("SELECT sum(score) FROM incoming").fetchone()[0]
        db.sql("CREATE TABLE scores AS SELECT * FROM incoming")

    # Standalone registration + explicit unregister
    db.register("extra", pl.DataFrame({"id": [4], "score": [0.77]}))
    db.sql("INSERT INTO scores SELECT * FROM extra")
    db.unregister("extra")

    # One-line write-back helpers
    db.insert("scores", pl.DataFrame({"id": [5], "score": [0.64]}))
    db.insert("scores_snapshot", df, replace=True)

    # Atomic DELETE + INSERT upsert (works on both native & mounted overlay tables)
    updates = pl.DataFrame({"id": [2, 6], "score": [0.99, 0.55]})
    db.upsert("scores", updates, keys=["id"])
```

Sibling connections maintain completely isolated registration tables — `conn_a.register("tmp", df_a)` and `conn_b.register("tmp", df_b)` never collide.

---

## Multi-Branch Parallelism

Opening multiple connections against the same persistent `.graft` file (via `db.branch(...)`, `db.clone(...)`, or repeated `graftdb.connect(same_path)`) shares a single in-process Graft engine coordinated by `GraftSessionRunner`:

- Concurrent read queries release the Python GIL and run in parallel under a shared reader lock, even when each worker is pinned to a **different branch**.
- Mutating statements and branch transitions synchronize automatically under an exclusive writer lock.

```python
from concurrent.futures import ThreadPoolExecutor
import graftdb

store = "./experiments.graft"
branches = ["main", "exp_a", "exp_b", "exp_c"]

def eval_branch(branch_name: str) -> tuple[str, float]:
    with graftdb.connect(store, branch=branch_name) as conn:
        avg_val = conn.sql("SELECT avg(score) FROM scores").fetchone()[0]
        return branch_name, float(avg_val)

with ThreadPoolExecutor(max_workers=4) as pool:
    metrics = list(pool.map(eval_branch, branches))
```

---

## Quant Research Example (Apache Iceberg + Polars)

Mount a live Apache Iceberg v2 market-data table with **zero rows copied**, compute a 20-day momentum factor in Polars, write results back onto an isolated research branch, and evaluate cross-branch Information Coefficient (IC) — with **zero writes** to the upstream Iceberg warehouse:

```python
import polars as pl
import graftdb

ICEBERG_URI = "iceberg://./market_warehouse?schema=equities"

with graftdb.connect("./quant_research.graft", mount=ICEBERG_URI) as db:
    # Declare composite logical key if the Iceberg table has no identifier-field-ids
    db.set_table_key("daily_bars", ["symbol", "dt"])
    db.commit("configure market keys")

    # 1. Zero-copy read from mounted Iceberg v2 table into Polars
    bars = db.sql("""
        SELECT symbol, dt, close, volume
        FROM daily_bars
        ORDER BY symbol, dt
    """).pl()

    # 2. Vectorized 20-day momentum factor & forward 5-day return in Polars
    factors = (
        bars.sort(["symbol", "dt"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(20).over("symbol") - 1.0).alias("mom_20"),
            (pl.col("close").shift(-5).over("symbol") / pl.col("close") - 1.0).alias("fwd_ret_5d"),
        )
        .drop_nulls(["mom_20", "fwd_ret_5d"])
        .select(["symbol", "dt", "mom_20", "fwd_ret_5d"])
    )

    # 3. Isolate experiment on a CoW branch (upstream Iceberg remains 100% untouched)
    with db.branch("exp/mom_20", create=True) as exp:
        exp.insert("factor_mom_20", factors, replace=True)

        # Also test a simulated corporate-action adjustment on the overlay table
        exp.sql("UPDATE daily_bars SET close = close * 0.5 WHERE symbol = 'AAPL' AND dt >= '2025-06-01';")
        exp.commit("add mom_20 factor and AAPL split simulation")

        # 4. Cross-branch IC evaluation & delta-only DIFF
        ic = exp.sql("""
            SELECT corr(mom_20, fwd_ret_5d) AS ic, count(*) AS n_obs
            FROM factor_mom_20
        """).fetchone()
        print(f"20D Momentum IC: {ic[0]:.4f} (n={ic[1]})")

        diff_df = exp.diff("main", "exp/mom_20", "daily_bars").pl()
        print(f"Overlay rows modified on exp/mom_20: {len(diff_df)}")
```

---

## Sandbox Guardrails & In-Process MCP Acceleration

### Python Sandbox Mode

Pass `sandbox=True` (alongside any initial `mount=...`) to enforce the same guardrails as `graft --sandbox`:

```python
import graftdb

with graftdb.connect(
    "./agent_sandbox.graft",
    mount="iceberg://./demo_iceberg?schema=retail",
    sandbox=True,
) as db:
    # Mounted reads and local branch DML/DDL/DIFF/MERGE are allowed
    with db.branch("agent_try_1", create=True) as b:
        b.sql("UPDATE products SET price = price * 0.9 WHERE id = 1;")
        b.commit("10% discount test")

    # External access, MOUNT, PUSH BRANCH, COPY ... TO, and EXPORT DATABASE are blocked!
    # db.push("agent_try_1")  -> raises graftdb.GraftError
```

Initial `mount` URIs are mounted and allowlisted **before** sandbox lockdown is applied, so already-mounted local Iceberg tables remain readable while arbitrary filesystem access is disabled.

### Standalone MCP Server vs. Embedded Python Agents

- For Claude Desktop, Cursor, Claude Code, or remote multi-agent MCP clients, use Graft's **built-in native MCP server** (`graft mcp --transport stdio|http`, zero Python dependencies; see [Wire Proxies, Security & MCP](wire-proxies-and-security.md)).
- When building custom Python AI agents or quant pipelines in-process, connect directly via `graftdb.connect(..., sandbox=True)` to combine sandboxed branching with zero-copy Polars/Arrow DataFrames.

---

## API Reference

### Top-Level Functions & Exceptions

| Symbol | Description |
| :--- | :--- |
| `graftdb.connect(path=":memory:", *, branch="main", create_branch=False, mount=None, mount_schema=None, sandbox=False)` | Open a `Connection` (persistent paths share an in-process instance pool). |
| `graftdb.GraftError` | Exception subclass of `RuntimeError` raised for SQL, branch, mount, and sandbox errors. |
| `graftdb.__version__` | Graft SDK version string. |

### `Connection`

| Method / Property | Description |
| :--- | :--- |
| `sql(query, params=None, *, batch_size=65536)` / `execute(...)` | Execute SQL (positional `?` sequence or named `$param` dict) and return `Result`. |
| `branch` | Current branch name (`str`), also callable as `with db.branch(name, create=False, from_branch=None) as b:`. |
| `current_branch`, `path`, `sandbox`, `is_closed` | Connection metadata properties. |
| `clone(branch=None, *, create_branch=False)` | Open a sibling `Connection` sharing the same in-process store instance. |
| `branches()`, `log(branch=None)` | `SHOW BRANCHES` and `SHOW BRANCH LOG`. |
| `create_branch(name, *, from_branch=None)`, `use_branch(name)`, `drop_branch(name)` | Create, switch, and drop CoW branches. |
| `commit(message="")`, `reset(branch_name, commit_id)`, `vacuum()` | Seal commits, rewind branches, and run GC. |
| `diff(from_ref, to_ref, table=None)` | Delta-only `DIFF` across branches or commit IDs. |
| `merge(source_branch, *, strategy="abort")`, `merge_conflicts()` | LCA 3-way merge (`abort`, `ours`, `theirs`) and conflict inspection. |
| `mount(uri, *, schema=None)`, `mounted_tables()`, `set_table_key(table, key_cols)`, `freeze(table)` | Upstream overlay mount, key declaration, and local materialization. |
| `export_patch(from_ref, to_ref, table=None)`, `push(branch_ref, *, to=None, table=None)` | Export OCC-guarded SQL patch or push atomically to upstream. |
| `register(name, obj)`, `unregister(name)` | Connection-scoped zero-copy Arrow/DataFrame registration (also a context manager). |
| `insert(table, df, *, replace=False)`, `upsert(table, df, *, keys)` | Zero-copy DataFrame write-back helpers. |
| `close()` / context manager | Close connection and release registered Arrow references. |

### `Result`

| Method / Property | Description |
| :--- | :--- |
| `__arrow_c_stream__(requested_schema=None)`, `__arrow_c_schema__()` | Arrow PyCapsule Interface. |
| `pl()`, `arrow()`, `df(*, arrow_backend=False)` | Materialize to Polars DataFrame, PyArrow Table, or Pandas DataFrame. |
| `batches(batch_size=65536, *, as_type="arrow")`, `arrow_batches(...)`, `pl_batches(...)` | Stream results in bounded chunks without materializing the entire table. |
| `fetchall()`, `fetchone()`, `fetchmany(size=1)`, `__iter__()` | Zero-dependency native Python row fetching. |
| `columns`, `column_types`, `row_count`, `rows_changed`, `is_row_producing`, `close()` | Result metadata and early buffer cleanup. |

---

## Building from Source

### Fast Local Build (Reusing `build/reldebug`)

If you already built Graft with CMake (`build/reldebug/src/libduckdb_static.a` compiled with `-fPIC`, which is the default), `scikit-build-core` automatically links against the prebuilt static libraries in seconds:

```bash
# 1. Build Graft core static libraries once (if not already built)
cmake --preset reldebug
cmake --build build/reldebug --target graft

# 2. Install graftdb into your active Python environment (reuses build/reldebug)
pip install --no-build-isolation "./tools/graft/python[dev]"

# Optional: point explicitly to a custom build directory
CMAKE_ARGS="-DGRAFT_BUILD_DIR=$(pwd)/build/reldebug" \
    pip install --no-build-isolation "./tools/graft/python[dev]"
```

### Standalone Wheel Build

To build a self-contained wheel (compiling DuckDB/Graft from scratch if no prebuilt static library is found, using Python 3.12+ `abi3` when available):

```bash
pip wheel --no-build-isolation ./tools/graft/python -w dist/
```

### Running the Python SDK Test Suite

```bash
pytest tools/graft/python/tests -v
python scripts/graft/test_mcp_and_cli.py
```
