"""Zero-copy Arrow read-out, write-back, type coverage, repeatable scans, pushdown accuracy, and isolation tests."""

from __future__ import annotations

import datetime
import decimal
from pathlib import Path
from typing import Any, Tuple

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

import graftdb


def test_arrow_read_out_interfaces_and_large_streaming() -> None:
    with graftdb.connect(":memory:") as db:
        # __arrow_c_schema__ and __arrow_c_stream__ directly via PyArrow
        res_schema = db.sql("SELECT 1::BIGINT AS a, 'hello'::VARCHAR AS b;")
        schema = pa.schema(res_schema)
        assert schema.names == ["a", "b"]
        assert pa.types.is_int64(schema.field("a").type)
        assert pa.types.is_string(schema.field("b").type) or pa.types.is_large_string(schema.field("b").type)

        reader = pa.RecordBatchReader.from_stream(res_schema)
        tbl = reader.read_all()
        assert tbl.to_pydict() == {"a": [1], "b": ["hello"]}

        # .pl(), .arrow(), .df(), .df(arrow_backend=True), .fetchall(), .fetchone(), .fetchmany()
        q = "SELECT i::BIGINT AS id, (i * 1.5)::DOUBLE AS score, 's_' || i::VARCHAR AS label FROM range(10) t(i);"
        df_pl = db.sql(q).pl()
        assert isinstance(df_pl, pl.DataFrame)
        assert df_pl.shape == (10, 3)
        assert df_pl["id"].to_list() == list(range(10))

        tbl_pa = db.sql(q).arrow()
        assert isinstance(tbl_pa, pa.Table)
        assert tbl_pa.num_rows == 10
        assert tbl_pa.column("label").to_pylist() == [f"s_{i}" for i in range(10)]

        df_pd = db.sql(q).df()
        assert isinstance(df_pd, pd.DataFrame)
        assert len(df_pd) == 10
        assert list(df_pd["id"]) == list(range(10))

        df_pd_arrow = db.sql(q).df(arrow_backend=True)
        assert isinstance(df_pd_arrow, pd.DataFrame)
        assert isinstance(df_pd_arrow["id"].dtype, pd.ArrowDtype)

        res_fetch = db.sql(q)
        assert res_fetch.columns == ["id", "score", "label"]
        assert res_fetch.row_count == 10
        assert res_fetch.is_row_producing is True
        assert res_fetch.fetchone() == (0, 0.0, "s_0")
        assert res_fetch.fetchmany(2) == [(1, 1.5, "s_1"), (2, 3.0, "s_2")]
        rest = res_fetch.fetchall()
        # fetchall returns remaining or full — check consistent non-empty result
        assert len(rest) in (7, 10)

        # Streaming .batches() over 220,000 rows in both Arrow and Polars modes
        n_rows = 220_000
        stream_sql = (
            f"SELECT i::BIGINT AS id, (i * 2)::BIGINT AS doubled, 'item_' || (i % 100)::VARCHAR AS tag "
            f"FROM range({n_rows}) t(i);"
        )
        expected_sum = n_rows * (n_rows - 1) // 2

        arrow_batches = list(db.sql(stream_sql).batches(batch_size=32768, as_type="arrow"))
        assert len(arrow_batches) >= 4
        assert all(isinstance(b, pa.RecordBatch) for b in arrow_batches)
        assert sum(b.num_rows for b in arrow_batches) == n_rows
        assert sum(b.column("id").to_pylist()[0] for b in arrow_batches) >= 0
        total_id_arrow = sum(pa.compute.sum(b.column("id")).as_py() for b in arrow_batches)
        assert total_id_arrow == expected_sum

        pl_batches = list(db.sql(stream_sql).batches(batch_size=50000, as_type="polars"))
        assert len(pl_batches) >= 4
        assert all(isinstance(b, pl.DataFrame) for b in pl_batches)
        assert sum(b.height for b in pl_batches) == n_rows
        assert sum(int(b["id"].sum()) for b in pl_batches) == expected_sum

        # Non-2048-multiple batch_size stresses mid-DataChunk slicing offset correctness
        sliced_batches = list(db.sql("SELECT i::BIGINT AS id FROM range(5500) t(i);").batches(batch_size=1000))
        assert [b.num_rows for b in sliced_batches] == [1000, 1000, 1000, 1000, 1000, 500]
        flattened_ids = [v for b in sliced_batches for v in b.column("id").to_pylist()]
        assert flattened_ids == list(range(5500))


def test_edge_types_round_trip_arrow_and_polars() -> None:
    with graftdb.connect(":memory:") as db:
        # Empty table preserves typed schema
        db.sql("CREATE TABLE empty_tbl (a INT, b VARCHAR, c DOUBLE);")
        empty_pl = db.sql("SELECT * FROM empty_tbl;").pl()
        assert empty_pl.shape == (0, 3)
        assert empty_pl.columns == ["a", "b", "c"]
        empty_pa = db.sql("SELECT * FROM empty_tbl;").arrow()
        assert empty_pa.num_rows == 0
        assert empty_pa.column_names == ["a", "b", "c"]

        # Rich scalar + NULL + nested types
        long_str = "L" * 4096 + "_tail_utf8_🚀"
        db.sql("""
            CREATE TABLE rich_types (
                ti TINYINT,
                si SMALLINT,
                ii INTEGER,
                bi BIGINT,
                uti UTINYINT,
                usi USMALLINT,
                uii UINTEGER,
                ubi UBIGINT,
                fl FLOAT,
                db DOUBLE,
                bl BOOLEAN,
                dec DECIMAL(18, 4),
                dt DATE,
                ts TIMESTAMP,
                s VARCHAR,
                all_null INT,
                lst INT[],
                st STRUCT(k INT, v VARCHAR)
            );
            """)
        db.sql(f"""
            INSERT INTO rich_types VALUES
                (-128, -32768, -2147483648, -9000000000000,
                 255, 65535, 4294967295, 18000000000000000000,
                 1.25, 3.141592653589793, true, 123456.7891,
                 DATE '2026-06-15', TIMESTAMP '2026-06-15 10:20:30.500000',
                 'short', NULL, [1, 2, 3], {{'k': 10, 'v': 'alpha'}}),
                (127, 32767, 2147483647, 9000000000000,
                 0, 0, 0, 0,
                 -0.5, -2.718281828, false, -0.0001,
                 DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59',
                 '{long_str}', NULL, [NULL, 42], {{'k': NULL, 'v': 'beta'}}),
                (NULL, NULL, NULL, NULL,
                 NULL, NULL, NULL, NULL,
                 NULL, NULL, NULL, NULL,
                 NULL, NULL, '', NULL, NULL, NULL);
            """)

        # Verify via Polars
        df_pl = db.sql("SELECT * FROM rich_types;").pl()
        assert df_pl.shape == (3, 18)
        assert df_pl["ti"].to_list() == [-128, 127, None]
        assert df_pl["si"].to_list() == [-32768, 32767, None]
        assert df_pl["ii"].to_list() == [-2147483648, 2147483647, None]
        assert df_pl["bi"].to_list() == [-9000000000000, 9000000000000, None]
        assert df_pl["uti"].to_list() == [255, 0, None]
        assert df_pl["usi"].to_list() == [65535, 0, None]
        assert df_pl["uii"].to_list() == [4294967295, 0, None]
        assert df_pl["ubi"].to_list() == [18000000000000000000, 0, None]
        assert df_pl["bl"].to_list() == [True, False, None]
        assert df_pl["dec"].to_list() == [decimal.Decimal("123456.7891"), decimal.Decimal("-0.0001"), None]
        assert df_pl["dt"].to_list() == [datetime.date(2026, 6, 15), datetime.date(1999, 12, 31), None]
        assert df_pl["s"].to_list() == ["short", long_str, ""]
        assert df_pl["all_null"].to_list() == [None, None, None]
        assert df_pl["lst"].to_list() == [[1, 2, 3], [None, 42], None]
        assert df_pl["st"].to_list() == [{"k": 10, "v": "alpha"}, {"k": None, "v": "beta"}, None]

        # Verify via PyArrow
        tbl_pa = db.sql("SELECT * FROM rich_types;").arrow()
        assert tbl_pa.num_rows == 3
        assert tbl_pa.column("s").to_pylist() == ["short", long_str, ""]
        assert tbl_pa.column("lst").to_pylist() == [[1, 2, 3], [None, 42], None]
        assert tbl_pa.column("st").to_pylist() == [{"k": 10, "v": "alpha"}, {"k": None, "v": "beta"}, None]


def test_register_all_dataframe_types_and_context_manager() -> None:
    pl_df = pl.DataFrame({"id": [1, 2, 3], "val": [10.0, 20.0, 30.0], "name": ["a", "b", "c"]})
    pl_lf = pl_df.lazy().filter(pl.col("id") >= 2).select(["id", "val"])
    pa_tbl = pa.table({"id": [10, 20], "val": [1.5, 2.5]})
    pa_batch = pa.record_batch([pa.array([100, 200]), pa.array(["x", "y"])], names=["id", "tag"])
    pa_reader = pa.RecordBatchReader.from_batches(pa_batch.schema, [pa_batch])
    pd_df = pd.DataFrame({"id": [7, 8, 9], "score": [1.0, None, 3.0], "label": ["p", "q", None]})

    class SingleArrayOnly:
        """Exposes ONLY __arrow_c_array__ (no __arrow_c_stream__) to exercise the C++ fallback wrapper."""

        def __init__(self, batch: pa.RecordBatch) -> None:
            self._batch = batch

        def __arrow_c_array__(self, requested_schema: Any = None) -> Tuple[Any, Any]:
            return self._batch.__arrow_c_array__(requested_schema)

    with graftdb.connect(":memory:") as db:
        # Polars DataFrame with context manager
        with db.register("pl_df", pl_df):
            assert db.sql("SELECT sum(val), count(*) FROM pl_df;").fetchone() == (60.0, 3)
            # Case-insensitive lookup
            assert db.sql("SELECT count(*) FROM PL_DF;").fetchone() == (3,)
        with pytest.raises(graftdb.GraftError):
            db.sql("SELECT * FROM pl_df;")

        # Polars LazyFrame
        with db.register("pl_lf", pl_lf):
            assert db.sql("SELECT id, val FROM pl_lf ORDER BY id;").fetchall() == [(2, 20.0), (3, 30.0)]

        # PyArrow Table
        with db.register("pa_tbl", pa_tbl):
            assert db.sql("SELECT sum(id), sum(val) FROM pa_tbl;").fetchone() == (30, 4.0)

        # PyArrow RecordBatch
        with db.register("pa_batch", pa_batch):
            assert db.sql("SELECT id, tag FROM pa_batch ORDER BY id;").fetchall() == [(100, "x"), (200, "y")]

        # Single-use PyArrow RecordBatchReader
        with db.register("pa_reader", pa_reader):
            assert db.sql("SELECT id, tag FROM pa_reader ORDER BY id;").fetchall() == [(100, "x"), (200, "y")]

        # Pandas DataFrame (with NULLs)
        with db.register("pd_df", pd_df):
            rows = db.sql("SELECT id, score, label FROM pd_df ORDER BY id;").fetchall()
            assert rows[0] == (7, 1.0, "p")
            assert rows[1][0] == 8 and rows[1][1] is None and rows[1][2] == "q"
            assert rows[2] == (9, 3.0, None)

        # __arrow_c_array__-only object
        with db.register("arr_only", SingleArrayOnly(pa_batch)):
            assert db.sql("SELECT id, tag FROM arr_only ORDER BY id;").fetchall() == [(100, "x"), (200, "y")]

        # Standalone register + idempotent unregister
        db.register("standalone", pl_df)
        assert db.sql("SELECT count(*) FROM standalone;").fetchone() == (3,)
        db.unregister("standalone")
        db.unregister("standalone")  # idempotent
        with pytest.raises(graftdb.GraftError):
            db.sql("SELECT * FROM standalone;")

        # Context manager cleans up even on exception
        with pytest.raises(ValueError, match="boom"):
            with db.register("err_cleanup", pl_df):
                assert db.sql("SELECT count(*) FROM err_cleanup;").fetchone() == (3,)
                raise ValueError("boom")
        with pytest.raises(graftdb.GraftError):
            db.sql("SELECT * FROM err_cleanup;")


def test_repeatable_scan_without_reregistering() -> None:
    pl_df = pl.DataFrame({"id": [1, 2, 3, 4, 5], "val": [10, 20, 30, 40, 50]})
    pa_tbl = pa.table({"id": [1, 2, 3], "val": [100, 200, 300]})

    with graftdb.connect(":memory:") as db:
        db.sql("CREATE TABLE target_pl (id BIGINT, val BIGINT);")
        db.sql("CREATE TABLE target_pa (id BIGINT, val BIGINT);")

        with db.register("df", pl_df):
            # 1st scan: count
            assert db.sql("SELECT count(*) FROM df;").fetchone() == (5,)
            # 2nd scan: sum
            assert db.sql("SELECT sum(val) FROM df;").fetchone() == (150,)
            # 3rd scan: INSERT INTO
            db.sql("INSERT INTO target_pl SELECT * FROM df;")
            # 4th scan: self-join scans the same registered source twice in a single query!
            assert db.sql("SELECT count(*) FROM df a JOIN df b ON a.id = b.id;").fetchone() == (5,)

        assert db.sql("SELECT count(*), sum(val) FROM target_pl;").fetchone() == (5, 150)

        with db.register("pa_df", pa_tbl):
            assert db.sql("SELECT count(*) FROM pa_df;").fetchone() == (3,)
            assert db.sql("SELECT sum(val) FROM pa_df;").fetchone() == (600,)
            db.sql("INSERT INTO target_pa SELECT * FROM pa_df;")
            assert db.sql("SELECT sum(a.val + b.val) FROM pa_df a JOIN pa_df b ON a.id = b.id;").fetchone() == (1200,)

        assert db.sql("SELECT count(*), sum(val) FROM target_pa;").fetchone() == (3, 600)


def test_filter_and_projection_pushdown_accuracy() -> None:
    """Catch any broken arrow_scan filter/projection pushdown by verifying exact WHERE + column subset results."""
    n = 10_000
    col_a = list(range(n))
    col_b = [None if i % 7 == 0 else i * 10 for i in range(n)]
    col_c = [f"v_{i}" for i in range(n)]
    tag = ["even" if i % 2 == 0 else "odd" for i in range(n)]

    sources = [
        ("polars", pl.DataFrame({"col_a": col_a, "col_b": col_b, "col_c": col_c, "tag": tag})),
        ("pyarrow_table", pa.table({"col_a": col_a, "col_b": col_b, "col_c": col_c, "tag": tag})),
        (
            "pyarrow_batch",
            pa.record_batch(
                [pa.array(col_a), pa.array(col_b), pa.array(col_c), pa.array(tag)],
                names=["col_a", "col_b", "col_c", "tag"],
            ),
        ),
        ("pandas", pd.DataFrame({"col_a": col_a, "col_b": col_b, "col_c": col_c, "tag": tag})),
    ]

    expected_gt_50 = [col_b[i] for i in range(51, n)]
    expected_between = [(col_c[i], col_a[i]) for i in range(100, 201) if i % 2 == 0 and col_b[i] is not None]

    with graftdb.connect(":memory:") as db:
        for label, src in sources:
            with db.register("df", src):
                # Classic filter + single-column projection (filter column NOT in SELECT!)
                got_gt_50 = [r[0] for r in db.sql("SELECT col_b FROM df WHERE col_a > 50;").fetchall()]
                assert got_gt_50 == expected_gt_50, f"Filter pushdown mismatch for {label}"

                # Compound predicate + reordered projection + IS NOT NULL
                got_between = db.sql(
                    "SELECT col_c, col_a FROM df "
                    "WHERE col_a BETWEEN 100 AND 200 AND tag = 'even' AND col_b IS NOT NULL "
                    "ORDER BY col_a;"
                ).fetchall()
                assert got_between == expected_between, f"Compound filter mismatch for {label}"

                # Empty filter result
                assert db.sql("SELECT col_b FROM df WHERE col_a < 0;").fetchall() == []


def test_per_connection_registration_isolation(tmp_path: Path) -> None:
    store = tmp_path / "reg_iso.graft"
    df_a = pl.DataFrame({"id": [1, 2], "src": ["from_a", "from_a"]})
    df_b = pl.DataFrame({"id": [10, 20, 30], "src": ["from_b", "from_b", "from_b"]})

    with graftdb.connect(str(store)) as conn_a, graftdb.connect(str(store)) as conn_b:
        conn_a.register("tmp", df_a)
        conn_b.register("tmp", df_b)

        assert conn_a.sql("SELECT id, src FROM tmp ORDER BY id;").fetchall() == [(1, "from_a"), (2, "from_a")]
        assert conn_b.sql("SELECT id, src FROM tmp ORDER BY id;").fetchall() == [
            (10, "from_b"),
            (20, "from_b"),
            (30, "from_b"),
        ]

        # Unregistering on conn_a must not affect conn_b
        conn_a.unregister("tmp")
        with pytest.raises(graftdb.GraftError):
            conn_a.sql("SELECT * FROM tmp;")
        assert conn_b.sql("SELECT count(*) FROM tmp;").fetchone() == (3,)

        # Closing conn_b cleans up cleanly; re-registering on conn_a still works
        conn_b.close()
        conn_a.register("tmp", df_a)
        assert conn_a.sql("SELECT count(*) FROM tmp;").fetchone() == (2,)


def test_insert_and_upsert_helpers(tmp_path: Path) -> None:
    store = tmp_path / "helpers.graft"
    initial = pl.DataFrame({"sym": ["AAPL", "MSFT"], "dt": ["2026-01-01", "2026-01-01"], "px": [180.0, 410.0]})
    extra = pl.DataFrame({"sym": ["NVDA"], "dt": ["2026-01-01"], "px": [130.0]})
    patch = pl.DataFrame(
        {
            "sym": ["AAPL", "GOOG"],
            "dt": ["2026-01-01", "2026-01-01"],
            "px": [185.5, 175.0],
        }
    )

    with graftdb.connect(str(store)) as db:
        # insert(..., replace=True) creates table
        db.insert("quotes", initial, replace=True)
        assert db.sql("SELECT sym, px FROM quotes ORDER BY sym;").fetchall() == [
            ("AAPL", 180.0),
            ("MSFT", 410.0),
        ]

        # insert(..., replace=False) appends
        db.insert("quotes", extra)
        assert db.sql("SELECT count(*) FROM quotes;").fetchone() == (3,)

        # upsert with composite key updates AAPL and inserts GOOG without duplicating
        db.upsert("quotes", patch, keys=["sym", "dt"])
        assert db.sql("SELECT sym, dt, px FROM quotes ORDER BY sym;").fetchall() == [
            ("AAPL", "2026-01-01", 185.5),
            ("GOOG", "2026-01-01", 175.0),
            ("MSFT", "2026-01-01", 410.0),
            ("NVDA", "2026-01-01", 130.0),
        ]

        # Also test upsert with single-use RecordBatchReader
        reader_patch = pa.RecordBatchReader.from_batches(
            pa.schema([("sym", pa.string()), ("dt", pa.string()), ("px", pa.float64())]),
            [
                pa.record_batch(
                    [pa.array(["MSFT"]), pa.array(["2026-01-01"]), pa.array([420.0])],
                    names=["sym", "dt", "px"],
                )
            ],
        )
        db.upsert("quotes", reader_patch, keys="sym, dt")
        assert db.sql("SELECT px FROM quotes WHERE sym = 'MSFT';").fetchone() == (420.0,)
