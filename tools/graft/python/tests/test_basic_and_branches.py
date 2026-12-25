"""Core graftdb tests: connect, CoW branches, DIFF/MERGE, time travel, sandbox, params, and errors."""

from __future__ import annotations

import datetime
import decimal
from pathlib import Path

import pytest

import graftdb
from conftest import init_empty_iceberg_v2_table, seed_iceberg_table_via_graftdb


def test_memory_connections_are_isolated() -> None:
    with graftdb.connect(":memory:") as c1, graftdb.connect(":memory:") as c2:
        assert c1.path == ":memory:"
        assert c1.branch == "main"
        assert c1.current_branch == "main"
        assert not c1.is_closed
        assert not c1.sandbox

        c1.sql("CREATE TABLE t (id INT, v VARCHAR);")
        c1.sql("INSERT INTO t VALUES (1, 'one'), (2, 'two');")
        assert c1.sql("SELECT id, v FROM t ORDER BY id").fetchall() == [(1, "one"), (2, "two")]

        with pytest.raises(graftdb.GraftError):
            c2.sql("SELECT * FROM t")

    assert c1.is_closed
    assert c2.is_closed


def test_branch_lifecycle_time_travel_and_persistence(tmp_path: Path) -> None:
    store = tmp_path / "lifecycle.graft"

    with graftdb.connect(str(store)) as db:
        db.sql("CREATE TABLE orders (id INT PRIMARY KEY, item VARCHAR, price DOUBLE);")
        db.sql("INSERT INTO orders VALUES (1, 'book', 100.0), (2, 'pen', 10.0), (3, 'lamp', 50.0);")
        commit_res = db.commit("seed orders")
        assert commit_res.row_count >= 1
        main_commit_id = [r for r in db.branches().fetchall() if r[0] == "main"][0][1]

        # Create branch with slash and hyphen via Python helper
        db.create_branch("exp/discount-v1")
        db.use_branch("exp/discount-v1")
        assert db.branch == "exp/discount-v1"

        upd = db.sql("UPDATE orders SET price = 80.0 WHERE id = 1;")
        assert upd.rows_changed == 1
        assert not upd.is_row_producing

        db.sql("DELETE FROM orders WHERE id = 2;")
        db.sql("INSERT INTO orders VALUES (4, 'desk', 300.0);")
        db.sql("ALTER TABLE orders ADD COLUMN tag VARCHAR DEFAULT 'sale';")
        db.commit("discount and schema change")

        # Active branch sees changes
        exp_rows = db.sql("SELECT id, item, price, tag FROM orders ORDER BY id;").fetchall()
        assert exp_rows == [
            (1, "book", 80.0, "sale"),
            (3, "lamp", 50.0, "sale"),
            (4, "desk", 300.0, "sale"),
        ]

        # Time-travel AT (BRANCH => ...) and AT (COMMIT => ...)
        main_via_branch = db.sql("SELECT id, item, price FROM orders AT (BRANCH => 'main') ORDER BY id;").fetchall()
        assert main_via_branch == [(1, "book", 100.0), (2, "pen", 10.0), (3, "lamp", 50.0)]

        main_via_commit = db.sql(
            f"SELECT id, item, price FROM orders AT (COMMIT => {main_commit_id}) ORDER BY id;"
        ).fetchall()
        assert main_via_commit == main_via_branch

        # Cross-branch JOIN
        cross = db.sql(
            "SELECT a.id, a.price AS main_price, b.price AS exp_price, b.price - a.price AS delta "
            "FROM orders a AT (BRANCH => 'main') "
            "JOIN orders b AT (BRANCH => 'exp/discount-v1') USING (id) "
            "WHERE a.price <> b.price ORDER BY a.id;"
        ).fetchall()
        assert cross == [(1, 100.0, 80.0, -20.0)]

        # Create child branch from explicit parent
        db.create_branch("exp/child", from_branch="exp/discount-v1")
        branch_names = {r[0] for r in db.branches().fetchall()}
        assert {"main", "exp/discount-v1", "exp/child"} <= branch_names

        # SHOW BRANCH LOG
        log_res = db.log("exp/discount-v1")
        msg_idx = log_res.columns.index("message")
        log_msgs = [r[msg_idx] for r in log_res.fetchall()]
        assert "discount and schema change" in log_msgs

        # RESET BRANCH back to main's commit
        db.use_branch("main")
        db.reset("exp/child", int(main_commit_id))
        reset_rows = db.sql("SELECT id, price FROM orders AT (BRANCH => 'exp/child') ORDER BY id;").fetchall()
        assert reset_rows == [(1, 100.0), (2, 10.0), (3, 50.0)]

        # DROP BRANCH + VACUUM BRANCHES
        db.drop_branch("exp/child")
        assert "exp/child" not in {r[0] for r in db.branches().fetchall()}
        vac_res = db.vacuum()
        assert vac_res.columns  # returns GC summary columns

    # Reopen store and verify persistence across close/reopen
    with graftdb.connect(str(store), branch="exp/discount-v1") as reopened:
        assert reopened.branch == "exp/discount-v1"
        assert reopened.sql("SELECT count(*) FROM orders").fetchone() == (3,)
        assert reopened.sql("SELECT count(*) FROM orders AT (BRANCH => 'main')").fetchone() == (3,)


def test_diff_merge_conflicts_and_export_patch(tmp_path: Path) -> None:
    store = tmp_path / "merge.graft"

    with graftdb.connect(str(store)) as db:
        db.sql("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR, price DOUBLE);")
        db.sql("INSERT INTO items VALUES (1, 'book', 10.0), (2, 'pen', 5.0), (3, 'lamp', 50.0);")
        db.commit("seed items")

        # Disjoint edits on feat_a and feat_b -> clean 3-way merge
        with db.branch("feat_a", create=True) as fa:
            fa.sql("UPDATE items SET price = 12.5 WHERE id = 1;")
            fa.sql("DELETE FROM items WHERE id = 2;")
            fa.sql("INSERT INTO items VALUES (4, 'mug', 8.0);")
            fa.commit("feat_a edits")

        # DIFF check
        diff_res = db.diff("main", "feat_a", table="items")
        cols = diff_res.columns
        dt_idx = cols.index("diff_type")
        pk_idx = cols.index("pk_key")
        diff_map = {row[pk_idx]: row[dt_idx] for row in diff_res.fetchall()}
        assert diff_map == {'["1"]': "MODIFIED", '["2"]': "DELETED", '["4"]': "ADDED"}

        # EXPORT PATCH check
        patch_res = db.export_patch("main", "feat_a", table="items")
        patch_rows = patch_res.fetchall()
        assert len(patch_rows) >= 3

        with db.branch("feat_b", create=True) as fb:
            fb.sql("UPDATE items SET price = 55.0 WHERE id = 3;")
            fb.sql("INSERT INTO items VALUES (5, 'notebook', 15.0);")
            fb.commit("feat_b edits")

            mres = fb.merge("feat_a", strategy="abort")
            mcols = mres.columns
            mrow = mres.fetchone()
            assert mrow is not None
            assert mrow[mcols.index("status")] == "MERGED"
            assert mrow[mcols.index("conflict_count")] == 0

            assert fb.sql("SELECT id, price FROM items ORDER BY id;").fetchall() == [
                (1, 12.5),
                (3, 55.0),
                (4, 8.0),
                (5, 15.0),
            ]

            # Re-merge reports UP_TO_DATE
            mres2 = fb.merge("feat_a")
            mrow2 = mres2.fetchone()
            assert mrow2 is not None
            assert mrow2[mres2.columns.index("status")] == "UP_TO_DATE"

        # Conflicting edits on c_ours vs c_theirs
        with db.branch("c_theirs", create=True) as ct:
            ct.sql("UPDATE items SET price = 99.0 WHERE id = 1;")
            ct.commit("theirs edit")

        with db.branch("c_ours", create=True) as co:
            co.sql("UPDATE items SET price = 77.0 WHERE id = 1;")
            co.commit("ours edit")

            # Abort on conflict
            abort_res = co.merge("c_theirs", strategy="abort")
            abort_row = abort_res.fetchone()
            assert abort_row is not None
            assert abort_row[abort_res.columns.index("status")] == "CONFLICT"
            assert abort_row[abort_res.columns.index("conflict_count")] == 1
            assert co.sql("SELECT price FROM items WHERE id = 1;").fetchone() == (77.0,)

            # Inspect merge_conflicts()
            c_res = co.merge_conflicts()
            c_cols = c_res.columns
            c_rows = c_res.fetchall()
            assert len(c_rows) == 1
            assert c_rows[0][c_cols.index("table_name")] == "items"
            assert c_rows[0][c_cols.index("pk_key")] == '["1"]'
            assert c_rows[0][c_cols.index("resolution")] == "UNRESOLVED"

            # Resolve with strategy="ours"
            ours_res = co.merge("c_theirs", strategy="ours")
            assert ours_res.fetchone()[ours_res.columns.index("status")] == "MERGED"
            assert co.sql("SELECT price FROM items WHERE id = 1;").fetchone() == (77.0,)
            assert co.merge_conflicts().fetchone()[c_cols.index("resolution")] == "OURS"

        # Resolve with strategy="theirs" on a fresh branch
        with db.branch("c_ours2", create=True) as co2:
            co2.sql("UPDATE items SET price = 44.0 WHERE id = 1;")
            co2.commit("ours2 edit")
            theirs_res = co2.merge("c_theirs", strategy="theirs")
            assert theirs_res.fetchone()[theirs_res.columns.index("status")] == "MERGED"
            assert co2.sql("SELECT price FROM items WHERE id = 1;").fetchone() == (99.0,)
            assert co2.merge_conflicts().fetchone()[c_cols.index("resolution")] == "THEIRS"


def test_sibling_connections_different_branches_no_lock_conflict(tmp_path: Path) -> None:
    store = tmp_path / "siblings.graft"

    with graftdb.connect(str(store)) as main_conn:
        main_conn.sql("CREATE TABLE kv (k INT PRIMARY KEY, v VARCHAR);")
        main_conn.sql("INSERT INTO kv VALUES (1, 'main_v1');")
        main_conn.commit("base")

        # Open a second independent connect() call to the SAME file creating a new branch
        with graftdb.connect(str(store), branch="exp_a", create_branch=True) as exp_a:
            assert main_conn.branch == "main"
            assert exp_a.branch == "exp_a"

            exp_a.sql("UPDATE kv SET v = 'exp_a_v1' WHERE k = 1;")
            exp_a.sql("INSERT INTO kv VALUES (2, 'exp_a_v2');")
            exp_a.commit("exp_a changes")

            # Also open a third connection via db.branch(...) context manager
            with main_conn.branch("exp_b", create=True) as exp_b:
                exp_b.sql("UPDATE kv SET v = 'exp_b_v1' WHERE k = 1;")
                exp_b.commit("exp_b changes")

                # All three connections simultaneously see their own pinned branch!
                assert main_conn.sql("SELECT k, v FROM kv ORDER BY k;").fetchall() == [(1, "main_v1")]
                assert exp_a.sql("SELECT k, v FROM kv ORDER BY k;").fetchall() == [
                    (1, "exp_a_v1"),
                    (2, "exp_a_v2"),
                ]
                assert exp_b.sql("SELECT k, v FROM kv ORDER BY k;").fetchall() == [(1, "exp_b_v1")]

            # exp_b closed automatically on context exit; main_conn and exp_a remain usable
            assert exp_b.is_closed
            assert not main_conn.is_closed
            assert not exp_a.is_closed
            assert main_conn.sql("SELECT v FROM kv WHERE k = 1;").fetchone() == ("main_v1",)
            assert exp_a.sql("SELECT count(*) FROM kv;").fetchone() == (2,)


def test_sandbox_mode_enforcement(tmp_path: Path) -> None:
    table_dir = init_empty_iceberg_v2_table(
        tmp_path / "ice_products",
        fields=[
            {"id": 1, "name": "id", "required": True, "type": "int"},
            {"id": 2, "name": "name", "required": False, "type": "string"},
            {"id": 3, "name": "price", "required": False, "type": "double"},
        ],
        pk_field_ids=[1],
    )
    iceberg_uri = seed_iceberg_table_via_graftdb(
        table_dir,
        "products",
        tmp_path / "seed.graft",
        "INSERT INTO products VALUES (1, 'Widget', 25.0), (2, 'Cable', 10.0);",
    )

    sandbox_store = tmp_path / "sandbox.graft"
    exfil_csv = (tmp_path / "exfil.csv").as_posix()
    export_dir = (tmp_path / "export_dir").as_posix()

    with graftdb.connect(str(sandbox_store), mount=iceberg_uri, sandbox=True) as db:
        assert db.sandbox is True

        # Reads on mounted table succeed
        assert db.sql("SELECT id, name, price FROM products ORDER BY id;").fetchall() == [
            (1, "Widget", 25.0),
            (2, "Cable", 10.0),
        ]

        # Local branch DML & DDL succeed inside sandbox
        db.create_branch("sb_exp")
        db.use_branch("sb_exp")
        db.sql("UPDATE products SET price = 30.0 WHERE id = 1;")
        db.sql("CREATE TABLE scratch (x INT); INSERT INTO scratch VALUES (99);")
        db.commit("sandbox local work")
        assert db.sql("SELECT price FROM products WHERE id = 1;").fetchone() == (30.0,)
        assert db.sql("SELECT x FROM scratch;").fetchone() == (99,)

        # Blocked statements: MOUNT, PUSH BRANCH, COPY ... TO, EXPORT DATABASE
        for blocked_sql in [
            f"MOUNT '{iceberg_uri}';",
            "PUSH BRANCH sb_exp;",
            f"COPY products TO '{exfil_csv}';",
            f"EXPORT DATABASE '{export_dir}';",
        ]:
            with pytest.raises(graftdb.GraftError) as exc_info:
                db.sql(blocked_sql)
            msg = str(exc_info.value).lower()
            assert "sandbox" in msg or "external" in msg or "disabled" in msg or "permission" in msg, msg

        assert not Path(exfil_csv).exists()

        # Pool sandbox downgrade protection: opening same live store with sandbox=False must fail
        with pytest.raises(graftdb.GraftError):
            graftdb.connect(str(sandbox_store), sandbox=False)


def test_keyless_iceberg_set_table_key_and_freeze(tmp_path: Path) -> None:
    import json

    table_dir = init_empty_iceberg_v2_table(
        tmp_path / "keyless_events",
        fields=[
            {"id": 1, "name": "event_id", "required": True, "type": "long"},
            {"id": 2, "name": "kind", "required": False, "type": "string"},
        ],
        pk_field_ids=[1],
    )
    uri = seed_iceberg_table_via_graftdb(
        table_dir,
        "events",
        tmp_path / "seed_events.graft",
        "INSERT INTO events VALUES (101, 'click'), (102, 'buy');",
    )
    # Strip identifier-field-ids from latest Iceberg metadata to simulate an upstream keyless Iceberg table
    hint = int((table_dir / "metadata" / "version-hint.text").read_text(encoding="utf-8").strip())
    meta_path = table_dir / "metadata" / f"v{hint}.metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    for schema in meta.get("schemas", []):
        schema.pop("identifier-field-ids", None)
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")

    store = tmp_path / "keyless.graft"
    with graftdb.connect(str(store)) as db:
        db.mount(uri)
        # UPDATE refused until logical key is declared
        with pytest.raises(graftdb.GraftError):
            db.sql("UPDATE events SET kind = 'view' WHERE event_id = 101;")

        db.set_table_key("events", ["event_id"])
        db.commit("declare key")

        db.create_branch("edit_ev")
        db.use_branch("edit_ev")
        db.sql("UPDATE events SET kind = 'purchase' WHERE event_id = 102;")
        db.freeze("events")
        db.commit("frozen events")

        assert db.sql("SELECT event_id, kind FROM events ORDER BY event_id;").fetchall() == [
            (101, "click"),
            (102, "purchase"),
        ]


def test_parameterized_queries_positional_and_named() -> None:
    with graftdb.connect(":memory:") as db:
        db.sql(
            "CREATE TABLE typed ("
            "  i BIGINT, f DOUBLE, s VARCHAR, b BOOLEAN, n VARCHAR, "
            "  raw BLOB, d DATE, ts TIMESTAMP, dec DECIMAL(18, 4)"
            ");"
        )

        dt_val = datetime.date(2026, 7, 4)
        ts_val = datetime.datetime(2026, 7, 4, 15, 30, 45, 123456)
        dec_val = decimal.Decimal("123456.7891")
        raw_val = b"\x00\x01graft\xff"

        # Positional ? with list
        db.sql(
            "INSERT INTO typed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);",
            [42, 3.5, "hello 'world' — UTF8", True, None, raw_val, dt_val, ts_val, dec_val],
        )

        # Positional ? with tuple (negative int, False bool, negative Decimal)
        db.sql(
            "INSERT INTO typed VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);",
            (
                -9007199254740993,
                -0.25,
                "row2",
                False,
                "not-null",
                b"abc",
                datetime.date(2025, 1, 1),
                datetime.datetime(2025, 1, 1, 0, 0, 0),
                decimal.Decimal("-42.0500"),
            ),
        )

        # Named $param with dict
        db.sql(
            "INSERT INTO typed VALUES ($i, $f, $s, $b, $n, $raw, $d, $ts, $dec);",
            {
                "i": 7,
                "f": 2.75,
                "s": "named_row",
                "b": True,
                "n": None,
                "raw": b"\xde\xad\xbe\xef",
                "d": datetime.date(2026, 12, 24),
                "ts": datetime.datetime(2026, 12, 24, 12, 0, 0),
                "dec": decimal.Decimal("0.0001"),
            },
        )

        # Query back with positional ?
        row1 = db.sql("SELECT i, f, s, b, n, raw, d, ts, dec FROM typed WHERE i = ?;", [42]).fetchone()
        assert row1 is not None
        assert row1[0] == 42
        assert row1[1] == pytest.approx(3.5)
        assert row1[2] == "hello 'world' — UTF8"
        assert row1[3] is True
        assert row1[4] is None
        assert bytes(row1[5]) == raw_val
        assert row1[6] == dt_val
        assert row1[7] == ts_val
        assert row1[8] == dec_val

        # Query back with named $param
        row3 = db.sql(
            "SELECT i, s, b, n, raw, d, dec FROM typed WHERE s = $name AND b = $flag;",
            {"name": "named_row", "flag": True},
        ).fetchone()
        assert row3 is not None
        assert row3[0] == 7
        assert row3[1] == "named_row"
        assert row3[2] is True
        assert row3[3] is None
        assert bytes(row3[4]) == b"\xde\xad\xbe\xef"
        assert row3[5] == datetime.date(2026, 12, 24)
        assert row3[6] == decimal.Decimal("0.0001")

        # Verify large negative 64-bit integer round-trip
        row2 = db.sql("SELECT i, dec FROM typed WHERE s = ?;", ("row2",)).fetchone()
        assert row2 == (-9007199254740993, decimal.Decimal("-42.0500"))


def test_error_handling_and_stream_consumption_guards(tmp_path: Path) -> None:
    store = tmp_path / "errors.graft"
    db = graftdb.connect(str(store))

    # Bad SQL raises GraftError (subclass of RuntimeError)
    with pytest.raises(graftdb.GraftError):
        db.sql("SELECT * FROM definitely_nonexistent_table_xyz;")

    with pytest.raises(graftdb.GraftError):
        db.sql("SELEC BROKEN SYNTAX;")

    # Missing branch on use_branch and connect
    with pytest.raises(graftdb.GraftError):
        db.use_branch("no_such_branch")

    with pytest.raises(graftdb.GraftError):
        graftdb.connect(str(store), branch="no_such_branch")

    # Invalid mount URI must raise GraftError cleanly (no InstancePool self-deadlock on unwind)
    with pytest.raises(graftdb.GraftError):
        graftdb.connect(str(tmp_path / "bad_mount.graft"), mount="iceberg:///definitely/nonexistent/iceberg_dir_xyz")

    # Double-consuming __arrow_c_stream__ raises RuntimeError
    res = db.sql("SELECT 1 AS a, 'x' AS b;")
    cap = res.__arrow_c_stream__()
    assert cap is not None
    with pytest.raises(RuntimeError):
        res.__arrow_c_stream__()

    # Mixing next_arrow_batch and __arrow_c_stream__ raises RuntimeError
    res2 = db.sql("SELECT i FROM range(10) t(i);")
    first_batch = next(res2.batches(batch_size=5))
    assert first_batch.num_rows == 5
    with pytest.raises(RuntimeError):
        res2.__arrow_c_stream__()

    # Closed connection guards (and idempotent close)
    db.close()
    db.close()
    assert db.is_closed
    with pytest.raises(RuntimeError):
        db.sql("SELECT 1;")
    with pytest.raises(RuntimeError):
        db.use_branch("main")
    with pytest.raises(RuntimeError):
        db.clone()


def test_export_parquet_and_iceberg_helpers(tmp_path: Path) -> None:
    store = tmp_path / "export_py.graft"
    out_pq = tmp_path / "out_items.parquet"
    out_pq_part = tmp_path / "out_items_part"
    out_ice = tmp_path / "out_items_ice"

    with graftdb.connect(str(store)) as db:
        db.sql("CREATE TABLE items (id INT PRIMARY KEY, grp VARCHAR, val DOUBLE);")
        db.sql("INSERT INTO items VALUES (1, 'a', 10.5), (2, 'b', 20.5);")
        db.commit("seed items")

        res_pq = db.export_parquet("main", str(out_pq), table="items")
        rows_pq = res_pq.fetchall()
        assert len(rows_pq) == 1
        assert rows_pq[0][0] == "items"
        assert rows_pq[0][1] == "PARQUET"
        assert rows_pq[0][3] == 2
        assert out_pq.exists()

        res_part = db.export_parquet("main", str(out_pq_part), table="items", partition_by=["grp"])
        rows_part = res_part.fetchall()
        assert rows_part[0][3] == 2
        assert rows_part[0][4] == 2
        assert rows_part[0][5] == "grp"

        res_ice = db.export_iceberg("main", str(out_ice), table="items", partition_by="grp")
        rows_ice = res_ice.fetchall()
        assert rows_ice[0][1] == "ICEBERG"
        assert rows_ice[0][3] == 2
        assert (out_ice / "metadata" / "v1.metadata.json").exists()

        # Non-string element in partition_by must raise TypeError/ValueError, not AttributeError
        with pytest.raises((TypeError, ValueError)):
            db.export_parquet("main", str(tmp_path / "bad.parquet"), table="items", partition_by=[123])  # type: ignore[list-item]
        with pytest.raises(ValueError):
            db.export_parquet("main", str(tmp_path / "bad2.parquet"), table="items", partition_by=["   "])
