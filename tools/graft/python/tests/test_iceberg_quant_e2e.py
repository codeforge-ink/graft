"""End-to-end quant workflow on mounted Apache Iceberg v2 OHLCV table with Polars zero-copy,
branch isolation, zero upstream writes, cross-branch IC + DIFF, and concurrent multi-branch reads."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import datetime
import math
from pathlib import Path
from typing import Dict, List, Tuple

import polars as pl
import pytest

import graftdb
from conftest import init_empty_iceberg_v2_table, snapshot_dir_hashes


def _build_ohlcv_dataframe(symbols: List[str], n_days: int = 60) -> pl.DataFrame:
    """Generate deterministic multi-symbol daily OHLCV bars with smooth trends for non-trivial momentum IC."""
    start = datetime.date(2026, 1, 2)
    sym_col: List[str] = []
    dt_col: List[datetime.date] = []
    open_col: List[float] = []
    high_col: List[float] = []
    low_col: List[float] = []
    close_col: List[float] = []
    vol_col: List[int] = []

    for s_idx, sym in enumerate(symbols):
        # Distinct drift per symbol so momentum correlates cleanly with forward returns
        drift = 0.002 + (s_idx - len(symbols) / 2.0) * 0.0012
        price = 50.0 + s_idx * 15.0
        for d in range(n_days):
            dt = start + datetime.timedelta(days=d)
            wave = 0.004 * math.sin((d + s_idx) * 0.45)
            open_px = round(price, 4)
            close_px = round(price * (1.0 + drift + wave), 4)
            high_px = round(max(open_px, close_px) * 1.01, 4)
            low_px = round(min(open_px, close_px) * 0.99, 4)
            vol = 100_000 + (s_idx + 1) * 10_000 + d * 250

            sym_col.append(sym)
            dt_col.append(dt)
            open_col.append(open_px)
            high_col.append(high_px)
            low_col.append(low_px)
            close_col.append(close_px)
            vol_col.append(vol)
            price = close_px

    return pl.DataFrame(
        {
            "symbol": sym_col,
            "dt": dt_col,
            "open": open_col,
            "high": high_col,
            "low": low_col,
            "close": close_col,
            "volume": vol_col,
        }
    )


def _seed_market_bars_iceberg(tmp_path: Path) -> Tuple[Path, str, pl.DataFrame]:
    symbols = ["AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOG", "TSLA", "JPM", "XOM", "UNH"]
    bars_df = _build_ohlcv_dataframe(symbols, n_days=60)

    table_dir = init_empty_iceberg_v2_table(
        tmp_path / "iceberg_market_bars",
        fields=[
            {"id": 1, "name": "symbol", "required": True, "type": "string"},
            {"id": 2, "name": "dt", "required": True, "type": "date"},
            {"id": 3, "name": "open", "required": False, "type": "double"},
            {"id": 4, "name": "high", "required": False, "type": "double"},
            {"id": 5, "name": "low", "required": False, "type": "double"},
            {"id": 6, "name": "close", "required": False, "type": "double"},
            {"id": 7, "name": "volume", "required": False, "type": "long"},
        ],
        pk_field_ids=[1, 2],  # composite primary key (symbol, dt)
    )
    uri = f"iceberg://{table_dir.as_posix()}?table=market_bars"

    # Seed Iceberg v2 snapshots via zero-copy Polars insert + PUSH BRANCH
    seed_store = tmp_path / "seed_market.graft"
    with graftdb.connect(str(seed_store), mount=uri) as seed_db:
        seed_db.create_branch("seed")
        seed_db.use_branch("seed")
        seed_db.insert("market_bars", bars_df)
        seed_db.commit("seed 600 daily OHLCV bars")
        push_rows = seed_db.push("seed").fetchall()
        assert push_rows and any("PUSHED" in str(c) for r in push_rows for c in r), push_rows

    return table_dir, uri, bars_df


def test_iceberg_quant_momentum_e2e_and_concurrent_reads(tmp_path: Path) -> None:
    table_dir, iceberg_uri, expected_bars = _seed_market_bars_iceberg(tmp_path)
    upstream_before = snapshot_dir_hashes(table_dir)
    assert len(upstream_before) >= 3  # metadata + manifest + parquet data file

    quant_store = tmp_path / "quant.graft"
    with graftdb.connect(str(quant_store)) as db:
        # 1. MOUNT local Iceberg v2 market table (composite PK (symbol, dt))
        mount_res = db.mount(iceberg_uri)
        assert mount_res.row_count == 1
        db.commit("mount market_bars")

        mounted = db.mounted_tables().fetchall()
        assert len(mounted) == 1

        # 2. Zero-copy read into Polars
        bars = db.sql("SELECT symbol, dt, open, high, low, close, volume FROM market_bars ORDER BY symbol, dt;").pl()
        assert isinstance(bars, pl.DataFrame)
        assert bars.height == expected_bars.height == 600

        # 3. Compute 20-day momentum factor and 5-day forward return in Polars
        factor_df = (
            bars.sort(["symbol", "dt"])
            .with_columns(
                [
                    (pl.col("close") / pl.col("close").shift(20).over("symbol") - 1.0).alias("mom_20"),
                    (pl.col("close").shift(-5).over("symbol") / pl.col("close") - 1.0).alias("fwd_ret_5"),
                ]
            )
            .drop_nulls(subset=["mom_20", "fwd_ret_5"])
        )
        assert factor_df.height == 10 * (60 - 20 - 5)  # 350 factor observations
        pl_ic = float(factor_df.select(pl.corr("mom_20", "fwd_ret_5")).item())
        assert math.isfinite(pl_ic)

        factor_only = factor_df.select(["symbol", "dt", "mom_20"])
        new_bar_dt = datetime.date(2026, 4, 1)
        new_bar_df = pl.DataFrame(
            {
                "symbol": ["AAPL"],
                "dt": [new_bar_dt],
                "open": [200.0],
                "high": [205.0],
                "low": [199.0],
                "close": [204.5],
                "volume": [999_999],
            }
        )
        split_dt = datetime.date(2026, 1, 2)

        # 4. Branch exp/mom_20: write native factor table AND overlay DML (UPDATE + INSERT) on mounted Iceberg table
        with db.branch("exp/mom_20", create=True) as exp:
            # Native factor table via zero-copy register & insert
            exp.insert("factor_mom_20", factor_only, replace=True)
            assert exp.sql("SELECT count(*) FROM factor_mom_20;").fetchone() == (350,)

            # Overlay DML UPDATE on composite key (symbol, dt)
            upd = exp.sql(
                "UPDATE market_bars SET close = close * 0.5, volume = volume * 2 "
                "WHERE symbol = 'AAPL' AND dt = DATE '2026-01-02';"
            )
            assert upd.rows_changed == 1

            # Overlay DML INSERT via zero-copy Polars DataFrame write-back
            exp.insert("market_bars", new_bar_df)
            exp.commit("add mom_20 factor and AAPL split/bar overlay")

            # Verify exp/mom_20 sees 601 bars
            assert exp.sql("SELECT count(*) FROM market_bars;").fetchone() == (601,)

            # 5. Cross-branch SQL Information Coefficient (joining exp/mom_20 factor with untouched main bars!)
            ic_sql = """
                WITH main_fwd AS (
                    SELECT
                        symbol,
                        dt,
                        LEAD(close, 5) OVER (PARTITION BY symbol ORDER BY dt) / close - 1.0 AS fwd_ret_5
                    FROM market_bars AT (BRANCH => 'main')
                )
                SELECT corr(f.mom_20, m.fwd_ret_5) AS ic, count(*) AS n_obs
                FROM factor_mom_20 f
                JOIN main_fwd m ON f.symbol = m.symbol AND f.dt = m.dt
                WHERE m.fwd_ret_5 IS NOT NULL;
            """
            sql_ic, n_obs = exp.sql(ic_sql).fetchone()
            assert n_obs == 350
            assert sql_ic == pytest.approx(pl_ic, rel=1e-9, abs=1e-12)

        # Create a second experiment branch exp/mom_5 with different overlay delta for concurrency check
        with db.branch("exp/mom_5", create=True) as exp5:
            exp5.sql("DELETE FROM market_bars WHERE symbol = 'UNH' AND dt = DATE '2026-01-02';")
            exp5.commit("drop one UNH bar")
            assert exp5.sql("SELECT count(*) FROM market_bars;").fetchone() == (599,)

        # 6. Verify main branch is untouched & ZERO writes hit upstream Iceberg files!
        assert db.branch == "main"
        assert db.sql("SELECT count(*) FROM market_bars;").fetchone() == (600,)
        with pytest.raises(graftdb.GraftError):
            db.sql("SELECT * FROM factor_mom_20;")

        upstream_after = snapshot_dir_hashes(table_dir)
        assert upstream_after == upstream_before, "Upstream Iceberg directory was unexpectedly mutated!"

        # 7. DIFF between main and exp/mom_20 on composite-keyed Iceberg table
        diff_df = db.diff("main", "exp/mom_20", table="market_bars").pl()
        assert diff_df.height == 2
        diff_types = sorted(diff_df["diff_type"].to_list())
        assert diff_types == ["ADDED", "MODIFIED"]
        pk_keys = diff_df["pk_key"].to_list()
        assert any("AAPL" in k and str(split_dt) in k for k in pk_keys)
        assert any("AAPL" in k and str(new_bar_dt) in k for k in pk_keys)

        # 8. Concurrent multi-branch reads from ThreadPoolExecutor (GIL release + shared_lock)
        expected_by_branch: Dict[str, Tuple[int, float]] = {}
        for bname in ("main", "exp/mom_20", "exp/mom_5"):
            with db.clone(branch=bname) as probe:
                cnt, total_close = probe.sql("SELECT count(*), round(sum(close), 4) FROM market_bars;").fetchone()
                expected_by_branch[bname] = (int(cnt), float(total_close))

        assert expected_by_branch["main"][0] == 600
        assert expected_by_branch["exp/mom_20"][0] == 601
        assert expected_by_branch["exp/mom_5"][0] == 599
        assert expected_by_branch["main"][1] != expected_by_branch["exp/mom_20"][1]

        branch_assignments = ["main", "exp/mom_20", "exp/mom_5", "main", "exp/mom_20", "exp/mom_5"]

        def worker(branch_name: str) -> int:
            completed = 0
            with db.clone(branch=branch_name) as conn:
                exp_cnt, exp_sum = expected_by_branch[branch_name]
                for _ in range(25):
                    # Mix SQL aggregation and zero-copy Polars read
                    res_df = conn.sql("SELECT count(*) AS cnt, round(sum(close), 4) AS s FROM market_bars;").pl()
                    got_cnt = int(res_df["cnt"][0])
                    got_sum = float(res_df["s"][0])
                    assert got_cnt == exp_cnt, f"{branch_name}: expected {exp_cnt}, got {got_cnt}"
                    assert got_sum == pytest.approx(exp_sum, abs=1e-4)
                    completed += 1
            return completed

        with ThreadPoolExecutor(max_workers=len(branch_assignments)) as pool:
            futures = [pool.submit(worker, b) for b in branch_assignments]
            results = [f.result() for f in futures]

        assert results == [25] * len(branch_assignments)
        # Re-verify upstream Iceberg is STILL completely untouched
        assert snapshot_dir_hashes(table_dir) == upstream_before
