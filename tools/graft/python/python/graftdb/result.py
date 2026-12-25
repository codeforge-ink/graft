"""Query result wrapper with Arrow PyCapsule zero-copy export and streaming batches."""

from __future__ import annotations

from typing import Any, Iterator, List, Optional, Tuple


class _ArrowBatch:
    """Single-batch Arrow PyCapsule wrapper exposing __arrow_c_array__ and __arrow_c_schema__."""

    __slots__ = ("_schema", "_array")

    def __init__(self, schema_capsule: Any, array_capsule: Any) -> None:
        self._schema = schema_capsule
        self._array = array_capsule

    def __arrow_c_schema__(self) -> Any:
        return self._schema

    def __arrow_c_array__(self, requested_schema: Any = None) -> Tuple[Any, Any]:
        if requested_schema is not None:
            raise NotImplementedError("requested_schema conversion is not supported on single batches")
        return (self._schema, self._array)


class Result:
    """Result of a Graft SQL query with zero-copy Arrow PyCapsule interop.

    Supports Polars, PyArrow, and Pandas via optional lazy imports, as well as
    dependency-free Python row fetching via ``fetchall()`` / ``fetchone()``.
    """

    __slots__ = ("_core",)

    def __init__(self, core_result: Any) -> None:
        self._core = core_result

    @property
    def columns(self) -> List[str]:
        """Return result column names."""
        return list(self._core.columns)

    @property
    def column_types(self) -> List[str]:
        """Return result SQL column type names."""
        return list(self._core.column_types)

    @property
    def row_count(self) -> int:
        """Return the number of rows in the result set."""
        return int(self._core.row_count)

    @property
    def rows_changed(self) -> int:
        """Return the number of rows modified by a DML statement (0 otherwise)."""
        return int(self._core.rows_changed)

    @property
    def is_row_producing(self) -> bool:
        """Return True when the statement produced a tabular result set."""
        return bool(self._core.is_row_producing)

    def __arrow_c_schema__(self) -> Any:
        """Export the result Arrow schema as an ``arrow_schema`` PyCapsule."""
        return self._core.__arrow_c_schema__()

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        """Export the result as a zero-copy ``arrow_array_stream`` PyCapsule.

        Can only be consumed once; a second call raises ``RuntimeError``.
        """
        return self._core.__arrow_c_stream__(requested_schema)

    def pl(self) -> Any:
        """Materialize the result into a Polars DataFrame with zero copy.

        Does not require PyArrow to be installed.
        """
        try:
            import polars as pl
        except ImportError as exc:
            raise ImportError("Polars is required for Result.pl(). Install it with: pip install polars") from exc

        if not self.columns:
            return pl.DataFrame()
        out = pl.DataFrame(self)
        if isinstance(out, pl.Series):
            return out.struct.unnest()
        return out

    def arrow(self) -> Any:
        """Materialize the result into a PyArrow Table with zero copy."""
        try:
            import pyarrow as pa
        except ImportError as exc:
            raise ImportError("PyArrow is required for Result.arrow(). Install it with: pip install pyarrow") from exc

        if not self.columns:
            return pa.table({})
        return pa.table(self)

    def df(self, *, arrow_backend: bool = False) -> Any:
        """Materialize the result into a Pandas DataFrame.

        Uses PyArrow when available for fast Arrow-to-Pandas conversion; falls back
        to Python records when PyArrow is not installed and ``arrow_backend=False``.
        """
        try:
            import pandas as pd
        except ImportError as exc:
            raise ImportError("Pandas is required for Result.df(). Install it with: pip install pandas") from exc

        cols = self.columns
        if not cols:
            return pd.DataFrame()

        try:
            import pyarrow as pa
        except ImportError as exc:
            if arrow_backend:
                raise ImportError(
                    "PyArrow is required for Result.df(arrow_backend=True). " "Install it with: pip install pyarrow"
                ) from exc
            return pd.DataFrame.from_records(self.fetchall(), columns=cols)

        table = pa.table(self)
        if arrow_backend:
            return table.to_pandas(types_mapper=pd.ArrowDtype)
        return table.to_pandas()

    def arrow_batches(self, batch_size: int = 65536) -> Iterator[Any]:
        """Stream result chunks as PyArrow ``RecordBatch`` objects."""
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        try:
            import pyarrow as pa
        except ImportError as exc:
            raise ImportError(
                "PyArrow is required for Result.arrow_batches(). Install it with: pip install pyarrow"
            ) from exc

        def _iter() -> Iterator[Any]:
            while True:
                pair = self._core.next_arrow_batch(batch_size)
                if pair is None:
                    break
                yield pa.record_batch(_ArrowBatch(pair[0], pair[1]))

        return _iter()

    def pl_batches(self, batch_size: int = 65536) -> Iterator[Any]:
        """Stream result chunks as Polars ``DataFrame`` objects without requiring PyArrow."""
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        try:
            import polars as pl
        except ImportError as exc:
            raise ImportError(
                "Polars is required for Result.pl_batches(). Install it with: pip install polars"
            ) from exc

        def _iter() -> Iterator[Any]:
            while True:
                pair = self._core.next_arrow_batch(batch_size)
                if pair is None:
                    break
                batch_df = pl.DataFrame(_ArrowBatch(pair[0], pair[1]))
                if isinstance(batch_df, pl.Series):
                    batch_df = batch_df.struct.unnest()
                yield batch_df

        return _iter()

    def batches(self, batch_size: int = 65536, *, as_type: str = "arrow") -> Iterator[Any]:
        """Stream result chunks as PyArrow RecordBatches (default) or Polars DataFrames.

        Args:
            batch_size: Target maximum number of rows per yielded batch.
            as_type: Output batch type, ``"arrow"`` (``pyarrow.RecordBatch``) or
                ``"polars"`` / ``"pl"`` (``polars.DataFrame``).
        """
        if as_type == "arrow":
            return self.arrow_batches(batch_size)
        if as_type in ("polars", "pl"):
            return self.pl_batches(batch_size)
        raise ValueError(f"Unsupported as_type {as_type!r}; expected 'arrow' or 'polars'")

    def fetchall(self) -> List[Tuple[Any, ...]]:
        """Fetch all rows as a list of native Python tuples."""
        return self._core.fetchall()

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        """Fetch the next row as a native Python tuple, or ``None`` when exhausted."""
        return self._core.fetchone()

    def fetchmany(self, size: int = 1) -> List[Tuple[Any, ...]]:
        """Fetch up to ``size`` rows as a list of native Python tuples."""
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise ValueError("size must be a non-negative integer")
        rows: List[Tuple[Any, ...]] = []
        for _ in range(size):
            row = self._core.fetchone()
            if row is None:
                break
            rows.append(row)
        return rows

    def close(self) -> None:
        """Release underlying C++ result buffers early (idempotent)."""
        self._core.close()

    def __iter__(self) -> Iterator[Tuple[Any, ...]]:
        while True:
            row = self._core.fetchone()
            if row is None:
                break
            yield row

    def __enter__(self) -> "Result":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Result(columns={self.columns!r}, row_count={self.row_count})"
