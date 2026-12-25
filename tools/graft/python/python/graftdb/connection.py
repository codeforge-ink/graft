"""High-level Pythonic Graft connection with branching, Arrow registration, and write-back helpers."""

from __future__ import annotations

import sys
import uuid
from typing import Any, List, Mapping, Optional, Sequence, Union

from . import _graft_core
from .result import Result

ParamsType = Optional[Union[Sequence[Any], Mapping[str, Any]]]

_VALID_MERGE_STRATEGIES = frozenset(("abort", "ours", "theirs"))


def _validate_non_empty_str(value: Any, param_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{param_name} must be a non-empty string")
    if "\x00" in value:
        raise ValueError(f"{param_name} must not contain NUL characters")
    return value


def _quote_ident(name: str, param_name: str = "identifier") -> str:
    ident = _validate_non_empty_str(name, param_name)
    return '"' + ident.replace('"', '""') + '"'


def _quote_table_name(table: str) -> str:
    raw = _validate_non_empty_str(table, "table")
    # Support optional schema.table syntax unless already quoted.
    if "." in raw and not (raw.startswith('"') and raw.endswith('"')):
        parts = raw.split(".")
        if all(parts):
            return ".".join(_quote_ident(part, "table") for part in parts)
    return _quote_ident(raw, "table")


def _quote_str(value: str, param_name: str = "value") -> str:
    if not isinstance(value, str):
        raise TypeError(f"{param_name} must be a string")
    if "\x00" in value:
        raise ValueError(f"{param_name} must not contain NUL characters")
    return "'" + value.replace("'", "''") + "'"


def _format_ref(ref: Union[str, int], param_name: str) -> str:
    if isinstance(ref, bool):
        raise TypeError(f"{param_name} must be a branch name (str) or commit id (int)")
    if isinstance(ref, int):
        if ref < 0:
            raise ValueError(f"{param_name} commit id must be non-negative")
        return str(ref)
    return _validate_non_empty_str(ref, param_name)


def _adapt_arrow_object(obj: Any) -> Any:
    """Ensure ``obj`` exposes the Arrow PyCapsule interface without eager third-party imports."""
    if hasattr(obj, "__arrow_c_stream__") or hasattr(obj, "__arrow_c_array__"):
        return obj

    obj_type = type(obj)
    obj_module = getattr(obj_type, "__module__", "")

    # Polars LazyFrame does not expose __arrow_c_stream__ until collected.
    if obj_module.startswith("polars") and obj_type.__name__ == "LazyFrame" and callable(getattr(obj, "collect", None)):
        collected = obj.collect()
        if hasattr(collected, "__arrow_c_stream__") or hasattr(collected, "__arrow_c_array__"):
            return collected

    # Pandas DataFrame fallback for older Pandas versions lacking __arrow_c_stream__.
    pandas_mod = sys.modules.get("pandas")
    if pandas_mod is not None and isinstance(obj, pandas_mod.DataFrame):
        try:
            import pyarrow as pa

            return pa.Table.from_pandas(obj, preserve_index=False)
        except ImportError:
            pass
        try:
            import polars as pl

            return pl.from_pandas(obj)
        except ImportError as exc:
            raise ImportError(
                "Registering a pandas.DataFrame without Arrow PyCapsule support requires "
                "either 'pyarrow' or 'polars'. Install one with: pip install pyarrow"
            ) from exc

    raise TypeError(
        f"Cannot register object of type {obj_type.__name__!r}: expected an Arrow PyCapsule "
        "producer (__arrow_c_stream__ or __arrow_c_array__), Polars DataFrame/LazyFrame, "
        "PyArrow Table/RecordBatch, or Pandas DataFrame."
    )


class _BranchHandle(str):
    """Current branch name (a ``str``) that is also callable to open a branch-pinned sibling handle.

    Allows both::

        assert db.branch == "main"
        with db.branch("exp", create=True) as exp:
            ...
    """

    __slots__ = ("_conn",)

    def __new__(cls, name: str, conn: "Connection") -> "_BranchHandle":
        obj = super().__new__(cls, name)
        obj._conn = conn
        return obj

    def __call__(
        self,
        name: str,
        *,
        create: bool = False,
        from_branch: Optional[str] = None,
    ) -> "Connection":
        return self._conn.open_branch(name, create=create, from_branch=from_branch)


class _Registration:
    """Lightweight context manager returned by ``Connection.register()``."""

    __slots__ = ("_conn", "_name", "_active")

    def __init__(self, conn: "Connection", name: str) -> None:
        self._conn = conn
        self._name = name
        self._active = True

    @property
    def name(self) -> str:
        return self._name

    def unregister(self) -> None:
        if self._active:
            self._active = False
            if not self._conn.is_closed:
                self._conn.unregister(self._name)

    def __enter__(self) -> "_Registration":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.unregister()

    def __repr__(self) -> str:
        return f"Registration(name={self._name!r}, active={self._active})"


class Connection:
    """In-process connection to a Graft database store pinned to a specific branch."""

    __slots__ = ("_core",)

    def __init__(self, core_conn: Any) -> None:
        self._core = core_conn

    @classmethod
    def _connect(
        cls,
        path: str = ":memory:",
        *,
        branch: str = "main",
        create_branch: bool = False,
        mount: Optional[Union[str, Sequence[str]]] = None,
        mount_schema: Optional[str] = None,
        sandbox: bool = False,
    ) -> "Connection":
        if mount is None:
            mount_list: List[str] = []
        elif isinstance(mount, str):
            mount_list = [mount] if mount else []
        else:
            mount_list = []
            for uri in mount:
                if not isinstance(uri, str) or not uri:
                    raise ValueError("Each mount URI must be a non-empty string")
                mount_list.append(uri)

        schema_str = "" if mount_schema is None else _validate_non_empty_str(mount_schema, "mount_schema")
        branch_str = _validate_non_empty_str(branch, "branch")
        core = _graft_core.connect(
            path=path,
            branch=branch_str,
            create_branch=bool(create_branch),
            mount=mount_list,
            mount_schema=schema_str,
            sandbox=bool(sandbox),
        )
        return cls(core)

    @property
    def is_closed(self) -> bool:
        """Return True if the connection has been closed."""
        return bool(self._core.is_closed)

    @property
    def sandbox(self) -> bool:
        """Return True if sandbox guardrails are active on this connection."""
        return bool(self._core.sandbox)

    @property
    def path(self) -> str:
        """Return the store path for this connection."""
        return str(self._core.path)

    @property
    def current_branch(self) -> str:
        """Return the current pinned branch name as a plain ``str``."""
        return str(self._core.branch)

    @property
    def branch(self) -> _BranchHandle:
        """Current branch name (``str``), also callable as ``with db.branch(name, ...) as b:``."""
        return _BranchHandle(str(self._core.branch), self)

    def sql(self, query: str, params: ParamsType = None, *, batch_size: int = 65536) -> Result:
        """Execute SQL on this connection's pinned branch and return a zero-copy ``Result``."""
        if not isinstance(query, str):
            raise TypeError("query must be a string")
        if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        return Result(self._core.execute(query, params, batch_size))

    execute = sql

    def clone(self, branch: Optional[str] = None, *, create_branch: bool = False) -> "Connection":
        """Open a fast sibling connection sharing the same in-process Graft store instance."""
        if branch is not None:
            branch = _validate_non_empty_str(branch, "branch")
        return Connection(self._core.clone(branch, bool(create_branch)))

    def open_branch(
        self,
        name: str,
        *,
        create: bool = False,
        from_branch: Optional[str] = None,
    ) -> "Connection":
        """Open a sibling ``Connection`` pinned to ``name`` (optionally creating it first).

        Intended for use with ``with db.branch("exp", create=True) as exp:``.
        """
        target = _validate_non_empty_str(name, "name")
        if create:
            self.create_branch(target, from_branch=from_branch)
        elif from_branch is not None:
            raise ValueError("from_branch may only be specified when create=True")
        return self.clone(branch=target)

    # ------------------------------------------------------------------
    # Branch lifecycle & Graft SQL helpers
    # ------------------------------------------------------------------

    def branches(self) -> Result:
        """Return all CoW branches and their HEAD commits (``SHOW BRANCHES``)."""
        return self.sql("SHOW BRANCHES;")

    def log(self, branch: Optional[str] = None) -> Result:
        """Return commit history for the active or specified branch (``SHOW BRANCH LOG``)."""
        if branch is not None:
            return self.sql(f"SHOW BRANCH LOG {_quote_ident(branch, 'branch')};")
        return self.sql("SHOW BRANCH LOG;")

    def create_branch(self, name: str, *, from_branch: Optional[str] = None) -> Result:
        """Create an O(1) Copy-on-Write branch from the current or specified parent branch."""
        bname = _quote_ident(name, "name")
        if from_branch is not None:
            parent = _quote_ident(from_branch, "from_branch")
            return self.sql(f"CREATE BRANCH {bname} FROM {parent};")
        return self.sql(f"CREATE BRANCH {bname};")

    def use_branch(self, name: str) -> None:
        """Switch this connection's pinned branch without disturbing sibling connections."""
        target = _validate_non_empty_str(name, "name")
        self._core.use_branch(target)

    def commit(self, message: str = "") -> Result:
        """Seal an immutable Copy-on-Write commit on the active branch."""
        if message:
            return self.sql(f"COMMIT BRANCH {_quote_str(message, 'message')};")
        return self.sql("COMMIT BRANCH;")

    def diff(
        self,
        from_ref: Union[str, int],
        to_ref: Union[str, int],
        table: Optional[str] = None,
    ) -> Result:
        """Compute fast delta-only ``DIFF`` between two branches or commit IDs."""
        f_ref = _quote_str(_format_ref(from_ref, "from_ref"), "from_ref")
        t_ref = _quote_str(_format_ref(to_ref, "to_ref"), "to_ref")
        if table is not None:
            tbl = _quote_str(_validate_non_empty_str(table, "table"), "table")
            return self.sql(f"SELECT * FROM DIFF({f_ref}, {t_ref}, {tbl});")
        return self.sql(f"SELECT * FROM DIFF({f_ref}, {t_ref});")

    def merge(self, source_branch: str, *, strategy: str = "abort") -> Result:
        """Perform an LCA-based 3-way merge of ``source_branch`` into the current branch."""
        if not isinstance(strategy, str) or strategy not in _VALID_MERGE_STRATEGIES:
            raise ValueError(f"Invalid merge strategy {strategy!r}; expected one of: abort, ours, theirs")
        src = _quote_ident(source_branch, "source_branch")
        return self.sql(f"MERGE BRANCH {src} WITH STRATEGY {_quote_str(strategy, 'strategy')};")

    def merge_conflicts(self) -> Result:
        """Inspect conflict details from the most recent ``merge()`` call."""
        return self.sql("SELECT * FROM merge_conflicts();")

    def reset(self, branch_name: str, commit_id: int) -> Result:
        """Rewind ``branch_name`` to ``commit_id``."""
        if not isinstance(commit_id, int) or isinstance(commit_id, bool) or commit_id < 0:
            raise ValueError("commit_id must be a non-negative integer")
        bname = _quote_ident(branch_name, "branch_name")
        return self.sql(f"RESET BRANCH {bname} TO COMMIT {commit_id};")

    def drop_branch(self, name: str) -> Result:
        """Delete an inactive branch."""
        return self.sql(f"DROP BRANCH {_quote_ident(name, 'name')};")

    def vacuum(self) -> Result:
        """Run Mark-and-Sweep garbage collection for unreachable CoW blocks."""
        return self.sql("VACUUM BRANCHES;")

    def mount(self, uri: str, *, schema: Optional[str] = None) -> Result:
        """Mount a live Parquet, Apache Iceberg, PostgreSQL, or MySQL upstream (0 rows copied)."""
        uri_str = _validate_non_empty_str(uri, "uri")
        if schema is not None:
            return self.sql(f"MOUNT {_quote_str(uri_str, 'uri')} SCHEMA {_quote_ident(schema, 'schema')};")
        return self.sql(f"MOUNT {_quote_str(uri_str, 'uri')};")

    def mounted_tables(self) -> Result:
        """List mounted upstream tables, keys, freeze status, and redacted source URIs."""
        return self.sql("SHOW MOUNTED TABLES;")

    def set_table_key(self, table: str, key_cols: Union[str, Sequence[str]]) -> Result:
        """Declare logical primary key column(s) for a mounted table."""
        tbl = _validate_non_empty_str(table, "table")
        if isinstance(key_cols, str):
            cols_csv = _validate_non_empty_str(key_cols.strip(), "key_cols")
        else:
            cols_list = [_validate_non_empty_str(c.strip(), "key_cols") for c in key_cols]
            if not cols_list:
                raise ValueError("key_cols must contain at least one column name")
            cols_csv = ",".join(cols_list)
        return self.sql(f"SELECT * FROM set_table_key({_quote_str(tbl, 'table')}, {_quote_str(cols_csv, 'key_cols')});")

    def freeze(self, table: str) -> Result:
        """Materialize a mounted table + branch deltas into local columnar CoW storage."""
        return self.sql(f"FREEZE TABLE {_quote_ident(table, 'table')};")

    def export_patch(
        self,
        from_ref: Union[str, int],
        to_ref: Union[str, int],
        table: Optional[str] = None,
    ) -> Result:
        """Export an auditable, OCC-guarded SQL patch between two branches or commits."""
        f_ref = _quote_ident(_format_ref(from_ref, "from_ref"), "from_ref")
        t_ref = _quote_ident(_format_ref(to_ref, "to_ref"), "to_ref")
        if table is not None:
            return self.sql(f"EXPORT PATCH FROM {f_ref} TO {t_ref} TABLE {_quote_ident(table, 'table')};")
        return self.sql(f"EXPORT PATCH FROM {f_ref} TO {t_ref};")

    def export_parquet(
        self,
        branch_ref: Union[str, int],
        output_path: str,
        *,
        table: Optional[str] = None,
        partition_by: Optional[Union[str, Sequence[str]]] = None,
    ) -> Result:
        """Export materialized branch state (base + branch delta) to Parquet file(s) or Hive partitions."""
        bref = _quote_ident(_format_ref(branch_ref, "branch_ref"), "branch_ref")
        out = _quote_str(_validate_non_empty_str(output_path, "output_path"), "output_path")
        sql = f"EXPORT BRANCH {bref} TO PARQUET {out}"
        if table is not None:
            sql += f" TABLE {_quote_ident(table, 'table')}"
        if partition_by is not None:
            if isinstance(partition_by, str):
                pcols = [c.strip() for c in partition_by.split(",") if c.strip()]
            else:
                pcols = [_validate_non_empty_str(c.strip(), "partition_by") for c in partition_by]
            if pcols:
                quoted_pcols = ", ".join(_quote_ident(c, "partition_by") for c in pcols)
                sql += f" PARTITION BY ({quoted_pcols})"
        sql += ";"
        return self.sql(sql)

    def export_iceberg(
        self,
        branch_ref: Union[str, int],
        output_path: str,
        *,
        table: Optional[str] = None,
        partition_by: Optional[Union[str, Sequence[str]]] = None,
    ) -> Result:
        """Export / one-click upgrade a branch (or single table) to a spec-compliant Apache Iceberg v2 table."""
        bref = _quote_ident(_format_ref(branch_ref, "branch_ref"), "branch_ref")
        out = _quote_str(_validate_non_empty_str(output_path, "output_path"), "output_path")
        sql = f"EXPORT BRANCH {bref} TO ICEBERG {out}"
        if table is not None:
            sql += f" TABLE {_quote_ident(table, 'table')}"
        if partition_by is not None:
            if isinstance(partition_by, str):
                pcols = [c.strip() for c in partition_by.split(",") if c.strip()]
            else:
                pcols = [_validate_non_empty_str(c.strip(), "partition_by") for c in partition_by]
            if pcols:
                quoted_pcols = ", ".join(_quote_ident(c, "partition_by") for c in pcols)
                sql += f" PARTITION BY ({quoted_pcols})"
        sql += ";"
        return self.sql(sql)

    def push(
        self,
        branch_ref: str,
        *,
        to: Optional[str] = None,
        table: Optional[str] = None,
    ) -> Result:
        """Atomically push OCC-verified branch changes back to the upstream engine."""
        bref = _quote_ident(branch_ref, "branch_ref")
        sql = f"PUSH BRANCH {bref}"
        if to is not None:
            sql += f" TO {_quote_str(_validate_non_empty_str(to, 'to'), 'to')}"
        if table is not None:
            sql += f" TABLE {_quote_ident(table, 'table')}"
        sql += ";"
        return self.sql(sql)

    # ------------------------------------------------------------------
    # Zero-copy Arrow registration & write-back helpers
    # ------------------------------------------------------------------

    def register(self, name: str, obj: Any) -> _Registration:
        """Register a Polars, PyArrow, Pandas, or Arrow PyCapsule object as a SQL table.

        Scoped exclusively to this connection. Works both standalone
        (``conn.register("df", df)``) and as a context manager
        (``with conn.register("df", df): ...``).
        """
        reg_name = _validate_non_empty_str(name, "name")
        arrow_obj = _adapt_arrow_object(obj)
        self._core.register_arrow(reg_name, arrow_obj)
        return _Registration(self, reg_name)

    def unregister(self, name: str) -> None:
        """Unregister a previously registered Python/Arrow object (idempotent)."""
        reg_name = _validate_non_empty_str(name, "name")
        self._core.unregister(reg_name)

    def insert(self, table: str, df: Any, *, replace: bool = False) -> Result:
        """Write a DataFrame/Arrow table into ``table`` via zero-copy temp registration.

        Args:
            table: Target table name (existing table when ``replace=False``).
            df: Polars DataFrame/LazyFrame, PyArrow Table/RecordBatch, Pandas DataFrame,
                or any Arrow PyCapsule object.
            replace: If True, runs ``CREATE OR REPLACE TABLE <table> AS SELECT * FROM ...``;
                otherwise appends via ``INSERT INTO <table> SELECT * FROM ...``.
        """
        tbl_sql = _quote_table_name(table)
        tmp_name = f"__graft_py_tmp_{uuid.uuid4().hex}"
        tmp_sql = _quote_ident(tmp_name)
        with self.register(tmp_name, df):
            if replace:
                return self.sql(f"CREATE OR REPLACE TABLE {tbl_sql} AS SELECT * FROM {tmp_sql};")
            return self.sql(f"INSERT INTO {tbl_sql} SELECT * FROM {tmp_sql};")

    def upsert(self, table: str, df: Any, *, keys: Union[str, Sequence[str]]) -> Result:
        """Delete matching rows by ``keys`` and insert rows from ``df`` atomically.

        Compatible with both native DuckDB tables and Graft mounted overlay tables.
        """
        tbl_sql = _quote_table_name(table)
        if isinstance(keys, str):
            key_list = [k.strip() for k in keys.split(",") if k.strip()]
        else:
            key_list = [_validate_non_empty_str(k.strip(), "keys") for k in keys]
        if not key_list:
            raise ValueError("keys must contain at least one key column name")

        # Materialize single-use RecordBatchReader since upsert scans the source twice.
        if type(df).__name__ == "RecordBatchReader" and callable(getattr(df, "read_all", None)):
            df = df.read_all()

        tmp_name = f"__graft_py_tmp_{uuid.uuid4().hex}"
        tmp_sql = _quote_ident(tmp_name)
        predicates = " AND ".join(
            f"__graft_dst.{_quote_ident(k, 'keys')} IS NOT DISTINCT FROM __graft_src.{_quote_ident(k, 'keys')}"
            for k in key_list
        )
        delete_sql = (
            f"DELETE FROM {tbl_sql} AS __graft_dst "
            f"WHERE EXISTS (SELECT 1 FROM {tmp_sql} AS __graft_src WHERE {predicates});"
        )
        insert_sql = f"INSERT INTO {tbl_sql} SELECT * FROM {tmp_sql};"

        with self.register(tmp_name, df):
            started_tx = False
            try:
                self.sql("BEGIN TRANSACTION;")
                started_tx = True
            except RuntimeError as exc:
                if "within a transaction" not in str(exc).lower():
                    raise

            try:
                self.sql(delete_sql)
                res = self.sql(insert_sql)
                if started_tx:
                    self.sql("COMMIT;")
                return res
            except Exception:
                if started_tx:
                    try:
                        self.sql("ROLLBACK;")
                    except Exception:
                        pass
                raise

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Close this connection and release its registered Arrow objects (idempotent)."""
        self._core.close()

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        if self.is_closed:
            return f"Connection(path={self.path!r}, closed=True)"
        return f"Connection(path={self.path!r}, branch={self.current_branch!r}, sandbox={self.sandbox})"
