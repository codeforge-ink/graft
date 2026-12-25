"""Shared fixtures and Iceberg v2 test helpers for the graftdb test suite."""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Sequence


def path_to_file_uri(path: os.PathLike[str] | str) -> str:
    norm = os.path.abspath(str(path)).replace("\\", "/")
    if len(norm) >= 2 and norm[1] == ":":
        return "file:///" + norm
    return "file://" + norm


def init_empty_iceberg_v2_table(
    table_dir: os.PathLike[str] | str,
    fields: Sequence[Dict[str, Any]],
    pk_field_ids: Sequence[int],
) -> Path:
    """Create a minimal valid Apache Iceberg v2 metadata directory on local disk."""
    root = Path(table_dir)
    meta_dir = root / "metadata"
    data_dir = root / "data"
    meta_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    meta = {
        "format-version": 2,
        "table-uuid": str(uuid.uuid4()),
        "location": path_to_file_uri(root),
        "last-sequence-number": 0,
        "last-updated-ms": int(time.time() * 1000),
        "last-column-id": max(int(f["id"]) for f in fields),
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "identifier-field-ids": list(pk_field_ids),
                "fields": list(fields),
            }
        ],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"created-by": "graftdb-pytest"},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
    }
    meta_file = meta_dir / "v1.metadata.json"
    meta_file.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    (meta_dir / "version-hint.text").write_text("1", encoding="utf-8")
    return root


def snapshot_dir_hashes(root: os.PathLike[str] | str) -> Dict[str, str]:
    """Return a deterministic mapping of relative file path -> SHA-256 hex digest."""
    base = Path(root)
    result: Dict[str, str] = {}
    if not base.exists():
        return result
    for p in sorted(base.rglob("*")):
        if p.is_file():
            rel = p.relative_to(base).as_posix()
            result[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return result


def seed_iceberg_table_via_graftdb(
    table_dir: Path,
    table_name: str,
    seed_store: Path,
    insert_sql: str,
) -> str:
    """Seed an already-initialized empty Iceberg v2 table using graftdb PUSH BRANCH."""
    import graftdb

    uri = f"iceberg://{table_dir.as_posix()}?table={table_name}"
    with graftdb.connect(str(seed_store), mount=uri) as db:
        db.create_branch("seed")
        db.use_branch("seed")
        db.sql(insert_sql)
        db.commit("seed initial rows")
        push_res = db.push("seed")
        rows = push_res.fetchall()
        assert rows and any("PUSHED" in str(cell) for row in rows for cell in row), f"Unexpected push result: {rows}"
    return uri
