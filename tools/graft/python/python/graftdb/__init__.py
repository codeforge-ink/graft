"""In-process Python + Arrow zero-copy SDK for Graft."""

from __future__ import annotations

from typing import Optional, Sequence, Union

from . import _graft_core
from .connection import Connection
from .result import Result

GraftError = _graft_core.GraftError
__version__: str = getattr(_graft_core, "__version__", "0.1.0")


def connect(
    path: str = ":memory:",
    *,
    branch: str = "main",
    create_branch: bool = False,
    mount: Optional[Union[str, Sequence[str]]] = None,
    mount_schema: Optional[str] = None,
    sandbox: bool = False,
) -> Connection:
    """Open an in-process connection to a Graft database store.

    Multiple connections opened against the same persistent ``.graft`` store path
    automatically share one in-process Graft engine without file-lock conflicts,
    while each connection stays pinned to its own Copy-on-Write branch.

    Args:
        path: Store path (e.g. ``"./quant.graft"``) or ``":memory:"`` for an
            isolated in-memory instance.
        branch: Branch to pin this connection to (default ``"main"``).
        create_branch: If True, create ``branch`` before pinning when it does not
            exist yet.
        mount: Optional upstream URI string (or sequence of URIs) to mount before
            applying sandbox lockdown (only mounted when the store has no mounted
            tables yet).
        mount_schema: Optional upstream schema override for initial ``mount``.
        sandbox: If True, enable Graft sandbox guardrails (blocks ``MOUNT``,
            ``PUSH BRANCH``, ``COPY ... TO``, ``EXPORT DATABASE``, and external
            file access while permitting mounted reads and local CoW DML/DDL).

    Returns:
        A ``Connection`` pinned to ``branch``.
    """
    return Connection._connect(
        path=path,
        branch=branch,
        create_branch=create_branch,
        mount=mount,
        mount_schema=mount_schema,
        sandbox=sandbox,
    )


__all__ = [
    "Connection",
    "GraftError",
    "Result",
    "__version__",
    "connect",
]
