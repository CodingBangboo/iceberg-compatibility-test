"""One runner per Compose project (Step 9, RL-0091).

Every table a case uses lives in the project's single catalog and warehouse, and case
fixtures reuse fixed names (``wg.t``). Two runners on one stack therefore contaminate
each other: Step 8 recorded a FAIL_UNSAFE_REJECTION and a FAIL_CORRECTNESS that were
nothing but a second runner's DROP/CREATE. Isolation depended on the operator.

The lock is an exclusive, non-blocking ``flock`` on a per-project file in a host-wide
directory, so it covers runners started from different worktrees too. It is released
by the kernel when the process exits, however it exits; there is nothing to clean up.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import tempfile
from pathlib import Path


class StackBusy(RuntimeError):
    pass


def lock_dir() -> Path:
    path = Path(os.environ.get("ICEBERG_COMPAT_LOCK_DIR")
                or Path(tempfile.gettempdir()) / "iceberg-compat-stack-locks")
    path.mkdir(parents=True, exist_ok=True)
    return path


@contextlib.contextmanager
def hold(project: str, purpose: str = ""):
    path = lock_dir() / f"{project}.lock"
    handle = open(path, "a+")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.seek(0)
            holder = handle.read().strip() or "another process"
            raise StackBusy(
                f"stack '{project}' is in use by {holder}; one runner per stack "
                "(RL-0091). Use another --project for concurrent work") from None
        handle.seek(0)
        handle.truncate()
        handle.write(f"pid {os.getpid()} {purpose}".strip())
        handle.flush()
        yield path
    finally:
        handle.close()
