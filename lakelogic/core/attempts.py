"""One attempt at loading one table, when the table has a time limit.

A thread cannot be killed, so a table that passes its limit keeps running in the background. Without
this, a retry ran beside it and both wrote: three attempts at a slow append loaded every row three
times (2026-12-31). An attempt therefore asks before its first write:

* it was given up on before it wrote anything: it stops there, so a retry is safe;
* it had already started writing: it is left to finish, and the table is NOT retried.
"""

from __future__ import annotations

import threading
from typing import Optional

_current = threading.local()


class AttemptAbandoned(Exception):
    """The table passed its time limit before this attempt wrote anything, so it stops here."""


class Attempt:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.writing = False
        self.abandoned = False

    def begin_write(self) -> None:
        with self._lock:
            if self.abandoned and not self.writing:
                raise AttemptAbandoned("The table passed its time limit, so this attempt did not write.")
            self.writing = True

    def give_up(self) -> bool:
        """The limit has passed. True when nothing was written, so the table may be tried again."""
        with self._lock:
            self.abandoned = True
            return not self.writing


def attach(attempt: Optional[Attempt]) -> None:
    """Make ``attempt`` the one this thread is working on."""
    _current.attempt = attempt


def current() -> Optional[Attempt]:
    return getattr(_current, "attempt", None)


def begin_write() -> None:
    """Call before the first write of a load. Does nothing for a table with no time limit."""
    attempt = current()
    if attempt is not None:
        attempt.begin_write()
