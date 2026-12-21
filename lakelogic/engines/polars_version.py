"""What differs between Polars 1 and Polars 2, kept in one place."""

from __future__ import annotations

import inspect
import os
from typing import Any, Dict

import polars as pl

IS_POLARS_2 = int(pl.__version__.split(".")[0]) >= 2

#: ``explode`` keeps a row whose list is empty. Polars 2 drops it unless told otherwise, and an early
#: Polars 1 has no such option (it always keeps the row).
KEEP_EMPTY: Dict[str, Any] = (
    {"empty_as_null": True} if "empty_as_null" in inspect.signature(pl.LazyFrame.explode).parameters else {}
)


def prefer_in_memory_engine() -> None:
    """Run Polars 2 on its in-memory engine, as Polars 1 does, unless the user chose an engine.

    The streaming engine Polars 2 starts with does not keep row order, so a "first value" taken after
    a lookup could differ between runs. POLARS_ENGINE_AFFINITY or ``pl.Config.set_engine_affinity``
    overrides this. The setting belongs to Polars, so it applies to the whole Python process.
    """
    if not IS_POLARS_2 or os.environ.get("POLARS_ENGINE_AFFINITY"):
        return
    try:
        from polars.config import get_engine_affinity_override

        if get_engine_affinity_override() is not None:
            return
    except ImportError:
        pass
    pl.Config.set_engine_affinity("in-memory")
