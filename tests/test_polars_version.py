"""Core runs on Polars 1 and 2, and on the in-memory engine unless the user chose another."""

import os
import subprocess
import sys

import polars as pl
import pytest

from lakelogic.engines.polars_version import IS_POLARS_2, KEEP_EMPTY

SHOW = "import os; print(os.environ.get('POLARS_ENGINE_AFFINITY'))"


def _engine_after(code: str, **env: str) -> str:
    clean = {k: v for k, v in os.environ.items() if k != "POLARS_ENGINE_AFFINITY"}
    done = subprocess.run([sys.executable, "-c", code], env={**clean, **env}, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return done.stdout.strip().splitlines()[-1]


def test_the_in_memory_engine_is_the_default_on_polars_2():
    assert _engine_after(f"import lakelogic; {SHOW}") == ("in-memory" if IS_POLARS_2 else "None")


def test_an_engine_the_user_chose_is_kept():
    assert _engine_after(f"import lakelogic; {SHOW}", POLARS_ENGINE_AFFINITY="streaming") == "streaming"


@pytest.mark.skipif(not IS_POLARS_2, reason="engine choice only matters on Polars 2")
def test_an_engine_set_in_python_is_kept():
    code = f"import polars as pl; pl.Config.set_engine_affinity('streaming'); import lakelogic; {SHOW}"
    assert _engine_after(code) == "streaming"


def test_a_row_with_an_empty_list_survives_explode():
    out = pl.LazyFrame({"id": [1, 2], "v": [[], ["a"]]}, schema={"id": pl.Int64, "v": pl.List(pl.Utf8)})
    assert out.explode("v", **KEEP_EMPTY).collect().rows() == [(1, None), (2, "a")]
