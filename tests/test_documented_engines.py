"""The docs name only engines Core can run.

The docs told readers to use engine="pandas" long after it stopped being an engine (found 2026-12-29
in an outside review); anyone who followed them got "Unsupported engine: pandas".
"""

import re
from pathlib import Path

import pytest

from lakelogic import DataProcessor
from lakelogic.core.processor import SUPPORTED_ENGINES

ROOT = Path(__file__).resolve().parents[1]
# `lakelogic profile --engine` names where the table lives (databricks, fabric...), not what runs a contract.
PAGES = [
    ROOT / "README.md",
    *sorted(p for p in (ROOT / "docs").rglob("*.md") if "specs" not in p.parts and p.name != "profiling.md"),
]
CONTRACT = {
    "version": "1.0.0",
    "info": {"title": "t", "version": "1.0.0"},
    "model": {"fields": [{"name": "id", "type": "integer"}]},
}
# engine="x", --engine x, and the choices offered beside them: engine="polars",  # or "duckdb"
_CODE = re.compile(r"""\bengine\s*=\s*["'](\w+)["'][^\n]*|--engine\s+(\w+)""")


def _named(text):
    for hit in _CODE.finditer(text):
        yield hit.group(1) or hit.group(2)
        comment = hit.group(0).partition("#")[2]
        yield from re.findall(r"""["'](\w+)["']""", comment)


def test_every_engine_the_docs_use_can_run():
    allowed = {*SUPPORTED_ENGINES, "pyspark"}
    wrong = [
        f"{page.relative_to(ROOT).as_posix()}: {name}"
        for page in PAGES
        for name in _named(page.read_text(encoding="utf-8"))
        if name not in allowed
    ]
    assert not wrong, wrong


def test_the_reader_finds_an_engine_offered_in_a_comment():
    assert list(_named('engine="polars",  # or "duckdb", "pandas"')) == ["polars", "duckdb", "pandas"]


def test_every_supported_engine_is_in_the_api_and_cli_docs():
    for page, start in (("api.md", "- `engine` (str)"), ("cli.md", "| `--engine` |")):
        line = next(x for x in (ROOT / "docs" / page).read_text(encoding="utf-8").splitlines() if x.startswith(start))
        for engine in SUPPORTED_ENGINES:
            assert f"`{engine}`" in line, (page, engine)


@pytest.mark.parametrize("engine", ["pandas", "panda"])
def test_an_unknown_engine_says_what_to_use(engine):
    with pytest.raises(ValueError, match="Use one of: polars, duckdb, spark") as error:
        DataProcessor(engine=engine, contract=CONTRACT)
    assert ("can be passed to run()" in str(error.value)) == (engine == "pandas")


@pytest.mark.parametrize("engine", ["polars", "duckdb"])
def test_a_pandas_dataframe_is_accepted_as_input(engine):
    pd = pytest.importorskip("pandas")
    result = DataProcessor(engine=engine, contract=CONTRACT).run(pd.DataFrame({"id": [1, 2]}))
    assert type(result.good).__module__.startswith("polars")
    assert len(result.good) == 2
