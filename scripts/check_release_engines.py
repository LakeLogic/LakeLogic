"""Stop a release whose tests would run on a Polars or DuckDB that uv.lock does not name.

``release.bat`` upgrades uv.lock and then tests with whatever .venv holds. A new install of Core gets
the locked versions, so testing on others proves nothing about it. Only the two local engines are
checked: a full ``uv sync`` would replace the Spark packages the conformance run needs.

    python scripts/check_release_engines.py [path to uv.lock]
"""

from __future__ import annotations

import sys
import tomllib
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

ENGINES = ("polars", "polars-runtime-32", "duckdb")


def mismatches(lock: Path) -> list[tuple[str, str, str]]:
    """``(package, installed, locked)`` for every engine package that differs from the lock file."""
    locked = {p["name"]: p.get("version", "") for p in tomllib.loads(lock.read_text(encoding="utf-8"))["package"]}
    out = []
    for name in ENGINES:
        try:
            installed = version(name)
        except PackageNotFoundError:
            installed = "not installed"
        if name in locked and installed != locked[name]:
            out.append((name, installed, locked[name]))
    return out


def main(argv: list[str]) -> int:
    lock = Path(argv[0]) if argv else Path(__file__).resolve().parents[1] / "uv.lock"
    wrong = mismatches(lock)
    if not wrong:
        print("  Polars and DuckDB match uv.lock: " + ", ".join(f"{n} {version(n)}" for n in ENGINES))
        return 0
    print("ERROR: the tests would not run on the versions uv.lock names.")
    for name, installed, want in wrong:
        print(f"  {name}: installed {installed}, uv.lock {want}")
    pins = " ".join(f"{name}=={want}" for name, _, want in wrong)
    print("  Install them, then run the release again:")
    print(f'    uv pip install --python "{sys.executable}" --no-deps {pins}')
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
