#!/usr/bin/env python3
"""TPC-H source data for the microbenchmarks (m01-m08), from DuckDB's tpch
extension (`CALL dbgen(sf=...)`, the reference TPC-H generator).

  python -m utils.tpch_data <sf> [out.duckdb]

Builds dbgen/.cache/tpch_sf<sf>.duckdb once per scale (all eight TPC-H tables;
the micros read lineitem and orders) and copies it to `out` (default
data/warehouse.duckdb, relative to the working directory). The tpch extension
is installed on first use, which needs network access once.
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / "dbgen" / ".cache"


def cache_path(sf: float) -> Path:
    return CACHE / f"tpch_sf{str(float(sf)).replace('.', '_')}.duckdb"


def build(sf: float) -> Path:
    path = cache_path(sf)
    if path.exists():
        return path
    CACHE.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp.duckdb")
    tmp.unlink(missing_ok=True)
    con = duckdb.connect(str(tmp))
    con.execute("install tpch")
    con.execute("load tpch")
    con.execute(f"call dbgen(sf={float(sf)})")
    con.execute("checkpoint")
    con.close()
    tmp.rename(path)
    print(f"generated {path.relative_to(ROOT)}")
    return path


def main(argv: list[str]) -> None:
    sf = float(argv[1]) if len(argv) > 1 else 1.0
    out = Path(argv[2]) if len(argv) > 2 else Path("data/warehouse.duckdb")
    src = build(sf)
    out.parent.mkdir(parents=True, exist_ok=True)
    for stale in (out, out.with_suffix(".duckdb.wal")):
        stale.unlink(missing_ok=True)
    shutil.copy2(src, out)
    print(f"using {src.relative_to(ROOT)} -> {out}")


if __name__ == "__main__":
    main(sys.argv)
