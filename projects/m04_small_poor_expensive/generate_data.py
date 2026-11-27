#!/usr/bin/env python3
"""TPC-H data from DuckDB's tpch extension, cached per scale in dbgen/.cache."""
import sys
from pathlib import Path


def main() -> None:
    root = next(parent for parent in Path(__file__).resolve().parents if (parent / "dbgen").is_dir())
    sys.path.insert(0, str(root))

    from utils.tpch_data import main as tpch_main

    tpch_main([sys.argv[0], sys.argv[1] if len(sys.argv) > 1 else "1"])


if __name__ == "__main__":
    main()
