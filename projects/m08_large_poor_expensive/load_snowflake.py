#!/usr/bin/env python3
"""All microbenchmarks read the same tiny TPC-H tables on Snowflake, in
DAGBENCH_TPCH (sources.yml points there). The first micro to load pays for it;
the others are free no-ops (same fingerprint)."""
from pathlib import Path
import sys


def main() -> None:
    root = Path(__file__).resolve().parent
    while root != root.parent and not (root / ".git").exists():
        root = root.parent
    sys.path.insert(0, str(root))

    from utils.snowflake_bench_utils import main_for

    main_for(__file__, schema="DAGBENCH_TPCH")


if __name__ == "__main__":
    main()
