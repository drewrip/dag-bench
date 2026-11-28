#!/usr/bin/env python3
"""Generates the microbenchmark projects m01..m08 (see README.md, Microbenchmarks).

Every micro is one view `common_node` (a table with DAGBENCH_MICRO_COMMON=table / var
micro_common: table) feeding sink tables sink_1..sink_16 (the first N enabled:
DAGBENCH_MICRO_SINKS / var micro_sinks, default 3; macros/dagbench/micro_sinks.sql).
All views derive from TPC-H Q15, the one TPC-H query built on a view
(`revenue0`, per-supplier revenue) that is read more than once:

    Q15 revenue0:  select l_suppkey as supplier_no,
                          sum(l_extendedprice * (1 - l_discount)) as total_revenue
                   from lineitem
                   where l_shipdate in one quarter
                   group by supplier_no

The core is revenue0 without its GROUP BY (one row per lineitem), without the
one-quarter filter (so the per-supplier view is ~1/600 of the per-lineitem one
rather than ~1/21), and joined to orders (so even the cheap large view does
work). Three switches, one per axis of the design space:

  (c) cost      expensive: add a per-supplier rolling window over the core
  (a) size      small: Q15's `group by supplier_no` (~0.17% of lineitem)
  (b) sinks     well: sink k keeps   supplier_no     between 5k-4 and 5k  (5 suppliers)
                poor: sink k keeps   supplier_no not between 5k-4 and 5k  (all but 5)

Both sink filters are on the group / partition key, so both are pushed below
A's aggregate and window; the "well" filter removes almost all of A's work, the
"poor" one almost none. Each sink is a one-row aggregate (count and revenue,
plus the rolling peak for expensive views).

Usage: python -m utils.micro_gen   (rewrites projects/m0*/ generated files)
"""
from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROJECTS = ROOT / "projects"
MAX_SINKS = 16
RANGE = 5  # suppliers per sink

CORE = """select l.l_suppkey as supplier_no, l.l_orderkey, l.l_linenumber, o.o_orderdate,
           cast(l.l_extendedprice * (1 - l.l_discount) as double precision) as revenue
    from {{ source('tpch', 'lineitem') }} l
    join {{ source('tpch', 'orders') }} o on l.l_orderkey = o.o_orderkey"""

ROLLING = """select *,
           sum(revenue) over (partition by supplier_no
                              order by o_orderdate, l_orderkey, l_linenumber
                              rows between 99 preceding and current row) as rolling_revenue
    from core"""


def view_sql(size: str, cost: str) -> str:
    head = "{{ config(materialized=dagbench_micro_common_materialization()) }}\n"
    ctes = [f"core as (\n    {CORE}\n)"]
    rows = "core"
    if cost == "expensive":
        ctes.append(f"rolling as (\n    {ROLLING}\n)")
        rows = "rolling"
    if size == "large":
        body = f"select * from {rows}"
    else:
        extra = ",\n       max(rolling_revenue) as rolling_revenue" if cost == "expensive" else ""
        body = (f"select supplier_no,\n       count(*) as n,\n       sum(revenue) as total_revenue{extra}\n"
                f"from {rows}\ngroup by supplier_no")
    return head + "with " + ",\n".join(ctes) + "\n" + body + "\n"


def sink_sql(k: int, size: str, sinks: str, cost: str) -> str:
    lo, hi = RANGE * (k - 1) + 1, RANGE * k
    neg = "not " if sinks == "poor" else ""
    rev = "total_revenue" if size == "small" else "revenue"
    extra = ", max(rolling_revenue) as rolling_revenue" if cost == "expensive" else ""
    return (f"{{{{ config(enabled=dagbench_micro_sink_enabled({k})) }}}}\n"
            f"select count(*) as n, sum({rev}) as {rev}{extra}\n"
            f"from {{{{ ref('common_node') }}}}\n"
            f"where supplier_no {neg}between {lo} and {hi}\n")


@dataclass
class Micro:
    num: int
    size: str
    sinks: str
    cost: str

    @property
    def name(self) -> str:
        return f"m{self.num:02d}_{self.size}_{self.sinks}_{self.cost}"


MICROS = [Micro(i + 1, size, sinks, cost)
          for i, (size, sinks, cost) in enumerate(
              (s, b, c) for s in ("small", "large") for b in ("well", "poor") for c in ("cheap", "expensive"))]

CELL_TEXT = {
    "size": {"small": "Q15's group by supplier_no: one row per supplier (~0.17% of lineitem)",
             "large": "one row per lineitem"},
    "sinks": {"well": f"each sink keeps {RANGE} suppliers (supplier_no between ...), pushed below A",
              "poor": f"each sink drops {RANGE} suppliers (supplier_no not between ...): pushed below A but saves ~nothing"},
    "cost": {"cheap": "lineitem join orders", "expensive": "lineitem join orders + a per-supplier rolling window"},
}


# --------------------------------------------------------------------------
# Boilerplate
# --------------------------------------------------------------------------

def dbt_project_yml(m: Micro) -> str:
    return f"""name: '{m.name}'
version: '1.0.0'
config-version: 2
profile: '{m.name}'
model-paths: ["models"]
# ../../macros: shared Snowflake portability macros + micro sink fan-out
macro-paths: ["macros", "../../macros"]
target-path: "target"
clean-targets: ["target", "dbt_packages"]

# Renders only on the snowflake target (statement timeouts); empty elsewhere.
on-run-start:
  - "{{{{ dagbench_sf_session() }}}}"

# Generated by utils/micro_gen.py; edit the generator, not the models.
# Sink fan-out: DAGBENCH_MICRO_SINKS=N or --vars '{{micro_sinks: N}}' (1..16, default 3).
models:
  +pre-hook: "{{{{ dagbench_sf_session() }}}}"
  {m.name}:
    +materialized: table
"""


def profiles_yml(m: Micro) -> str:
    return f"""{m.name}:
  target: "{{{{ env_var('DBT_TARGET', 'dev') }}}}"
  outputs:
    dev:
      type: duckdb
      path: "data/warehouse.duckdb"
      threads: 16
    postgres:
      type: postgres
      host: "{{{{ env_var('DAGBENCH_PG_HOST', '0.0.0.0') }}}}"
      user: runner
      password: password
      port: "{{{{ env_var('DAGBENCH_PG_PORT', '5432') | as_number }}}}"
      dbname: benchmark
      schema: micro_{m.name}
      threads: 16
    # Reference DuckDB build over the tiny input for the Snowflake comparison
    # (utils/snowflake_tiny.py). Same file name as dev, so compiled SQL matches.
    duckdb_tiny:
      type: duckdb
      path: "data/tiny/warehouse.duckdb"
      threads: 16
    # Logic checks only, over tiny data. Run every command through
    # `python -m utils.snowflake_budget run -- ...`; that is the
    # only thing that sets DAGBENCH_SF_PRIVATE_KEY_PATH (key-pair auth, a path)
    # or DAGBENCH_SF_TOKEN (the PAT), and DAGBENCH_SF_ACCOUNT / USER / ROLE /
    # WAREHOUSE / DATABASE (see utils/snowflake_secret.py).
    snowflake:
      type: snowflake
      account: "{{{{ env_var('DAGBENCH_SF_ACCOUNT') }}}}"
      user: "{{{{ env_var('DAGBENCH_SF_USER') }}}}"
      private_key_path: "{{{{ env_var('DAGBENCH_SF_PRIVATE_KEY_PATH', '') }}}}"
      password: "{{{{ env_var('DAGBENCH_SF_TOKEN', '') }}}}"
      role: "{{{{ env_var('DAGBENCH_SF_ROLE') }}}}"
      warehouse: "{{{{ env_var('DAGBENCH_SF_WAREHOUSE') }}}}"
      database: "{{{{ env_var('DAGBENCH_SF_DATABASE') }}}}"
      schema: DAGBENCH_{m.name.upper()}
      threads: 4
      query_tag: dagbench
      reuse_connections: true
      client_session_keep_alive: false
      connect_timeout: 60
"""


SOURCES_YML = """version: 2
sources:
  - name: tpch
    schema: "{{ 'main' if target.type == 'duckdb' else ('DAGBENCH_TPCH' if target.type == 'snowflake' else target.schema) }}"
    tables:
      - name: lineitem
      - name: orders
"""

PACKAGES_YML = """packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.3
"""

PACKAGE_LOCK_YML = """packages:
  - name: dbt_utils
    package: dbt-labs/dbt_utils
    version: 1.3.3
sha1_hash: 5ffdb7983bbd653b524c5344daf6cb5fd9eaf293
"""

GENERATE_DATA_PY = '''#!/usr/bin/env python3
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
'''

LOAD_POSTGRES_PY = '''#!/usr/bin/env python3
from pathlib import Path
import sys


def main() -> None:
    current = Path(__file__).resolve().parent
    root = current
    while root != root.parent and not (root / ".git").exists():
        root = root.parent
    sys.path.insert(0, str(root))

    from utils.postgres_bench_utils import load_project_sources_to_postgres

    load_project_sources_to_postgres(current, "data/warehouse.duckdb")


if __name__ == "__main__":
    main()
'''

LOAD_SNOWFLAKE_PY = '''#!/usr/bin/env python3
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
'''

NOT_EMPTY_SQL = """{% test not_empty(model) %}
{#
    Universal data quality check: the model must return at least one row.
    Fails (returns 1 row) when the model's result set is empty.
#}
select 1 as issue
from {{ model }}
having count(*) = 0

{% endtest %}
"""


def schema_yml(m: Micro) -> str:
    out = ["version: 2", "", "models:",
           "  - name: common_node",
           "    description: >",
           f"      VIEW shared by sinks sink_1..sink_16 (first N enabled). size={m.size}: {CELL_TEXT['size'][m.size]};",
           f"      sinks={m.sinks}: {CELL_TEXT['sinks'][m.sinks]};",
           f"      cost={m.cost}: {CELL_TEXT['cost'][m.cost]}.",
           "    meta:",
           f"      micro_cell: {{size: {m.size}, sinks: {m.sinks}, cost: {m.cost}}}",
           "    tests:",
           "      - not_empty", ""]
    for k in range(1, MAX_SINKS + 1):
        out += [f"  - name: sink_{k}",
                "    columns:",
                "      - name: n",
                "        tests:",
                "          - dbt_utils.accepted_range:",
                "              min_value: 1",
                ""]
    return "\n".join(out)


def generate(m: Micro) -> None:
    pdir = PROJECTS / m.name
    models = pdir / "models"
    if models.exists():
        shutil.rmtree(models)
    models.mkdir(parents=True)

    files = {
        "dbt_project.yml": dbt_project_yml(m),
        "profiles.yml": profiles_yml(m),
        "packages.yml": PACKAGES_YML,
        "package-lock.yml": PACKAGE_LOCK_YML,
        "generate_data.py": GENERATE_DATA_PY,
        "load_postgres.py": LOAD_POSTGRES_PY,
        "load_snowflake.py": LOAD_SNOWFLAKE_PY,
        "tests/generic/not_empty.sql": NOT_EMPTY_SQL,
        "models/sources.yml": SOURCES_YML,
        "models/common_node.sql": view_sql(m.size, m.cost),
        "models/schema.yml": schema_yml(m),
    }
    for k in range(1, MAX_SINKS + 1):
        files[f"models/sink_{k}.sql"] = sink_sql(k, m.size, m.sinks, m.cost)

    for rel, text in files.items():
        path = pdir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    for exe in ("generate_data.py", "load_postgres.py", "load_snowflake.py"):
        (pdir / exe).chmod(0o755)
    print(f"generated {m.name}")


def main() -> None:
    for m in MICROS:
        generate(m)


if __name__ == "__main__":
    main()
