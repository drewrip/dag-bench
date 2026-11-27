#!/usr/bin/env python3
"""Measures the microbenchmarks m01..m08 on DuckDB: inline A vs materialize A.

  python -m utils.micro_measure [--sf 1.0] [--reps 3] [--out micro_measure.json] [project ...]

For each micro it compiles all 16 sinks (DAGBENCH_MICRO_SINKS=16, dev target,
into target/measure), then runs the compiled SQL directly against the dbgen
TPC-H cache at the given scale (dbgen/.cache/tpch_sf<sf>.duckdb, built on demand, attached read-only):

  inline:      create view common_node;  create table sink_1 .. sink_16  (each sink recomputes A)
  materialize: create table common_node; create table sink_1 .. sink_16  (sinks read A)

Statements run one at a time, in a scratch database named `warehouse` (so the
compiled "warehouse"."main".* names resolve), with DuckDB's default threads.
Each strategy is repeated --reps times and the median per statement is kept.
The total for fan-out N is A + the first N sinks, so a single run gives every N.
It also records the cell metrics shown in micros_report.html: |A| / |lineitem|, the time to
compute A without writing it (every column consumed), and that compute time
relative to a full scan of lineitem. --metrics-only records just those.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import duckdb
import yaml

ROOT = Path(__file__).resolve().parent.parent
DBT = ROOT / ".venv" / "bin" / "dbt"
N_REPORT = [1, 2, 3, 4, 8, 16]


def micro_projects() -> list[str]:
    ps = [p.strip("/").split("/")[-1] for p in yaml.safe_load((ROOT / "projects.yaml").read_text())]
    return [p for p in ps if p.startswith("m")]


def compiled_nodes(project: str) -> tuple[dict, list[dict]]:
    pdir = ROOT / "projects" / project
    env = os.environ | {"DAGBENCH_MICRO_SINKS": "16"}
    subprocess.run([str(DBT), "compile", "-q", "--target", "dev", "--target-path", "target/measure"],
                   cwd=pdir, env=env, check=True, stdout=subprocess.DEVNULL)
    manifest = json.loads((pdir / "target" / "measure" / "manifest.json").read_text())
    models = [n for n in manifest["nodes"].values()
              if n["resource_type"] == "model" and n["package_name"] == project]
    view = next(n for n in models if n["name"] == "common_node")
    sinks = sorted((n for n in models if n["name"].startswith("sink_")), key=lambda n: int(n["name"][5:]))
    return view, sinks


def rewrite(sql: str) -> str:
    for t in ("lineitem", "orders"):
        sql = sql.replace(f'"warehouse"."main"."{t}"', f'"src"."main"."{t}"')
    return sql


def timed(con, sql: str) -> float:
    t = time.perf_counter()
    con.execute(sql)
    return time.perf_counter() - t


def run_strategy(con, view: dict, sinks: list[dict], materialize: bool) -> dict:
    a = view["name"]
    for s in sinks:
        con.execute(f'drop table if exists main."{s["name"]}"')
    existing = con.execute("select table_type from information_schema.tables "
                           "where table_catalog = 'warehouse' and table_schema = 'main' and table_name = ?",
                           [a]).fetchone()
    if existing:
        con.execute(f'drop {"view" if existing[0] == "VIEW" else "table"} main."{a}"')
    kind = "table" if materialize else "view"
    out = {"A": timed(con, f'create {kind} main."{a}" as {rewrite(view["compiled_code"])}')}
    for s in sinks:
        out[s["name"]] = timed(con, f'create table main."{s["name"]}" as {rewrite(s["compiled_code"])}')
    return out


def measure(project: str, src: Path, reps: int, workdir: Path, metrics_only: bool = False) -> dict:
    view, sinks = compiled_nodes(project)
    db = workdir / "warehouse.duckdb"
    if db.exists():
        db.unlink()
    con = duckdb.connect(str(db))
    con.execute(f"attach '{src}' as src (read_only)")
    readings = con.execute("select count(*) from src.main.lineitem").fetchone()[0]
    scan = min(timed(con, "select count(*), sum(l_suppkey + l_extendedprice + l_discount) "
                          "from src.main.lineitem") for _ in range(3))

    a_sql = rewrite(view["compiled_code"])
    compute = statistics.median(timed(con, f"select sum(hash(x)) from ({a_sql}) x") for _ in range(reps))
    if metrics_only:
        a_rows = con.execute(f"select count(*) from ({a_sql}) x").fetchone()[0]
        con.close()
        db.unlink()
        return {"project": project, "view": view["name"], "readings": readings, "scan_s": scan,
                "a_rows": a_rows, "a_fraction": a_rows / readings, "a_compute_s": compute}

    runs = {"inline": [], "materialize": []}
    for _ in range(reps):
        for strat in ("inline", "materialize"):
            runs[strat].append(run_strategy(con, view, sinks, strat == "materialize"))
    med = {s: {k: statistics.median(r[k] for r in rs) for k in rs[0]} for s, rs in runs.items()}

    a_rows = con.execute(f'select count(*) from main."{view["name"]}"').fetchone()[0]  # table after last run
    sink_rows = {s["name"]: con.execute(f'select count(*) from main."{s["name"]}"').fetchone()[0] for s in sinks}
    # Inlined A's cost: the view is free to create, so the materialize run's A is the compute+write time.
    names = [s["name"] for s in sinks]
    totals = {}
    for n in range(1, len(names) + 1):
        inline = med["inline"]["A"] + sum(med["inline"][k] for k in names[:n])
        mat = med["materialize"]["A"] + sum(med["materialize"][k] for k in names[:n])
        totals[n] = {"inline": inline, "materialize": mat, "winner": "inline" if inline <= mat else "materialize"}
    con.close()
    db.unlink()
    return {"project": project, "view": view["name"], "readings": readings, "scan_s": scan,
            "a_rows": a_rows, "a_fraction": a_rows / readings, "a_compute_s": compute,
            "a_ctas_s": med["materialize"]["A"],
            "sinks": {k: {"inline_s": med["inline"][k], "materialized_s": med["materialize"][k],
                          "rows": sink_rows[k]} for k in names},
            "totals": totals}


def report(results: list[dict]) -> str:
    lines = ["| Micro | \\|A\\| | \\|A\\|/lineitem | A compute | compute / scan | A CTAS | mean sink inline | mean sink on table | "
             + " | ".join(f"N={n} inline / mat" for n in N_REPORT) + " | crossover |",
             "|" + "---|" * (9 + len(N_REPORT))]
    for r in results:
        if "sinks" not in r:
            lines.append(f"| {r['project']} | {r['a_rows']:,} | {r['a_fraction']:.2%} | {r['a_compute_s']:.2f}s | "
                         f"{r['a_compute_s'] / r['scan_s']:.0f}x |" + " |" * (4 + len(N_REPORT)))
            continue
        s = r["sinks"].values()
        cells = []
        for n in N_REPORT:
            t = r["totals"][n] if n in r["totals"] else r["totals"][str(n)]
            mark = "**I**" if t["winner"] == "inline" else "**M**"
            cells.append(f"{t['inline']:.2f} / {t['materialize']:.2f} {mark}")
        winners = [r["totals"][k]["winner"] for k in sorted(r["totals"], key=int)]
        flips = [i + 1 for i in range(1, len(winners)) if winners[i] != winners[i - 1]]
        cross = ", ".join(f"N={f}" for f in flips) or "none"
        lines.append(f"| {r['project']} | {r['a_rows']:,} | {r['a_fraction']:.2%} | "
                     f"{r['a_compute_s']:.2f}s | {r['a_compute_s'] / r['scan_s']:.0f}x | {r['a_ctas_s']:.2f}s | {statistics.mean(x['inline_s'] for x in s):.3f}s | "
                     f"{statistics.mean(x['materialized_s'] for x in s):.3f}s | " + " | ".join(cells) + f" | {cross} |")
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("projects", nargs="*", help="default: every m* project in projects.yaml")
    ap.add_argument("--sf", default="10.0", help="TPC-H scale factor (default 10)")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--out", default="micro_measure.json")
    ap.add_argument("--workdir", default=None, help="scratch directory (default: a temp dir)")
    ap.add_argument("--metrics-only", action="store_true",
                    help="only |A| and A's compute time (no inline/materialize runs)")
    args = ap.parse_args()

    from utils.tpch_data import build
    src = build(float(args.sf))
    projects = args.projects or micro_projects()
    results = []
    with tempfile.TemporaryDirectory(dir=args.workdir) as tmp:
        for p in projects:
            t = time.perf_counter()
            results.append(measure(p, src, args.reps, Path(tmp), args.metrics_only))
            print(f"measured {p} in {time.perf_counter() - t:.0f}s", flush=True)
    Path(args.out).write_text(json.dumps({"sf": args.sf, "reps": args.reps, "results": results}, indent=1))
    print(report(results))


if __name__ == "__main__":
    main()
