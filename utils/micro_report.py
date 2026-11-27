#!/usr/bin/env python3
"""Renders micros_report.html: how each microbenchmark m01..m08 is built from
TPC-H Q15, and the evidence that it sits in its cell of the design space.

  python -m utils.micro_report [--measure micro_measure.json] [--out micros_report.html]

Evidence per micro:
  - size:  |A| vs |lineitem| (from the measurement run);
  - cost:  A's operators (EXPLAIN of A) and its compute time vs a lineitem scan;
  - sinks: where the sink filter lands in the inlined plan (EXPLAIN of sink_1 with
           A inlined) and how many lineitem rows it keeps (on the measured scale);
  - outcome: inline vs materialized totals for N = 1..16.
Plans come from each project's sf=0.01 build (data/warehouse.duckdb), compiled
with all 16 sinks; selectivities from dbgen/.cache/tpch_sf<sf>.duckdb.
"""
from __future__ import annotations

import argparse
import html
import json
import os
import subprocess
from pathlib import Path

import duckdb

from utils.micro_gen import CORE, MICROS, RANGE, sink_sql, view_sql
from utils.tpch_data import cache_path

ROOT = Path(__file__).resolve().parent.parent
DBT = ROOT / ".venv" / "bin" / "dbt"
KEEP_INFO = ("Table", "Filters", "Groups", "Conditions")


def compiled(project: str) -> tuple[str, str]:
    pdir = ROOT / "projects" / project
    subprocess.run([str(DBT), "compile", "-q", "--target-path", "target/report"], cwd=pdir, check=True,
                   env=os.environ | {"DAGBENCH_MICRO_SINKS": "16"}, stdout=subprocess.DEVNULL)
    base = pdir / "target" / "report" / "compiled" / project / "models"
    return (base / "common_node.sql").read_text(), (base / "sink_1.sql").read_text()


def plan_tree(con, sql: str) -> list[tuple[int, str, str]]:
    root = json.loads(con.execute("explain (format json) " + sql).fetchall()[0][1])[0]
    out = []

    def walk(n, d):
        name = n["name"]
        info = n.get("extra_info", {})
        if name == "PROJECTION":  # noise
            for ch in n["children"]:
                walk(ch, d)
            return
        detail = "; ".join(f"{k}: {info[k]}" for k in KEEP_INFO if info.get(k))
        out.append((d, name, detail))
        for ch in n["children"]:
            walk(ch, d + 1)
    walk(root, 0)
    return out


def evidence(m, measure: dict, sel: dict) -> dict:
    pdir = ROOT / "projects" / m.name
    a_sql, s_sql = compiled(m.name)
    con = duckdb.connect(str(pdir / "data" / "warehouse.duckdb"), read_only=True)
    inlined = s_sql.replace('"warehouse"."main"."common_node"', f"({a_sql}) as common_node")
    plan_a = plan_tree(con, a_sql)
    plan_s = plan_tree(con, inlined)
    con.close()
    ops_a = {name for _, name, _ in plan_a}
    names = [n for _, n, _ in plan_s]
    scan = next(i for i, (_, n, d) in enumerate(plan_s) if n == "SEQ_SCAN" and "lineitem" in d)
    blockers = [n for n in names[:scan] if n in ("WINDOW", "HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY", "HASH_JOIN")]
    filter_ops = [n for _, n, _ in plan_s if n == "FILTER"]
    return {"plan_a": plan_a, "plan_s": plan_s, "window": "WINDOW" in ops_a,
            "pushed": "l_suppkey" in plan_s[scan][2] and not filter_ops, "below": blockers,
            "kept": sel[m.sinks], "measure": measure}


def svg_curve(totals: dict) -> str:
    ns = sorted(int(k) for k in totals)
    inl = [totals[str(n)]["inline"] if str(n) in totals else totals[n]["inline"] for n in ns]
    mat = [totals[str(n)]["materialize"] if str(n) in totals else totals[n]["materialize"] for n in ns]
    w, h, pad = 360, 170, 34
    top = max(inl + mat) * 1.08
    x = lambda n: pad + (n - 1) * (w - pad - 10) / 15
    y = lambda v: h - pad + 6 - v / top * (h - pad - 10)
    line = lambda vals: " ".join(f"{x(n):.1f},{y(v):.1f}" for n, v in zip(ns, vals))
    ticks = "".join(f'<text x="{x(n):.1f}" y="{h - 12}" class="tick">{n}</text>' for n in (1, 4, 8, 12, 16))
    yt = "".join(f'<text x="2" y="{y(v) + 3:.1f}" class="tick">{v:.0f}s</text>' for v in (0, top / 2, top / 1.08))
    return (f'<svg viewBox="0 0 {w} {h}" class="chart"><line x1="{pad}" y1="{y(0):.1f}" x2="{w - 10}" y2="{y(0):.1f}" class="axis"/>'
            f'<polyline points="{line(inl)}" class="inl"/><polyline points="{line(mat)}" class="mat"/>{ticks}{yt}'
            f'<text x="{w / 2 - 30}" y="{h}" class="tick">sinks N</text></svg>')


def highlight(sql: str, base: str) -> str:
    base_lines = {l.strip() for l in base.splitlines()}
    out = []
    for line in sql.splitlines():
        cls = "" if line.strip() in base_lines or not line.strip() else ' class="add"'
        out.append(f"<span{cls}>{html.escape(line)}</span>")
    return "\n".join(out)


def plan_html(plan) -> str:
    rows = []
    for d, name, detail in plan:
        cls = " hot" if ("l_suppkey" in detail or name == "FILTER") else ""
        cls += " big" if name in ("WINDOW", "HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY") else ""
        rows.append(f'<div class="op{cls}" style="margin-left:{d * 14}px">{name}'
                    + (f' <span class="det">{html.escape(detail)}</span>' if detail else "") + "</div>")
    return "".join(rows)


CSS = """
body{font:15px/1.5 system-ui,sans-serif;max-width:1150px;margin:2em auto;padding:0 1em;color:#1d2330}
h1{margin-bottom:.2em} h2{margin-top:2em;border-bottom:2px solid #dde3ea;padding-bottom:.2em}
code,pre{font:13px/1.45 ui-monospace,Menlo,monospace} pre{background:#f6f8fa;border:1px solid #e3e8ee;border-radius:6px;padding:.8em;overflow-x:auto;margin:.4em 0}
pre .add{background:#fff3c4;display:inline-block;width:100%}
table{border-collapse:collapse;margin:.6em 0} th,td{border:1px solid #dde3ea;padding:.3em .6em;text-align:left;vertical-align:top}
th{background:#f1f4f8} .cube td{text-align:center;min-width:9em}
.card{border:1px solid #dde3ea;border-radius:10px;padding:1em 1.2em;margin:1.4em 0;box-shadow:0 1px 3px #0001}
.card h3{margin:.1em 0 .5em} .tag{display:inline-block;border-radius:4px;padding:0 .45em;margin-right:.3em;font-size:12px;font-weight:600}
.small,.large{background:#e5efff;color:#1c4fa3} .well,.poor{background:#e6f6ea;color:#1d6b33} .cheap,.expensive{background:#fdeee4;color:#9a4510}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:1em} .proof td:first-child{font-weight:600;white-space:nowrap}
.op{font:12.5px ui-monospace,monospace;padding:1px 0} .op .det{color:#5b6573} .op.hot{background:#fff3c4} .op.big{font-weight:700}
.chart{width:100%;max-width:380px} .chart .inl{fill:none;stroke:#2a78d6;stroke-width:2.2} .chart .mat{fill:none;stroke:#e0662c;stroke-width:2.2}
.chart .axis{stroke:#999} .chart .tick{font-size:10px;fill:#666} .legend span{font-weight:600}
.ok{color:#1d6b33;font-weight:700} .muted{color:#5b6573;font-size:13px}
"""


def render(measure_path: Path, out: Path) -> None:
    data = json.loads(measure_path.read_text())
    sf = float(data["sf"])
    by_project = {r["project"]: r for r in data["results"]}

    con = duckdb.connect(str(cache_path(sf)), read_only=True)
    total = con.execute("select count(*) from lineitem").fetchone()[0]
    well = con.execute(f"select count(*) from lineitem where l_suppkey between 1 and {RANGE}").fetchone()[0]
    suppliers = con.execute("select count(distinct l_suppkey) from lineitem").fetchone()[0]
    con.close()
    sel = {"well": well / total, "poor": 1 - well / total}

    ev = {m.name: evidence(m, by_project[m.name], sel) for m in MICROS}
    base_view = view_sql("large", "cheap")

    def winner_text(totals):
        ws = [(int(k), v["winner"]) for k, v in totals.items()]
        ws.sort()
        segs, start = [], ws[0]
        for n, w in ws[1:]:
            if w != start[1]:
                segs.append((start[0], n - 1, start[1]))
                start = (n, w)
        segs.append((start[0], ws[-1][0], start[1]))
        return ", ".join(f"<b>{w}</b> for N={a}" + (f"–{b}" if b != a else "") for a, b, w in segs)

    cube = ['<table class="cube"><tr><th></th><th>well · cheap</th><th>well · expensive</th><th>poor · cheap</th><th>poor · expensive</th></tr>']
    for size in ("small", "large"):
        cells = []
        for sinks in ("well", "poor"):
            for cost in ("cheap", "expensive"):
                m = next(x for x in MICROS if (x.size, x.sinks, x.cost) == (size, sinks, cost))
                cells.append(f'<td><a href="#{m.name}">m{m.num:02d}</a><br><span class="muted">{winner_text(ev[m.name]["measure"]["totals"])}</span></td>')
        cube.append(f"<tr><th>{size}</th>{''.join(cells)}</tr>")
    cube.append("</table>")

    cards = []
    for m in MICROS:
        e, r = ev[m.name], ev[m.name]["measure"]
        frac = r["a_fraction"]
        ratio = r["a_compute_s"] / r["scan_s"]
        size_ok = (frac < 0.01) == (m.size == "small")
        cost_ok = e["window"] == (m.cost == "expensive")
        sinks_ok = e["pushed"] and ((e["kept"] < 0.01) == (m.sinks == "well"))
        below = ", ".join(dict.fromkeys(e["below"])) or "nothing"
        sinks_txt = ("keeps" if m.sinks == "well" else "keeps all but")
        proof = f"""<table class="proof">
<tr><td>size: {m.size}</td><td>|A| = {r['a_rows']:,} rows = <b>{frac:.3%}</b> of lineitem ({r['readings']:,}).
{'One row per supplier (Q15 group by): |A| = #suppliers ≈ 10,000·sf vs ≈ 6,000,000·sf line items.' if m.size == 'small' else 'One row per line item: A is as large as its input.'}
 <span class="ok">{'✓' if size_ok else '✗'}</span></td></tr>
<tr><td>cost: {m.cost}</td><td>A computes in <b>{r['a_compute_s']:.2f}s</b> = {ratio:.1f}× a lineitem scan ({r['scan_s']:.2f}s).
{'A contains a WINDOW: a sort of every row by (supplier, date) plus a 100-row frame sum.' if e['window'] else 'A is scan + hash join' + (' + hash aggregate' if m.size == 'small' else '') + ': no sort, no window.'}
 <span class="ok">{'✓' if cost_ok else '✗'}</span></td></tr>
<tr><td>sinks: {m.sinks}</td><td>The sink filter is on the partition / group key, so it commutes with A: a supplier's
rows never affect another supplier's group or window frame. In the inlined plan it lands in the <b>lineitem scan</b>, below: {below}.
sink_1 {sinks_txt} suppliers 1–{RANGE}: it lets <b>{e['kept']:.3%}</b> of lineitem into A's work
({'almost all of A is skipped' if m.sinks == 'well' else 'pushed, but almost nothing is skipped'}).
 <span class="ok">{'✓' if sinks_ok else '✗'}</span></td></tr>
<tr><td>outcome (DuckDB)</td><td>{winner_text(r['totals'])}. One inlined sink costs {statistics_mean(r, 'inline_s'):.3f}s;
one sink over materialized A costs {statistics_mean(r, 'materialized_s'):.3f}s; materializing A costs {r['a_ctas_s']:.2f}s.</td></tr>
</table>"""
        cards.append(f"""<div class="card" id="{m.name}">
<h3>m{m.num:02d} <code>{m.name}</code> <span class="tag {m.size}">{m.size}</span><span class="tag {m.sinks}">{m.sinks}</span><span class="tag {m.cost}">{m.cost}</span></h3>
<div class="grid"><div><b>View <code>common_node</code></b> <span class="muted">(highlighted: lines added to the core)</span>
<pre>{highlight(view_sql(m.size, m.cost), base_view)}</pre>
<b>Sink <code>sink_1</code></b> <span class="muted">(sink_<i>k</i> uses suppliers {RANGE}k-{RANGE - 1}..{RANGE}k)</span>
<pre>{html.escape(sink_sql(1, m.size, m.sinks, m.cost))}</pre></div>
<div><b>Inlined plan of sink_1</b> <span class="muted">(DuckDB EXPLAIN; highlighted: the sink filter)</span>
<div style="margin:.4em 0 1em">{plan_html(e['plan_s'])}</div>
<b>Inline vs materialize, total seconds</b> <span class="legend muted">(<span style="color:#2a78d6">inline</span> / <span style="color:#e0662c">materialize</span>)</span>
{svg_curve(r['totals'])}</div></div>
{proof}</div>""")

    page = f"""<!doctype html><html><head><meta charset="utf-8"><title>dag-bench microbenchmarks</title><style>{CSS}</style></head><body>
<h1>Microbenchmarks m01–m08</h1>
<p class="muted">Generated by <code>utils/micro_report.py</code> from <code>utils/micro_gen.py</code> and a DuckDB measurement at TPC-H sf={sf:g}
({total:,} line items, {suppliers:,} suppliers, {data['reps']} reps, median). Plans: DuckDB EXPLAIN.</p>

<p>Every micro asks one question: should the shared view <code>common_node</code> be <b>materialized</b> once, or <b>inlined</b> into each of its
N sink tables? The eight micros are the eight cells of a 2×2×2 design space. Each axis is one switch on a single core query.</p>

<h2>1. Start: TPC-H Q15</h2>
<p>Q15 is the one TPC-H query built on a view, <code>revenue0</code> (revenue per supplier), which it reads twice.
That is the pattern under test, generalized to N readers.</p>
<pre>select l_suppkey as supplier_no,
       sum(l_extendedprice * (1 - l_discount)) as total_revenue
from lineitem
where l_shipdate &gt;= date '1996-01-01' and l_shipdate &lt; date '1996-04-01'
group by supplier_no</pre>

<h2>2. The core query</h2>
<p>Q15's view with three changes: the <code>group by</code> is removed (it comes back as the <i>size</i> switch); the one-quarter filter is removed
(with it a supplier has ~21 rows, so "small" would be only ~5% of "large"; without it ~1:600); and it is joined to <code>orders</code>
(real work for the cheap view, and <code>o_orderdate</code> to order the window). The cast keeps Postgres from returning an unconstrained NUMERIC.</p>
<pre>{html.escape(CORE.replace(chr(10) + '    ', chr(10)))}</pre>

<h2>3. Three switches</h2>
<table>
<tr><th>Axis</th><th>Switch</th><th>SQL added</th><th>Why it moves the cell</th></tr>
<tr><td><span class="tag cheap">cost</span></td><td>expensive</td><td><code>sum(revenue) over (partition by supplier_no order by o_orderdate, l_orderkey, l_linenumber rows between 99 preceding and current row)</code></td>
<td>A sort of every row plus a framed sum, instead of a hash join only.</td></tr>
<tr><td><span class="tag small">size</span></td><td>small</td><td><code>select supplier_no, count(*) as n, sum(revenue) as total_revenue … group by supplier_no</code> (Q15's aggregation)</td>
<td>One row per supplier instead of one per line item: |A| shrinks ~600×.</td></tr>
<tr><td><span class="tag well">sinks</span></td><td>well / poor</td><td><code>where supplier_no between 5k-4 and 5k</code> vs <code>where supplier_no <b>not</b> between 5k-4 and 5k</code></td>
<td>Both are pushed into the lineitem scan (the filter is on the partition and group key). <i>well</i> keeps 5 suppliers, so almost all of A's work is skipped;
<i>poor</i> keeps all but 5, so almost none is.</td></tr>
</table>
<p>Every sink is a one-row aggregate (<code>count(*)</code>, <code>sum</code> of revenue, plus <code>max(rolling_revenue)</code> for
expensive views, which keeps the window from being pruned), so writing sinks costs nothing and doesn't blur the comparison. Sink fan-out N: the first N of 16 prebaked sinks
(<code>DAGBENCH_MICRO_SINKS=N</code>, default 3).</p>

<h2>4. The cube, with the DuckDB winner</h2>
{''.join(cube)}
<p class="muted">Controlled pairs: cost m01↔m02, m03↔m04, m05↔m06, m07↔m08 · sinks m01↔m03, m02↔m04, m05↔m07, m06↔m08 · size m01↔m05, m02↔m06, m03↔m07, m04↔m08.
Each pair differs in exactly one switch.</p>

<h2>5. The eight cases</h2>
<p>Each card shows the generated view (lines added to the core highlighted) and sink. It also gives evidence for each axis:
measured size, A's operators and compute cost, where the sink filter lands in the inlined DuckDB plan, the share of lineitem it lets through,
and the measured inline vs materialize totals for N = 1..16.</p>
{''.join(cards)}
</body></html>"""
    out.write_text(page)
    print(f"wrote {out}")


def statistics_mean(r: dict, key: str) -> float:
    vals = [s[key] for s in r["sinks"].values()]
    return sum(vals) / len(vals)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--measure", default="micro_measure.json", help="output of utils.micro_measure (full run)")
    ap.add_argument("--out", default="micros_report.html")
    args = ap.parse_args()
    render(Path(args.measure), Path(args.out))


if __name__ == "__main__":
    main()
