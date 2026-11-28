#!/usr/bin/env python3
"""Charts for a micro_bench dataset (any dataset, including a partial one).

  python -m utils.micro_bench viz data/micro_bench/<name> [--out <dataset>/viz]

Writes <out>/*.png (200 dpi, for index.html) and *.pdf (vector), plus
index.html with captions, the crossover table and the caveats. For reps > 1 a
cell's value is the median of its `ok` reps (min–max band shown).

Chart sets (MB_PLAN.md §5):
  1 runtime_<sf>_<project>   dag_s vs N, view vs table; rows = DuckDB threads, cols = memory
  2 speedup_<sf>             log2(dag_s(view) / dag_s(table)) over project × N; + crossover table
  3 cpu_<sf>, memory_<sf>, spill_<common>, failures
  4 predictors               log2(view / table) against common_node CPU, outdegree N, cardinality and
                             CPU per row, with Spearman ρ and the AUC for "materializing wins"
"""
from __future__ import annotations

import html
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib import colors as mcolors  # noqa: E402
from matplotlib import ticker  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.transforms import blended_transform_factory  # noqa: E402

# --------------------------------------------------------------------------
# Style (§5.0): every figure goes through STYLE and the helpers below
# --------------------------------------------------------------------------

STYLE = {
    "font.family": "serif",
    "font.serif": ["STIXGeneral", "DejaVu Serif"],
    "mathtext.fontset": "stix",
    "font.size": 10,
    "axes.titlesize": 11,
    "axes.labelsize": 10,
    "xtick.labelsize": 9,
    "ytick.labelsize": 9,
    "legend.fontsize": 9,
    "legend.title_fontsize": 9,
    "figure.titlesize": 12,
    "figure.labelsize": 10,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.grid.axis": "y",
    "axes.axisbelow": True,
    "grid.color": "#e5e5e5",
    "grid.linewidth": 0.6,
    "xtick.direction": "out",
    "ytick.direction": "out",
    "lines.linewidth": 1.5,
    "lines.markersize": 4,
    "legend.frameon": False,
    "figure.constrained_layout.use": True,
    "savefig.dpi": 200,
    "pdf.fonttype": 42,
}

COMMON_COLOR = {"view": "#D55E00", "table": "#0072B2"}  # vermillion = inline, blue = materialized
COMMON_MARKER = {"view": "o", "table": "s"}
COMMON_LABEL = {"view": "view (inline)", "table": "table (materialized)"}
OKABE_ITO = ["#E69F00", "#56B4E9", "#009E73", "#F0E442", "#0072B2", "#D55E00", "#CC79A7", "#000000"]
STATUS_COLOR = {"ok": "#d4d4d4", "error": "#CC79A7", "oom": "#E69F00", "timeout": "#000000"}
STATUS_RANK = {"ok": 0, "error": 1, "oom": 2, "timeout": 3}
FAIL_MARK = dict(marker="x", color="#7f7f7f", markersize=6, linestyle="none", markeredgewidth=1.2)
PANEL_W, PANEL_H = 2.3, 1.8
MAX_FIG_W = 7.5

CAVEATS = [
    "<b>dag_s</b> is the DAG makespan: max(completed_at) − min(started_at) over the models' <code>execute</code> "
    "timings in dbt's run_results.json. It excludes dbt start-up and parsing but includes dbt's per-model "
    "work (BEGIN/COMMIT, rename, drop backup).",
    "<b>CPU_TIME</b> adds up per-thread operator time, so it can grow when concurrent queries contend for "
    "threads; BLOCKED_THREAD_TIME is kept next to it in models.jsonl.",
    "DuckDB has no per-query peak memory. <b>TOTAL_MEMORY_ALLOCATED</b> is cumulative allocation scoped to one "
    "query (not a peak); <b>SYSTEM_PEAK_BUFFER_MEMORY</b> and <b>SYSTEM_PEAK_TEMP_DIR_SIZE</b> are peaks but "
    "system-wide, so they include every sink running at the same time.",
    "memory_limit is set as '&lt;n&gt;GB', which DuckDB reads as 10<sup>9</sup> bytes; memory axes are in GiB "
    "(2<sup>30</sup> bytes).",
]


def apply_style() -> None:
    plt.rcParams.update(STYLE)


def project_colors(projects: list[str]) -> dict[str, str]:
    return {p: OKABE_ITO[i % len(OKABE_ITO)] for i, p in enumerate(sorted(projects))}


def short(p: str) -> str:
    return p.split("_")[0]


def sf_label(sf: float) -> str:
    return f"sf {sf:g}"


def fmt_seconds(v, _pos=None) -> str:
    if v <= 0:
        return "0"
    return f"{v:g} s" if v >= 1 else f"{v * 1000:.3g} ms"


def fmt_bytes(v: float) -> str:
    for unit, div in (("GiB", 2 ** 30), ("MiB", 2 ** 20), ("KiB", 2 ** 10)):
        if v >= div:
            return f"{v / div:.1f} {unit}"
    return f"{v:.0f} B"


def set_n_axis(ax, ns: list[int]) -> None:
    lo, hi = (min(ns), max(ns)) if ns else (2, 16)
    step = 2 if hi - lo > 8 else 1
    ax.set_xticks(list(range(lo + (lo % 2 if step == 2 else 0), hi + 1, step)))
    ax.set_xlim(lo - 0.5, hi + 0.5)
    ax.xaxis.set_minor_locator(ticker.NullLocator())


def wants_log(values: list[float]) -> bool:
    v = [x for x in values if x and x > 0]
    return bool(v) and max(v) / min(v) > 30


MIN_FIG_W = 6.5
LEGEND_W = 1.7  # room for the figure legend on the right


def facet(nrows: int, ncols: int, w: float = PANEL_W, h: float = PANEL_H, sharey=True, extra_h: float = 1.0, **kw):
    """Facet grid of ~w x h in panels, capped at MAX_FIG_W wide; a lone panel is 6.5 x 4 in."""
    if nrows == 1 and ncols == 1:
        size = (MIN_FIG_W + LEGEND_W, 4.0)
    else:
        scale = min(1.0, MAX_FIG_W / (ncols * w))
        width = max(ncols * w * scale, MIN_FIG_W)
        size = (width + LEGEND_W, nrows * h * scale + extra_h)
    return plt.subplots(nrows, ncols, figsize=size, sharex=True, sharey=sharey, squeeze=False, **kw)


def legend_top(fig, handles, ncol=None) -> None:
    """Figure legend outside the panels, on the right (constrained layout makes room for it)."""
    fig.legend(handles=handles, loc="outside right upper", ncol=1, fontsize=8.5, handlelength=2.2)


def heat_frame(ax) -> None:
    """Heatmap panel: no grid, a thin light frame so neighbouring panels stay apart."""
    ax.grid(False)
    for sp in ax.spines.values():
        sp.set_visible(True)
        sp.set_color("#bbbbbb")
        sp.set_linewidth(0.6)


def save(fig, out: Path, name: str) -> str:
    fig.savefig(out / f"{name}.png", dpi=200)
    fig.savefig(out / f"{name}.pdf")
    plt.close(fig)
    return name


# --------------------------------------------------------------------------
# Data
# --------------------------------------------------------------------------

CELL = ("project", "sf", "mem_gb", "threads", "common", "sinks")


def load(dataset: Path) -> tuple[list[dict], list[dict], dict]:
    import duckdb
    meta = json.loads((dataset / "meta.json").read_text()) if (dataset / "meta.json").exists() else {}
    con = duckdb.connect()

    def rows(sql: str) -> list[dict]:
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    runs_p, models_p = dataset / "runs.jsonl", dataset / "models.jsonl"
    if not runs_p.exists():
        return [], [], meta
    runs = rows(f"""
        select * exclude (rn) from (
          select *, row_number() over (partition by run_id order by attempt desc) rn
          from read_json('{runs_p}', format='newline_delimited', union_by_name=true, ignore_errors=true))
        where rn = 1""")
    models = []
    if models_p.exists() and models_p.stat().st_size:
        models = rows(f"""
            select m.* from read_json('{models_p}', format='newline_delimited', union_by_name=true,
                                      ignore_errors=true) m
            join (select run_id, max(attempt) attempt
                  from read_json('{runs_p}', format='newline_delimited', union_by_name=true, ignore_errors=true)
                  group by run_id) r using (run_id, attempt)""")
    con.close()
    return runs, models, meta


def aggregate(runs: list[dict], models: list[dict]) -> dict[tuple, dict]:
    """One entry per grid cell (CELL), over reps: median/min/max of the ok reps, or the failure status."""
    per_run_models: dict[str, list[dict]] = defaultdict(list)
    for m in models:
        per_run_models[m["run_id"]].append(m)
    by_cell: dict[tuple, list[dict]] = defaultdict(list)
    for r in runs:
        ms = per_run_models.get(r["run_id"], [])

        def total(col, fn=sum, ms=ms):
            vals = [m[col] for m in ms if m.get(col) is not None]
            return fn(vals) if vals else None

        cn = next((m for m in ms if m.get("model") == "common_node"), {})
        r = dict(r, cpu_s=total("cpu_time_s"), alloc_b=total("mem_allocated_bytes"),
                 peak_b=total("sys_peak_buffer_bytes", max), temp_b=total("sys_peak_temp_bytes", max),
                 common_cpu_s=cn.get("cpu_time_s"), common_rows=cn.get("rows"))
        by_cell[tuple(r[k] for k in CELL)].append(r)
    out = {}
    for key, rs in by_cell.items():
        ok = [r for r in rs if r["status"] == "ok"]
        cell = dict(zip(CELL, key), n_reps=len(rs), n_ok=len(ok))
        if ok:
            cell["status"] = "ok"
            for col in ("dag_s", "cpu_s", "alloc_b", "peak_b", "temp_b", "wall_s", "common_cpu_s", "common_rows"):
                vals = [r[col] for r in ok if r.get(col) is not None]
                cell[col] = statistics.median(vals) if vals else None
                cell[col + "_min"] = min(vals) if vals else None
                cell[col + "_max"] = max(vals) if vals else None
        else:
            cell["status"] = max((r["status"] for r in rs), key=lambda s: STATUS_RANK.get(s, 1))
            # spill of failed runs is still informative (what was logged before the failure)
            temps = [r["temp_b"] for r in rs if r.get("temp_b") is not None]
            cell["temp_b"] = max(temps) if temps else None
        out[key] = cell
    return out


_INDEX: dict = {}


def values(cells: dict, **fix) -> list[dict]:
    """Cells matching every fixed key; indexed per key set (the charts call this a lot)."""
    keys = tuple(sorted(fix))
    idx_key = (id(cells), keys)
    if idx_key not in _INDEX:
        idx: dict = defaultdict(list)
        for c in cells.values():
            idx[tuple(c[k] for k in keys)].append(c)
        _INDEX[idx_key] = idx
    return _INDEX[idx_key].get(tuple(fix[k] for k in keys), [])


# --------------------------------------------------------------------------
# Chart set 1: runtime vs N
# --------------------------------------------------------------------------


def y_top(cs: list[dict], col: str) -> float:
    """Upper y limit for a shared linear axis: the largest plotted value (incl. rep max) + 8%."""
    vals = [c.get(col + "_max") or c.get(col) for c in cs if c["status"] == "ok" and c.get(col) is not None]
    return max(vals) * 1.08 if vals else 1.0


def plot_series(ax, cs: list[dict], col: str, color: str, marker: str, ls: str = "-", label=None,
                fail_mark: bool = True) -> None:
    ok = sorted((c for c in cs if c["status"] == "ok" and c.get(col) is not None), key=lambda c: c["sinks"])
    if ok:
        x = [c["sinks"] for c in ok]
        ax.plot(x, [c[col] for c in ok], color=color, marker=marker, linestyle=ls, label=label)
        if any(c["n_ok"] > 1 for c in ok):
            ax.fill_between(x, [c[col + "_min"] for c in ok], [c[col + "_max"] for c in ok], color=color,
                            alpha=0.15, linewidth=0)
    if fail_mark:
        fails = [c["sinks"] for c in cs if c["status"] != "ok"]
        if fails:
            tr = blended_transform_factory(ax.transData, ax.transAxes)
            ax.plot(fails, [0.97] * len(fails), transform=tr, clip_on=False, zorder=5, **FAIL_MARK)


def chart_runtime(cells: dict, grid: dict, out: Path) -> list[dict]:
    figs = []
    for sf in grid["sf"]:
        for p in grid["projects"]:
            cs = values(cells, sf=sf, project=p)
            if not cs:
                continue
            fig, axes = facet(len(grid["threads"]), len(grid["mem_gb"]))
            log = wants_log([c.get("dag_s") for c in cs])
            for i, t in enumerate(grid["threads"]):
                for j, m in enumerate(grid["mem_gb"]):
                    ax = axes[i][j]
                    for cm in grid["common"]:
                        plot_series(ax, values(cells, sf=sf, project=p, threads=t, mem_gb=m, common=cm), "dag_s",
                                    COMMON_COLOR[cm], COMMON_MARKER[cm])
                    ax.set_title(f"threads = {t} · mem = {m} GB", fontsize=9)
                    set_n_axis(ax, grid["sinks"])
                    if log:
                        ax.set_yscale("log")
                    ax.yaxis.set_major_formatter(ticker.FuncFormatter(fmt_seconds))
            if not log:
                axes[0][0].set_ylim(0, y_top(cs, "dag_s"))
            fig.suptitle(f"{p} · {sf_label(sf)}: DAG runtime vs N")
            fig.supxlabel("sinks N")
            fig.supylabel("dag_s" + (" (log scale)" if log else ""))
            legend_top(fig, legend_common(grid, fail=True))
            name = save(fig, out, f"runtime_{sf:g}_{short(p)}")
            figs.append({"name": name, "title": f"Runtime: {p}, {sf_label(sf)}",
                         "caption": f"DAG makespan (dag_s) against N for {p} at TPC-H {sf_label(sf)}; rows = DuckDB "
                                    f"threads, columns = memory_limit; gray ✕ = failed run (oom / timeout / error)."})
    return figs


def legend_common(grid: dict, fail: bool = False) -> list:
    hs = [Line2D([], [], color=COMMON_COLOR[c], marker=COMMON_MARKER[c], label=COMMON_LABEL[c])
          for c in grid["common"]]
    if fail:
        hs.append(Line2D([], [], label="failed", **FAIL_MARK))
    return hs


# --------------------------------------------------------------------------
# Chart set 2: speedup heatmap + crossover
# --------------------------------------------------------------------------


def speedup(cells: dict, p, sf, m, t, n) -> float | None:
    v = cells.get((p, sf, m, t, "view", n))
    tb = cells.get((p, sf, m, t, "table", n))
    if v and tb and v["status"] == "ok" and tb["status"] == "ok" and v["dag_s"] and tb["dag_s"]:
        return math.log2(v["dag_s"] / tb["dag_s"])
    return None


def chart_speedup(cells: dict, grid: dict, out: Path) -> list[dict]:
    if not {"view", "table"} <= set(grid["common"]):
        return []
    figs = []
    ns, ps = grid["sinks"], grid["projects"]
    for sf in grid["sf"]:
        mats = {}
        for t in grid["threads"]:
            for m in grid["mem_gb"]:
                mats[(t, m)] = np.array([[speedup(cells, p, sf, m, t, n) if speedup(cells, p, sf, m, t, n) is not None
                                          else np.nan for n in ns] for p in ps], dtype=float)
        allv = np.concatenate([a[~np.isnan(a)] for a in mats.values()])
        if allv.size == 0:
            continue
        lim = max(float(np.abs(allv).max()), 0.1)
        norm = mcolors.TwoSlopeNorm(vcenter=0.0, vmin=-lim, vmax=lim)
        cmap = plt.get_cmap("RdBu").copy()
        cmap.set_bad("#f7f7f7")
        nr, nc = len(grid["threads"]), len(grid["mem_gb"])
        fig, axes = plt.subplots(nr, nc, figsize=(MAX_FIG_W + 0.8, nr * 2.0 + 0.8), sharex=True, sharey=True,
                                 squeeze=False)
        annot = len(ns) <= 16 and len(ps) <= 8
        # ~2.4 pt of cell width per pt of font for a 3-character label, within 4.2..9 pt
        fs = max(4.2, min(9.0, (MAX_FIG_W / nc) * 72 / len(ns) / 2.4))
        for i, t in enumerate(grid["threads"]):
            for j, m in enumerate(grid["mem_gb"]):
                ax = axes[i][j]
                a = mats[(t, m)]
                im = ax.imshow(np.ma.masked_invalid(a), cmap=cmap, norm=norm, aspect="auto", interpolation="nearest")
                heat_frame(ax)
                ax.set_title(f"threads = {t} · mem = {m} GB", fontsize=9)
                ax.set_xticks(range(len(ns)))
                ax.set_xticklabels([str(n) if n % 2 == 0 or len(ns) <= 8 else "" for n in ns], fontsize=7)
                ax.set_yticks(range(len(ps)))
                ax.set_yticklabels([short(p) for p in ps], fontsize=8)
                ax.tick_params(length=0)
                if annot:
                    for y in range(a.shape[0]):
                        for x in range(a.shape[1]):
                            if not np.isnan(a[y, x]):
                                r = 2 ** a[y, x]
                                ax.text(x, y, f"{r:.1f}" if r < 9.95 else f"{r:.0f}", ha="center", va="center",
                                        fontsize=fs,
                                        color="white" if abs(a[y, x]) > 0.6 * lim else "#222222")
        cb = fig.colorbar(im, ax=axes, shrink=0.7, pad=0.02)
        cb.set_label(r"$\log_2$(view / table)   > 0: materializing wins")
        fig.suptitle(f"{sf_label(sf)}: speedup of materializing common_node, dag_s(view) / dag_s(table)")
        fig.supxlabel("sinks N")
        fig.supylabel("project")
        name = save(fig, out, f"speedup_{sf:g}")
        figs.append({"name": name, "title": f"Inline vs materialized: {sf_label(sf)}",
                     "caption": f"Cell color = log₂(dag_s(view) / dag_s(table)) at {sf_label(sf)}, annotated with the "
                                f"ratio; blue: materializing wins, red: inlining wins; gray = missing or failed."})
    return figs


def crossover(cells: dict, grid: dict) -> list[dict]:
    """N* = smallest N from which table wins at every larger N (of those measured)."""
    out = []
    for p in grid["projects"]:
        for sf in grid["sf"]:
            for m in grid["mem_gb"]:
                for t in grid["threads"]:
                    pts = [(n, speedup(cells, p, sf, m, t, n)) for n in grid["sinks"]]
                    pts = [(n, s) for n, s in pts if s is not None]
                    if not pts:
                        val = None
                    elif all(s > 0 for _, s in pts):
                        val = "always"
                    elif pts[-1][1] <= 0:
                        val = "never"
                    else:
                        i = len(pts) - 1
                        while i > 0 and pts[i - 1][1] > 0:
                            i -= 1
                        val = pts[i][0]
                    out.append({"project": p, "sf": sf, "mem_gb": m, "threads": t, "n_star": val, "n_points": len(pts)})
    return out


def crossover_html(rows: list[dict], grid: dict) -> str:
    cols = [(sf, m, t) for sf in grid["sf"] for m in grid["mem_gb"] for t in grid["threads"]]
    look = {(r["project"], r["sf"], r["mem_gb"], r["threads"]): r for r in rows}
    head1 = "".join(f'<th colspan="{len(grid["mem_gb"]) * len(grid["threads"])}">{sf_label(sf)}</th>'
                    for sf in grid["sf"])
    head2 = "".join(f'<th colspan="{len(grid["threads"])}">{m} GB</th>' for sf in grid["sf"] for m in grid["mem_gb"])
    head3 = "".join(f"<th>{t}</th>" for _ in grid["sf"] for _ in grid["mem_gb"] for t in grid["threads"])
    body = []
    for p in grid["projects"]:
        tds = []
        for sf, m, t in cols:
            r = look.get((p, sf, m, t))
            v = r["n_star"] if r else None
            cls = {"always": "always", "never": "never"}.get(v, "" if v is not None else "na")
            tds.append(f'<td class="{cls}" title="{r["n_points"] if r else 0} N measured">'
                       f'{"–" if v is None else v}</td>')
        body.append(f"<tr><th>{html.escape(p)}</th>{''.join(tds)}</tr>")
    return (f'<div class="xwrap"><table class="xover"><thead><tr><th rowspan="3">project</th>{head1}</tr><tr>{head2}</tr>'
            f'<tr>{head3}</tr></thead><tbody>{"".join(body)}</tbody></table></div>')


# --------------------------------------------------------------------------
# Chart set 3: resources
# --------------------------------------------------------------------------


def chart_cpu(cells: dict, grid: dict, out: Path) -> list[dict]:
    figs = []
    pc = project_colors(grid["projects"])
    for sf in grid["sf"]:
        cs = values(cells, sf=sf)
        if not any(c.get("cpu_s") for c in cs):
            continue
        log = wants_log([c.get("cpu_s") for c in cs])
        fig, axes = facet(len(grid["threads"]), len(grid["mem_gb"]))
        for i, t in enumerate(grid["threads"]):
            for j, m in enumerate(grid["mem_gb"]):
                ax = axes[i][j]
                for p in grid["projects"]:
                    for cm in grid["common"]:
                        plot_series(ax, values(cells, sf=sf, project=p, threads=t, mem_gb=m, common=cm), "cpu_s",
                                    pc[p], COMMON_MARKER[cm], "-" if cm == "view" else "--", fail_mark=False)
                ax.set_title(f"threads = {t} · mem = {m} GB", fontsize=9)
                set_n_axis(ax, grid["sinks"])
                if log:
                    ax.set_yscale("log")
                ax.yaxis.set_major_formatter(ticker.FuncFormatter(fmt_seconds))
        if not log:
            axes[0][0].set_ylim(0, y_top(cs, "cpu_s"))
        hs = [Line2D([], [], color=pc[p], label=short(p)) for p in grid["projects"]]
        hs += [Line2D([], [], color="#555555", marker=COMMON_MARKER[c], linestyle="-" if c == "view" else "--",
                      label=COMMON_LABEL[c]) for c in grid["common"]]
        legend_top(fig, hs, ncol=min(len(hs), 5))
        fig.suptitle(f"{sf_label(sf)}: total DuckDB CPU time vs number of sinks")
        fig.supxlabel("sinks N")
        fig.supylabel("Σ CPU_TIME over models" + (" (log scale)" if log else ""))
        figs.append({"name": save(fig, out, f"cpu_{sf:g}"), "title": f"CPU time: {sf_label(sf)}",
                     "caption": f"Sum of DuckDB CPU_TIME over all models of a run at {sf_label(sf)}; solid ● = view, "
                                f"dashed ■ = table; color = project."})
    return figs


def median_over(cs: list[dict], col: str) -> dict[int, float]:
    by_n = defaultdict(list)
    for c in cs:
        if c["status"] == "ok" and c.get(col) is not None:
            by_n[c["sinks"]].append(c[col])
    return {n: statistics.median(v) for n, v in sorted(by_n.items())}


def chart_memory(cells: dict, grid: dict, out: Path) -> list[dict]:
    figs = []
    for sf in grid["sf"]:
        cs = values(cells, sf=sf)
        if not any(c.get("alloc_b") for c in cs):
            continue
        ps = [p for p in grid["projects"] if values(cells, sf=sf, project=p)]
        fig, axes = facet(len(ps), len(grid["mem_gb"]), h=1.5)
        for i, p in enumerate(ps):
            for j, m in enumerate(grid["mem_gb"]):
                ax = axes[i][j]
                for cm in grid["common"]:
                    sub = values(cells, sf=sf, project=p, mem_gb=m, common=cm)
                    for col, ls in (("alloc_b", "-"), ("peak_b", ":")):
                        d = median_over(sub, col)
                        if d:
                            ax.plot(list(d), [v / 2 ** 30 for v in d.values()], color=COMMON_COLOR[cm],
                                    linestyle=ls, marker=COMMON_MARKER[cm],
                                    fillstyle="full" if ls == "-" else "none")
                ax.axhline(m * 1e9 / 2 ** 30, color="#555555", linewidth=0.8, linestyle="--")
                ax.set_yscale("log")
                ax.yaxis.set_major_locator(ticker.LogLocator(base=10))
                ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _p: f"{v:g}"))
                ax.yaxis.set_minor_formatter(ticker.NullFormatter())
                set_n_axis(ax, grid["sinks"])
                if i == 0:
                    ax.set_title(f"mem = {m} GB", fontsize=9)
                if j == 0:
                    ax.set_ylabel(short(p), rotation=0, ha="right", va="center", fontsize=9)
        hs = legend_common(grid) + [
            Line2D([], [], color="#555555", linestyle="-", marker="o", label="Σ allocated"),
            Line2D([], [], color="#555555", linestyle=":", marker="o", fillstyle="none", label="max peak buffer"),
            Line2D([], [], color="#555555", linestyle="--", linewidth=0.8, label="memory_limit")]
        legend_top(fig, hs, ncol=3)
        fig.suptitle(f"{sf_label(sf)}: memory vs number of sinks (median over DuckDB threads)")
        fig.supxlabel("sinks N")
        fig.supylabel("GiB (log scale)")
        figs.append({"name": save(fig, out, f"memory_{sf:g}"), "title": f"Memory: {sf_label(sf)}",
                     "caption": f"Solid: Σ TOTAL_MEMORY_ALLOCATED over models (cumulative allocation, not a peak); "
                                f"dotted: max SYSTEM_PEAK_BUFFER_MEMORY (system-wide peak); dashed gray: memory_limit. "
                                f"{sf_label(sf)}, rows = project, median over DuckDB threads."})
    return figs


def chart_spill(cells: dict, grid: dict, out: Path) -> list[dict]:
    figs = []
    ns, ps = grid["sinks"], grid["projects"]
    for cm in grid["common"]:
        mats = {}
        for sf in grid["sf"]:
            for m in grid["mem_gb"]:
                a = np.full((len(ps), len(ns)), np.nan)
                for y, p in enumerate(ps):
                    for x, n in enumerate(ns):
                        vals = [c["temp_b"] for c in values(cells, sf=sf, project=p, mem_gb=m, common=cm, sinks=n)
                                if c.get("temp_b") is not None]
                        if vals:
                            a[y, x] = max(vals) / 2 ** 30
                mats[(sf, m)] = a
        allv = np.concatenate([a[~np.isnan(a)] for a in mats.values()]) if mats else np.array([])
        if allv.size == 0:
            continue
        vmax = max(float(allv.max()), 0.01)
        cmap = plt.get_cmap("cividis").copy()
        cmap.set_bad("#f7f7f7")
        nr, nc = len(grid["sf"]), len(grid["mem_gb"])
        fig, axes = plt.subplots(nr, nc, figsize=(MAX_FIG_W, nr * 2.0 + 0.8), sharex=True, sharey=True, squeeze=False)
        for i, sf in enumerate(grid["sf"]):
            for j, m in enumerate(grid["mem_gb"]):
                ax = axes[i][j]
                im = ax.imshow(np.ma.masked_invalid(mats[(sf, m)]), cmap=cmap, vmin=0, vmax=vmax, aspect="auto",
                               interpolation="nearest")
                heat_frame(ax)
                ax.set_title(f"{sf_label(sf)} · mem = {m} GB", fontsize=9)
                ax.set_xticks(range(len(ns)))
                ax.set_xticklabels([str(n) if n % 2 == 0 or len(ns) <= 8 else "" for n in ns], fontsize=7)
                ax.set_yticks(range(len(ps)))
                ax.set_yticklabels([short(p) for p in ps], fontsize=8)
                ax.tick_params(length=0)
        cb = fig.colorbar(im, ax=axes, shrink=0.8, pad=0.02)
        cb.set_label("peak temp dir size (GiB)")
        fig.suptitle(f"Spill to disk, common_node = {cm}")
        fig.supxlabel("sinks N")
        fig.supylabel("project")
        figs.append({"name": save(fig, out, f"spill_{cm}"), "title": f"Spill: common_node = {cm}",
                     "caption": f"Max SYSTEM_PEAK_TEMP_DIR_SIZE over a run's models (system-wide), max over DuckDB "
                                f"threads, common_node = {cm}; light gray = not measured."})
    return figs


def chart_failures(cells: dict, grid: dict, out: Path) -> list[dict]:
    ns = grid["sinks"]
    rows = [(p, cm) for p in grid["projects"] for cm in grid["common"]]
    statuses = ["ok", "error", "oom", "timeout"]
    cmap = mcolors.ListedColormap([STATUS_COLOR[s] for s in statuses])
    cmap.set_bad("white")
    nr, nc = len(grid["sf"]), len(grid["mem_gb"])
    fig, axes = plt.subplots(nr, nc, figsize=(MAX_FIG_W, nr * 2.6 + 0.9), sharex=True, sharey=True, squeeze=False)
    any_cell = False
    for i, sf in enumerate(grid["sf"]):
        for j, m in enumerate(grid["mem_gb"]):
            ax = axes[i][j]
            a = np.full((len(rows), len(ns)), np.nan)
            fails = np.zeros((len(rows), len(ns)), dtype=int)
            for y, (p, cm) in enumerate(rows):
                for x, n in enumerate(ns):
                    cs = values(cells, sf=sf, project=p, mem_gb=m, common=cm, sinks=n)
                    if cs:
                        any_cell = True
                        worst = max((c["status"] for c in cs), key=lambda s: STATUS_RANK.get(s, 1))
                        a[y, x] = statuses.index(worst) if worst in statuses else 1
                        fails[y, x] = sum(c["status"] != "ok" for c in cs)
            ax.imshow(np.ma.masked_invalid(a), cmap=cmap, vmin=-0.5, vmax=len(statuses) - 0.5, aspect="auto",
                      interpolation="nearest")
            for y in range(len(rows)):
                for x in range(len(ns)):
                    if fails[y, x]:
                        ax.text(x, y, str(fails[y, x]), ha="center", va="center", fontsize=5,
                                color="white" if a[y, x] == statuses.index("timeout") else "black")
            heat_frame(ax)
            ax.set_title(f"{sf_label(sf)} · mem = {m} GB", fontsize=9)
            ax.set_xticks(range(len(ns)))
            ax.set_xticklabels([str(n) if n % 2 == 0 or len(ns) <= 8 else "" for n in ns], fontsize=7)
            ax.set_yticks(range(len(rows)))
            ax.set_yticklabels([f"{short(p)} {'V' if cm == 'view' else 'T'}" for p, cm in rows], fontsize=6.5)
            ax.tick_params(length=0)
    if not any_cell:
        plt.close(fig)
        return []
    hs = [Patch(facecolor=STATUS_COLOR[s], edgecolor="#bbbbbb", label=s) for s in statuses]
    hs.append(Patch(facecolor="white", edgecolor="#bbbbbb", label="not run"))
    legend_top(fig, hs, ncol=5)
    fig.suptitle("Failures: worst status over DuckDB threads (number = failing thread settings)")
    fig.supxlabel("sinks N")
    fig.supylabel("project, common_node (V = view, T = table)")
    return [{"name": save(fig, out, "failures"), "title": "Failure map",
             "caption": "Worst run status per (project, common_node, N) over the DuckDB thread settings, one panel per "
                        "(sf, memory_limit); the number is how many thread settings failed."}]


# --------------------------------------------------------------------------
# Chart set 4: what predicts the benefit of materializing common_node
# --------------------------------------------------------------------------


def rankdata(x: np.ndarray) -> np.ndarray:
    """Ranks 1..n, ties get their average rank."""
    order = np.argsort(x, kind="mergesort")
    r = np.empty(len(x))
    r[order] = np.arange(1, len(x) + 1)
    for v in np.unique(x):
        tie = x == v
        if tie.sum() > 1:
            r[tie] = r[tie].mean()
    return r


def spearman(x: list[float], y: list[float]) -> float | None:
    if len(x) < 3:
        return None
    rx, ry = rankdata(np.asarray(x, float)), rankdata(np.asarray(y, float))
    if rx.std() == 0 or ry.std() == 0:
        return None
    return float(np.corrcoef(rx, ry)[0, 1])


def auc(x: list[float], win: list[bool]) -> float | None:
    """P(metric of a run where materializing wins > metric of one where it loses); ties count 1/2."""
    x, win = np.asarray(x, float), np.asarray(win, bool)
    npos, nneg = int(win.sum()), int((~win).sum())
    if npos == 0 or nneg == 0:
        return None
    r = rankdata(x)
    return float((r[win].sum() - npos * (npos + 1) / 2) / (npos * nneg))


PREDICTORS = [
    # key, axis label, log x, formatter
    ("common_cpu_s", "CPU_TIME of the materialized common_node", True, lambda v, _p: fmt_seconds(v)),
    ("sinks", "outdegree of common_node (N sinks)", False, None),
    ("common_rows", "cardinality of common_node (rows)", True,
     lambda v, _p: f"{v:,.0f}" if v >= 1 else f"{v:g}"),
    ("cpu_per_row", "CPU per row of the materialized common_node", True,
     lambda v, _p: f"{v * 1e6:.3g} µs" if v < 1e-3 else f"{v * 1e3:.3g} ms"),
]


def predictor_points(cells: dict, grid: dict) -> list[dict]:
    """One point per (project, sf, mem, threads, N) with an ok `table` cell.

    y = log2(dag_s(view) / dag_s(table)): > 0 means materializing wins. When the view run failed
    (oom / timeout / error) and the table run did not, materializing wins with an unknown margin:
    the point is kept for the win/lose AUC (y = None) and drawn as a ✕ at the top of the panel.
    The common_node metrics come from the table run (as a view, common_node does no work).
    """
    pts = []
    for (p, sf, m, t, cm, n), tb in cells.items():
        if cm != "table" or tb["status"] != "ok" or not tb.get("dag_s"):
            continue
        v = cells.get((p, sf, m, t, "view", n))
        if v is None:
            continue
        if v["status"] == "ok" and v.get("dag_s"):
            y = math.log2(v["dag_s"] / tb["dag_s"])
        else:
            y = None
        cpu, rows = tb.get("common_cpu_s"), tb.get("common_rows")
        pts.append({"project": p, "sf": sf, "mem_gb": m, "threads": t, "sinks": n, "y": y,
                    "win": y is None or y > 0, "common_cpu_s": cpu, "common_rows": rows,
                    "cpu_per_row": cpu / rows if cpu and rows else None})
    return pts


def predictor_stats(pts: list[dict]) -> list[dict]:
    out = []
    for key, label, _log, _fmt in PREDICTORS:
        use = [q for q in pts if q.get(key) is not None and q[key] > 0]
        num = [q for q in use if q["y"] is not None]
        out.append({"metric": key, "label": label, "n": len(use),
                    "spearman": spearman([q[key] for q in num], [q["y"] for q in num]),
                    "auc": auc([q[key] for q in use], [q["win"] for q in use]),
                    "n_wins": sum(q["win"] for q in use)})
    return out


def chart_predictors(cells: dict, grid: dict, out: Path) -> tuple[list[dict], list[dict]]:
    pts = predictor_points(cells, grid)
    if not pts:
        return [], []
    stats = predictor_stats(pts)
    pc = project_colors(grid["projects"])
    sf_marker = {sf: mk for sf, mk in zip(sorted(grid["sf"], reverse=True), ["o", "^", "s", "D"])}
    fig, axes = plt.subplots(2, 2, figsize=(MAX_FIG_W + LEGEND_W, 6.4), sharey=True, squeeze=False)
    ys = [q["y"] for q in pts if q["y"] is not None]
    lim = max([abs(v) for v in ys] + [1.0]) * 1.1
    pidx = {p: i for i, p in enumerate(grid["projects"])}
    for ax, (key, label, log, fmt), st in zip(axes.flat, PREDICTORS, stats):
        use = [q for q in pts if q.get(key) is not None and q[key] > 0]
        for q in use:
            x = q[key]
            if key == "sinks":  # spread projects sideways so points at the same N don't overlap
                x = x + (pidx[q["project"]] - (len(pidx) - 1) / 2) * 0.07
            if q["y"] is None:
                ax.plot([x], [0.97], transform=blended_transform_factory(ax.transData, ax.transAxes),
                        clip_on=False, zorder=5, **FAIL_MARK)
            else:
                ax.plot([x], [q["y"]], linestyle="none", marker=sf_marker.get(q["sf"], "o"), markersize=4.5,
                        color=pc[q["project"]], alpha=0.85, markeredgewidth=0)
        ax.axhline(0, color="#555555", linewidth=0.8)
        if log:
            ax.set_xscale("log")
        if fmt:
            ax.xaxis.set_major_formatter(ticker.FuncFormatter(fmt))
            ax.xaxis.set_minor_formatter(ticker.NullFormatter())
        if key == "sinks":
            set_n_axis(ax, grid["sinks"])
        ax.set_xlabel(label + (" (log scale)" if log else ""), fontsize=9)
        ax.set_ylim(-lim, lim)
        rho = "–" if st["spearman"] is None else f"{st['spearman']:+.2f}"
        a = "–" if st["auc"] is None else f"{st['auc']:.2f}"
        ax.set_title(f"Spearman ρ = {rho} · AUC (win) = {a} · n = {st['n']}", fontsize=9)
    hs = [Line2D([], [], color=pc[p], marker="o", linestyle="none", label=short(p)) for p in grid["projects"]
          if any(q["project"] == p for q in pts)]
    if len({q["sf"] for q in pts}) > 1:
        hs += [Line2D([], [], color="#555555", marker=sf_marker[sf], linestyle="none", label=sf_label(sf))
               for sf in sorted({q["sf"] for q in pts})]
    hs.append(Line2D([], [], label="view failed,\ntable ok", **FAIL_MARK))
    legend_top(fig, hs)
    fig.supylabel(r"$\log_2$(dag_s(view) / dag_s(table))   > 0: materializing wins")
    fig.suptitle("What predicts the benefit of materializing common_node?")
    name = save(fig, out, "predictors")
    fixed = ", ".join(f"{k} = {', '.join(f'{v:g}' if isinstance(v, float) else str(v) for v in grid[g])}"
                      for k, g in (("sf", "sf"), ("mem", "mem_gb"), ("threads", "threads")))
    figs = [{"name": name, "title": "Predictors of the materialization benefit",
             "caption": f"One point per (project, sf, memory, threads, N) with both runs ({fixed}); y > 0 means the "
                        f"table run finished first. CPU and cardinality are common_node's, measured in the table "
                        f"run. ρ: Spearman rank correlation with y (ok pairs); AUC: probability that a pair where "
                        f"materializing wins has a higher metric than one where it loses (0.5 = no signal, "
                        f"< 0.5 = lower values predict a win; ✕ pairs count as wins)."}]
    return figs, stats


def predictors_html(stats: list[dict]) -> str:
    if not stats:
        return ""
    def num(v, fmt):
        return "–" if v is None else format(v, fmt)

    rows = "".join(f"<tr><th>{html.escape(s['label'])}</th><td>{num(s['spearman'], '+.2f')}</td>"
                   f"<td>{num(s['auc'], '.2f')}</td><td>{s['n']}</td><td>{s['n_wins']}</td></tr>" for s in stats)
    return ('<div class="xwrap"><table class="xover"><thead><tr><th>metric</th><th>Spearman ρ</th><th>AUC (win)</th>'
            f'<th>n pairs</th><th>materializing wins</th></tr></thead><tbody>{rows}</tbody></table></div>')


# --------------------------------------------------------------------------
# index.html
# --------------------------------------------------------------------------

CSS = """
body { font-family: "STIX Two Text", "STIXGeneral", Georgia, serif; max-width: 52rem; margin: 2rem auto;
       padding: 0 1rem; color: #222; line-height: 1.45; }
h1 { font-size: 1.6rem; margin-bottom: .2rem; } h2 { font-size: 1.25rem; margin-top: 2.2rem;
  border-bottom: 1px solid #ddd; } h3 { font-size: 1.05rem; }
figure { margin: 1.5rem 0; } figure img { width: 100%; height: auto; }
figcaption { font-size: .9rem; color: #444; } figcaption a { color: #666; }
.meta { color: #555; font-size: .9rem; } code { font-size: .88em; }
.xwrap { overflow-x: auto; } table.xover { border-collapse: collapse; font-size: .72rem; margin: 1rem 0; }
table.xover th, table.xover td { border: 1px solid #ddd; padding: 2px 4px; text-align: center; }
table.xover td.always { background: #d6e6f4; } table.xover td.never { background: #fbe0d1; }
table.xover td.na { color: #bbb; }
ul.caveats li { margin-bottom: .4rem; font-size: .92rem; }
nav { font-size: .9rem; } nav a { margin-right: .7rem; }
"""


def index_html(meta: dict, runs: list[dict], sections: list[tuple[str, str, list[dict]]], xover: str,
               dataset: Path, predictors: str = "") -> str:
    st = defaultdict(int)
    for r in runs:
        st[r["status"]] += 1
    host = meta.get("host", {})
    ver = meta.get("versions", {})
    head = (f"<p class='meta'>Dataset <code>{html.escape(str(dataset))}</code> · {len(runs)} runs ("
            + ", ".join(f"{k} {v}" for k, v in sorted(st.items())) + f") · host {html.escape(str(host.get('cpu_model', '?')))}, "
            f"{host.get('nproc', '?')} CPUs, {round((host.get('ram_bytes') or 0) / 2 ** 30)} GiB RAM · DuckDB "
            f"{ver.get('duckdb')}, dbt-core {ver.get('dbt-core')}, dbt-duckdb {ver.get('dbt-duckdb')}.</p>")
    nav = "<nav>" + "".join(f'<a href="#{sid}">{html.escape(t)}</a>' for sid, t, _ in sections) + \
          '<a href="#crossover">Crossover N*</a><a href="#caveats">Caveats</a></nav>'
    parts = [f"<!doctype html><html><head><meta charset='utf-8'><title>micro_bench: {html.escape(dataset.name)}</title>"
             f"<style>{CSS}</style></head><body><h1>micro_bench · {html.escape(dataset.name)}</h1>", head, nav]
    for sid, title, figs in sections:
        parts.append(f'<h2 id="{sid}">{html.escape(title)}</h2>')
        if not figs:
            parts.append("<p class='meta'>No data yet.</p>")
        for f in figs:
            parts.append(f'<figure><img src="{f["name"]}.png" alt="{html.escape(f["title"])}">'
                         f'<figcaption><b>{html.escape(f["title"])}.</b> {html.escape(f["caption"])} '
                         f'<a href="{f["name"]}.pdf">PDF</a></figcaption></figure>')
        if sid == "speedup":
            parts.append('<h3 id="crossover">Crossover N*</h3><p class="meta">Smallest N from which materializing '
                         'common_node is faster at every larger measured N. <i>always</i>: table wins at every N; '
                         '<i>never</i>: view still wins at the largest N; –: no paired view/table data.</p>' + xover)
        if sid == "predictors" and predictors:
            parts.append(predictors)
    parts.append('<h2 id="caveats">Caveats</h2><ul class="caveats">' + "".join(f"<li>{c}</li>" for c in CAVEATS)
                 + "</ul></body></html>")
    return "\n".join(parts)


def observed_grid(meta: dict, cells: dict) -> dict:
    """Grid axes to draw: the dataset's grid, restricted to values that have data."""
    g = meta.get("grid") or {}
    have = {k: {c[k] for c in cells.values()} for k in CELL}
    out = {}
    for key, gk in (("projects", "project"), ("sf", "sf"), ("mem_gb", "mem_gb"), ("threads", "threads"),
                    ("common", "common"), ("sinks", "sinks")):
        vals = [v for v in g.get(key, []) if v in have[gk]] or sorted(have[gk])
        extra = sorted(v for v in have[gk] if v not in vals)
        out[key] = vals + extra if key in ("projects", "common") else sorted(set(vals) | set(extra))
    # keep the full N range of the requested grid so axes are comparable across charts
    if g.get("sinks"):
        out["sinks"] = sorted(set(g["sinks"]) | set(out["sinks"]))
    return out


def main(dataset: Path, out: Path | None = None) -> Path:
    dataset = Path(dataset)
    out = Path(out) if out else dataset / "viz"
    out.mkdir(parents=True, exist_ok=True)
    apply_style()
    runs, models, meta = load(dataset)
    if not runs:
        raise SystemExit(f"{dataset}: no runs yet")
    cells = aggregate(runs, models)
    grid = observed_grid(meta, cells)
    sections = [
        ("runtime", "1 · Runtime vs N: inline vs materialized", chart_runtime(cells, grid, out)),
        ("speedup", "2 · Speedup of materializing", chart_speedup(cells, grid, out)),
        ("cpu", "3a · CPU", chart_cpu(cells, grid, out)),
        ("memory", "3b · Memory", chart_memory(cells, grid, out)),
        ("spill", "3c · Spill", chart_spill(cells, grid, out)),
        ("failures", "3d · Failures", chart_failures(cells, grid, out)),
    ]
    pfigs, pstats = chart_predictors(cells, grid, out)
    sections.append(("predictors", "4 · What predicts the benefit of materializing", pfigs))
    (out / "predictors.json").write_text(json.dumps(pstats, indent=1))
    xrows = crossover(cells, grid)
    (out / "crossover.json").write_text(json.dumps(xrows, indent=1))
    (out / "index.html").write_text(index_html(meta, runs, sections, crossover_html(xrows, grid), dataset,
                                              predictors_html(pstats)))
    n = sum(len(f) for _, _, f in sections)
    print(f"wrote {n} charts (PNG + PDF) and {out / 'index.html'}")
    return out


if __name__ == "__main__":
    import sys
    main(Path(sys.argv[1]), Path(sys.argv[2]) if len(sys.argv) > 2 else None)
