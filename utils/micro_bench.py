#!/usr/bin/env python3
"""Benchmarks the microbenchmarks m01..m08 end to end with dbt over a grid of
DuckDB and DAG settings, into a resumable dataset (see MB_PLAN.md).

  python -m utils.micro_bench run  [projects ...] [--dataset data/micro_bench/<name>] [grid flags]
                                   [--reps 3] [--timeout 1200] [--pilot K] [--max-hours H] [--dry-run]
  python -m utils.micro_bench status data/micro_bench/<name>
  python -m utils.micro_bench viz    data/micro_bench/<name> [--out <dataset>/viz]

Grid flags (defaults shown; the full grid is --sf 1 10 --mem 2 8 32 --threads 8 16 32 --sinks 2-16):
  --projects m01 m08 (or positional; prefixes ok; default all)  --sf 10   --mem 32 (GB)
  --threads 16 (DuckDB threads)   --common view table   --sinks 2 3 16   --reps 3 (median of ok reps)

Each run builds one project in a fresh sandbox <dataset>/work/<run_id>/: an empty
warehouse.duckdb whose main.lineitem / main.orders are views over the TPC-H cache
(attached read-only as `tpch`), a generated profiles.yml (memory_limit, threads,
profiling, the utils.micro_bench_plugin DuckDB file log), and
`dbt run --threads N+1 --vars '{micro_sinks: N, micro_common: <c>}'`.

Dataset layout:
  meta.json       grid (merged across resumes), host, versions, seed, history
  runs.jsonl      one line per run (key run_id); written after its models
  models.jsonl    one line per model per run (run_id foreign key)
  progress.json   heartbeat of a live `run` (read by `status`)
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import platform
import random
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DBT = ROOT / ".venv" / "bin" / "dbt"
DEFAULT_DATASET = ROOT / "data" / "micro_bench" / "main"
MEASURE_JSON = ROOT / "micro_measure.json"

DEFAULT_GRID = {"sf": [10.0], "mem_gb": [32], "threads": [16],
                "common": ["view", "table"], "sinks": [2, 3, 16]}
DEFAULT_REPS = 3  # viz uses the median of a cell's ok reps
CELL_KEYS = ("project", "sf", "mem_gb", "threads", "common", "sinks", "rep")
DEFAULT_OVERHEAD_S = 4.0
MIN_GROUP = 5
PRIOR_ONLY_BELOW = 20
N_BOOT = 200

# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------


def micro_projects() -> list[str]:
    from utils.micro_measure import micro_projects as mp
    return mp()


def resolve_projects(names: list[str] | None) -> list[str]:
    allp = micro_projects()
    if not names:
        return allp
    out = []
    for n in names:
        hits = [p for p in allp if p == n or p.startswith(n)]
        if len(hits) != 1:
            raise SystemExit(f"project {n!r} matches {hits or 'nothing'} in {allp}")
        out.append(hits[0])
    return out


def parse_ints(vals: list[str]) -> list[int]:
    out: list[int] = []
    for v in vals:
        for part in str(v).split(","):
            if "-" in part:
                a, b = part.split("-")
                out += range(int(a), int(b) + 1)
            elif part:
                out.append(int(part))
    return sorted(set(out))


def fmt_dur(s: float | None) -> str:
    if s is None or not math.isfinite(s):
        return "?"
    s = max(0.0, s)
    if s < 60:
        return f"{s:.1f}s"
    if s < 600:
        return f"{int(s) // 60}m{int(s) % 60:02d}s"
    m = int(round(s / 60))
    if m < 60:
        return f"{m}m"
    return f"{m // 60}h{m % 60:02d}m"


def fmt_at(seconds_from_now: float) -> str:
    return (dt.datetime.now() + dt.timedelta(seconds=seconds_from_now)).strftime("%a %H:%M")


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def sf_label(sf: float) -> str:
    return f"sf{sf:g}"


def run_id(cell: dict) -> str:
    key = "|".join(str(cell[k]) if k != "sf" else f"{float(cell[k]):g}" for k in CELL_KEYS)
    return hashlib.sha1(key.encode()).hexdigest()[:16]


def make_cell(project, sf, mem_gb, threads, common, sinks, rep) -> dict:
    c = {"project": project, "sf": float(sf), "mem_gb": int(mem_gb), "threads": int(threads),
         "common": common, "sinks": int(sinks), "rep": int(rep)}
    c["run_id"] = run_id(c)
    return c


def cell_label(c: dict) -> str:
    return (f"{sf_label(c['sf'])} {c['project'][:3]} {c['common']} N={c['sinks']} "
            f"mem={c['mem_gb']}G thr={c['threads']}" + (f" rep={c['rep']}" if c.get("rep") else ""))


def pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def versions() -> dict:
    from importlib.metadata import PackageNotFoundError, version
    out = {}
    for pkg in ("duckdb", "dbt-core", "dbt-duckdb"):
        try:
            out[pkg] = version(pkg)
        except PackageNotFoundError:
            out[pkg] = None
    return out


def git_sha() -> str | None:
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                             check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                               capture_output=True, text=True).stdout.strip()
        return sha + ("-dirty" if dirty else "")
    except Exception:
        return None


def host_info() -> dict:
    info = {"hostname": platform.node(), "nproc": os.cpu_count(), "python": platform.python_version()}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                info["ram_bytes"] = int(line.split()[1]) * 1024
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                info["cpu_model"] = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return info


# --------------------------------------------------------------------------
# Grid and run order
# --------------------------------------------------------------------------


def grid_from_args(args) -> dict:
    return {"projects": resolve_projects((args.projects or []) + (args.projects_pos or [])),
            "sf": sorted({float(x) for x in args.sf}),
            "mem_gb": sorted({int(x) for x in args.mem}),
            "threads": sorted({int(x) for x in args.threads}),
            "common": [c for c in ("view", "table") if c in args.common],
            "sinks": parse_ints(args.sinks),
            "reps": int(args.reps)}


def grid_cells(grid: dict) -> list[dict]:
    return [make_cell(p, sf, m, t, c, n, r)
            for sf in grid["sf"] for p in grid["projects"] for m in grid["mem_gb"]
            for t in grid["threads"] for c in grid["common"] for n in grid["sinks"]
            for r in range(grid["reps"])]


def merge_grids(a: dict, b: dict) -> dict:
    out = {}
    for k in ("projects", "sf", "mem_gb", "threads", "common", "sinks"):
        vals = list(a.get(k, [])) + [v for v in b.get(k, []) if v not in a.get(k, [])]
        out[k] = vals if k in ("projects", "common") else sorted(vals)
    out["reps"] = max(a.get("reps", 1), b.get("reps", 1))
    return out


def order_runs(cells: list[dict], seed: int) -> list[dict]:
    """Grouped by sf (ascending), shuffled within an sf with a fixed seed."""
    out = []
    for sf in sorted({c["sf"] for c in cells}):
        group = sorted((c for c in cells if c["sf"] == sf), key=lambda c: c["run_id"])
        random.Random(f"{seed}-{sf:g}").shuffle(group)
        out += group
    return out


def pilot_select(cells: list[dict], k: int, seed: int) -> list[dict]:
    """K cells per sf, balanced across project/common/mem/threads, N spread evenly (rep 0 only)."""
    out = []
    for sf in sorted({c["sf"] for c in cells}):
        pool = [c for c in cells if c["sf"] == sf and c["rep"] == 0]
        rng = random.Random(f"pilot-{seed}-{sf:g}")
        combos = sorted({(c["project"], c["common"], c["mem_gb"], c["threads"]) for c in pool})
        ns = sorted({c["sinks"] for c in pool})
        kk = min(k, len(pool))
        n_targets = [ns[round(i * (len(ns) - 1) / max(kk - 1, 1))] for i in range(kk)]
        rng.shuffle(n_targets)
        counts = [Counter() for _ in range(4)]
        pair_counts: Counter = Counter()
        index = {(c["project"], c["common"], c["mem_gb"], c["threads"], c["sinks"]): c for c in pool}
        chosen: set = set()
        for i in range(kk):
            def score(cb):
                return (sum(counts[d][cb[d]] for d in range(4))
                        + sum(pair_counts[(d, e, cb[d], cb[e])] for d in range(4) for e in range(d + 1, 4)) * 0.5,
                        rng.random())
            for cb in sorted(combos, key=score):
                n = n_targets[i]
                cands = [index.get(cb + (n,))] + [index.get(cb + (m,)) for m in sorted(ns, key=lambda m: abs(m - n))]
                c = next((x for x in cands if x is not None and x["run_id"] not in chosen), None)
                if c is not None:
                    break
            else:
                break
            chosen.add(c["run_id"])
            out.append(c)
            for d in range(4):
                counts[d][cb[d]] += 1
            for d in range(4):
                for e in range(d + 1, 4):
                    pair_counts[(d, e, cb[d], cb[e])] += 1
    return out


# --------------------------------------------------------------------------
# Dataset persistence
# --------------------------------------------------------------------------


def read_jsonl(path: Path) -> list[dict]:
    out = []
    if not path.exists():
        return out
    with path.open() as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass  # torn last line from a crash
    return out


def write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with tmp.open("w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class Dataset:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.meta_path = self.path / "meta.json"
        self.runs_path = self.path / "runs.jsonl"
        self.models_path = self.path / "models.jsonl"
        self.progress_path = self.path / "progress.json"
        self.work = self.path / "work"

    def exists(self) -> bool:
        return self.meta_path.exists()

    def meta(self) -> dict:
        return json.loads(self.meta_path.read_text()) if self.meta_path.exists() else {}

    def all_runs(self) -> list[dict]:
        return read_jsonl(self.runs_path)

    def runs(self) -> dict[str, dict]:
        """Latest attempt per run_id."""
        out: dict[str, dict] = {}
        for r in self.all_runs():
            if r["run_id"] not in out or r.get("attempt", 0) >= out[r["run_id"]].get("attempt", 0):
                out[r["run_id"]] = r
        return out

    def progress(self) -> dict:
        try:
            return json.loads(self.progress_path.read_text())
        except (OSError, json.JSONDecodeError):
            return {}

    def write_progress(self, data: dict) -> None:
        write_atomic(self.progress_path, json.dumps(data, indent=1, default=str))

    def init_meta(self, grid: dict, seed: int, argv: list[str]) -> None:
        self.path.mkdir(parents=True, exist_ok=True)
        entry = {"at": now_iso(), "grid": grid, "argv": argv}
        if self.meta_path.exists():
            meta = self.meta()
            if meta.get("grid") != merge_grids(meta.get("grid", {}), grid):
                merged = merge_grids(meta.get("grid", {}), grid)
                print(f"grid change: {json.dumps(meta.get('grid'))} -> {json.dumps(merged)}")
                meta["grid"] = merged
            meta.setdefault("history", []).append(entry)
        else:
            meta = {"created_at": now_iso(), "grid": grid, "seed": seed, "host": host_info(),
                    "versions": versions(), "git_sha": git_sha(), "history": [entry]}
        write_atomic(self.meta_path, json.dumps(meta, indent=1))

    def drop_orphans(self) -> int:
        """Drops models.jsonl rows of (run_id, attempt) that have no run line (a run that died)."""
        if not self.models_path.exists():
            return 0
        done = {(r["run_id"], r.get("attempt", 0)) for r in self.all_runs()}
        models = read_jsonl(self.models_path)
        keep = [m for m in models if (m["run_id"], m.get("attempt", 0)) in done]
        with self.models_path.open() as f:
            raw_lines = sum(1 for line in f if line.strip())
        if len(keep) != raw_lines:
            write_atomic(self.models_path, "".join(json.dumps(m) + "\n" for m in keep))
        return raw_lines - len(keep)

    def append_run(self, run: dict, models: list[dict]) -> None:
        self.path.mkdir(parents=True, exist_ok=True)
        for path, rows in ((self.models_path, models), (self.runs_path, [run])):
            with path.open("a") as f:
                for row in rows:
                    f.write(json.dumps(row, default=str) + "\n")
                f.flush()
                os.fsync(f.fileno())


# --------------------------------------------------------------------------
# Prior and estimator (§4.6)
# --------------------------------------------------------------------------


class Prior:
    """Shape of run costs over project, common, N and sf, from micro_measure.json (sequential totals)."""

    FALLBACK_UNIT_S = 0.25  # per model per sf unit when micro_measure.json is missing

    def __init__(self, path: Path | None = MEASURE_JSON):
        self.totals: dict = {}
        self.sf0 = 10.0
        if path is not None and Path(path).exists():
            d = json.loads(Path(path).read_text())
            self.sf0 = float(d.get("sf", 10))
            for r in d.get("results", []):
                if "totals" in r:
                    self.totals[r["project"]] = {int(n): t for n, t in r["totals"].items()}
        per_unit = [t[n][k] / (n + 1) for t in self.totals.values() for n in t for k in ("inline", "materialize")]
        self.unit = (float(np.median(per_unit)) / self.sf0) if per_unit else self.FALLBACK_UNIT_S

    @property
    def available(self) -> bool:
        return bool(self.totals)

    def __call__(self, c: dict) -> float:
        t = self.totals.get(c["project"], {}).get(int(c["sinks"]))
        if t is not None:
            return t["inline" if c["common"] == "view" else "materialize"] * c["sf"] / self.sf0
        return (c["sinks"] + 1) * self.unit * c["sf"]


LEVELS = [("sf", "project", "common", "mem_gb", "threads"), ("sf", "project", "common"),
          ("sf", "mem_gb", "threads"), ("sf",), ()]


def level_key(c: dict, level: tuple) -> tuple:
    return tuple(c[k] for k in level)


class Estimator:
    """Predicts wall_s = overhead + k * prior(run), k from the finest group with >= MIN_GROUP finished runs."""

    def __init__(self, prior: Prior, timeout: float, min_group: int = MIN_GROUP):
        self.prior = prior
        self.timeout = timeout
        self.min_group = min_group
        self.overhead = DEFAULT_OVERHEAD_S
        self.n = 0
        self.groups: dict[tuple, tuple[np.ndarray, np.ndarray]] = {}

    def actual_dag(self, r: dict) -> float:
        if r.get("status") == "ok" and r.get("dag_s") is not None:
            return float(r["dag_s"])
        return max(float(r.get("wall_s") or 0.0) - self.overhead, 0.0)

    def fit(self, finished: list[dict], warmup_overheads: list[float] | None = None) -> "Estimator":
        ok_over = [r["wall_s"] - r["dag_s"] for r in finished
                   if r.get("status") == "ok" and r.get("dag_s") is not None and r.get("wall_s")]
        src = ok_over if len(ok_over) >= 3 else (list(warmup_overheads or []) + ok_over)
        self.overhead = float(np.median(src)) if src else DEFAULT_OVERHEAD_S
        acc: dict[tuple, tuple[list, list]] = defaultdict(lambda: ([], []))
        for r in finished:
            if r.get("wall_s") is None:
                continue
            a, p = self.actual_dag(r), self.prior(r)
            for lv in LEVELS:
                g = acc[(lv, level_key(r, lv))]
                g[0].append(a)
                g[1].append(p)
        self.groups = {k: (np.array(a), np.array(p)) for k, (a, p) in acc.items()}
        self.n = len(self.groups.get(((), ()), ([], []))[0])
        return self

    def group_of(self, c: dict) -> tuple | None:
        for lv in LEVELS:
            key = (lv, level_key(c, lv))
            g = self.groups.get(key)
            if g is not None and (len(g[0]) >= self.min_group or (lv == () and len(g[0]) > 0)):
                return key
        return None

    def k_of(self, key: tuple | None) -> float:
        if key is None:
            return 1.0
        a, p = self.groups[key]
        return float(a.sum() / p.sum()) if p.sum() > 0 else 1.0

    @property
    def cap(self) -> float:
        return self.timeout + self.overhead

    def predict(self, c: dict) -> float:
        return min(self.overhead + self.k_of(self.group_of(c)) * self.prior(c), self.cap)

    def predict_dag(self, c: dict) -> float:
        return self.predict(c) - self.overhead

    @property
    def prior_only(self) -> bool:
        return self.n < PRIOR_ONLY_BELOW

    def eta(self, pending: list[dict], n_boot: int = N_BOOT, seed: int = 0) -> dict:
        """Remaining wall time for `pending`: point, median and P10-P90 over bootstrap draws of k."""
        if not pending:
            return {"point": 0.0, "median": 0.0, "p10": 0.0, "p90": 0.0, "n": 0,
                    "prior_only": self.prior_only, "n_finished": self.n}
        by_group: dict = defaultdict(list)
        for c in pending:
            by_group[self.group_of(c)].append(self.prior(c))
        rng = np.random.default_rng(seed)
        draws = np.zeros(n_boot)
        point = 0.0
        cap_dag = self.timeout
        for key, priors in by_group.items():
            pv = np.array(priors)
            k = self.k_of(key)
            point += float(np.minimum(k * pv, cap_dag).sum())
            if key is None:
                draws += float(np.minimum(k * pv, cap_dag).sum())
                continue
            a, p = self.groups[key]
            idx = rng.integers(0, len(a), size=(n_boot, len(a)))
            kb = a[idx].sum(1) / np.maximum(p[idx].sum(1), 1e-12)
            draws += np.minimum(kb[:, None] * pv[None, :], cap_dag).sum(1)
        base = self.overhead * len(pending)
        point += base
        draws += base
        p10, p50, p90 = np.percentile(draws, [10, 50, 90])
        return {"point": point, "median": float(p50), "p10": float(p10), "p90": float(p90), "n": len(pending),
                "prior_only": self.prior_only, "n_finished": self.n}


def fmt_eta(e: dict) -> str:
    s = f"{fmt_dur(e['median'])} (P10–P90 {fmt_dur(e['p10'])}–{fmt_dur(e['p90'])})"
    return s + (" [prior only]" if e.get("prior_only") else "")


# --------------------------------------------------------------------------
# One run: sandbox, dbt, collection
# --------------------------------------------------------------------------

ANSI = re.compile(r"\x1b\[[0-9;]*m")
MAIN_STMT = re.compile(r'create\s+(?:or\s+replace\s+)?(table|view)\s+(?:if\s+not\s+exists\s+)?'
                       r'(?:"[^"]*"\.)*"([^"]+)__dbt_tmp"\s+as\b', re.IGNORECASE)
METRIC = re.compile(r"^\{'metric': (\w+), 'value': ([-+0-9.eE]+|nan|inf)\}$")
METRIC_COLS = {"CPU_TIME": "cpu_time_s", "LATENCY": "latency_s", "BLOCKED_THREAD_TIME": "blocked_thread_time_s",
               "TOTAL_MEMORY_ALLOCATED": "mem_allocated_bytes", "SYSTEM_PEAK_BUFFER_MEMORY": "sys_peak_buffer_bytes",
               "SYSTEM_PEAK_TEMP_DIR_SIZE": "sys_peak_temp_bytes", "TOTAL_BYTES_READ": "bytes_read",
               "TOTAL_BYTES_WRITTEN": "bytes_written", "CUMULATIVE_ROWS_SCANNED": "rows_scanned"}
INT_METRICS = {"mem_allocated_bytes", "sys_peak_buffer_bytes", "sys_peak_temp_bytes", "bytes_read",
               "bytes_written", "rows_scanned"}


def dbt_vars(c: dict) -> str:
    return f"{{micro_sinks: {c['sinks']}, micro_common: {c['common']}}}"


def dbt_command(c: dict, work: Path) -> list[str]:
    return [str(DBT), "run", "--project-dir", str(ROOT / "projects" / c["project"]), "--profiles-dir", str(work),
            "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
            "--threads", str(c["sinks"] + 1), "--vars", dbt_vars(c)]


def log_dir_for(c: dict, work: Path) -> Path:
    """DuckDB's file log fsyncs each entry (~70 ms per statement on disk): keep it on tmpfs."""
    shm = Path(os.environ.get("MICRO_BENCH_LOG_ROOT", "/dev/shm"))
    if shm.is_dir() and os.access(shm, os.W_OK):
        return shm / f"micro_bench-{os.getpid()}-{work.name}"
    return work / "duckdb_log"


def profile_yml(c: dict, work: Path, tpch: Path) -> str:
    import yaml
    prof = {c["project"]: {"target": "bench", "outputs": {"bench": {
        "type": "duckdb", "path": str(work / "warehouse.duckdb"), "threads": c["sinks"] + 1,
        "attach": [{"path": str(tpch), "alias": "tpch", "read_only": True}],
        # temp_directory goes to duckdb.connect: dbt-duckdb re-SETs `settings` on every cursor, and
        # DuckDB refuses to switch temp_directory once it has spilled ("Cannot switch temporary directory").
        "config_options": {"temp_directory": str(work / "tmp")},
        "settings": {"memory_limit": f"{c['mem_gb']}GB", "threads": c["threads"],
                     "enable_profiling": "no_output", "profiling_coverage": "ALL"},
        "plugins": [{"module": "utils.micro_bench_plugin", "config": {"log_dir": str(log_dir_for(c, work))}}],
    }}}}
    return yaml.safe_dump(prof, sort_keys=False)


def make_sandbox(c: dict, work: Path, tpch: Path) -> None:
    import duckdb
    for d in (work, log_dir_for(c, work)):
        if d.exists():
            shutil.rmtree(d)
    (work / "tmp").mkdir(parents=True)
    con = duckdb.connect(str(work / "warehouse.duckdb"))
    con.execute(f"attach '{tpch}' as tpch (read_only)")
    for t in ("lineitem", "orders"):
        con.execute(f"create view main.{t} as select * from tpch.main.{t}")
    con.close()
    (work / "profiles.yml").write_text(profile_yml(c, work, tpch))


class Interrupt:
    """First Ctrl-C: stop after the current run. Second: kill the current dbt too."""

    def __init__(self):
        self.count = 0
        self.pgid: int | None = None

    def __call__(self, signum, frame):
        self.count += 1
        if self.count == 1:
            print("\n[ctrl-c] finishing the current run, then stopping (ctrl-c again to kill it)", flush=True)
        else:
            print("\n[ctrl-c] killing the current run", flush=True)
            if self.pgid:
                try:
                    os.killpg(self.pgid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

    @property
    def stop(self) -> bool:
        return self.count >= 1

    @property
    def kill(self) -> bool:
        return self.count >= 2


def run_dbt(cmd: list[str], work: Path, timeout: float, intr: Interrupt | None) -> dict:
    env = os.environ | {"PYTHONPATH": str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""),
                        "DO_NOT_TRACK": "1", "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    out, err = (work / "dbt.stdout").open("wb"), (work / "dbt.stderr").open("wb")
    t0 = time.perf_counter()
    proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=out, stderr=err, start_new_session=True)
    if intr is not None:
        intr.pgid = proc.pid
    timed_out = False
    status = ru = None
    kill_at: list[tuple[float, int]] = []
    try:
        while True:
            pid, status, ru = os.wait4(proc.pid, os.WNOHANG)
            if pid == proc.pid:
                break
            now = time.perf_counter()
            if not timed_out and now - t0 > timeout:
                timed_out = True
                # SIGINT first: dbt cancels the queries and still writes run_results.json and the log
                kill_at = [(now, signal.SIGINT), (now + 15.0, signal.SIGTERM), (now + 25.0, signal.SIGKILL)]
            while kill_at and kill_at[0][0] <= now:
                try:
                    os.killpg(proc.pid, kill_at.pop(0)[1])
                except ProcessLookupError:
                    pass
            time.sleep(0.05)
    finally:
        wall = time.perf_counter() - t0
        out.close()
        err.close()
        if intr is not None:
            intr.pgid = None
    proc.returncode = os.waitstatus_to_exitcode(status)
    return {"returncode": proc.returncode, "wall_s": wall, "timed_out": timed_out,
            "peak_rss_bytes": ru.ru_maxrss * 1024 if ru else None}


def parse_ts(s: str | None) -> float | None:
    if not s:
        return None
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def read_duckdb_log(log_dir: Path) -> dict[str, dict]:
    """Per model: metrics of its main statement (`create table|view "<model>__dbt_tmp" as`)."""
    import duckdb
    path = log_dir / "duckdb_log_entries.csv"
    if not path.exists():
        return {}
    con = duckdb.connect()
    cols = "{'context_id': 'VARCHAR', 'timestamp': 'VARCHAR', 'type': 'VARCHAR', 'log_level': 'VARCHAR', 'message': 'VARCHAR'}"
    rows = None
    for extra in ("", ", ignore_errors=true"):
        try:
            rows = con.execute(f"select context_id, timestamp, type, message from read_csv(?, header=true, "
                               f"columns={cols}, quote='\"', escape='\"'{extra})", [str(path)]).fetchall()
            break
        except duckdb.Error:
            continue
    con.close()
    if rows is None:
        return {}
    stmts: dict[str, tuple] = {}  # context_id -> (model, kind, ts)
    metrics: dict[str, dict] = defaultdict(dict)
    for ctx, ts, typ, msg in rows:
        if typ == "QueryLog" and msg:
            m = MAIN_STMT.search(msg)
            if m:
                stmts[ctx] = (m.group(2), m.group(1).lower(), ts)
        elif typ == "Metrics" and msg:
            m = METRIC.match(msg.strip())
            if m and m.group(1) in METRIC_COLS:
                metrics[ctx][METRIC_COLS[m.group(1)]] = float(m.group(2))
    out: dict[str, dict] = {}
    for ctx, (model, kind, ts) in sorted(stmts.items(), key=lambda kv: kv[1][2] or ""):
        row = {"log_materialized": kind, "query_start_ts": ts}
        for col in METRIC_COLS.values():
            v = metrics.get(ctx, {}).get(col)
            row[col] = (int(v) if col in INT_METRICS else v) if v is not None else None
        out[model] = row  # the last statement for a model wins
    return out


def first_error_line(results: list[dict], stdout: str, stderr: str) -> str | None:
    for r in results:
        if r.get("status") in ("error", "fail", "runtime error") and r.get("message"):
            return r["message"].strip().splitlines()[0][:500]
    for text in (stdout, stderr):
        for line in ANSI.sub("", text).splitlines():
            if re.search(r"error", line, re.IGNORECASE) and "ERROR=0" not in line:
                return line.strip()[:500]
    return None


def table_rows(db: Path, names: list[str]) -> dict[str, int | None]:
    import duckdb
    out: dict[str, int | None] = {}
    if not names or not db.exists():
        return out
    try:
        con = duckdb.connect(str(db), read_only=True)
    except duckdb.Error:
        return out
    try:
        for n in names:
            try:
                out[n] = con.execute(f'select count(*) from main."{n}"').fetchone()[0]
            except duckdb.Error:
                out[n] = None
    finally:
        con.close()
    return out


def collect(c: dict, work: Path, proc: dict) -> tuple[dict, list[dict]]:
    rr_path = work / "target" / "run_results.json"
    rr = {}
    if rr_path.exists():
        try:
            rr = json.loads(rr_path.read_text())
        except json.JSONDecodeError:
            rr = {}
    results = [r for r in rr.get("results", []) if r.get("unique_id", "").startswith("model.")]
    stdout = (work / "dbt.stdout").read_text(errors="replace") if (work / "dbt.stdout").exists() else ""
    stderr = (work / "dbt.stderr").read_text(errors="replace") if (work / "dbt.stderr").exists() else ""

    blob = stdout + stderr + "".join(r.get("message") or "" for r in results)
    if proc["timed_out"]:
        status = "timeout"
    elif proc["returncode"] == 0 and results and all(r["status"] == "success" for r in results):
        status = "ok"
    elif "Out of Memory Error" in blob:
        status = "oom"
    else:
        status = "error"

    log_dir = log_dir_for(c, work)
    log = read_duckdb_log(log_dir)
    if log_dir != work / "duckdb_log" and log_dir.exists():
        shutil.move(str(log_dir), str(work / "duckdb_log"))
    by_name = {r["unique_id"].split(".")[-1]: r for r in results}
    names = ["common_node"] + [f"sink_{k}" for k in range(1, c["sinks"] + 1)]
    mat = {n: ("table" if n.startswith("sink_") else c["common"]) for n in names}
    counts = table_rows(work / "warehouse.duckdb",
                        [n for n in names if mat[n] == "table" and by_name.get(n, {}).get("status") == "success"])
    starts, ends, models = [], [], []
    for n in names:
        r = by_name.get(n)
        ex = next((t for t in (r or {}).get("timing", []) if t["name"] == "execute"), None)
        s, e = (parse_ts(ex["started_at"]), parse_ts(ex["completed_at"])) if ex else (None, None)
        if s is not None and e is not None:
            starts.append(s)
            ends.append(e)
        m = {k: c[k] for k in CELL_KEYS} | {"run_id": c["run_id"], "attempt": c.get("attempt", 0), "model": n,
                                            "materialized": mat[n],
                                            "status": r["status"] if r else ("timeout" if status == "timeout" else "not_run"),
                                            "exec_started_at": ex["started_at"] if ex else None,
                                            "exec_completed_at": ex["completed_at"] if ex else None,
                                            "dbt_execution_time_s": r.get("execution_time") if r else None,
                                            "rows": counts.get(n) if mat[n] == "table" else None}
        lg = log.get(n, {})
        m |= {col: lg.get(col) for col in METRIC_COLS.values()}
        m["query_start_ts"] = lg.get("query_start_ts")
        if r and r["status"] not in ("success",) and r.get("message"):
            m["message"] = r["message"].strip()[:500]
        models.append(m)

    run = {k: c[k] for k in CELL_KEYS} | {
        "run_id": c["run_id"], "attempt": c.get("attempt", 0), "status": status,
        "error_msg": (None if status == "ok" else f"timeout after {proc['wall_s']:.0f}s" if status == "timeout"
                      else first_error_line(results, stdout, stderr)),
        "dag_s": (max(ends) - min(starts)) if starts else None,
        "dbt_elapsed_s": rr.get("elapsed_time"), "wall_s": proc["wall_s"],
        "peak_rss_bytes": proc["peak_rss_bytes"], "returncode": proc["returncode"],
        "dbt_threads": c["sinks"] + 1, "n_models": len(names),
        "n_models_logged": sum(1 for n in names if n in log),
    }
    return run, models


def execute(c: dict, work: Path, tpch: Path, timeout: float, intr: Interrupt | None) -> tuple[dict, list[dict]]:
    make_sandbox(c, work, tpch)
    proc = run_dbt(dbt_command(c, work), work, timeout, intr)
    return collect(c, work, proc)


# --------------------------------------------------------------------------
# `run`
# --------------------------------------------------------------------------


class Live:
    def __init__(self):
        self.tty = sys.stdout.isatty()

    def line(self, text: str) -> None:
        if self.tty:
            width = shutil.get_terminal_size((200, 20)).columns
            sys.stdout.write("\r\x1b[2K" + text[: width - 1])
        else:
            sys.stdout.write(text + "\n")
        sys.stdout.flush()

    def block(self, text: str) -> None:
        if self.tty:
            sys.stdout.write("\r\x1b[2K")
        print(text, flush=True)


def fail_summary(runs: list[dict]) -> str:
    cnt = Counter(r["status"] for r in runs if r["status"] != "ok")
    return ", ".join(f"{v} {k}" for k, v in sorted(cnt.items())) or "none"


def pending_full_grid(ds: Dataset) -> list[dict]:
    meta = ds.meta()
    if not meta.get("grid"):
        return []
    done = ds.runs()
    return [c for c in grid_cells(meta["grid"]) if c["run_id"] not in done]


def print_estimate(est: Estimator, pending: list[dict], title: str) -> None:
    e = est.eta(pending)
    basis = "prior only (micro_measure.json, no calibration yet)" if est.n == 0 else \
        f"calibrated on {est.n} finished runs" + (" — few, treat as prior-only" if est.prior_only else "")
    if not est.prior.available:
        basis += "; micro_measure.json missing: (N+1)-unit prior"
    print(f"{title}: {len(pending)} runs, ETA {fmt_eta(e)} → done ~{fmt_at(e['median'])}")
    print(f"  basis: {basis}; overhead/run {est.overhead:.1f}s")
    for sf in sorted({c["sf"] for c in pending}):
        sub = [c for c in pending if c["sf"] == sf]
        es = est.eta(sub)
        print(f"  {sf_label(sf):>5}: {len(sub):5d} runs  {fmt_eta(es)}")
        by_p = defaultdict(float)
        for c in sub:
            by_p[c["project"]] += est.predict(c)
        print("         " + "  ".join(f"{p[:3]} {fmt_dur(v)}" for p, v in sorted(by_p.items())))
    # Before calibration the prior ignores mem and threads, so group by (sf, project, common) then;
    # once calibrated, by the full cell.
    full = est.n > 0
    cells = defaultdict(lambda: [0.0, 0])
    for c in pending:
        k = (c["sf"], c["project"], c["common"]) + ((c["mem_gb"], c["threads"]) if full else ())
        cells[k][0] += est.predict(c)
        cells[k][1] += 1
    print("  most expensive cells (summed over N" + ("" if full else ", mem and threads") + "):")
    for k, (v, n) in sorted(cells.items(), key=lambda kv: -kv[1][0])[:10]:
        extra = f" mem={k[3]}G thr={k[4]}" if full else ""
        print(f"    {fmt_dur(v):>7}  {sf_label(k[0])} {k[1]} {k[2]}{extra} ({n} runs)")


def cmd_run(args) -> None:
    ds = Dataset(Path(args.dataset))
    grid = grid_from_args(args)
    cells = grid_cells(grid)
    if args.pilot:
        cells = pilot_select(cells, args.pilot, args.seed)
    done = ds.runs()
    todo = [c for c in cells if c["run_id"] not in done
            or (args.retry_failed and done[c["run_id"]]["status"] != "ok")]
    order = order_runs(todo, args.seed)
    for c in order:
        c["attempt"] = done[c["run_id"]].get("attempt", 0) + 1 if c["run_id"] in done else 0

    prior = Prior(MEASURE_JSON)
    est = Estimator(prior, args.timeout).fit(list(done.values()))

    if args.dry_run:
        print(f"dataset {ds.path} ({'exists' if ds.exists() else 'new'}): grid {len(grid_cells(grid))} runs"
              + (f", pilot {len(cells)}" if args.pilot else "") + f", {len(cells) - len(todo)} already done, "
              f"{len(order)} to run")
        for c in order[:3]:
            print("  " + cell_label(c) + ":\n    " + shlex.join(dbt_command(c, ds.work / c["run_id"])))
        print_estimate(est, order, "estimate")
        return

    ds.init_meta(grid, args.seed, sys.argv[1:])
    dropped = ds.drop_orphans()
    if dropped:
        print(f"dropped {dropped} orphan models.jsonl rows (runs that died mid-way)")
    if ds.work.exists():
        shutil.rmtree(ds.work, ignore_errors=True)
    shm = Path(os.environ.get("MICRO_BENCH_LOG_ROOT", "/dev/shm"))
    for stale in shm.glob("micro_bench-*-*") if shm.is_dir() else []:
        if not pid_alive(int(stale.name.split("-")[1])):
            shutil.rmtree(stale, ignore_errors=True)
    from utils.tpch_data import build
    tpch = {sf: build(sf) for sf in sorted({c["sf"] for c in order})}

    intr = Interrupt()
    signal.signal(signal.SIGINT, intr)
    live = Live()
    ver, sha = versions(), git_sha()
    t_start = time.time()
    session_runs: list[dict] = []
    warm_over: list[float] = []
    prev_cp = {"at": time.time(), "done_at": None}
    last_hourly = time.time()
    total = len(order)
    budget = args.max_hours * 3600 if args.max_hours else None
    print(f"dataset {ds.path}: {total} runs to do ({len(done)} already in the dataset)")
    print_estimate(est, order, "initial estimate")

    def progress(current: dict | None, state: str, eta: dict | None, idx: int) -> None:
        ds.write_progress({
            "pid": os.getpid(), "host": platform.node(), "state": state, "updated_at": now_iso(),
            "session_started_at": dt.datetime.fromtimestamp(t_start, dt.timezone.utc).isoformat(timespec="seconds"),
            "current": current, "session_planned": total, "session_done": idx,
            "fail": dict(Counter(r["status"] for r in session_runs if r["status"] != "ok")),
            "eta": eta, "argv": sys.argv[1:]})

    def checkpoint(reason: str, remaining: list[dict]) -> None:
        e = est.eta(remaining)
        lines = [f"── checkpoint ({reason}) · {now_iso()} · {len(session_runs)}/{total} done · "
                 f"elapsed {fmt_dur(time.time() - t_start)}"]
        lines.append(f"   remaining ETA {fmt_eta(e)} → done ~{fmt_at(e['median'])}; overhead/run {est.overhead:.1f}s")
        for sf in sorted({c["sf"] for c in remaining}):
            sub = [c for c in remaining if c["sf"] == sf]
            lines.append(f"   {sf_label(sf):>5}: {len(sub)} runs left, ETA {fmt_eta(est.eta(sub))}")
        fin = list(ds.runs().values())
        for sf in sorted({r["sf"] for r in fin}):
            ws = [r["wall_s"] for r in fin if r["sf"] == sf]
            lines.append(f"   {sf_label(sf):>5}: mean {np.mean(ws):.1f}s/run over {len(ws)} runs")
        grp = defaultdict(list)
        for r in fin:
            grp[(r["sf"], r["project"], r["common"])].append(r["wall_s"])
        slow = sorted(grp.items(), key=lambda kv: -np.mean(kv[1]))[:5]
        lines.append("   slowest groups: " + "; ".join(f"{sf_label(k[0])} {k[1][:3]} {k[2]} {np.mean(v):.0f}s"
                                                      for k, v in slow))
        done_at = time.time() + e["median"]
        if prev_cp["done_at"] is not None:
            lines.append(f"   drift since last checkpoint: {(done_at - prev_cp['done_at']) / 60:+.0f} min")
        full = pending_full_grid(ds)
        if full and len(full) != len(remaining):
            lines.append(f"   full grid in meta.json: {len(full)} runs pending, ETA {fmt_eta(est.eta(full))}")
        prev_cp.update(at=time.time(), done_at=done_at)
        live.block("\n".join(lines))

    eta = est.eta(order)
    progress(None, "running", eta, 0)
    idx = 0
    stopped = None
    for sf in sorted({c["sf"] for c in order}):
        group = [c for c in order if c["sf"] == sf]
        if not args.no_warmup:
            for p in sorted({c["project"] for c in group}):
                if intr.stop:
                    break
                w = make_cell(p, sf, max(grid["mem_gb"]), max(grid["threads"]), "view", min(grid["sinks"]), -1)
                live.line(f"[warm-up] {sf_label(sf)} {p}")
                progress({"warmup": True, **w, "started_at": now_iso(), "predicted_s": est.predict(w)},
                         "running", eta, idx)
                wrun, _ = execute(w, ds.work / f"warmup-{w['run_id']}", tpch[sf], args.timeout, intr)
                if not args.keep_work:
                    shutil.rmtree(ds.work / f"warmup-{w['run_id']}", ignore_errors=True)
                if wrun["status"] == "ok" and wrun["dag_s"] is not None:
                    warm_over.append(wrun["wall_s"] - wrun["dag_s"])
                else:
                    live.block(f"[warm-up] {sf_label(sf)} {p}: {wrun['status']} {wrun['error_msg']}")
            est.fit(list(ds.runs().values()), warm_over)
            if not intr.stop:
                checkpoint(f"warm-ups {sf_label(sf)} done", order[idx:])
        n_sf = 0
        for c in group:
            if intr.stop:
                stopped = "interrupted"
                break
            pred = est.predict(c)
            if budget is not None and (time.time() - t_start) + pred > budget:
                stopped = "budget"
                break
            c_start = now_iso()
            progress({**c, "started_at": c_start, "predicted_s": pred}, "running", eta, idx)
            work = ds.work / c["run_id"]
            run, models = execute(c, work, tpch[sf], args.timeout, intr)
            if not args.keep_work:
                shutil.rmtree(work, ignore_errors=True)
            if intr.kill:
                stopped = "killed"
                live.block(f"killed {cell_label(c)}: not recorded")
                break
            run |= {"predicted_s": pred, "started_at": c_start, "finished_at": now_iso(),
                    "versions": ver, "git_sha": sha}
            ds.append_run(run, models)
            session_runs.append(run)
            idx += 1
            n_sf += 1
            est.fit(list(ds.runs().values()), warm_over)
            remaining = order[idx:]
            eta = est.eta(remaining)
            progress(None, "running", eta, idx)
            live.line(f"[{idx}/{total} {100 * idx / total:.1f}%] {cell_label(c)} · last {run['wall_s']:.1f}s "
                      f"{run['status']} · elapsed {fmt_dur(time.time() - t_start)} · ETA {fmt_eta(eta)} → done "
                      f"~{fmt_at(eta['median'])} · fail: {fail_summary(session_runs)}")
            if run["status"] != "ok":
                live.block(f"   {run['status']}: {cell_label(c)}: {run['error_msg']}")
            if n_sf == 50:
                checkpoint(f"first 50 runs of {sf_label(sf)}", remaining)
            elif time.time() - last_hourly >= 3600:
                last_hourly = time.time()
                checkpoint("hourly", remaining)
        if stopped:
            break

    state = stopped or "finished"
    progress(None, state, est.eta(order[idx:]), idx)
    live.block(f"\n{state}: {idx}/{total} runs this session in {fmt_dur(time.time() - t_start)}; "
               f"fail: {fail_summary(session_runs)}")
    if stopped:
        argv = list(sys.argv[1:])
        if "--max-hours" in argv:
            i = argv.index("--max-hours")
            del argv[i:i + 2]
        if "--dataset" not in argv:
            argv += ["--dataset", str(ds.path)]
        print(f"resume with: python -m utils.micro_bench {shlex.join(argv)}")
    if ds.work.exists() and not args.keep_work:
        shutil.rmtree(ds.work, ignore_errors=True)


# --------------------------------------------------------------------------
# `status`
# --------------------------------------------------------------------------


def cmd_status(args) -> None:
    ds = Dataset(Path(args.dataset))
    if not ds.exists():
        raise SystemExit(f"{ds.path}: no meta.json")
    meta = ds.meta()
    runs = ds.runs()
    allcells = grid_cells(meta["grid"])
    pending = [c for c in allcells if c["run_id"] not in runs]
    est = Estimator(Prior(MEASURE_JSON), args.timeout).fit(list(runs.values()))
    prog = ds.progress()
    n_done = sum(1 for c in allcells if c["run_id"] in runs)
    print(f"{ds.path}  (created {meta.get('created_at')}, seed {meta.get('seed')})")
    print(f"grid: {len(allcells)} runs · done {n_done} ({100 * n_done / max(len(allcells), 1):.1f}%) · "
          f"pending {len(pending)}" + (f" · {len(runs) - n_done} extra runs outside the grid"
                                       if len(runs) > n_done else ""))
    st = Counter(r["status"] for r in runs.values())
    print("status: " + ", ".join(f"{k} {v}" for k, v in sorted(st.items())))
    for sf in sorted({c["sf"] for c in allcells}):
        sub = [c for c in allcells if c["sf"] == sf]
        d = sum(1 for c in sub if c["run_id"] in runs)
        print(f"  {sf_label(sf):>5}: {d}/{len(sub)}")

    state = prog.get("state")
    pid = prog.get("pid")
    alive = pid_alive(pid) and prog.get("host") in (None, platform.node())
    if state == "running" and alive:
        cur = prog.get("current")
        line = f"run: live (pid {pid}), session {prog.get('session_done')}/{prog.get('session_planned')}"
        print(line)
        if cur:
            el = time.time() - dt.datetime.fromisoformat(cur["started_at"]).timestamp()
            pred = cur.get("predicted_s") or 0
            tag = "warm-up " if cur.get("warmup") else ""
            over = "  ** OVERDUE (>3x prediction) **" if pred and el > 3 * pred else ""
            print(f"  current: {tag}{cell_label(cur)} running {fmt_dur(el)} (predicted {fmt_dur(pred)}){over}")
    elif state == "running" and not alive and pending:
        print(f"run: STALLED — pid {pid} is gone (last heartbeat {prog.get('updated_at')}) with "
              f"{len(pending)} runs pending; rerun `run` to resume")
    elif state:
        print(f"run: {state} (last heartbeat {prog.get('updated_at')})")
    else:
        print("run: no heartbeat")

    if pending:
        e = est.eta(pending)
        print(f"ETA for the {len(pending)} pending runs: {fmt_eta(e)} → done ~{fmt_at(e['median'])} "
              f"(calibrated on {est.n} runs, overhead/run {est.overhead:.1f}s)")
        for sf in sorted({c["sf"] for c in pending}):
            sub = [c for c in pending if c["sf"] == sf]
            print(f"  {sf_label(sf):>5}: {len(sub)} pending, {fmt_eta(est.eta(sub))}")
    recent = sorted((r for r in runs.values() if r.get("predicted_s") and r.get("wall_s")),
                    key=lambda r: r.get("finished_at") or "")[-100:]
    if recent:
        ape = [abs(r["wall_s"] - r["predicted_s"]) / r["wall_s"] for r in recent]
        print(f"estimator accuracy: median abs % error {100 * np.median(ape):.0f}% over the last {len(recent)} runs")


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="python -m utils.micro_bench", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="run (or resume) a sweep")
    r.add_argument("projects_pos", nargs="*", metavar="project", help="default: every m* project")
    r.add_argument("--projects", nargs="+", default=[])
    r.add_argument("--dataset", default=str(DEFAULT_DATASET.relative_to(ROOT)))
    r.add_argument("--sf", nargs="+", default=[str(x) for x in DEFAULT_GRID["sf"]])
    r.add_argument("--mem", nargs="+", default=[str(x) for x in DEFAULT_GRID["mem_gb"]], help="GB")
    r.add_argument("--threads", nargs="+", default=[str(x) for x in DEFAULT_GRID["threads"]],
                   help="DuckDB threads")
    r.add_argument("--common", nargs="+", default=DEFAULT_GRID["common"], choices=["view", "table"])
    r.add_argument("--sinks", nargs="+", default=[str(x) for x in DEFAULT_GRID["sinks"]],
                   help="e.g. 2-16 or 2 4 8 16")
    r.add_argument("--reps", type=int, default=DEFAULT_REPS, help="repeats per cell; viz takes the median")
    r.add_argument("--timeout", type=float, default=1200.0, help="per run, seconds")
    r.add_argument("--seed", type=int, default=0)
    r.add_argument("--no-warmup", action="store_true")
    r.add_argument("--retry-failed", action="store_true", help="rerun runs whose status is not ok")
    r.add_argument("--keep-work", action="store_true", help="keep <dataset>/work/<run_id>/ sandboxes")
    r.add_argument("--dry-run", action="store_true", help="print run count, commands and estimate")
    r.add_argument("--pilot", type=int, default=0, metavar="K", help="only K balanced cells per sf")
    r.add_argument("--max-hours", type=float, default=None, help="stop before exceeding this budget")

    s = sub.add_parser("status", help="progress, current run, ETA")
    s.add_argument("dataset")
    s.add_argument("--timeout", type=float, default=1200.0)

    v = sub.add_parser("viz", help="render charts from a dataset")
    v.add_argument("dataset")
    v.add_argument("--out", default=None, help="default: <dataset>/viz")

    args = ap.parse_args(argv)
    if args.cmd == "run":
        if args.dataset and not Path(args.dataset).is_absolute():
            args.dataset = str(Path.cwd() / args.dataset)
        cmd_run(args)
    elif args.cmd == "status":
        cmd_status(args)
    else:
        from utils.micro_bench_viz import main as viz_main
        viz_main(Path(args.dataset), Path(args.out) if args.out else None)


if __name__ == "__main__":
    main()
