#!/usr/bin/env python3
"""Unit tests for utils/micro_bench.py (no dbt, no DuckDB runs).

  .venv/bin/python -m unittest utils.test_micro_bench -v

The estimator tests simulate a sweep over the full grid: each run's true dag_s is
prior(run) * k_true(project, common, mem, threads) * lognormal noise, plus a
noisy dbt overhead. At checkpoints along the run order the estimator is fit on
the finished runs and its ETA for the rest is compared with the true remaining
time.
"""
from __future__ import annotations

import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import numpy as np

from utils import micro_bench as mb

PROJECTS = [f"m0{i}_x" for i in range(1, 9)]
GRID = {"projects": PROJECTS, "sf": [1.0, 10.0], "mem_gb": [2, 8, 32], "threads": [8, 16, 32],
        "common": ["view", "table"], "sinks": list(range(2, 17)), "reps": 1}


class FakePrior(mb.Prior):
    """Deterministic prior shape: sequential-ish cost growing with N, per-project scale."""

    def __init__(self):
        self.totals = {}
        self.sf0 = 10.0
        self.unit = 0.1
        self.scale = {p: 0.5 + 0.25 * i for i, p in enumerate(PROJECTS)}

    @property
    def available(self) -> bool:
        return True

    def __call__(self, c):
        per = 1.0 if c["common"] == "view" else 0.6
        return self.scale[c["project"]] * (2.0 + per * c["sinks"]) * c["sf"] / 10


def simulate(cells, prior, seed=1, sigma=0.3, sf_effect=1.0):
    """True wall/dag per run. k_true varies by project, common, mem and threads (not by N)."""
    rng = np.random.default_rng(seed)
    pf = {p: rng.uniform(0.3, 0.9) for p in PROJECTS}
    cf = {"view": 1.0, "table": 0.8}
    mf = {2: 1.6, 8: 1.0, 32: 0.95}
    tf = {8: 1.3, 16: 1.0, 32: 0.85}
    out = {}
    for c in cells:
        k = pf[c["project"]] * cf[c["common"]] * mf[c["mem_gb"]] * tf[c["threads"]]
        k *= sf_effect if c["sf"] == 10.0 else 1.0
        dag = prior(c) * k * rng.lognormal(-sigma ** 2 / 2, sigma)
        over = 5.0 + rng.normal(0, 0.3)
        out[c["run_id"]] = dict(c, status="ok", dag_s=dag, wall_s=dag + over)
    return out


def eval_checkpoints(order, truth, prior, fracs, timeout=1200.0):
    rows = []
    for f in fracs:
        i = int(f * len(order))
        est = mb.Estimator(prior, timeout).fit([truth[c["run_id"]] for c in order[:i]])
        e = est.eta(order[i:], n_boot=200, seed=0)
        actual = sum(truth[c["run_id"]]["wall_s"] for c in order[i:])
        rows.append({"frac": f, "actual": actual, "median": e["median"], "p10": e["p10"], "p90": e["p90"],
                     "err": abs(e["median"] - actual) / actual, "covered": e["p10"] <= actual <= e["p90"]})
    return rows


class EstimatorTests(unittest.TestCase):
    fracs = [0.01, 0.03, 0.05, 0.1, 0.2, 0.3, 0.5, 0.6, 0.75, 0.9]

    def setUp(self):
        self.prior = FakePrior()
        self.cells = mb.grid_cells(GRID)

    def test_shuffled_converges_and_covers(self):
        covered, errs = [], []
        for seed in range(5):
            truth = simulate(self.cells, self.prior, seed=seed)
            order = mb.order_runs(self.cells, seed)
            rows = eval_checkpoints(order, truth, self.prior, self.fracs)
            errs.append([r["err"] for r in rows])
            covered += [r["covered"] for r in rows if r["frac"] >= 0.05]
        errs = np.array(errs)
        # Converges: <15% error after 5% of the sweep, <5% from 30% on (mean over seeds).
        means = errs.mean(0)
        for f, m in zip(self.fracs, means):
            print(f"  shuffled: {f:5.0%} done → mean |err| {m:6.1%}")
        self.assertLess(means[self.fracs.index(0.05)], 0.15)
        self.assertTrue(all(m < 0.05 for f, m in zip(self.fracs, means) if f >= 0.3))
        # The 80% interval covers the true remaining time most of the time.
        rate = np.mean(covered)
        print(f"  shuffled: P10–P90 coverage {rate:.0%} over {len(covered)} checkpoints")
        self.assertGreaterEqual(rate, 0.6)

    def test_ordered_converges(self):
        """Worst case for the estimator: runs ordered by (sf, project, common) instead of shuffled."""
        truth = simulate(self.cells, self.prior, seed=7)
        order = sorted(self.cells, key=lambda c: (c["sf"], c["project"], c["common"], c["mem_gb"],
                                                  c["threads"], c["sinks"]))
        rows = eval_checkpoints(order, truth, self.prior, self.fracs)
        for r in rows:
            print(f"  ordered: {r['frac']:5.0%} done → |err| {r['err']:6.1%}  covered={r['covered']}")
        # Unseen projects borrow k from other projects, so early error can be large; it shrinks.
        self.assertLess(rows[-1]["err"], 0.25)
        self.assertLess(np.mean([r["err"] for r in rows[-3:]]), np.mean([r["err"] for r in rows[:3]]) + 0.05)

    def test_other_sf_fallback(self):
        """With only sf1 finished, sf10 predictions use the sf1 k (the prior carries the sf ratio)."""
        truth = simulate(self.cells, self.prior, seed=3)
        sf1 = [truth[c["run_id"]] for c in self.cells if c["sf"] == 1.0]
        est = mb.Estimator(self.prior, 1200).fit(sf1)
        sf10 = [c for c in self.cells if c["sf"] == 10.0]
        e = est.eta(sf10)
        actual = sum(truth[c["run_id"]]["wall_s"] for c in sf10)
        self.assertLess(abs(e["median"] - actual) / actual, 0.1)

    def test_prior_only_and_cap(self):
        est = mb.Estimator(self.prior, timeout=10).fit([])
        self.assertTrue(est.prior_only)
        self.assertEqual(est.overhead, mb.DEFAULT_OVERHEAD_S)
        big = dict(self.cells[-1], sf=1000.0)
        self.assertAlmostEqual(est.predict(big), 10 + mb.DEFAULT_OVERHEAD_S)
        e = est.eta(self.cells[:10])
        self.assertEqual(e["p10"], e["p90"])

    def test_failed_runs_count_with_their_time(self):
        c = self.cells[0]
        r = dict(c, status="oom", dag_s=None, wall_s=14.0)
        est = mb.Estimator(self.prior, 1200)
        est.overhead = 4.0
        self.assertAlmostEqual(est.actual_dag(r), 10.0)


class GridTests(unittest.TestCase):
    def test_grid_size_and_ids(self):
        cells = mb.grid_cells(GRID)
        self.assertEqual(len(cells), 3 * 3 * 2 * 15 * 2 * 8)
        self.assertEqual(len({c["run_id"] for c in cells}), len(cells))
        c = cells[0]
        self.assertEqual(c["run_id"], mb.run_id(dict(c, sf=int(c["sf"]))))  # sf 1 == 1.0

    def test_order_grouped_by_sf_and_deterministic(self):
        cells = mb.grid_cells(GRID)
        o1, o2 = mb.order_runs(cells, 0), mb.order_runs(list(reversed(cells)), 0)
        self.assertEqual([c["run_id"] for c in o1], [c["run_id"] for c in o2])
        sfs = [c["sf"] for c in o1]
        self.assertEqual(sfs, sorted(sfs))
        self.assertNotEqual([c["run_id"] for c in o1], [c["run_id"] for c in mb.order_runs(cells, 1)])

    def test_pilot_balanced(self):
        cells = mb.grid_cells(GRID)
        pilot = mb.pilot_select(cells, 40, 0)
        self.assertEqual(len(pilot), 80)
        self.assertEqual(len({c["run_id"] for c in pilot}), 80)
        for sf in (1.0, 10.0):
            sub = [c for c in pilot if c["sf"] == sf]
            for key, levels in (("project", 8), ("common", 2), ("mem_gb", 3), ("threads", 3)):
                cnt = Counter(c[key] for c in sub)
                self.assertEqual(len(cnt), levels, key)
                self.assertLessEqual(max(cnt.values()) - min(cnt.values()), 1, (key, cnt))
            ns = sorted(c["sinks"] for c in sub)
            self.assertEqual((ns[0], ns[-1]), (2, 16))

    def test_parse_ints(self):
        self.assertEqual(mb.parse_ints(["2-4", "8", "16,3"]), [2, 3, 4, 8, 16])

    def test_merge_grids(self):
        a = dict(GRID, sf=[1.0], mem_gb=[8])
        m = mb.merge_grids(a, dict(GRID, sf=[10.0], mem_gb=[2, 8]))
        self.assertEqual(m["sf"], [1.0, 10.0])
        self.assertEqual(m["mem_gb"], [2, 8])


class DatasetTests(unittest.TestCase):
    def test_orphans_and_latest_attempt(self):
        with tempfile.TemporaryDirectory() as tmp:
            ds = mb.Dataset(Path(tmp))
            ds.append_run({"run_id": "a", "attempt": 0, "status": "oom"}, [{"run_id": "a", "attempt": 0, "model": "x"}])
            ds.append_run({"run_id": "a", "attempt": 1, "status": "ok"}, [{"run_id": "a", "attempt": 1, "model": "x"}])
            # a run that died after writing its models, and a torn line
            with ds.models_path.open("a") as f:
                f.write(json.dumps({"run_id": "b", "attempt": 0, "model": "x"}) + "\n{\"run_id\": \"c\"")
            self.assertEqual(ds.runs()["a"]["status"], "ok")
            self.assertEqual(ds.drop_orphans(), 2)
            self.assertEqual([(m["run_id"], m["attempt"]) for m in mb.read_jsonl(ds.models_path)],
                             [("a", 0), ("a", 1)])
            self.assertEqual(ds.drop_orphans(), 0)


if __name__ == "__main__":
    unittest.main()


class PredictorStatsTests(unittest.TestCase):
    def test_spearman_and_auc(self):
        from utils import micro_bench_viz as viz
        self.assertAlmostEqual(viz.spearman([1, 2, 3, 4], [10, 20, 30, 40]), 1.0)
        self.assertAlmostEqual(viz.spearman([1, 2, 3, 4], [4, 3, 2, 1]), -1.0)
        self.assertIsNone(viz.spearman([1, 1, 1], [1, 2, 3]))
        self.assertAlmostEqual(viz.auc([1, 2, 3, 4], [False, False, True, True]), 1.0)
        self.assertAlmostEqual(viz.auc([1, 2, 3, 4], [True, True, False, False]), 0.0)
        self.assertAlmostEqual(viz.auc([1, 1, 1, 1], [True, False, True, False]), 0.5)
        self.assertIsNone(viz.auc([1, 2], [True, True]))
