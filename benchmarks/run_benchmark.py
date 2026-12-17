"""Benchmark: detection and root-cause accuracy against ground truth, throughput, how much
earlier the daily mode surfaces breaks, and modeled investigation time.

    python benchmarks/run_benchmark.py --sales 2455000 --stream-sales 100000 \
        --json reports/benchmark.json

2,455,000 sales is about 5M ledger records. Investigation time is *modeled* from the stated
per-item minutes in `benchmarks/triage_model.json`, not measured on analysts.
"""

from __future__ import annotations

import argparse
import collections
import json
import shutil
import sys
import tempfile
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from recon import engine, stream, synthetic  # noqa: E402

PERIOD = engine.Period(date(2026, 10, 1), date(2026, 10, 31))
MONTH_END_RUN = date(2026, 11, 1)  # the batch close runs the morning after the period ends


def score(got: dict[str, str], expected: dict[str, str]) -> dict:
    """got/expected: key -> root cause or 'timing'; a key absent from either means matched."""
    keys = set(got) | set(expected)
    conf = collections.Counter((expected.get(k, "matched"), got.get(k, "matched")) for k in keys)
    is_break = lambda c: c not in ("matched", "timing")  # noqa: E731
    tp = sum(n for (e, g), n in conf.items() if is_break(e) and is_break(g))
    fn = sum(n for (e, g), n in conf.items() if is_break(e) and not is_break(g))
    fp = sum(n for (e, g), n in conf.items() if not is_break(e) and is_break(g))
    right_cause = sum(n for (e, g), n in conf.items() if is_break(e) and e == g)
    per_cause = {}
    for cause in sorted({e for e, _ in conf if is_break(e)}):
        n = sum(v for (e, _), v in conf.items() if e == cause)
        per_cause[cause] = {"injected": n, "classified_correctly": conf[(cause, cause)]}
    timing_n = sum(v for (e, _), v in conf.items() if e == "timing")
    return {
        "injected_breaks": tp + fn,
        "detected": tp,
        "missed": fn,
        "false_breaks": fp,
        "false_breaks_by_cause": dict(
            collections.Counter(
                g for (e, g), n in conf.items() for _ in range(n) if not is_break(e) and is_break(g)
            )
        ),
        "recall_pct": round(100 * tp / (tp + fn), 3),
        "precision_pct": round(100 * tp / (tp + fp), 3),
        "root_cause_accuracy_pct": round(100 * right_cause / (tp + fn), 3),
        "timing_items": timing_n,
        "timing_recognised": conf[("timing", "timing")],
        "per_cause": per_cause,
        "confusion": {f"{e} -> {g}": n for (e, g), n in sorted(conf.items()) if e != g},
    }


def triage_minutes(got: dict[str, str], model: dict) -> dict:
    """Investigation minutes for the same list of flagged items, without and with root causes."""
    counts = collections.Counter(got.values())
    out = {}
    for scenario, m in model["scenarios"].items():
        manual = engine_assisted = 0.0
        for cause, n in counts.items():
            if cause == "timing":
                manual += n * m["manual"]["timing"]
                engine_assisted += n * m["engine"]["timing"]
            elif cause in model["needs_investigation_anyway"]:
                manual += n * m["manual"]["break"]
                engine_assisted += n * m["engine"]["unexplained"]
            elif cause == "unmatched_no_reference":
                manual += n * m["manual"]["pairing"]
                engine_assisted += n * m["engine"]["pairing"]
            else:
                manual += n * m["manual"]["break"]
                engine_assisted += n * m["engine"]["classified"]
        t_manual = counts.get("timing", 0) * m["manual"]["timing"]
        t_engine = counts.get("timing", 0) * m["engine"]["timing"]
        out[scenario] = {
            "manual_hours": round(manual / 60, 1),
            "engine_hours": round(engine_assisted / 60, 1),
            "reduction_pct": round(100 * (1 - engine_assisted / manual), 1),
            # the same comparison on real breaks only, so timing clearance doesn't carry it
            "breaks_only_reduction_pct": round(
                100 * (1 - (engine_assisted - t_engine) / (manual - t_manual)), 1
            ),
        }
    return out


def batch(spark, root: Path) -> tuple[dict[str, str], float, int]:
    ledger, processor, warehouse = engine.load(spark, str(root))
    t = time.time()
    res = engine.reconcile(ledger, processor, warehouse, PERIOD)
    rows = res.filter("status != 'matched'").select("txn_ref", "kind", "root_cause").collect()
    secs = time.time() - t
    return {f"{r.txn_ref}|{r.kind}": r.root_cause for r in rows}, secs, ledger.count()


def detection_lead(spark, root: Path, work: Path) -> dict:
    """Replay the period as daily drops and compare when each break first appears with the
    month-end close."""
    drops = work / "drops"
    stream.split_into_daily_drops(root, drops)
    stream.run(spark, drops, work, PERIOD)
    seen = spark.read.parquet(str(work / "first_seen")).collect()
    lead = [(MONTH_END_RUN - r.first_seen).days for r in seen]
    lead.sort()
    return {
        "breaks": len(seen),
        "mean_days_earlier_than_month_end": round(sum(lead) / len(lead), 1),
        "median_days_earlier_than_month_end": lead[len(lead) // 2],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sales", type=int, default=100_000)
    ap.add_argument("--stream-sales", type=int, default=20_000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--json")
    a = ap.parse_args()
    model = json.loads((ROOT / "benchmarks" / "triage_model.json").read_text())
    spark = engine.spark_session("recon-benchmark")
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    work = Path(tempfile.mkdtemp(prefix="recon-bench-"))
    try:
        t = time.time()
        truth = synthetic.build(work / "period", n_sales=a.sales, seed=a.seed)
        gen_s = time.time() - t
        got, secs, ledger_rows = batch(spark, work / "period")
        result = {
            "sales": a.sales,
            "seed": a.seed,
            "rows": truth["rows"],
            "generate_seconds": round(gen_s, 1),
            "reconcile_seconds": round(secs, 1),
            "ledger_records_per_second": int(ledger_rows / secs),
            "hardware": "local[*] on 2 vCPU, 8 GB",
            "flagged": dict(collections.Counter(got.values())),
            "accuracy": score(got, truth["expected"]),
            "triage_model": triage_minutes(got, model),
        }
        if a.stream_sales:
            sroot = work / "stream_period"
            synthetic.build(sroot, n_sales=a.stream_sales, seed=a.seed)
            result["daily_mode"] = {
                "sales": a.stream_sales,
                **detection_lead(spark, sroot, work / "stream"),
            }
    finally:
        shutil.rmtree(work, ignore_errors=True)
    print(json.dumps(result, indent=2))
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
