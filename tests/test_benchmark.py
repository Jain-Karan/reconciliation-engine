import json
from pathlib import Path

from benchmarks import run_benchmark as rb


def test_benchmark_scores_the_test_period(spark, period_dir, truth):
    got, secs, ledger_rows = rb.batch(spark, Path(period_dir))
    s = rb.score(got, truth["expected"])
    assert s["recall_pct"] == 100.0 and s["missed"] == 0
    assert s["root_cause_accuracy_pct"] == 100.0
    assert s["timing_recognised"] == s["timing_items"] > 0
    assert ledger_rows == truth["rows"]["ledger"] and secs > 0


def test_triage_model_is_conservative_by_construction(spark, period_dir):
    got, _, _ = rb.batch(spark, Path(period_dir))
    model = json.loads((rb.ROOT / "benchmarks" / "triage_model.json").read_text())
    t = rb.triage_minutes(got, model)
    assert t["pessimistic"]["reduction_pct"] < t["base"]["reduction_pct"]
    assert 0 < t["base"]["breaks_only_reduction_pct"] < 100
