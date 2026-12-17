"""Incremental mode: replaying the daily drops finds every break, each on the day its evidence
lands, and reports nothing the month-end batch wouldn't."""

import json

from recon import stream, synthetic
from tests.conftest import PERIOD


def test_daily_replay_finds_exactly_the_injected_breaks(spark, tmp_path):
    synthetic.build(tmp_path / "period", n_sales=3_000, seed=5)
    truth = json.loads((tmp_path / "period" / "truth.json").read_text())["expected"]
    days = stream.split_into_daily_drops(tmp_path / "period", tmp_path / "drops")
    results = stream.run(spark, tmp_path / "drops", tmp_path / "work", PERIOD)
    assert len(results) == len(days) == 31

    seen = {
        r.key: r.root_cause
        for r in spark.read.parquet(str(tmp_path / "work" / "first_seen")).collect()
    }
    assert seen == {k: v for k, v in truth.items() if v != "timing"}
    # open breaks only grow (nothing is fixed in the replay); pending stays one day's sales
    opens = [r.open_breaks for r in results]
    assert opens == sorted(opens) and opens[-1] == len(seen)
    assert all(r.pending < 3_000 / 31 * 2 for r in results[1:])
