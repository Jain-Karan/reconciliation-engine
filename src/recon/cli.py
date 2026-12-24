"""recon generate | run | stream"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path


def _generate(a: argparse.Namespace) -> int:
    from . import synthetic

    t = synthetic.build(a.out, n_sales=a.sales, seed=a.seed)
    print(json.dumps({"out": a.out, "rows": t["rows"], "expected_non_matched": len(t["expected"])}))
    return 0


def _run(a: argparse.Namespace) -> int:
    from . import engine

    spark = engine.spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    ledger, processor, warehouse = engine.load(spark, a.data)
    period = engine.Period(date.fromisoformat(a.start), date.fromisoformat(a.end))
    result = engine.reconcile(ledger, processor, warehouse, period)
    out = Path(a.out)
    result.filter("status != 'matched'").write.mode("overwrite").parquet(str(out / "breaks"))
    s = engine.summary(spark.read.parquet(str(out / "breaks")))
    s["matched"] = result.filter("status = 'matched'").count()
    print(json.dumps(s, indent=2))
    return 0


def _stream(a: argparse.Namespace) -> int:
    from . import engine, stream

    spark = engine.spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    drops = Path(a.work) / "drops"
    stream.split_into_daily_drops(Path(a.data), drops)
    period = engine.Period(date.fromisoformat(a.start), date.fromisoformat(a.end))
    for r in stream.run(spark, drops, Path(a.work), period):
        print(
            json.dumps(
                {
                    "as_of": str(r.as_of),
                    "open_breaks": r.open_breaks,
                    "pending": r.pending,
                    "new": r.new_breaks,
                }
            )
        )
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="recon", description="ledger / processor / warehouse recon")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write a synthetic period (parquet + truth.json)")
    g.add_argument("--out", default="data/period")
    g.add_argument("--sales", type=int, default=100_000)
    g.add_argument("--seed", type=int, default=7)
    g.set_defaults(fn=_generate)
    r = sub.add_parser("run", help="reconcile a period and write classified breaks")
    r.add_argument("--data", default="data/period")
    r.add_argument("--out", default="data/out")
    r.add_argument("--start", default="2026-10-01")
    r.add_argument("--end", default="2026-10-31")
    r.set_defaults(fn=_run)
    st = sub.add_parser(
        "stream", help="replay the period as daily file drops, reconciling each day"
    )
    st.add_argument("--data", default="data/period")
    st.add_argument("--work", default="data/stream")
    st.add_argument("--start", default="2026-10-01")
    st.add_argument("--end", default="2026-10-31")
    st.set_defaults(fn=_stream)
    a = p.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
