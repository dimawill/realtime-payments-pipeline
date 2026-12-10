from __future__ import annotations

import argparse
import json
from pathlib import Path

from .benchmark import run_benchmark
from .config import SimConfig


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="rtpipeline", description="Batch vs real-time payment fraud pipeline PoC")
    sub = ap.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run the benchmark and write results.json")
    run.add_argument("--out", default="results.json")
    run.add_argument("--events", type=int, default=SimConfig.n_events)
    run.add_argument("--seed", type=int, default=SimConfig.seed)

    dash = sub.add_parser("dashboard", help="inline results.json into a single self-contained HTML file")
    dash.add_argument("--results", default="results.json")
    dash.add_argument("--out", default="dashboard/index.html")

    args = ap.parse_args(argv)

    if args.cmd == "run":
        results = run_benchmark(SimConfig(seed=args.seed, n_events=args.events))
        Path(args.out).write_text(json.dumps(results, indent=2))
        s, n = results["streaming"], results["batch"]["nightly_0200"]
        print(f"wrote {args.out}")
        print(f"streaming  p99 total latency ~ {s['latency']['p99_s'] * 1000:.1f} ms | "
              f"stopped {s['fraud_stopped_pct']}% | gross exposure GBP {s['gross_exposure_gbp']:,.0f}")
        print(f"nightly    median latency    ~ {n['latency']['p50_s'] / 3600:.1f} h  | "
              f"stopped {n['fraud_stopped_pct']}% | gross exposure GBP {n['gross_exposure_gbp']:,.0f}")
        return 0

    if args.cmd == "dashboard":
        from .dashboard import build

        build(Path(args.results), Path(args.out))
        print(f"wrote {args.out}")
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
