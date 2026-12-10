# Batch vs real-time payment fraud pipeline

An illustrative proof of concept that answers one question: **for the same events and the same fraud rules, what changes when the decision arrives in milliseconds instead of hours?**

It runs a batch pipeline (hourly, every 4 hours, nightly) and a streaming pipeline over the same seeded synthetic payment data, then reports time to decision, fraud stopped before release, and gross reimbursement exposure.

> **Status: local simulation. AWS deployment: not yet measured.** All data is synthetic. Nothing here describes a real firm or real-world detection performance.

## Headline results (seed 42, 50,000 events, 500 planted fraud events)

| | Streaming | Batch (hourly) | Batch (every 4 h) | Batch (nightly 02:00) |
|---|---|---|---|---|
| Median time to decision | 5.0 ms | 30 min | 2.0 h | 12.3 h |
| Fraud stopped before release | 68.8% | 0.0% | 0.0% | 0.0% |
| Gross exposure, fraud not stopped | £92,457 | £448,604 | £448,604 | £448,604 |

How to read this honestly:

- **No batch cadence prevents loss.** A fraud payment is "stopped" only if it is flagged *and* the decision lands inside a 2 second release window. A faster batch shortens time to detection (useful for recall and freezing onward funds) but cannot stop a payment that has already been released.
- **Streaming is only as good as the rules.** 156 of the 500 planted fraud events still got through, mostly the deliberately subtle ones. Both pipelines flag exactly the same payments (asserted in `tests/test_scoring_and_parity.py`); only the timing differs.
- **The 5.0 ms is partly modelled.** Measured in-process compute is microseconds. The broker-to-consumer network hop is a modelled 5 ms constant. A real deployment must be measured before quoting latency.
- **Real-time blocking has a customer cost.** 1 of 49,398 legitimate payments was flagged here, but synthetic traffic is cleaner than real traffic, so treat that as optimistic.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

pytest                                   # unit, parity, DLQ, reproducibility and README-accuracy tests
rtpipeline run --out results.json        # the benchmark
rtpipeline dashboard --results results.json --out dashboard/index.html
```

`dashboard/index.html` is a single self-contained file (no network, no build step), so it can be opened directly or embedded on a static site. Timing figures marked *measured* will differ by machine; counts and exposure are deterministic for a seed.

## What is measured and what is modelled

| Quantity | Status |
|---|---|
| Streaming per-event processing time | **Measured** (`perf_counter_ns`), varies by hardware |
| Batch run compute time | **Measured** |
| Wait until the next batch run | **Modelled** from the schedule |
| Broker-to-consumer hop (5 ms) | **Modelled** |
| DLQ replay delay (1 h) | **Modelled** |
| Consumer keeps up with arrival rate | **Assumed** (the in-process capacity figure excludes network, serialisation and disk I/O) |

The full list of assumptions is written into `results.json` and shown on the dashboard.

## Design decisions

- **One shared scorer.** Both pipelines import the same `FraudScorer`, so decisions are identical and timing is the only variable. A test fails if they diverge.
- **The scorer never sees the label.** Ground truth lives in a separate mapping, not on the event.
- **Warm-started state.** Both pipelines load 30 prior legitimate payments per account before scoring, as any real firm would have. Without this the first hours of the simulated day are scored cold, which understates detection. (This was a real bug found during development.)
- **A Kafka-shaped in-process broker.** Keyed partitions, per-partition ordering, consumer offsets and a dead-letter topic, with no infrastructure to run. It is *not* Kafka.
- **Dead-letter queue with replay.** Repairable failures (numeric strings) are replayed; unrepairable ones stay parked. The batch job simply rejects them.
- **Gross exposure.** `min(amount, cap)` summed over fraud that was not stopped, before any cost-sharing between firms, recoveries or optional excess.

## Regulatory context

The reimbursement cap (£85,000 per claim) and scope (Faster Payments and CHAPS, payments from 7 October 2024) follow the [PSR's published announcement](https://www.psr.org.uk/news-and-updates/latest-news/news/groundbreaking-new-protections-for-victims-of-app-scams-start-today/). The rules and the regulator's remit may have changed since; confirm against current guidance before relying on them. Both values are configurable in `src/rtpipeline/config.py`.

## Layout

```
src/rtpipeline/
  config.py      all tunable assumptions
  events.py      validation, repair, seeded synthetic generator
  broker.py      Kafka-shaped partitioned log
  scoring.py     stateful rule-based scorer (shared)
  pipelines.py   batch and streaming pipelines
  metrics.py     latency, fraud stopped, gross exposure
  benchmark.py   runs everything, writes results.json
  dashboard*.py  results.json -> one self-contained HTML file
tests/           unit, parity, DLQ and reproducibility tests
```

## AWS target (CDK, Python)

`infra/` defines the same decisioning on AWS: Kinesis Data Streams (keyed by account) → Lambda
scorer (the same `FraudScorer`, state in DynamoDB) → decisions table, with an SQS dead-letter
queue and CloudWatch alarms. Everything is destroy-on-delete and nothing is public.

```bash
pip install -r infra/requirements.txt
cd infra && cdk deploy                                   # dev stack, your own AWS account
python -m rtpipeline.aws.runner seed    --stack RealtimePayments-dev
python -m rtpipeline.aws.runner send    --stack RealtimePayments-dev --rate 200
python -m rtpipeline.aws.runner measure --stack RealtimePayments-dev --out results-aws.json
cdk destroy
```

Status: the stack synthesises and its template is tested in CI; the handler is tested against
fake tables for parity with the local scorer. It has **not been deployed or measured yet**, so no
AWS latency figure is claimed anywhere in this repo. Measured latency will be decision time minus
Kinesis arrival time (ms resolution, cold starts included, producer leg excluded).

## Not yet done

- Deploying the AWS stack and recording its measured latency and cost.
- Cost measurement for any deployed version.
- Model-based scoring; the current scorer is a transparent rule set by design.
