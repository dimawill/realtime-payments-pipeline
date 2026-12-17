# LinkedIn post: DRAFT for review (AWS figures filled in from results/aws/)

Images: `01-exposure.png`, `02-time-to-decision.png`, plus the exported architecture diagram.
Delete any line you can't back up. Figures below come from `results/aws/run4-efo-40eps-batch10.json`.

---

A fraud decision that arrives 30 minutes after the payment has left isn't a decision. It's a report.

I built a small proof of concept to put a number on that for UK payment firms.

Same rules, same synthetic day of 50,000 payments, 500 planted fraud events. Only the timing differs:

- Streaming: 344 stopped inside a 2-second release window, £92,457 gross exposure
- Hourly, 4-hourly or nightly batch: 0 stopped in time, £448,604 gross exposure

The detection is identical in both. Batch finds the same 344. It finds them after the money has gone.

Why it matters now: since 7 October 2024, the PSR's APP fraud reimbursement rules cover Faster Payments and CHAPS, with a £85,000 cap per claim. Exposure is no longer someone else's problem.

What's in it:
- Kinesis → Lambda → DynamoDB, with an SQS dead-letter queue (dead-letter replay is in the local version)
- One shared scorer, so the comparison isolates timing
- AWS CDK (Python), tests for decision parity with the local version
- On AWS, measured: median 134 ms, p95 252 ms, p99 335 ms, slowest 1.04 s (5,000 events at 40/s, cold starts included). Same decisions as the local run, event for event.

The honest part: my local model assumed a 5 ms hop. My first AWS runs showed 31 seconds, then 1.8 seconds. The cause was my own load generator: it sent 100 events at a time, so every batch arrived as a burst and queued behind itself. Sending steadily gave 134 ms. The pipeline wasn't the problem. My measurement setup was.

What it isn't: synthetic data, a transparent rule set rather than a model, gross exposure before cost-sharing or recoveries, one run per configuration in one region, latency measured from Kinesis arrival (not from the payment app). I also haven't isolated how much of the gain is enhanced fan-out and how much is steadier load.

Code, tests and the benchmark are open: https://github.com/dimawill/realtime-payments-pipeline
Portfolio write-up: https://portfolio.cloudheightsolutions.com/pocs/realtime-payments-pipeline/

If you run payments engineering at a PSP or EMI: how long does your slowest fraud decision take today, and does anyone know?

#FinTech #Payments #AWS #DataEngineering #FraudPrevention
