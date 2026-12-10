# LinkedIn post: DRAFT for review (do not post before the AWS run)

Images: `01-exposure.png`, `02-time-to-decision.png`, plus the exported architecture diagram.
Fill the [BRACKETS] after the AWS deployment is measured. Delete any line you can't back up.

---

A fraud decision that arrives 30 minutes after the payment has left isn't a decision. It's a report.

I built a small proof of concept to put a number on that for UK payment firms.

Same rules, same synthetic day of 50,000 payments, 500 planted fraud events. Only the timing differs:

- Streaming: 344 stopped inside a 2-second release window, £92,457 gross exposure
- Hourly, 4-hourly or nightly batch: 0 stopped in time, £448,604 gross exposure

The detection is identical in both. Batch finds the same 344. It finds them after the money has gone.

Why it matters now: since 7 October 2024, the PSR's APP fraud reimbursement rules cover Faster Payments and CHAPS, with a £85,000 cap per claim. Exposure is no longer someone else's problem.

What's in it:
- Kinesis → Lambda → DynamoDB, with an SQS dead-letter queue and replay
- One shared scorer, so the comparison isolates timing
- AWS CDK (Python), tests for decision parity with the local version
- On AWS: [MEASURED p50 / p95 ms, cold starts included, N events at X/s]

What it isn't: synthetic data, a transparent rule set rather than a model, gross exposure before cost-sharing or recoveries, one run in one region. [Streaming latency locally includes a modelled 5 ms hop; the AWS figure replaces it.]

Code, tests and the benchmark are open: https://github.com/dimawill/realtime-payments-pipeline

If you run payments engineering at a PSP or EMI: how long does your slowest fraud decision take today, and does anyone know?

#FinTech #Payments #AWS #DataEngineering #FraudPrevention
