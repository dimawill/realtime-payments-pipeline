#!/usr/bin/env python3
import aws_cdk as cdk

from stack import RealtimePaymentsStack

app = cdk.App()
stage = app.node.try_get_context("stage") or "dev"
RealtimePaymentsStack(app, f"RealtimePayments-{stage}", stage=stage,
                      description="Real-time payment fraud decisioning PoC (synthetic data, dev only)")
app.synth()
