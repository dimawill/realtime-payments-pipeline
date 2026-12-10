"""Kinesis -> Lambda scorer -> DynamoDB, with an SQS dead-letter queue and CloudWatch alarms.

Dev-only PoC: every resource is DESTROY-on-delete, nothing is public, no schedule or traffic
source exists, so it costs only Kinesis shard-hours while it is deployed. Tear down with
`cdk destroy` when the measurement run is finished.
"""
from pathlib import Path

import aws_cdk as cdk
from aws_cdk import (
    Duration, RemovalPolicy, Stack,
    aws_cloudwatch as cw,
    aws_dynamodb as ddb,
    aws_kinesis as kinesis,
    aws_lambda as lambda_,
    aws_lambda_event_sources as sources,
    aws_logs as logs,
    aws_sqs as sqs,
)
from constructs import Construct

SRC = str(Path(__file__).resolve().parent.parent / "src")


class RealtimePaymentsStack(Stack):
    def __init__(self, scope: Construct, cid: str, *, stage: str, **kw):
        super().__init__(scope, cid, **kw)

        stream = kinesis.Stream(
            self, "PaymentsStream", shard_count=2, retention_period=Duration.hours(24),
            stream_mode=kinesis.StreamMode.PROVISIONED,
        )
        # Dead-letter queue: malformed events (explicit, with reason) and poison batches (event-source failure).
        dlq = sqs.Queue(self, "PaymentsDlq", retention_period=Duration.days(14),
                        enforce_ssl=True, encryption=sqs.QueueEncryption.SQS_MANAGED)

        state = ddb.Table(
            self, "AccountState", partition_key=ddb.Attribute(name="account_id", type=ddb.AttributeType.STRING),
            billing_mode=ddb.BillingMode.PAY_PER_REQUEST, removal_policy=RemovalPolicy.DESTROY,
        )
        decisions = ddb.Table(
            self, "Decisions", partition_key=ddb.Attribute(name="event_id", type=ddb.AttributeType.STRING),
            billing_mode=ddb.BillingMode.PAY_PER_REQUEST, removal_policy=RemovalPolicy.DESTROY,
            time_to_live_attribute="expires_at",
        )

        fn = lambda_.Function(
            self, "Scorer", runtime=lambda_.Runtime.PYTHON_3_13, architecture=lambda_.Architecture.ARM_64,
            handler="rtpipeline.aws.handler.handler", memory_size=512, timeout=Duration.seconds(30),
            code=lambda_.Code.from_asset(SRC, exclude=["**/__pycache__", "*.egg-info", "**/*.html"]),
            environment={"STATE_TABLE": state.table_name, "DECISIONS_TABLE": decisions.table_name, "DLQ_URL": dlq.queue_url},
            log_group=logs.LogGroup(self, "ScorerLogs", retention=logs.RetentionDays.ONE_WEEK,
                                    removal_policy=RemovalPolicy.DESTROY),
        )
        state.grant_read_write_data(fn)
        decisions.grant_read_write_data(fn)
        dlq.grant_send_messages(fn)

        # consumer=polling (default): standard shared-throughput consumer, polled about once a second per shard.
        # consumer=efo: enhanced fan-out, records are pushed to the function.
        # Both deliver the same records to the same handler; only delivery latency differs.
        mode = self.node.try_get_context("consumer") or "polling"
        if mode not in ("polling", "efo"):
            raise ValueError("context 'consumer' must be 'polling' or 'efo'")
        source_args = dict(
            starting_position=lambda_.StartingPosition.LATEST, batch_size=100,
            max_batching_window=Duration.seconds(0), parallelization_factor=1,
            bisect_batch_on_error=True, retry_attempts=3, on_failure=sources.SqsDlq(dlq),
        )
        if mode == "efo":
            consumer = kinesis.StreamConsumer(self, "ScorerConsumer", stream=stream,
                                              stream_consumer_name=f"scorer-{stage}")
            fn.add_event_source(sources.KinesisConsumerEventSource(consumer, **source_args))
        else:
            fn.add_event_source(sources.KinesisEventSource(stream, **source_args))
        cdk.CfnOutput(self, "ConsumerMode", value=mode)

        cw.Alarm(self, "DlqNotEmpty", metric=dlq.metric_approximate_number_of_messages_visible(period=Duration.minutes(5)),
                 threshold=1, evaluation_periods=1, comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                 alarm_description="Dead-letter queue holds messages (no notification action attached)")
        cw.Alarm(self, "ScorerErrors", metric=fn.metric_errors(period=Duration.minutes(5)), threshold=1, evaluation_periods=1,
                 comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                 alarm_description="Scorer Lambda raised errors (no notification action attached)")
        cw.Alarm(self, "IteratorAge", metric=fn.metric("IteratorAge", statistic="Maximum", period=Duration.minutes(1)),
                 threshold=5000, evaluation_periods=3, comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
                 alarm_description="Consumer is more than 5 s behind the stream (no notification action attached)")

        cdk.CfnOutput(self, "StreamName", value=stream.stream_name)
        cdk.CfnOutput(self, "StateTable", value=state.table_name)
        cdk.CfnOutput(self, "DecisionsTable", value=decisions.table_name)
        cdk.CfnOutput(self, "DlqUrl", value=dlq.queue_url)
        cdk.Tags.of(self).add("project", "realtime-payments-pipeline")
        cdk.Tags.of(self).add("stage", stage)
