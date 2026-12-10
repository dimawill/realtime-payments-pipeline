"""Template assertions for the CDK stack. Skipped when aws-cdk-lib is not installed."""
import sys
from pathlib import Path

import pytest

pytest.importorskip("aws_cdk")
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "infra"))

import aws_cdk as cdk  # noqa: E402
from aws_cdk.assertions import Match, Template  # noqa: E402
from stack import RealtimePaymentsStack  # noqa: E402


@pytest.fixture(scope="module")
def tpl():
    app = cdk.App()
    return Template.from_stack(RealtimePaymentsStack(app, "T", stage="test"))


def test_stream_is_keyed_and_provisioned(tpl):
    tpl.has_resource_properties("AWS::Kinesis::Stream", {"ShardCount": 2})


def test_consumer_has_dead_letter_and_bisect(tpl):
    tpl.has_resource_properties("AWS::Lambda::EventSourceMapping", {
        "BisectBatchOnFunctionError": True,
        "MaximumRetryAttempts": 3,
        "DestinationConfig": {"OnFailure": {"Destination": Match.any_value()}},
        "ParallelizationFactor": 1,
    })


def test_everything_is_destroyed_on_stack_delete(tpl):
    for kind in ("AWS::DynamoDB::Table", "AWS::Logs::LogGroup"):
        for res in tpl.find_resources(kind).values():
            assert res["DeletionPolicy"] == "Delete"


def test_no_public_surface(tpl):
    tpl.resource_count_is("AWS::ApiGateway::RestApi", 0)
    tpl.resource_count_is("AWS::Lambda::Url", 0)
    tpl.resource_count_is("AWS::S3::Bucket", 0)


def _synth(ctx):
    app = cdk.App(context=ctx)
    return Template.from_stack(RealtimePaymentsStack(app, "T2", stage="test"))


def test_default_consumer_is_polling_and_efo_is_opt_in():
    _synth({}).resource_count_is("AWS::Kinesis::StreamConsumer", 0)
    efo = _synth({"consumer": "efo"})
    efo.resource_count_is("AWS::Kinesis::StreamConsumer", 1)
    efo.has_resource_properties("AWS::Lambda::EventSourceMapping", {"BisectBatchOnFunctionError": True})


def test_bad_consumer_mode_is_rejected():
    with pytest.raises(Exception):
        _synth({"consumer": "nope"})
