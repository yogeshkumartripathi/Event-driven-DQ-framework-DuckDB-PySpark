"""Same flow against (mocked) real AWS APIs: S3 download/copy/put and SNS publish.

The SNS topic is subscribed to an SQS queue so the test can read back exactly
what downstream subscribers would receive, including message attributes.
"""

import json

import boto3
import pytest
from moto import mock_aws

from .conftest import CONFIG_DIR, key_of

REGION = "us-east-1"


@pytest.fixture()
def aws(monkeypatch, tmp_path):
    for k, v in {"AWS_DEFAULT_REGION": REGION, "AWS_ACCESS_KEY_ID": "testing",
                 "AWS_SECRET_ACCESS_KEY": "testing", "AWS_SESSION_TOKEN": "testing"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        sns = boto3.client("sns", region_name=REGION)
        sqs = boto3.client("sqs", region_name=REGION)
        s3.create_bucket(Bucket="dq-landing-bucket")
        s3.create_bucket(Bucket="dq-config-bucket")
        for p in CONFIG_DIR.glob("*.yaml"):
            s3.upload_file(str(p), "dq-config-bucket", f"contracts/{p.name}")
        topic = sns.create_topic(Name="dq-results")["TopicArn"]
        q_url = sqs.create_queue(QueueName="dq-results-tap")["QueueUrl"]
        q_arn = sqs.get_queue_attributes(QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=q_arn)

        monkeypatch.setenv("DQ_STORAGE_MODE", "s3")
        monkeypatch.setenv("DQ_CONFIG_LOCATION", "s3://dq-config-bucket/contracts/")
        monkeypatch.setenv("DQ_RESULT_TOPIC_ARN", topic)
        monkeypatch.setenv("DQ_WORK_DIR", str(tmp_path / "work"))
        monkeypatch.delenv("DQ_SIMULATE_ENGINE_FAILURE", raising=False)
        from dq_framework.handler import reset_pipeline

        reset_pipeline()
        yield {"s3": s3, "sqs": sqs, "queue": q_url}
        reset_pipeline()


def _messages(sqs, url):
    out = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)
    return [json.loads(m["Body"]) for m in out.get("Messages", [])]


@pytest.mark.parametrize("fixture_key, expected_status, expected_prefix", [
    ("customers_ok", "PASSED", "validated/customers/"),
    ("customers_bad", "FAILED", "quarantine/customers/"),
])
def test_eventbridge_to_s3_and_sns(aws, sample_data, fixture_key, expected_status, expected_prefix):
    from dq_framework.handler import lambda_handler

    bucket = sample_data["bucket"]
    key = key_of(sample_data[fixture_key], bucket)
    aws["s3"].upload_file(str(sample_data[fixture_key]), bucket, key)

    event = {"source": "aws.s3", "detail-type": "Object Created",
             "detail": {"bucket": {"name": bucket}, "object": {"key": key}}}   # no size -> HeadObject
    [r] = lambda_handler(event)["results"]

    assert r["status"] == expected_status
    listed = aws["s3"].list_objects_v2(Bucket=bucket, Prefix=expected_prefix).get("KeyCount", 0)
    assert listed == 1
    report_key = r["report_uri"].split(f"s3://{bucket}/", 1)[1]
    report = json.loads(aws["s3"].get_object(Bucket=bucket, Key=report_key)["Body"].read())
    assert report["file"]["size_bytes"] == sample_data[fixture_key].stat().st_size

    [envelope] = _messages(aws["sqs"], aws["queue"])
    body = json.loads(envelope["Message"])
    assert body["status"] == expected_status and body["source"] == "customers"
    assert envelope["MessageAttributes"]["status"]["Value"] == expected_status
