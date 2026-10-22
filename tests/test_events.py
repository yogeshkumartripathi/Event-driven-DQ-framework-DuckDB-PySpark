import json

import pytest

from dq_framework.events import EventParseError, parse_event

EB_S3 = {
    "version": "0", "detail-type": "Object Created", "source": "aws.s3",
    "detail": {"bucket": {"name": "b"}, "object": {"key": "landing/orders/a b.csv", "size": 42}},
}
S3_NOTIFICATION = {"Records": [{"eventSource": "aws:s3",
                                "s3": {"bucket": {"name": "b"}, "object": {"key": "landing/orders/a+b.csv", "size": 7}}}]}


def test_eventbridge_s3_object_created():
    [ref] = parse_event(EB_S3)
    assert (ref.bucket, ref.key, ref.size_bytes, ref.trigger) == ("b", "landing/orders/a b.csv", 42, "eventbridge")


def test_s3_notification_key_is_url_decoded():
    [ref] = parse_event(S3_NOTIFICATION)
    assert ref.key == "landing/orders/a b.csv" and ref.trigger == "s3"


def test_sns_wrapping_s3_notification():
    event = {"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps(S3_NOTIFICATION)}}]}
    [ref] = parse_event(event)
    assert ref.bucket == "b" and ref.trigger == "sns>s3"


def test_sns_wrapping_custom_message_with_source_hint():
    msg = {"bucket": "b", "key": "x/y.csv", "source_name": "orders"}
    [ref] = parse_event({"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps(msg)}}]})
    assert ref.source_hint == "orders" and ref.trigger == "sns"


def test_sqs_batch_returns_every_file():
    body = json.dumps(S3_NOTIFICATION)
    refs = parse_event({"Records": [{"eventSource": "aws:sqs", "body": body}] * 2})
    assert len(refs) == 2 and all(r.trigger == "sqs>s3" for r in refs)


def test_sqs_wrapping_sns_wrapping_s3():
    # S3 -> SNS -> SQS -> Lambda: the SQS body is the SNS notification object, not a Records list
    sns_body = {"Type": "Notification", "TopicArn": "arn:aws:sns:us-east-1:1:t",
                "Message": json.dumps(S3_NOTIFICATION)}
    [ref] = parse_event({"Records": [{"eventSource": "aws:sqs", "body": json.dumps(sns_body)}]})
    assert ref.key == "landing/orders/a b.csv" and ref.trigger == "sqs>sns>s3"


def test_s3_test_event_is_ignored():
    assert parse_event({"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "b"}) == []


def test_eventbridge_custom_detail():
    event = {"source": "com.example", "detail-type": "File Landed",
             "detail": {"bucket": "b", "key": "k.parquet", "source_name": "transactions"}}
    [ref] = parse_event(event)
    assert ref.source_hint == "transactions" and ref.trigger == "eventbridge"


@pytest.mark.parametrize("payload, expected_uri", [
    ({"file_path": "./data/x.csv"}, "./data/x.csv"),
    ({"file_path": "s3://b/k.csv"}, "s3://b/k.csv"),
    ({"bucket": "b", "key": "k.csv"}, "s3://b/k.csv"),
])
def test_direct_invocation(payload, expected_uri):
    [ref] = parse_event(payload)
    assert ref.uri == expected_uri


def test_garbage_event_raises():
    with pytest.raises(EventParseError):
        parse_event({"hello": "world"})
