"""Turn whatever invoked the Lambda into a list of FileRefs.

Supported shapes (they can be nested, e.g. S3 -> SNS -> SQS):
  1. EventBridge S3 "Object Created"      {"source": "aws.s3", "detail": {"bucket": {...}, "object": {...}}}
  2. EventBridge custom event             {"source": "my.app", "detail": {"bucket": "...", "key": "...", "source_name": "..."}}
  3. S3 bucket notification               {"Records": [{"eventSource": "aws:s3", "s3": {...}}]}
  4. SNS envelope                         {"Records": [{"EventSource": "aws:sns", "Sns": {"Message": "<json>"}}]}
  5. SQS envelope                         {"Records": [{"eventSource": "aws:sqs", "body": "<json>"}]}
     (body may itself be an SNS notification {"Type": "Notification", "Message": "<json>"})
  6. Direct / CLI invocation              {"bucket": "...", "key": "..."} or {"file_path": "./data.csv"}
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import unquote_plus

from .models import FileRef


class EventParseError(ValueError):
    pass


def parse_event(event: Any, trigger: str | None = None) -> list[FileRef]:
    if isinstance(event, str):
        try:
            event = json.loads(event)
        except json.JSONDecodeError as exc:
            raise EventParseError(f"Event is a string but not JSON: {event[:200]!r}") from exc

    if not isinstance(event, dict):
        raise EventParseError(f"Unsupported event type: {type(event).__name__}")

    if "Records" in event:
        refs: list[FileRef] = []
        for record in event["Records"]:
            refs.extend(_parse_record(record))
        return refs

    if "detail" in event and ("detail-type" in event or "source" in event):
        return [_parse_eventbridge(event)]

    # SNS notification body as delivered to SQS (raw message delivery off): no "Records" wrapper
    if event.get("Type") == "Notification" and "Message" in event:
        return [_retag(r, "sns") for r in parse_event(event["Message"], trigger="sns")]

    # S3 sends this once when a notification is configured; there is no file to validate
    if event.get("Event") == "s3:TestEvent":
        return []

    return [_parse_direct(event, trigger or "direct")]


def _parse_record(record: dict[str, Any]) -> list[FileRef]:
    source = record.get("eventSource") or record.get("EventSource")
    if source == "aws:s3":
        s3 = record["s3"]
        return [FileRef(
            bucket=s3["bucket"]["name"],
            key=unquote_plus(s3["object"]["key"]),   # S3 notifications URL-encode keys
            size_bytes=s3["object"].get("size"),
            trigger="s3",
        )]
    if source == "aws:sns":
        inner = parse_event(record["Sns"]["Message"], trigger="sns")
        return [_retag(r, "sns") for r in inner]
    if source == "aws:sqs":
        inner = parse_event(record["body"], trigger="sqs")
        return [_retag(r, "sqs") for r in inner]
    raise EventParseError(f"Unsupported record source: {source!r}")


def _parse_eventbridge(event: dict[str, Any]) -> FileRef:
    detail = event.get("detail") or {}
    # Native S3 -> EventBridge notification
    if isinstance(detail.get("bucket"), dict) and isinstance(detail.get("object"), dict):
        return FileRef(
            bucket=detail["bucket"]["name"],
            key=detail["object"]["key"],
            size_bytes=detail["object"].get("size"),
            trigger="eventbridge",
        )
    # Custom application event put on the bus by an upstream producer
    ref = _parse_direct(detail, "eventbridge")
    return ref


def _parse_direct(payload: dict[str, Any], trigger: str) -> FileRef:
    hint = payload.get("source_name") or payload.get("source")
    size = payload.get("size_bytes")
    if payload.get("bucket") and payload.get("key"):
        return FileRef(bucket=payload["bucket"], key=payload["key"], size_bytes=size,
                       source_hint=hint, trigger=trigger)
    if payload.get("s3_uri") or str(payload.get("file_path", "")).startswith("s3://"):
        uri = payload.get("s3_uri") or payload["file_path"]
        bucket, _, key = uri[len("s3://"):].partition("/")
        return FileRef(bucket=bucket, key=key, size_bytes=size, source_hint=hint, trigger=trigger)
    if payload.get("file_path"):
        return FileRef(bucket=None, key=payload["file_path"], size_bytes=size,
                       source_hint=hint, trigger=trigger)
    raise EventParseError(f"Could not find a file reference in payload keys {sorted(payload)}")


def _retag(ref: FileRef, outer: str) -> FileRef:
    # Keep the innermost meaningful trigger but record the delivery channel: e.g. "sns>eventbridge"
    ref.trigger = outer if ref.trigger in (outer, "direct") else f"{outer}>{ref.trigger}"
    return ref
