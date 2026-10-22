"""Publish the validation outcome so downstream systems can react.

SNS message attributes (status, source) let subscribers use SNS filter policies,
e.g. a PagerDuty/Slack subscription that only receives {"status": ["FAILED", "ERROR"]}
while the downstream loader only receives {"status": ["PASSED", "PASSED_WITH_WARNINGS"]}.
"""

from __future__ import annotations

import json
import logging
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from .models import ValidationReport

log = logging.getLogger("dq.notifier")


def build_message(report: ValidationReport) -> dict[str, Any]:
    failed = [c.name for c in report.checks if c.status.value in ("failed", "error")]
    warned = [c.name for c in report.checks if c.status.value == "warning"]
    return {
        "event": "dq.validation.completed",
        "run_id": report.run_id,
        "status": report.status.value,
        "source": report.source,
        "file_uri": report.file_uri,
        "engine_used": report.engine_used,
        "row_count": report.row_count,
        "failed_checks": failed,
        "warning_checks": warned,
        "routed_to": report.routed_to,
        "report_uri": report.report_uri,
        "error": report.error,
    }


class Notifier(ABC):
    @abstractmethod
    def publish(self, report: ValidationReport) -> None: ...


class SnsNotifier(Notifier):
    def __init__(self, topic_arn: str, client: Any = None):
        import boto3

        self.topic_arn = topic_arn
        self.sns = client or boto3.client("sns")

    def publish(self, report: ValidationReport) -> None:
        msg = build_message(report)
        self.sns.publish(
            TopicArn=self.topic_arn,
            Subject=f"[DQ {msg['status']}] {msg['source']}"[:100],
            Message=json.dumps(msg),
            MessageAttributes={
                "status": {"DataType": "String", "StringValue": msg["status"]},
                "source": {"DataType": "String", "StringValue": str(msg["source"])},
            },
        )


class LocalOutboxNotifier(Notifier):
    """Local mode: write what WOULD be published to SNS into a folder you can inspect."""

    def __init__(self, outbox_dir: str):
        self.outbox = Path(outbox_dir)

    def publish(self, report: ValidationReport) -> None:
        self.outbox.mkdir(parents=True, exist_ok=True)
        path = self.outbox / f"{report.run_id}.json"
        path.write_text(json.dumps(build_message(report), indent=2), encoding="utf-8")
        log.info("notification written to local outbox", extra={"path": str(path)})


class NullNotifier(Notifier):
    def publish(self, report: ValidationReport) -> None:
        log.info("no notifier configured", extra={"status": report.status.value})
