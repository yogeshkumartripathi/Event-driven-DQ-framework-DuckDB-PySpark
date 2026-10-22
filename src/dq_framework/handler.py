"""AWS Lambda entry point.

    Handler:  dq_framework.handler.lambda_handler

The pipeline (YAML contracts, boto3 clients, Spark session) is built once per
container and reused on warm invocations.

Return contract: data that fails validation is a *business outcome*, not an
infrastructure failure, so the function returns normally and the file is
quarantined. Only unexpected exceptions propagate, so EventBridge/SQS retries
and the DLQ handle genuine outages.
"""

from __future__ import annotations

import logging
from typing import Any

from .events import parse_event
from .logging_utils import configure_logging
from .pipeline import DQPipeline
from .settings import Settings

configure_logging()
log = logging.getLogger("dq.handler")
_PIPELINE: DQPipeline | None = None


def get_pipeline() -> DQPipeline:
    global _PIPELINE
    if _PIPELINE is None:
        _PIPELINE = DQPipeline.from_settings(Settings.from_env())
    return _PIPELINE


def reset_pipeline() -> None:
    """For tests / local runs that change environment variables between calls."""
    global _PIPELINE
    _PIPELINE = None


def lambda_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    request_id = getattr(context, "aws_request_id", "local")
    refs = parse_event(event)
    log.info("event received", extra={"request_id": request_id, "files": [r.uri for r in refs]})
    pipeline = get_pipeline()
    results = []
    for ref in refs:
        report = pipeline.process(ref)
        results.append({
            "file": report.file_uri,
            "source": report.source,
            "status": report.status.value,
            "engine_used": report.engine_used,
            "row_count": report.row_count,
            "report_uri": report.report_uri,
            "routed_to": report.routed_to,
        })
    return {"request_id": request_id, "processed": len(results), "results": results}
