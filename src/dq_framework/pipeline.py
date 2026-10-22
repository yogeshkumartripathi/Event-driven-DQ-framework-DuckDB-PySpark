"""The end-to-end flow for one file:

  resolve source YAML -> get size -> pick engine chain -> materialize file
  -> validate (with fallback) -> decide status -> route file -> write report -> notify
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from datetime import datetime, timezone
from pathlib import PurePosixPath

from .config import ConfigError, ConfigRegistry, SourceConfig
from .models import FileRef, RunStatus, ValidationReport
from .notifier import LocalOutboxNotifier, Notifier, NullNotifier, SnsNotifier
from .router import run_with_fallback, select_engine_chain
from .settings import Settings
from .storage import LOCAL_DEFAULT_BUCKET, LocalStorage, S3Storage, Storage

log = logging.getLogger("dq.pipeline")


class DQPipeline:
    def __init__(self, settings: Settings, registry: ConfigRegistry, storage: Storage, notifier: Notifier):
        self.settings = settings
        self.registry = registry
        self.storage = storage
        self.notifier = notifier

    @classmethod
    def from_settings(cls, settings: Settings) -> "DQPipeline":
        if settings.storage_mode == "local":
            storage: Storage = LocalStorage(settings.local_root)
            registry = ConfigRegistry.load(settings.config_location)
            notifier: Notifier = (SnsNotifier(settings.result_topic_arn) if settings.result_topic_arn
                                  else LocalOutboxNotifier(f"{settings.local_root}/_sns_outbox"))
        else:
            s3 = S3Storage()
            storage = s3
            registry = ConfigRegistry.load(settings.config_location, s3_client=s3.s3)
            notifier = SnsNotifier(settings.result_topic_arn) if settings.result_topic_arn else NullNotifier()
        return cls(settings, registry, storage, notifier)

    # ------------------------------------------------------------------
    def process(self, ref: FileRef) -> ValidationReport:
        t0 = time.perf_counter()
        now = datetime.now(timezone.utc)
        report = ValidationReport(
            run_id=f"{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}",
            source=None, file_uri=ref.uri, file_size_bytes=ref.size_bytes,
            size_threshold_bytes=self.settings.size_threshold_bytes,
            started_at=now.isoformat(), trigger=ref.trigger,
        )
        source: SourceConfig | None = None
        try:
            source = self.registry.resolve(ref)
            report.source = source.name

            # Size from event metadata if present (free), else a HEAD / stat call.
            if report.file_size_bytes is None:
                report.file_size_bytes = self.storage.size(ref)
            chain, reason = select_engine_chain(report.file_size_bytes, self.settings, source)
            report.engine_chain = chain
            log.info("engine chain selected", extra={"file": ref.uri, "chain": chain, "reason": reason})

            local_path = self.storage.materialize(ref, f"{self.settings.work_dir}/{report.run_id}")
            outcome = run_with_fallback(local_path, source, chain, self.settings)
            report.engine_used = outcome.engine_used
            report.engine_attempts = outcome.attempts
            report.row_count = outcome.row_count
            report.checks = outcome.checks
            report.status = report.compute_status()
            if report.engine_used is None:
                report.error = "all engines in the chain failed; see engine.attempts"
        except ConfigError as exc:
            report.status, report.error = RunStatus.ERROR, f"ConfigError: {exc}"
        except FileNotFoundError as exc:
            report.status, report.error = RunStatus.ERROR, f"FileNotFound: {exc}"

        self._route(ref, report, source)
        report.finished_at = datetime.now(timezone.utc).isoformat()
        report.duration_ms = int((time.perf_counter() - t0) * 1000)
        self._write_report(ref, report, source)
        self.notifier.publish(report)
        log.info("validation finished", extra={"file": ref.uri, "status": report.status.value,
                                               "engine": report.engine_used, "ms": report.duration_ms})
        return report

    # ------------------------------------------------------------------
    def _out_bucket(self, ref: FileRef) -> str:
        return self.settings.output_bucket or ref.bucket or LOCAL_DEFAULT_BUCKET

    def _prefix(self, source: SourceConfig | None, kind: str, default: str) -> str:
        if source and source.outputs.get(kind):
            return source.outputs[kind].strip("/")
        return f"{default.strip('/')}/{source.name if source else 'unknown_source'}"

    def _route(self, ref: FileRef, report: ValidationReport, source: SourceConfig | None) -> None:
        # ERROR = we could not judge the data, so we leave the file where it is for a retry.
        if report.status == RunStatus.ERROR:
            return
        passed = report.status in (RunStatus.PASSED, RunStatus.PASSED_WITH_WARNINGS)
        prefix = (self._prefix(source, "valid_prefix", self.settings.validated_prefix) if passed
                  else self._prefix(source, "quarantine_prefix", self.settings.quarantine_prefix))
        day = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        dest_key = f"{prefix}/{day}/{ref.filename}"
        report.routed_to = self.storage.copy(ref, self._out_bucket(ref), dest_key)

    def _write_report(self, ref: FileRef, report: ValidationReport, source: SourceConfig | None) -> None:
        prefix = self._prefix(source, "report_prefix", self.settings.report_prefix)
        stem = PurePosixPath(ref.filename).stem
        key = f"{prefix}/{datetime.now(timezone.utc):%Y-%m-%d}/{stem}_{report.run_id}.json"
        bucket = self._out_bucket(ref)
        report.report_uri = f"s3://{bucket}/{key}"
        self.storage.put_text(bucket, key, json.dumps(report.to_dict(), indent=2))
