"""Plain data objects shared across the framework (no AWS or engine imports here)."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


class Severity(str, Enum):
    ERROR = "error"  # a failure blocks the file (quarantine)
    WARN = "warn"    # a failure is reported but the file still passes


class CheckStatus(str, Enum):
    PASSED = "passed"
    FAILED = "failed"     # error-severity check over its threshold
    WARNING = "warning"   # warn-severity check over its threshold
    SKIPPED = "skipped"   # rule not supported by the engine that ran
    ERROR = "error"       # the rule itself could not be evaluated (bad config, bad SQL)


class RunStatus(str, Enum):
    PASSED = "PASSED"
    PASSED_WITH_WARNINGS = "PASSED_WITH_WARNINGS"
    FAILED = "FAILED"   # data did not meet the contract -> quarantine
    ERROR = "ERROR"     # the framework could not validate the file at all


@dataclass
class FileRef:
    """A file to validate. bucket=None means `key` is a local filesystem path."""

    key: str
    bucket: str | None = None
    size_bytes: int | None = None     # filled from event metadata when available
    source_hint: str | None = None    # explicit source name from a custom event
    trigger: str = "unknown"          # eventbridge | sns | s3 | sqs | direct

    @property
    def uri(self) -> str:
        return f"s3://{self.bucket}/{self.key}" if self.bucket else self.key

    @property
    def filename(self) -> str:
        return self.key.rstrip("/").split("/")[-1]


@dataclass
class CheckResult:
    name: str
    category: str                 # "schema" | "quality"
    rule_type: str
    status: CheckStatus
    severity: Severity = Severity.ERROR
    column: str | None = None
    failed_count: int = 0
    total_count: int = 0
    threshold: str | None = None
    message: str = ""

    @property
    def failure_pct(self) -> float:
        return round(100.0 * self.failed_count / self.total_count, 4) if self.total_count else 0.0

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["status"] = self.status.value
        d["severity"] = self.severity.value
        d["failure_pct"] = self.failure_pct
        return d


@dataclass
class EngineAttempt:
    engine: str
    succeeded: bool
    duration_ms: int
    error: str | None = None


@dataclass
class ValidationReport:
    run_id: str
    source: str | None
    file_uri: str
    file_size_bytes: int | None
    size_threshold_bytes: int
    engine_chain: list[str] = field(default_factory=list)
    engine_used: str | None = None
    engine_attempts: list[EngineAttempt] = field(default_factory=list)
    row_count: int | None = None
    checks: list[CheckResult] = field(default_factory=list)
    status: RunStatus = RunStatus.ERROR
    started_at: str = ""
    finished_at: str = ""
    duration_ms: int = 0
    trigger: str = "unknown"
    routed_to: str | None = None
    report_uri: str | None = None
    error: str | None = None

    def compute_status(self) -> RunStatus:
        if self.engine_used is None:
            return RunStatus.ERROR
        blocking = [
            c for c in self.checks
            if c.status in (CheckStatus.FAILED, CheckStatus.ERROR) and c.severity == Severity.ERROR
        ]
        if blocking:
            return RunStatus.FAILED
        if any(c.status in (CheckStatus.WARNING, CheckStatus.ERROR) for c in self.checks):
            return RunStatus.PASSED_WITH_WARNINGS
        return RunStatus.PASSED

    def summary(self) -> dict[str, int]:
        out = {s.value: 0 for s in CheckStatus}
        for c in self.checks:
            out[c.status.value] += 1
        out["total"] = len(self.checks)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status.value,
            "source": self.source,
            "file": {"uri": self.file_uri, "size_bytes": self.file_size_bytes},
            "trigger": self.trigger,
            "engine": {
                "size_threshold_bytes": self.size_threshold_bytes,
                "chain": self.engine_chain,
                "used": self.engine_used,
                "attempts": [asdict(a) for a in self.engine_attempts],
            },
            "row_count": self.row_count,
            "summary": self.summary(),
            "checks": [c.to_dict() for c in self.checks],
            "routed_to": self.routed_to,
            "report_uri": self.report_uri,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
            "error": self.error,
        }
