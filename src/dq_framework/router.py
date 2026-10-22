"""Engine selection by file size, and the fallback loop that runs the validation."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

from .config import SourceConfig
from .engines import create_engine
from .models import CheckResult, EngineAttempt
from .settings import Settings
from .validators import run_quality_rules, validate_schema

log = logging.getLogger("dq.router")


def select_engine_chain(size_bytes: int, settings: Settings, source: SourceConfig) -> tuple[list[str], str]:
    """Return the ordered list of engines to try, and why.

    The size comes from event metadata / S3 HeadObject / os.stat - never from opening
    the file - so the decision costs nothing before any engine starts.
    """
    if source.engine:
        chain = [source.engine.lower()]
        if chain[0] != "pandas":
            chain.append("pandas")
        return chain, f"forced by source config (engine: {source.engine})"
    threshold = settings.size_threshold_bytes
    if size_bytes > threshold:
        return list(settings.large_file_chain), (
            f"{size_bytes:,} B > threshold {threshold:,} B ({settings.size_threshold_mb} MB): large-file chain")
    return list(settings.small_file_chain), (
        f"{size_bytes:,} B <= threshold {threshold:,} B ({settings.size_threshold_mb} MB): small-file chain")


@dataclass
class ValidationOutcome:
    engine_used: str | None = None
    row_count: int | None = None
    checks: list[CheckResult] = field(default_factory=list)
    attempts: list[EngineAttempt] = field(default_factory=list)


def run_with_fallback(local_path: str, source: SourceConfig, chain: list[str],
                      settings: Settings) -> ValidationOutcome:
    """Try each engine in order. An engine 'fails' if it cannot start, load the file,
    or crashes while validating; rule-level problems (bad regex, unsupported rule) are
    reported on the rule and do NOT trigger a fallback."""
    outcome = ValidationOutcome()
    for name in chain:
        start = time.perf_counter()
        engine = None
        try:
            engine = create_engine(name, settings)
            engine.load(local_path, source.file)
            rows = engine.row_count()
            checks = validate_schema(engine, source.schema, rows)
            checks += run_quality_rules(engine, source.rules, rows)
            outcome.attempts.append(EngineAttempt(name, True, _ms(start)))
            outcome.engine_used, outcome.row_count, outcome.checks = name, rows, checks
            log.info("engine succeeded", extra={"engine": name, "rows": rows, "ms": _ms(start)})
            return outcome
        except Exception as exc:  # includes MemoryError, Py4J errors, EngineUnavailable
            msg = f"{type(exc).__name__}: {str(exc)[:500]}"
            outcome.attempts.append(EngineAttempt(name, False, _ms(start), msg))
            log.warning("engine failed, falling back", extra={"engine": name, "error": msg})
        finally:
            if engine is not None:
                try:
                    engine.close()
                except Exception:
                    pass
    return outcome


def _ms(start: float) -> int:
    return int((time.perf_counter() - start) * 1000)
