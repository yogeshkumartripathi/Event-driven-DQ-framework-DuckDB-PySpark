"""Runtime settings, read once from environment variables (Lambda configuration)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

DEFAULT_SMALL_CHAIN = ["duckdb", "pandas"]
DEFAULT_LARGE_CHAIN = ["spark", "pandas"]


def _env_list(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name)
    return [x.strip().lower() for x in raw.split(",") if x.strip()] if raw else list(default)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    return default if raw is None else raw.strip().lower() in {"1", "true", "yes", "y"}


@dataclass
class Settings:
    # Where the per-source YAML contracts live: a local folder or an s3://bucket/prefix/
    config_location: str = "config/sources"
    # Files larger than this go to the "large" engine chain (PySpark first)
    size_threshold_mb: float = 100.0
    small_file_chain: list[str] = field(default_factory=lambda: list(DEFAULT_SMALL_CHAIN))
    large_file_chain: list[str] = field(default_factory=lambda: list(DEFAULT_LARGE_CHAIN))
    # "s3" in AWS, "local" on a laptop (buckets become folders under local_root)
    storage_mode: str = "s3"
    local_root: str = "local_s3"
    work_dir: str = "/tmp/dq"
    # Outputs: same bucket as the input unless overridden
    output_bucket: str | None = None
    validated_prefix: str = "validated"
    quarantine_prefix: str = "quarantine"
    report_prefix: str = "dq-reports"
    # Notifications
    result_topic_arn: str | None = None
    # Engine tuning
    duckdb_memory_limit: str | None = None
    spark_master: str = "local[*]"
    spark_driver_memory: str = "2g"

    @property
    def size_threshold_bytes(self) -> int:
        return int(self.size_threshold_mb * 1024 * 1024)

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            config_location=os.getenv("DQ_CONFIG_LOCATION", "config/sources"),
            size_threshold_mb=float(os.getenv("DQ_SIZE_THRESHOLD_MB", "100")),
            small_file_chain=_env_list("DQ_SMALL_FILE_ENGINES", DEFAULT_SMALL_CHAIN),
            large_file_chain=_env_list("DQ_LARGE_FILE_ENGINES", DEFAULT_LARGE_CHAIN),
            storage_mode=os.getenv("DQ_STORAGE_MODE", "s3").lower(),
            local_root=os.getenv("DQ_LOCAL_ROOT", "local_s3"),
            work_dir=os.getenv("DQ_WORK_DIR", "/tmp/dq"),
            output_bucket=os.getenv("DQ_OUTPUT_BUCKET") or None,
            validated_prefix=os.getenv("DQ_VALIDATED_PREFIX", "validated"),
            quarantine_prefix=os.getenv("DQ_QUARANTINE_PREFIX", "quarantine"),
            report_prefix=os.getenv("DQ_REPORT_PREFIX", "dq-reports"),
            result_topic_arn=os.getenv("DQ_RESULT_TOPIC_ARN") or None,
            duckdb_memory_limit=os.getenv("DQ_DUCKDB_MEMORY_LIMIT") or None,
            spark_master=os.getenv("DQ_SPARK_MASTER", "local[*]"),
            spark_driver_memory=os.getenv("DQ_SPARK_DRIVER_MEMORY", "2g"),
        )


def env_flag(name: str, default: bool = False) -> bool:
    return _env_bool(name, default)
