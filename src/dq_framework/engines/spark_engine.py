"""PySpark engine for files above the size threshold.

In Lambda this runs Spark in local mode inside a container image (the pattern AWS
publishes as "Spark on AWS Lambda"). The SparkSession is cached at module level so
warm invocations skip the JVM start-up (~5-15 s cold). For files beyond what one
Lambda can hold (10 GB RAM / 15 min), point DQ_LARGE_FILE_ENGINES at a hand-off to
Glue or EMR Serverless instead - see docs/DESIGN.md.
"""

from __future__ import annotations

import os
import threading
from typing import Any

from ..config import FileSpec
from .base import EngineUnavailable
from .sql_engine import TABLE, SqlEngine

_SESSION = None
_LOCK = threading.Lock()


def get_spark(master: str = "local[*]", driver_memory: str = "2g"):
    global _SESSION
    with _LOCK:
        if _SESSION is not None and _SESSION.sparkContext._jsc is not None:
            return _SESSION
        try:
            from pyspark.sql import SparkSession
        except ImportError as exc:
            raise EngineUnavailable("pyspark is not installed") from exc
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        try:
            _SESSION = (
                SparkSession.builder.appName("dq-framework")
                .master(master)
                .config("spark.driver.memory", driver_memory)
                .config("spark.ui.enabled", "false")
                .config("spark.sql.ansi.enabled", "false")
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate()
            )
        except Exception as exc:  # no JVM, JAVA_HOME wrong, etc.
            raise EngineUnavailable(f"Spark session could not start: {exc}") from exc
        _SESSION.sparkContext.setLogLevel("ERROR")
        return _SESSION


class SparkEngine(SqlEngine):
    name = "spark"

    def __init__(self, master: str = "local[*]", driver_memory: str = "2g"):
        self.spark = get_spark(master, driver_memory)
        self.df = None

    def _q(self, ident: str) -> str:
        return "`" + ident.replace("`", "``") + "`"

    def _p(self, name: str) -> str:
        return f":{name}"

    def _regex(self, expr: str, param: str) -> str:
        return f"({expr} RLIKE {param})"

    def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        df = self.spark.sql(sql, args=params) if params else self.spark.sql(sql)
        return df.collect()[0][0]

    def load(self, path: str, file_spec: FileSpec) -> None:
        reader = self.spark.read
        if file_spec.format == "csv":
            df = (reader.option("header", str(file_spec.header).lower())
                  .option("sep", file_spec.delimiter)
                  .option("inferSchema", "false")       # all STRING, like the other engines
                  .option("mode", "PERMISSIVE")
                  .csv(path))
        elif file_spec.format == "parquet":
            df = reader.parquet(path)
        elif file_spec.format == "json":
            df = reader.json(path)
        else:
            raise ValueError(f"Unsupported format {file_spec.format}")
        self.df = df.cache()
        self.df.createOrReplaceTempView(TABLE)

    def column_names(self) -> list[str]:
        return list(self.df.columns)

    def close(self) -> None:
        # Keep the SparkSession alive for warm Lambda invocations; just free the data.
        if self.df is not None:
            self.df.unpersist()
            self.spark.catalog.dropTempView(TABLE)
