"""pandas engine: the last-resort fallback.

It has the fewest moving parts (no SQL engine, no JVM), so if DuckDB or Spark fail
to load or crash, the file can usually still be validated. It is fully in memory,
so on very large files it can hit the Lambda memory limit - that is recorded in the
report as a failed attempt and the run ends in ERROR rather than a silent pass.
"""

from __future__ import annotations

import re
from typing import Sequence

from ..config import FileSpec
from .base import INTEGER_REGEX, NUMERIC_TYPES, Engine, EngineUnavailable, UnsupportedRule

_BOOL_VALUES = {"true", "false", "t", "f", "1", "0", "yes", "no", "y", "n"}


class PandasEngine(Engine):
    name = "pandas"

    def __init__(self) -> None:
        try:
            import pandas as pd
        except ImportError as exc:  # pragma: no cover
            raise EngineUnavailable("pandas is not installed") from exc
        self.pd = pd
        self.df = None

    def load(self, path: str, file_spec: FileSpec) -> None:
        pd = self.pd
        if file_spec.format == "csv":
            self.df = pd.read_csv(path, sep=file_spec.delimiter, dtype=str,
                                  header=0 if file_spec.header else None,
                                  keep_default_na=False, na_values=[""])
            if not file_spec.header:  # match DuckDB/Spark generated names
                self.df.columns = [f"column{i}" for i in range(len(self.df.columns))]
        elif file_spec.format == "parquet":
            self.df = pd.read_parquet(path, dtype_backend="numpy_nullable")
        elif file_spec.format == "json":
            self.df = pd.read_json(path, lines=True, dtype_backend="numpy_nullable")
        else:
            raise ValueError(f"Unsupported format {file_spec.format}")

    def _nn(self, column: str):
        return self.df[column].dropna()

    def _as_str(self, s):
        return s.astype("string")

    def column_names(self) -> list[str]:
        return [str(c) for c in self.df.columns]

    def row_count(self) -> int:
        return int(len(self.df))

    def null_count(self, column: str) -> int:
        return int(self.df[column].isna().sum())

    def type_mismatch_count(self, column: str, dtype: str) -> int:
        pd = self.pd
        s = self._nn(column)
        if dtype == "string" or s.empty:
            return 0
        api = pd.api.types
        if dtype == "integer":
            if api.is_integer_dtype(s):
                return 0
            return int((~self._as_str(s).str.match(INTEGER_REGEX)).sum())
        if dtype in NUMERIC_TYPES:
            if api.is_numeric_dtype(s) and not api.is_bool_dtype(s):
                return 0
            return int(pd.to_numeric(s, errors="coerce").isna().sum())
        if dtype == "boolean":
            if api.is_bool_dtype(s):
                return 0
            return int((~self._as_str(s).str.strip().str.lower().isin(_BOOL_VALUES)).sum())
        if dtype in ("date", "timestamp"):
            if api.is_datetime64_any_dtype(s):
                return 0
            fmt = "%Y-%m-%d" if dtype == "date" else "ISO8601"
            parsed = pd.to_datetime(self._as_str(s).str.strip(), format=fmt, errors="coerce")
            return int(parsed.isna().sum())
        raise ValueError(f"Unknown type {dtype}")

    def duplicate_count(self, columns: Sequence[str]) -> int:
        return int(self.df.duplicated(subset=list(columns), keep="first").sum())

    def not_in_count(self, column: str, values: Sequence[str]) -> int:
        s = self._as_str(self._nn(column))
        return int((~s.isin([str(v) for v in values])).sum())

    def out_of_range_count(self, column: str, min_value: float | None, max_value: float | None) -> int:
        num = self.pd.to_numeric(self._nn(column), errors="coerce").astype("Float64")
        bad = num.isna()
        if min_value is not None:
            bad |= (num < float(min_value)).fillna(False)
        if max_value is not None:
            bad |= (num > float(max_value)).fillna(False)
        return int(bad.sum())

    def regex_mismatch_count(self, column: str, pattern: str) -> int:
        rx = re.compile(pattern)
        s = self._as_str(self._nn(column))
        return int((~s.map(lambda v: bool(rx.search(v)))).sum())

    def length_violation_count(self, column: str, min_length: int | None, max_length: int | None) -> int:
        lengths = self._as_str(self._nn(column)).str.len()
        bad = self.pd.Series(False, index=lengths.index)
        if min_length is not None:
            bad |= lengths < int(min_length)
        if max_length is not None:
            bad |= lengths > int(max_length)
        return int(bad.sum())

    def expression_violation_count(self, expression: str) -> int:
        raise UnsupportedRule("sql_expression rules need a SQL engine (DuckDB or Spark)")
