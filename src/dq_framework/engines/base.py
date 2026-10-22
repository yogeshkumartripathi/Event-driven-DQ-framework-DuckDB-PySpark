"""Engine contract.

Validators never touch DuckDB / Spark / pandas directly. They call these primitives,
so adding a new engine (Polars, Athena, Snowflake...) means implementing this class only.

Conventions every engine follows:
  * CSV is loaded with every column as STRING, so type conformance is checked
    explicitly (and identically) instead of depending on each engine's type inference.
  * Empty strings in CSV are treated as NULL.
  * Every *_count method returns the number of VIOLATING rows; NULLs are ignored
    except by null_count (nullability is its own check).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Sequence

from ..config import FileSpec

INTEGER_REGEX = r"^\s*[+-]?\d+\s*$"
NUMERIC_TYPES = {"double", "float", "decimal", "number"}


class EngineUnavailable(RuntimeError):
    """The engine cannot run here (library missing, no JVM...). Triggers fallback."""


class UnsupportedRule(NotImplementedError):
    """The engine cannot evaluate this rule. The rule is reported as SKIPPED."""


class Engine(ABC):
    name: str = "base"

    @abstractmethod
    def load(self, path: str, file_spec: FileSpec) -> None: ...

    @abstractmethod
    def column_names(self) -> list[str]: ...

    @abstractmethod
    def row_count(self) -> int: ...

    @abstractmethod
    def null_count(self, column: str) -> int: ...

    @abstractmethod
    def type_mismatch_count(self, column: str, dtype: str) -> int: ...

    @abstractmethod
    def duplicate_count(self, columns: Sequence[str]) -> int:
        """Rows beyond the first occurrence of each key (3 identical rows -> 2)."""

    @abstractmethod
    def not_in_count(self, column: str, values: Sequence[str]) -> int: ...

    @abstractmethod
    def out_of_range_count(self, column: str, min_value: float | None, max_value: float | None) -> int: ...

    @abstractmethod
    def regex_mismatch_count(self, column: str, pattern: str) -> int: ...

    @abstractmethod
    def length_violation_count(self, column: str, min_length: int | None, max_length: int | None) -> int: ...

    def expression_violation_count(self, expression: str) -> int:
        raise UnsupportedRule(f"{self.name} does not support SQL expressions")

    def close(self) -> None:  # pragma: no cover - default no-op
        pass

    def __enter__(self) -> "Engine":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
