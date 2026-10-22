"""Shared SQL implementation of the Engine primitives.

DuckDB and Spark SQL are close enough that one implementation serves both; the
subclasses only supply the dialect hooks (identifier quoting, parameter syntax,
regex function) and the scalar query runner. All user-supplied VALUES (regex
patterns, accepted values, bounds) are passed as bind parameters, never pasted
into SQL text.
"""

from __future__ import annotations

from abc import abstractmethod
from typing import Any, Sequence

from .base import INTEGER_REGEX, NUMERIC_TYPES, Engine

TABLE = "dq_data"


class SqlEngine(Engine):
    # ---- dialect hooks -------------------------------------------------
    @abstractmethod
    def _q(self, ident: str) -> str: ...

    @abstractmethod
    def _p(self, name: str) -> str:
        """Placeholder for a named bind parameter."""

    @abstractmethod
    def _regex(self, expr: str, param: str) -> str: ...

    @abstractmethod
    def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any: ...

    # ---- helpers -------------------------------------------------------
    def _count(self, where: str, params: dict[str, Any] | None = None) -> int:
        return int(self._scalar(f"SELECT COUNT(*) FROM {TABLE} WHERE {where}", params) or 0)

    def _s(self, column: str) -> str:
        return f"TRY_CAST({self._q(column)} AS STRING)"

    # ---- primitives ----------------------------------------------------
    def row_count(self) -> int:
        return int(self._scalar(f"SELECT COUNT(*) FROM {TABLE}"))

    def null_count(self, column: str) -> int:
        return self._count(f"{self._q(column)} IS NULL")

    def type_mismatch_count(self, column: str, dtype: str) -> int:
        c = self._q(column)
        if dtype == "string":
            return 0
        if dtype == "integer":
            # Regex rather than CAST: DuckDB rounds '12.5' -> 13, Spark truncates -> 12.
            return self._count(f"{c} IS NOT NULL AND NOT {self._regex(self._s(column), self._p('rx'))}",
                               {"rx": INTEGER_REGEX})
        sql_type = {"boolean": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP"}.get(dtype)
        if dtype in NUMERIC_TYPES:
            sql_type = "DOUBLE"
        return self._count(f"{c} IS NOT NULL AND TRY_CAST({c} AS {sql_type}) IS NULL")

    def duplicate_count(self, columns: Sequence[str]) -> int:
        cols = ", ".join(self._q(c) for c in columns)
        sql = (f"SELECT COALESCE(SUM(n - 1), 0) FROM "
               f"(SELECT COUNT(*) AS n FROM {TABLE} GROUP BY {cols} HAVING COUNT(*) > 1) d")
        return int(self._scalar(sql))

    def not_in_count(self, column: str, values: Sequence[str]) -> int:
        params = {f"v{i}": str(v) for i, v in enumerate(values)}
        in_list = ", ".join(self._p(k) for k in params) or "NULL"
        return self._count(f"{self._q(column)} IS NOT NULL AND {self._s(column)} NOT IN ({in_list})", params)

    def out_of_range_count(self, column: str, min_value: float | None, max_value: float | None) -> int:
        num = f"TRY_CAST({self._q(column)} AS DOUBLE)"
        conds, params = [f"{num} IS NULL"], {}          # non-numeric values are out of range too
        if min_value is not None:
            conds.append(f"{num} < {self._p('lo')}")
            params["lo"] = float(min_value)
        if max_value is not None:
            conds.append(f"{num} > {self._p('hi')}")
            params["hi"] = float(max_value)
        return self._count(f"{self._q(column)} IS NOT NULL AND ({' OR '.join(conds)})", params)

    def regex_mismatch_count(self, column: str, pattern: str) -> int:
        return self._count(f"{self._q(column)} IS NOT NULL AND NOT {self._regex(self._s(column), self._p('rx'))}",
                           {"rx": pattern})

    def length_violation_count(self, column: str, min_length: int | None, max_length: int | None) -> int:
        ln = f"LENGTH({self._s(column)})"
        conds, params = [], {}
        if min_length is not None:
            conds.append(f"{ln} < {self._p('lo')}")
            params["lo"] = int(min_length)
        if max_length is not None:
            conds.append(f"{ln} > {self._p('hi')}")
            params["hi"] = int(max_length)
        if not conds:
            return 0
        return self._count(f"{self._q(column)} IS NOT NULL AND ({' OR '.join(conds)})", params)

    def expression_violation_count(self, expression: str) -> int:
        # The expression comes from the reviewed YAML contract (trusted config), so it is
        # embedded as SQL by design. Rows where it is FALSE or NULL count as violations.
        return self._count(f"NOT COALESCE(({expression}), FALSE)")
