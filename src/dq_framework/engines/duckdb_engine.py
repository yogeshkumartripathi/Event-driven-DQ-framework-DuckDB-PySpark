"""DuckDB engine: in-process, columnar, vectorized. The default for files <= threshold.

Why DuckDB in Lambda: no JVM, ~20 MB wheel, millisecond start-up, and it can spill
to /tmp when data does not fit in memory (temp_directory), so it degrades gracefully.
"""

from __future__ import annotations

import os
from typing import Any

from ..config import FileSpec
from .base import EngineUnavailable
from .sql_engine import TABLE, SqlEngine


class DuckDBEngine(SqlEngine):
    name = "duckdb"

    def __init__(self, memory_limit: str | None = None, temp_dir: str | None = None):
        try:
            import duckdb
        except ImportError as exc:  # pragma: no cover - exercised via fallback tests
            raise EngineUnavailable("duckdb is not installed") from exc
        self.con = duckdb.connect(database=":memory:")
        if memory_limit:
            self.con.execute(f"SET memory_limit = '{memory_limit}'")
        if temp_dir:
            os.makedirs(temp_dir, exist_ok=True)
            self.con.execute("SET temp_directory = $d", {"d": temp_dir})
        self._columns: list[str] = []

    # dialect hooks
    def _q(self, ident: str) -> str:
        return '"' + ident.replace('"', '""') + '"'

    def _p(self, name: str) -> str:
        return f"${name}"

    def _regex(self, expr: str, param: str) -> str:
        return f"regexp_matches({expr}, {param})"

    def _scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return self.con.execute(sql, params or {}).fetchone()[0]

    def load(self, path: str, file_spec: FileSpec) -> None:
        fmt = file_spec.format
        if fmt == "csv":
            src = ("read_csv($p, header = $h, delim = $d, all_varchar = true, "
                   "auto_detect = true, nullstr = '')")
            params = {"p": path, "h": file_spec.header, "d": file_spec.delimiter}
        elif fmt == "parquet":
            src, params = "read_parquet($p)", {"p": path}
        elif fmt == "json":
            src, params = "read_json_auto($p, format = 'newline_delimited')", {"p": path}
        else:
            raise ValueError(f"Unsupported format {fmt}")
        # Materialize once: every check re-reads the compressed in-memory table, not the file.
        self.con.execute(f"CREATE OR REPLACE TABLE {TABLE} AS SELECT * FROM {src}", params)
        self._columns = [r[0] for r in self.con.execute(f"DESCRIBE {TABLE}").fetchall()]

    def column_names(self) -> list[str]:
        return list(self._columns)

    def close(self) -> None:
        try:
            self.con.close()
        except Exception:  # pragma: no cover
            pass
