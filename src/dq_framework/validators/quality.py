"""Data quality rules, driven by the `quality_rules` list in each source YAML.

Every rule type is a small function registered with @rule("type_name"). To add a
custom rule (e.g. "iban_checksum"), write one function in your own module and
decorate it - the YAML can use it immediately, nothing else changes.

Thresholds (optional, per rule):
    max_failures: 10          # absolute number of bad rows tolerated
    max_failure_pct: 0.5      # percentage of rows tolerated
Default is zero tolerance.
"""

from __future__ import annotations

from typing import Callable

from ..config import RuleSpec
from ..engines.base import Engine, UnsupportedRule
from ..models import CheckResult, CheckStatus, Severity

# A rule returns (failed_count, total_count, message)
RuleFn = Callable[[Engine, RuleSpec, int], "tuple[int, int, str]"]
RULES: dict[str, RuleFn] = {}
# Which params name the columns a rule touches (used to fail fast on a missing column)
_COLUMN_PARAMS = ("column", "columns")


def rule(type_name: str) -> Callable[[RuleFn], RuleFn]:
    def deco(fn: RuleFn) -> RuleFn:
        RULES[type_name] = fn
        return fn
    return deco


def _req(spec: RuleSpec, key: str):
    if key not in spec.params:
        raise ValueError(f"rule '{spec.name}' ({spec.type}) needs '{key}'")
    return spec.params[key]


@rule("not_null")
def _not_null(engine, spec, rows):
    col = _req(spec, "column")
    bad = engine.null_count(col)
    return bad, rows, f"{bad} null value(s) in '{col}'"


@rule("unique")
def _unique(engine, spec, rows):
    cols = spec.get("columns") or [_req(spec, "column")]
    bad = engine.duplicate_count(cols)
    return bad, rows, f"{bad} duplicate row(s) on {cols}"


@rule("accepted_values")
def _accepted_values(engine, spec, rows):
    col, values = _req(spec, "column"), _req(spec, "values")
    bad = engine.not_in_count(col, values)
    return bad, rows, f"{bad} value(s) in '{col}' outside {values}"


@rule("range")
def _range(engine, spec, rows):
    col = _req(spec, "column")
    lo, hi = spec.get("min"), spec.get("max")
    if lo is None and hi is None:
        raise ValueError(f"rule '{spec.name}' needs 'min' and/or 'max'")
    bad = engine.out_of_range_count(col, lo, hi)
    return bad, rows, f"{bad} value(s) in '{col}' outside [{lo}, {hi}] or not numeric"


@rule("regex")
def _regex(engine, spec, rows):
    col, pattern = _req(spec, "column"), _req(spec, "pattern")
    bad = engine.regex_mismatch_count(col, pattern)
    return bad, rows, f"{bad} value(s) in '{col}' do not match /{pattern}/"


@rule("length")
def _length(engine, spec, rows):
    col = _req(spec, "column")
    lo, hi = spec.get("min"), spec.get("max")
    bad = engine.length_violation_count(col, lo, hi)
    return bad, rows, f"{bad} value(s) in '{col}' with length outside [{lo}, {hi}]"


@rule("row_count")
def _row_count(engine, spec, rows):
    lo, hi = spec.get("min"), spec.get("max")
    ok = (lo is None or rows >= lo) and (hi is None or rows <= hi)
    bounds = " and ".join(b for b in (f">= {lo}" if lo is not None else "",
                                      f"<= {hi}" if hi is not None else "") if b)
    return (0 if ok else 1), 1, f"row_count={rows}, expected {bounds or 'any'}"


@rule("sql_expression")
def _sql_expression(engine, spec, rows):
    expr = _req(spec, "expression")
    bad = engine.expression_violation_count(expr)
    return bad, rows, f"{bad} row(s) violate: {' '.join(str(expr).split())}"


def _allowed(spec: RuleSpec, total: int) -> tuple[int, str]:
    if "max_failures" in spec.params:
        n = int(spec.params["max_failures"])
        return n, f"<= {n} rows"
    if "max_failure_pct" in spec.params:
        pct = float(spec.params["max_failure_pct"])
        return int(total * pct / 100.0), f"<= {pct}%"
    return 0, "0"


def evaluate_rule(engine: Engine, spec: RuleSpec, row_count: int, columns: set[str]) -> CheckResult:
    result = CheckResult(name=spec.name, category="quality", rule_type=spec.type,
                         severity=spec.severity, status=CheckStatus.PASSED,
                         column=spec.get("column") or (",".join(spec.get("columns") or []) or None))
    fn = RULES.get(spec.type)
    if fn is None:
        result.status = CheckStatus.ERROR
        result.message = f"unknown rule type '{spec.type}'. Known: {sorted(RULES)}"
        return result

    wanted = [spec.get("column")] if spec.get("column") else list(spec.get("columns") or [])
    missing = [c for c in wanted if c not in columns]
    if missing:
        result.status = CheckStatus.ERROR
        result.message = f"column(s) {missing} not found in file"
        return result

    try:
        failed, total, message = fn(engine, spec, row_count)
    except UnsupportedRule as exc:
        result.status, result.message = CheckStatus.SKIPPED, str(exc)
        return result
    except Exception as exc:  # bad SQL / bad regex in YAML: report, do not crash the run
        result.status, result.message = CheckStatus.ERROR, f"{type(exc).__name__}: {exc}"
        return result

    allowed, threshold_text = _allowed(spec, total)
    result.failed_count, result.total_count = failed, total
    result.threshold, result.message = threshold_text, message
    if failed > allowed:
        result.status = CheckStatus.FAILED if spec.severity == Severity.ERROR else CheckStatus.WARNING
    return result


def run_quality_rules(engine: Engine, rules: list[RuleSpec], row_count: int) -> list[CheckResult]:
    columns = set(engine.column_names())
    return [evaluate_rule(engine, r, row_count, columns) for r in rules]
