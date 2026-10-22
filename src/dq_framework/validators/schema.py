"""Schema validation: column presence, unexpected columns, type conformance, nullability."""

from __future__ import annotations

from ..config import SchemaSpec
from ..engines.base import Engine
from ..models import CheckResult, CheckStatus, Severity


def validate_schema(engine: Engine, schema: SchemaSpec, row_count: int) -> list[CheckResult]:
    results: list[CheckResult] = []
    actual = engine.column_names()
    actual_set = set(actual)
    expected = [c.name for c in schema.columns]

    # 1. Required columns present
    missing = [c for c in expected if c not in actual_set]
    results.append(CheckResult(
        name="schema_required_columns", category="schema", rule_type="required_columns",
        status=CheckStatus.FAILED if missing else CheckStatus.PASSED,
        failed_count=len(missing), total_count=len(expected), threshold="0",
        message=f"missing columns: {missing}" if missing else f"all {len(expected)} expected columns present",
    ))

    # 2. Unexpected columns (schema drift)
    extra = [c for c in actual if c not in set(expected)]
    if not schema.allow_extra_columns:
        sev = schema.extra_columns_severity
        failing_status = CheckStatus.FAILED if sev == Severity.ERROR else CheckStatus.WARNING
        results.append(CheckResult(
            name="schema_unexpected_columns", category="schema", rule_type="unexpected_columns",
            severity=sev, status=failing_status if extra else CheckStatus.PASSED,
            failed_count=len(extra), total_count=len(actual), threshold="0",
            message=f"unexpected columns: {extra}" if extra else "no unexpected columns",
        ))

    # 3. Per-column type conformance and nullability
    for col in schema.columns:
        if col.name not in actual_set:
            continue  # already reported as missing
        if col.type != "string":
            bad = engine.type_mismatch_count(col.name, col.type)
            results.append(CheckResult(
                name=f"schema_type_{col.name}", category="schema", rule_type="type",
                column=col.name, status=CheckStatus.FAILED if bad else CheckStatus.PASSED,
                failed_count=bad, total_count=row_count, threshold="0",
                message=f"{bad} value(s) are not valid {col.type}" if bad else f"all values are valid {col.type}",
            ))
        if not col.nullable:
            nulls = engine.null_count(col.name)
            results.append(CheckResult(
                name=f"schema_not_null_{col.name}", category="schema", rule_type="nullable",
                column=col.name, status=CheckStatus.FAILED if nulls else CheckStatus.PASSED,
                failed_count=nulls, total_count=row_count, threshold="0",
                message=f"{nulls} null value(s) in non-nullable column" if nulls else "no nulls",
            ))
    return results
