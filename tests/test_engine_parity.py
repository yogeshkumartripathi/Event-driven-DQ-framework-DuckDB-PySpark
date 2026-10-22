"""The same YAML contract must give the same answer on every engine.

This is the key guarantee that makes the fallback chain safe: switching from
DuckDB to pandas (or Spark) must never turn a FAILED file into a PASSED one.
"""

import shutil

import pytest

from dq_framework.config import ConfigRegistry
from dq_framework.engines import create_engine
from dq_framework.settings import Settings
from dq_framework.validators import run_quality_rules, validate_schema

from .conftest import CONFIG_DIR

HAS_JAVA = shutil.which("java") is not None
ENGINES = [
    "duckdb",
    "pandas",
    pytest.param("spark", marks=[pytest.mark.spark,
                                 pytest.mark.skipif(not HAS_JAVA, reason="Spark needs Java 17+")]),
]

# check name -> expected failed_count, for the deliberately broken sample files
EXPECTED_BAD_CUSTOMERS = {
    "schema_not_null_first_name": 1,
    "schema_type_age": 1,
    "schema_type_signup_date": 1,
    "schema_type_is_active": 1,
    "customer_id_unique": 3,
    "email_format": 40,
    "country_iso_allowed": 5,
    "age_realistic": 3,
    "signup_not_in_future": 2,     # SQL engines only
}
EXPECTED_BAD_ORDERS = {
    "schema_unexpected_columns": 1,
    "status_valid": 3,
    "quantity_positive": 1,
    "total_matches_line_items": 11,  # SQL engines only
    "currency_usd_only": 5,
}
SQL_ONLY = {"signup_not_in_future", "total_matches_line_items"}


@pytest.fixture(scope="module")
def registry():
    return ConfigRegistry.load(str(CONFIG_DIR))


def _run(engine_name, path, source, tmp_path):
    engine = create_engine(engine_name, Settings(work_dir=str(tmp_path)))
    try:
        engine.load(str(path), source.file)
        rows = engine.row_count()
        checks = validate_schema(engine, source.schema, rows) + run_quality_rules(engine, source.rules, rows)
        return rows, {c.name: c for c in checks}
    finally:
        engine.close()


@pytest.mark.parametrize("engine_name", ENGINES)
@pytest.mark.parametrize("fixture_key, source_name", [
    ("customers_ok", "customers"), ("orders_ok", "orders"), ("transactions", "transactions")])
def test_clean_files_pass_everywhere(engine_name, fixture_key, source_name, registry, sample_data, tmp_path):
    rows, checks = _run(engine_name, sample_data[fixture_key], registry.sources[source_name], tmp_path)
    assert rows > 0
    bad = {n: (c.status.value, c.message) for n, c in checks.items() if c.status.value not in ("passed", "skipped")}
    assert bad == {}


@pytest.mark.parametrize("engine_name", ENGINES)
@pytest.mark.parametrize("fixture_key, source_name, expected", [
    ("customers_bad", "customers", EXPECTED_BAD_CUSTOMERS),
    ("orders_bad", "orders", EXPECTED_BAD_ORDERS)])
def test_bad_files_fail_identically(engine_name, fixture_key, source_name, expected,
                                    registry, sample_data, tmp_path):
    _, checks = _run(engine_name, sample_data[fixture_key], registry.sources[source_name], tmp_path)
    for name, count in expected.items():
        chk = checks[name]
        if engine_name == "pandas" and name in SQL_ONLY:
            assert chk.status.value == "skipped"
            continue
        assert chk.failed_count == count, f"{engine_name}:{name} -> {chk.message}"
        assert chk.status.value in ("failed", "warning"), f"{engine_name}:{name} -> {chk.status}"
    unexpected = [n for n, c in checks.items()
                  if n not in expected and c.status.value not in ("passed", "skipped")]
    assert unexpected == []


def test_bad_regex_in_yaml_is_reported_not_crashing(registry, sample_data, tmp_path):
    from dq_framework.config import RuleSpec

    engine = create_engine("duckdb", Settings(work_dir=str(tmp_path)))
    engine.load(str(sample_data["customers_ok"]), registry.sources["customers"].file)
    [res] = run_quality_rules(engine, [RuleSpec(name="broken", type="regex",
                                                params={"column": "email", "pattern": "([unclosed"})], 1000)
    assert res.status.value == "error"
    engine.close()
