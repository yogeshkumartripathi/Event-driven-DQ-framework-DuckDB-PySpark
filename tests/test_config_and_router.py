import pytest

from dq_framework.config import ConfigError, ConfigRegistry, parse_source_config
from dq_framework.models import FileRef
from dq_framework.router import run_with_fallback, select_engine_chain
from dq_framework.settings import Settings

from .conftest import CONFIG_DIR


@pytest.fixture(scope="module")
def registry():
    return ConfigRegistry.load(str(CONFIG_DIR))


def test_all_shipped_yaml_files_parse(registry):
    assert set(registry.sources) == {"customers", "orders", "transactions"}


def test_resolve_by_key_pattern(registry):
    assert registry.resolve(FileRef(bucket="b", key="landing/orders/o_1.csv")).name == "orders"


def test_resolve_by_explicit_source_hint(registry):
    ref = FileRef(bucket="b", key="anything/at/all.csv", source_hint="customers")
    assert registry.resolve(ref).name == "customers"


def test_unmatched_key_is_a_config_error(registry):
    with pytest.raises(ConfigError, match="No source config matches"):
        registry.resolve(FileRef(bucket="b", key="landing/unknown/x.csv"))


@pytest.mark.parametrize("raw, msg", [
    ({"match": {"patterns": ["x"]}}, "'source'"),
    ({"source": "s"}, "match.patterns"),
    ({"source": "s", "match": {"patterns": ["x"]}, "file": {"format": "xlsx"}}, "file.format"),
    ({"source": "s", "match": {"patterns": ["x"]}, "schema": {"columns": [{"name": "a", "type": "uuid"}]}},
     "unsupported type"),
    ({"source": "s", "match": {"patterns": ["x"]}, "quality_rules": [{"column": "a"}]}, "missing 'type'"),
])
def test_invalid_yaml_fails_fast(raw, msg):
    with pytest.raises(ConfigError, match=msg):
        parse_source_config(raw)


def test_engine_chain_by_size(registry):
    s = Settings(size_threshold_mb=100)
    src = registry.sources["orders"]
    small, _ = select_engine_chain(100 * 1024 * 1024, s, src)          # exactly at threshold
    large, reason = select_engine_chain(100 * 1024 * 1024 + 1, s, src)
    assert small == ["duckdb", "pandas"]
    assert large == ["spark", "pandas"] and "large-file" in reason


def test_engine_forced_by_source_config(registry):
    src = registry.sources["orders"]
    src_forced = parse_source_config({"source": "x", "match": {"patterns": ["*"]}, "engine": "duckdb"})
    chain, reason = select_engine_chain(10**12, Settings(), src_forced)
    assert chain == ["duckdb", "pandas"] and "forced" in reason
    assert src.engine is None


def test_fallback_records_every_attempt(registry, sample_data, monkeypatch, tmp_path):
    monkeypatch.setenv("DQ_SIMULATE_ENGINE_FAILURE", "duckdb")
    out = run_with_fallback(str(sample_data["customers_ok"]), registry.sources["customers"],
                            ["duckdb", "pandas"], Settings(work_dir=str(tmp_path)))
    assert out.engine_used == "pandas"
    assert [a.engine for a in out.attempts] == ["duckdb", "pandas"]
    assert out.attempts[0].succeeded is False and "simulated" in out.attempts[0].error


def test_all_engines_failing_returns_no_engine(registry, sample_data, monkeypatch, tmp_path):
    monkeypatch.setenv("DQ_SIMULATE_ENGINE_FAILURE", "duckdb,pandas")
    out = run_with_fallback(str(sample_data["customers_ok"]), registry.sources["customers"],
                            ["duckdb", "pandas"], Settings(work_dir=str(tmp_path)))
    assert out.engine_used is None and len(out.attempts) == 2
