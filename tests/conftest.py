import importlib.util
import shutil
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT / "config" / "sources"


def _load_generator():
    spec = importlib.util.spec_from_file_location("gen", ROOT / "scripts" / "generate_test_data.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def sample_data(tmp_path_factory):
    """Generate the sample landing files into an isolated temp 'bucket' once per test session."""
    import random

    gen = _load_generator()
    base = tmp_path_factory.mktemp("local_s3")
    gen.ROOT = base.parent
    gen.LANDING = base / gen.BUCKET / "landing"
    rng = random.Random(42)
    cust_ok, cust_bad = gen.make_customers(rng)
    ord_ok, ord_bad = gen.make_orders(rng)
    txn = gen.make_transactions(rng)
    return {
        "root": base, "bucket": gen.BUCKET, "gen": gen,
        "customers_ok": cust_ok, "customers_bad": cust_bad,
        "orders_ok": ord_ok, "orders_bad": ord_bad, "transactions": txn,
    }


@pytest.fixture()
def local_env(sample_data, tmp_path, monkeypatch):
    """A private copy of the sample bucket + env vars for local-mode handler runs."""
    root = tmp_path / "local_s3"
    shutil.copytree(sample_data["root"], root)
    monkeypatch.setenv("DQ_STORAGE_MODE", "local")
    monkeypatch.setenv("DQ_LOCAL_ROOT", str(root))
    monkeypatch.setenv("DQ_CONFIG_LOCATION", str(CONFIG_DIR))
    monkeypatch.setenv("DQ_WORK_DIR", str(tmp_path / "work"))
    monkeypatch.delenv("DQ_SIMULATE_ENGINE_FAILURE", raising=False)
    monkeypatch.delenv("DQ_RESULT_TOPIC_ARN", raising=False)
    from dq_framework.handler import reset_pipeline

    reset_pipeline()
    yield root
    reset_pipeline()


def key_of(path: Path, bucket: str) -> str:
    parts = path.as_posix().split(f"/{bucket}/", 1)
    return parts[1]
