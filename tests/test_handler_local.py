"""End-to-end through lambda_handler in local mode (buckets are folders)."""

import json

from dq_framework.handler import lambda_handler

from .conftest import key_of


def _eventbridge(bucket, key, size=None):
    obj = {"key": key, **({"size": size} if size is not None else {})}
    return {"source": "aws.s3", "detail-type": "Object Created",
            "detail": {"bucket": {"name": bucket}, "object": obj}}


def _load(root, uri):
    bucket, _, key = uri[len("s3://"):].partition("/")
    return json.loads((root / bucket / key).read_text())


def test_valid_file_is_routed_to_validated_and_notified(local_env, sample_data):
    b = sample_data["bucket"]
    out = lambda_handler(_eventbridge(b, key_of(sample_data["customers_ok"], b)))
    [r] = out["results"]
    assert r["status"] == "PASSED" and r["engine_used"] == "duckdb"
    assert "/validated/customers/" in r["routed_to"]
    report = _load(local_env, r["report_uri"])
    assert report["row_count"] == 1000 and report["summary"]["failed"] == 0
    outbox = list((local_env / "_sns_outbox").glob("*.json"))
    assert len(outbox) == 1 and json.loads(outbox[0].read_text())["status"] == "PASSED"


def test_bad_file_is_quarantined(local_env, sample_data):
    b = sample_data["bucket"]
    sns = {"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps(
        {"bucket": b, "key": key_of(sample_data["orders_bad"], b), "source_name": "orders"})}}]}
    [r] = lambda_handler(sns)["results"]
    assert r["status"] == "FAILED" and "/quarantine/orders/" in r["routed_to"]
    _, _, key = r["routed_to"][len("s3://"):].partition("/")
    assert (local_env / b / key).exists()


def test_warnings_only_still_pass(local_env, sample_data, tmp_path):
    # Only the warn-level currency rule fails -> PASSED_WITH_WARNINGS, file goes to validated
    b = sample_data["bucket"]
    src = local_env / b / key_of(sample_data["orders_ok"], b)
    lines = src.read_text().splitlines()
    lines[1] = lines[1].rsplit(",", 1)[0] + ",EUR"
    target = src.with_name("orders_warn.csv")
    target.write_text("\n".join(lines) + "\n")
    [r] = lambda_handler(_eventbridge(b, key_of(target, b)))["results"]
    assert r["status"] == "PASSED_WITH_WARNINGS" and "/validated/" in r["routed_to"]


def test_size_threshold_routes_to_large_chain(local_env, sample_data, monkeypatch):
    # Pretend the threshold is tiny and Spark is down -> large chain, falls back to pandas
    from dq_framework.handler import reset_pipeline

    monkeypatch.setenv("DQ_SIZE_THRESHOLD_MB", "0.01")
    monkeypatch.setenv("DQ_SIMULATE_ENGINE_FAILURE", "spark")
    reset_pipeline()
    b = sample_data["bucket"]
    [r] = lambda_handler(_eventbridge(b, key_of(sample_data["orders_ok"], b)))["results"]
    report = _load(local_env, r["report_uri"])
    assert report["engine"]["chain"] == ["spark", "pandas"]
    assert report["engine"]["used"] == "pandas" and r["status"] == "PASSED"


def test_unknown_source_is_error_and_file_left_in_place(local_env, sample_data):
    [r] = lambda_handler(_eventbridge(sample_data["bucket"], "landing/unknown/x.csv", 10))["results"]
    assert r["status"] == "ERROR" and r["routed_to"] is None
    assert "No source config matches" in _load(local_env, r["report_uri"])["error"]
