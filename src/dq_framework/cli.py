"""Local runner: feed any sample event (EventBridge, SNS, S3, direct) to the real handler.

    python -m dq_framework.cli --event events/eventbridge_customers_valid.json
    python -m dq_framework.cli --file local_s3/dq-landing-bucket/landing/orders/orders_bad.csv
    python -m dq_framework.cli --event events/sns_orders_bad.json --threshold-mb 1

Defaults to local mode: buckets map to folders under ./local_s3 and SNS messages
are written to ./local_s3/_sns_outbox instead of being sent.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ICON = {"passed": "PASS", "failed": "FAIL", "warning": "WARN", "skipped": "SKIP", "error": "ERR "}
COLOR = {"passed": "32", "failed": "31", "warning": "33", "skipped": "90", "error": "35",
         "PASSED": "32", "PASSED_WITH_WARNINGS": "33", "FAILED": "31", "ERROR": "35"}


def _c(text: str, key: str) -> str:
    if not sys.stdout.isatty() or os.getenv("NO_COLOR"):
        return text
    return f"\033[{COLOR.get(key, '0')}m{text}\033[0m"


def _size(n) -> str:
    return "size n/a" if n is None else f"{n:,} bytes"


def print_report(report: dict) -> None:
    eng = report["engine"]
    print()
    print("=" * 78)
    print(f" File    : {report['file']['uri']}  ({_size(report['file']['size_bytes'])})")
    print(f" Source  : {report['source']}    Trigger: {report['trigger']}")
    print(f" Engine  : chain={eng['chain']}  used={eng['used']}")
    for a in eng["attempts"]:
        state = "ok" if a["succeeded"] else f"FAILED -> {a['error']}"
        print(f"           - {a['engine']:<7} {a['duration_ms']:>6} ms  {state}")
    print(f" Rows    : {report['row_count']}")
    print(f" STATUS  : {_c(report['status'], report['status'])}")
    if report.get("error"):
        print(f" Error   : {report['error']}")
    print("-" * 78)
    for chk in report["checks"]:
        st = chk["status"]
        detail = chk["message"]
        if chk["total_count"] and st in ("failed", "warning"):
            detail += f"  ({chk['failure_pct']}%, allowed {chk['threshold']})"
        print(f" [{_c(ICON[st], st)}] {chk['category']:<7} {chk['name']:<32} {detail}")
    print("-" * 78)
    print(f" Routed to : {report['routed_to']}")
    print(f" Report    : {report['report_uri']}")
    print("=" * 78)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Run the DQ Lambda handler locally")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--event", help="path to a sample event JSON (EventBridge / SNS / S3 / direct)")
    src.add_argument("--file", help="validate a local file directly")
    ap.add_argument("--source", help="source name to use with --file (otherwise matched by pattern)")
    ap.add_argument("--threshold-mb", type=float, help="override DQ_SIZE_THRESHOLD_MB")
    ap.add_argument("--small-engines", help="override chain for small files, e.g. 'duckdb,pandas'")
    ap.add_argument("--large-engines", help="override chain for large files, e.g. 'spark,pandas'")
    ap.add_argument("--aws", action="store_true", help="use real S3/SNS instead of local folders")
    ap.add_argument("--json", action="store_true", help="print raw JSON reports instead of the summary")
    args = ap.parse_args(argv)

    os.environ.setdefault("DQ_STORAGE_MODE", "s3" if args.aws else "local")
    os.environ.setdefault("DQ_WORK_DIR", str(Path(".dq_work").resolve()))
    os.environ.setdefault("DQ_LOG_LEVEL", "WARNING")
    if args.threshold_mb is not None:
        os.environ["DQ_SIZE_THRESHOLD_MB"] = str(args.threshold_mb)
    if args.small_engines:
        os.environ["DQ_SMALL_FILE_ENGINES"] = args.small_engines
    if args.large_engines:
        os.environ["DQ_LARGE_FILE_ENGINES"] = args.large_engines

    from .handler import lambda_handler, reset_pipeline  # import after env is set
    from .settings import Settings
    from .storage import LocalStorage

    reset_pipeline()
    if args.event:
        event = json.loads(Path(args.event).read_text(encoding="utf-8"))
    else:
        event = {"file_path": args.file, **({"source_name": args.source} if args.source else {})}

    result = lambda_handler(event, None)

    settings = Settings.from_env()
    exit_code = 0
    for r in result["results"]:
        if settings.storage_mode == "local" and r["report_uri"]:
            bucket, _, key = r["report_uri"][len("s3://"):].partition("/")
            report = json.loads((LocalStorage(settings.local_root)._path(bucket, key)).read_text())
            print(json.dumps(report, indent=2) if args.json else "", end="")
            if not args.json:
                print_report(report)
        else:
            print(json.dumps(r, indent=2))
        if r["status"] in ("FAILED", "ERROR"):
            exit_code = 1
    if settings.storage_mode == "local":
        print(f"\nSNS messages (local outbox): {settings.local_root}/_sns_outbox/")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
