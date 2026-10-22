#!/usr/bin/env python3
"""Generate sample landing files + matching EventBridge / SNS / SQS events.

    python scripts/generate_test_data.py                 # small files + a 5 MB "large" orders file
    python scripts/generate_test_data.py --large-mb 120  # a real >100 MB file for the Spark path

Files go to   local_s3/dq-landing-bucket/landing/<source>/...
Events go to  events/*.json   (sizes in the events are the real file sizes)
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BUCKET = "dq-landing-bucket"
ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "local_s3" / BUCKET / "landing"
EVENTS = ROOT / "events"
ACCOUNT, REGION = "123456789012", "us-east-1"

FIRST = ["Asha", "Ben", "Chen", "Dia", "Eli", "Fatima", "Gabe", "Hana", "Ivan", "Jia", "Kofi", "Lena"]
LAST = ["Patel", "Smith", "Garcia", "Kim", "Okafor", "Rossi", "Nguyen", "Muller", "Tripathi", "Silva"]
COUNTRIES = ["US", "CA", "GB", "IN", "DE", "FR", "AU"]
STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
CUSTOMER_COLS = ["customer_id", "first_name", "last_name", "email", "country", "age",
                 "signup_date", "is_active", "lifetime_value"]
ORDER_COLS = ["order_id", "customer_id", "order_ts", "status", "quantity", "unit_price",
              "total_amount", "currency"]


def customer_row(rng: random.Random, i: int) -> dict:
    fn, ln = rng.choice(FIRST), rng.choice(LAST)
    return {
        "customer_id": i,
        "first_name": fn,
        "last_name": ln,
        "email": f"{fn}.{ln}{i}@example.com".lower(),
        "country": rng.choice(COUNTRIES),
        "age": rng.randint(18, 90),
        "signup_date": (date(2020, 1, 1) + timedelta(days=rng.randint(0, 2000))).isoformat(),
        "is_active": rng.choice(["true", "false"]),
        "lifetime_value": round(rng.uniform(0, 25000), 2),
    }


def order_row(rng: random.Random, i: int) -> dict:
    q = rng.randint(1, 20)
    p = round(rng.uniform(1, 500), 2)
    ts = datetime(2026, 10, 20) + timedelta(seconds=rng.randint(0, 86399))
    return {
        "order_id": i,
        "customer_id": rng.randint(1, 1000),
        "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "status": rng.choice(STATUSES),
        "quantity": q,
        "unit_price": f"{p:.2f}",
        "total_amount": f"{q * p:.2f}",
        "currency": "USD",
    }


def write_csv(path: Path, cols: list[str], rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    return path


def make_customers(rng: random.Random) -> tuple[Path, Path]:
    good = [customer_row(rng, i) for i in range(1, 1001)]
    ok = write_csv(LANDING / "customers" / "customers_20261021.csv", CUSTOMER_COLS, good)

    bad = [customer_row(rng, i) for i in range(1, 1001)]
    for r in bad[10:13]:                      # 3 duplicate ids            -> unique FAILS
        r["customer_id"] = 1
    for r in bad[100:140]:                    # 40 bad emails = 4% > 2%    -> email_format WARNS
        r["email"] = r["email"].replace("@", "_at_")
    for r in bad[200:205]:                    # 5 unknown country codes    -> accepted_values FAILS
        r["country"] = "XX"
    bad[300]["age"], bad[301]["age"] = 12, 150  # out of range             -> range FAILS
    bad[302]["age"] = "abc"                   # not an integer             -> schema type FAILS
    bad[400]["signup_date"] = "2026-13-45"    # not a date                 -> schema type FAILS
    bad[401]["signup_date"] = "2031-01-01"    # in the future              -> sql_expression FAILS
    bad[500]["is_active"] = "maybe"           # not a boolean              -> schema type FAILS
    bad[600]["first_name"] = ""               # null in non-nullable col   -> schema not_null FAILS
    err = write_csv(LANDING / "customers" / "customers_bad_20261021.csv", CUSTOMER_COLS, bad)
    return ok, err


def make_orders(rng: random.Random) -> tuple[Path, Path]:
    good = [order_row(rng, i) for i in range(1, 5001)]
    ok = write_csv(LANDING / "orders" / "orders_20261021_1200.csv", ORDER_COLS, good)

    bad = [order_row(rng, i) for i in range(1, 5001)]
    for r in bad:
        r["promo_code"] = ""                  # unexpected column          -> schema drift FAILS
    for r in bad[0:10]:                       # totals don't add up        -> sql_expression FAILS
        r["total_amount"] = f"{float(r['total_amount']) + 5:.2f}"
    for r in bad[20:23]:
        r["status"] = "LOST"                  # invalid status             -> accepted_values FAILS
    bad[30]["quantity"] = -2                  #                            -> range FAILS
    for r in bad[40:45]:
        r["currency"] = "EUR"                 # warn-only rule             -> WARNS
    err = write_csv(LANDING / "orders" / "orders_bad_20261021_1300.csv", ORDER_COLS + ["promo_code"], bad)
    return ok, err


def make_large_orders(rng: random.Random, target_mb: float) -> Path:
    path = LANDING / "orders" / f"orders_large_{int(target_mb)}mb.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    target = int(target_mb * 1024 * 1024)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=ORDER_COLS)
        w.writeheader()
        i = 0
        while True:
            batch = [order_row(rng, i + k) for k in range(1, 20001)]
            w.writerows(batch)
            i += len(batch)
            if fh.tell() >= target:
                break
    return path


def make_transactions(rng: random.Random) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    n = 2000
    table = pa.table({
        "txn_id": [str(uuid.UUID(int=rng.getrandbits(128))) for _ in range(n)],
        "account_id": [f"ACC{rng.randint(0, 999999):06d}" for _ in range(n)],
        "amount": [round(rng.uniform(-2000, 5000), 2) for _ in range(n)],
        "txn_date": [date(2026, 10, 1) + timedelta(days=rng.randint(0, 20)) for _ in range(n)],
        "channel": [rng.choice(["ONLINE", "BRANCH", "ATM", "MOBILE"]) for _ in range(n)],
    })
    path = LANDING / "transactions" / "transactions_20261021.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


# ---------------------------------------------------------------- events
def _key(path: Path) -> str:
    return path.relative_to(ROOT / "local_s3" / BUCKET).as_posix()


def _now() -> str:
    return datetime(2026, 10, 21, 12, 0, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


def eventbridge_s3(path: Path | None, key: str | None = None) -> dict:
    """Shape of the event S3 sends to EventBridge (bucket must have EventBridge notifications on)."""
    key = key or _key(path)
    obj = {"key": key, "etag": uuid.uuid4().hex, "sequencer": "0066A1B2C3D4E5F6"}
    if path is not None:
        obj["size"] = path.stat().st_size
    return {
        "version": "0", "id": str(uuid.uuid4()), "detail-type": "Object Created",
        "source": "aws.s3", "account": ACCOUNT, "time": _now(), "region": REGION,
        "resources": [f"arn:aws:s3:::{BUCKET}"],
        "detail": {"version": "0", "bucket": {"name": BUCKET}, "object": obj,
                   "request-id": uuid.uuid4().hex[:16].upper(), "requester": ACCOUNT,
                   "reason": "PutObject"},
    }


def s3_notification(path: Path) -> dict:
    """Classic S3 bucket notification (what S3 -> SNS / SQS delivers)."""
    return {"Records": [{
        "eventVersion": "2.1", "eventSource": "aws:s3", "awsRegion": REGION,
        "eventTime": _now(), "eventName": "ObjectCreated:Put",
        "s3": {"s3SchemaVersion": "1.0", "bucket": {"name": BUCKET, "arn": f"arn:aws:s3:::{BUCKET}"},
               "object": {"key": _key(path), "size": path.stat().st_size, "eTag": uuid.uuid4().hex}},
    }]}


def sns_envelope(message: dict, subject: str) -> dict:
    topic = f"arn:aws:sns:{REGION}:{ACCOUNT}:dq-file-arrivals"
    return {"Records": [{
        "EventSource": "aws:sns", "EventVersion": "1.0",
        "EventSubscriptionArn": f"{topic}:{uuid.uuid4()}",
        "Sns": {"Type": "Notification", "MessageId": str(uuid.uuid4()), "TopicArn": topic,
                "Subject": subject, "Message": json.dumps(message), "Timestamp": _now(),
                "MessageAttributes": {}},
    }]}


def sqs_envelope(messages: list[dict]) -> dict:
    return {"Records": [{
        "messageId": str(uuid.uuid4()), "eventSource": "aws:sqs", "awsRegion": REGION,
        "eventSourceARN": f"arn:aws:sqs:{REGION}:{ACCOUNT}:dq-file-arrivals",
        "body": json.dumps(m),
    } for m in messages]}


def write_event(name: str, payload: dict) -> None:
    EVENTS.mkdir(exist_ok=True)
    (EVENTS / name).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--large-mb", type=float, default=5.0,
                    help="size of the large orders file (use 120 to cross the real 100 MB threshold)")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    rng = random.Random(args.seed)

    cust_ok, cust_bad = make_customers(rng)
    ord_ok, ord_bad = make_orders(rng)
    txn = make_transactions(rng)
    large = make_large_orders(rng, args.large_mb)

    write_event("eventbridge_customers_valid.json", eventbridge_s3(cust_ok))
    write_event("eventbridge_customers_bad.json", eventbridge_s3(cust_bad))
    write_event("eventbridge_orders_large.json", eventbridge_s3(large))
    write_event("eventbridge_unknown_source.json", eventbridge_s3(None, "landing/unknown/mystery.csv"))
    write_event("eventbridge_custom_transactions.json", {
        "version": "0", "id": str(uuid.uuid4()), "detail-type": "File Landed",
        "source": "com.example.ingestion", "account": ACCOUNT, "time": _now(), "region": REGION,
        "resources": [],
        "detail": {"bucket": BUCKET, "key": _key(txn), "source_name": "transactions",
                   "producer": "payments-batch"},
    })
    write_event("sns_orders_bad.json", sns_envelope(s3_notification(ord_bad), "Amazon S3 Notification"))
    write_event("sns_orders_valid.json", sns_envelope(
        {"bucket": BUCKET, "key": _key(ord_ok), "source_name": "orders"}, "File landed: orders"))
    write_event("sqs_batch_two_files.json", sqs_envelope(
        [s3_notification(cust_ok), s3_notification(ord_ok)]))
    write_event("direct_invoke_customers.json", {
        "bucket": BUCKET, "key": _key(cust_ok), "source_name": "customers"})

    for p in (cust_ok, cust_bad, ord_ok, ord_bad, txn, large):
        print(f"  {p.stat().st_size / 1024 / 1024:8.2f} MB  {p.relative_to(ROOT)}")
    print(f"  events written to {EVENTS.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
