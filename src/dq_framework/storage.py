"""Storage abstraction so the same pipeline runs against real S3 or a local folder.

LocalStorage maps  s3://<bucket>/<key>  ->  <local_root>/<bucket>/<key>
which lets you test the exact EventBridge/SNS payloads on a laptop.
"""

from __future__ import annotations

import os
import shutil
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from .models import FileRef

LOCAL_DEFAULT_BUCKET = "local"


class Storage(ABC):
    @abstractmethod
    def size(self, ref: FileRef) -> int: ...

    @abstractmethod
    def materialize(self, ref: FileRef, work_dir: str) -> str:
        """Return a local path the engines can read (downloads from S3 if needed)."""

    @abstractmethod
    def copy(self, ref: FileRef, dest_bucket: str, dest_key: str) -> str: ...

    @abstractmethod
    def put_text(self, bucket: str, key: str, text: str, content_type: str = "application/json") -> str: ...


class LocalStorage(Storage):
    def __init__(self, root: str):
        self.root = Path(root)

    def _path(self, bucket: str | None, key: str) -> Path:
        return Path(key) if bucket is None else self.root / bucket / key

    def size(self, ref: FileRef) -> int:
        return self._path(ref.bucket, ref.key).stat().st_size

    def materialize(self, ref: FileRef, work_dir: str) -> str:
        p = self._path(ref.bucket, ref.key)
        if not p.exists():
            raise FileNotFoundError(f"{ref.uri} -> {p} does not exist")
        return str(p)

    def copy(self, ref: FileRef, dest_bucket: str, dest_key: str) -> str:
        dest = self._path(dest_bucket, dest_key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(self._path(ref.bucket, ref.key), dest)
        return f"s3://{dest_bucket}/{dest_key}"

    def put_text(self, bucket: str, key: str, text: str, content_type: str = "application/json") -> str:
        dest = self._path(bucket, key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text, encoding="utf-8")
        return f"s3://{bucket}/{key}"


class S3Storage(Storage):
    def __init__(self, client: Any = None):
        import boto3

        self.s3 = client or boto3.client("s3")

    def size(self, ref: FileRef) -> int:
        return int(self.s3.head_object(Bucket=ref.bucket, Key=ref.key)["ContentLength"])

    def materialize(self, ref: FileRef, work_dir: str) -> str:
        # Download to Lambda ephemeral storage (/tmp, configurable up to 10 GB).
        # Engines then read a local file: no httpfs extension, no hadoop-aws jars needed.
        os.makedirs(work_dir, exist_ok=True)
        local = os.path.join(work_dir, ref.filename)
        self.s3.download_file(ref.bucket, ref.key, local)
        return local

    def copy(self, ref: FileRef, dest_bucket: str, dest_key: str) -> str:
        self.s3.copy_object(Bucket=dest_bucket, Key=dest_key,
                            CopySource={"Bucket": ref.bucket, "Key": ref.key})
        return f"s3://{dest_bucket}/{dest_key}"

    def put_text(self, bucket: str, key: str, text: str, content_type: str = "application/json") -> str:
        self.s3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"), ContentType=content_type)
        return f"s3://{bucket}/{key}"
