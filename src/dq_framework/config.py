"""Per-source YAML data contracts and the registry that matches files to them."""

from __future__ import annotations

import fnmatch
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from .models import FileRef, Severity

SUPPORTED_FORMATS = {"csv", "parquet", "json"}
SUPPORTED_TYPES = {"string", "integer", "double", "float", "decimal", "number",
                   "boolean", "date", "timestamp"}


class ConfigError(ValueError):
    pass


@dataclass
class ColumnSpec:
    name: str
    type: str = "string"
    nullable: bool = True


@dataclass
class FileSpec:
    format: str = "csv"
    delimiter: str = ","
    header: bool = True


@dataclass
class SchemaSpec:
    columns: list[ColumnSpec] = field(default_factory=list)
    allow_extra_columns: bool = True
    extra_columns_severity: Severity = Severity.WARN


@dataclass
class RuleSpec:
    name: str
    type: str
    severity: Severity = Severity.ERROR
    params: dict[str, Any] = field(default_factory=dict)

    def get(self, key: str, default: Any = None) -> Any:
        return self.params.get(key, default)


@dataclass
class SourceConfig:
    name: str
    patterns: list[str]
    file: FileSpec
    schema: SchemaSpec
    rules: list[RuleSpec]
    description: str = ""
    owner: str | None = None
    engine: str | None = None            # force one engine for this source (optional)
    outputs: dict[str, str] = field(default_factory=dict)
    path: str = ""

    def matches(self, key: str) -> bool:
        return any(fnmatch.fnmatch(key, p) for p in self.patterns)


def parse_source_config(raw: dict[str, Any], path: str = "<memory>") -> SourceConfig:
    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: top level must be a mapping")
    name = raw.get("source")
    if not name:
        raise ConfigError(f"{path}: 'source' (the source name) is required")

    match = raw.get("match") or {}
    patterns = match.get("patterns") or ([match["pattern"]] if match.get("pattern") else [])
    if not patterns:
        raise ConfigError(f"{path}: 'match.patterns' needs at least one glob, e.g. 'landing/{name}/*.csv'")

    f = raw.get("file") or {}
    file_spec = FileSpec(
        format=str(f.get("format", "csv")).lower(),
        delimiter=f.get("delimiter", ","),
        header=bool(f.get("header", True)),
    )
    if file_spec.format not in SUPPORTED_FORMATS:
        raise ConfigError(f"{path}: file.format must be one of {sorted(SUPPORTED_FORMATS)}")

    s = raw.get("schema") or {}
    columns = []
    for c in s.get("columns") or []:
        col = ColumnSpec(name=c["name"], type=str(c.get("type", "string")).lower(),
                         nullable=bool(c.get("nullable", True)))
        if col.type not in SUPPORTED_TYPES:
            raise ConfigError(f"{path}: column '{col.name}' has unsupported type '{col.type}'")
        columns.append(col)
    schema = SchemaSpec(
        columns=columns,
        allow_extra_columns=bool(s.get("allow_extra_columns", True)),
        extra_columns_severity=Severity(s.get("extra_columns_severity", "warn")),
    )

    rules = []
    seen = set()
    for i, r in enumerate(raw.get("quality_rules") or []):
        if "type" not in r:
            raise ConfigError(f"{path}: quality_rules[{i}] is missing 'type'")
        params = {k: v for k, v in r.items() if k not in {"name", "type", "severity"}}
        rule_name = r.get("name") or f"{r['type']}_{params.get('column', i)}"
        if rule_name in seen:
            raise ConfigError(f"{path}: duplicate rule name '{rule_name}'")
        seen.add(rule_name)
        rules.append(RuleSpec(name=rule_name, type=str(r["type"]).lower(),
                              severity=Severity(r.get("severity", "error")), params=params))

    return SourceConfig(
        name=name, patterns=list(patterns), file=file_spec, schema=schema, rules=rules,
        description=raw.get("description", ""), owner=raw.get("owner"),
        engine=(raw.get("engine") or None), outputs=raw.get("outputs") or {}, path=path,
    )


class ConfigRegistry:
    """Loads every *.yaml / *.yml in a folder (local or S3) and resolves files to sources."""

    def __init__(self, sources: list[SourceConfig]):
        self.sources = {s.name: s for s in sources}

    @classmethod
    def load(cls, location: str, s3_client: Any = None) -> "ConfigRegistry":
        if location.startswith("s3://"):
            return cls(_load_from_s3(location, s3_client))
        folder = Path(location)
        if not folder.is_dir():
            raise ConfigError(f"Config folder not found: {folder.resolve()}")
        sources = []
        for p in sorted(list(folder.glob("*.yaml")) + list(folder.glob("*.yml"))):
            with open(p, encoding="utf-8") as fh:
                sources.append(parse_source_config(yaml.safe_load(fh), str(p)))
        if not sources:
            raise ConfigError(f"No source YAML files found in {folder.resolve()}")
        return cls(sources)

    def resolve(self, ref: FileRef) -> SourceConfig:
        if ref.source_hint:
            if ref.source_hint not in self.sources:
                raise ConfigError(f"Event named source '{ref.source_hint}' but no YAML defines it "
                                  f"(known: {sorted(self.sources)})")
            return self.sources[ref.source_hint]
        key = ref.key if ref.bucket else os.path.normpath(ref.key).replace(os.sep, "/")
        hits = [s for s in self.sources.values() if s.matches(key)]
        if not hits:
            raise ConfigError(f"No source config matches '{ref.uri}'. "
                              f"Add a YAML with a matching 'match.patterns' glob.")
        if len(hits) > 1:
            raise ConfigError(f"'{ref.uri}' matches several sources: {[h.name for h in hits]}")
        return hits[0]


def _load_from_s3(location: str, s3_client: Any) -> list[SourceConfig]:
    import boto3

    s3 = s3_client or boto3.client("s3")
    bucket, _, prefix = location[len("s3://"):].partition("/")
    sources = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith((".yaml", ".yml")):
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
                sources.append(parse_source_config(yaml.safe_load(body), f"s3://{bucket}/{obj['Key']}"))
    if not sources:
        raise ConfigError(f"No source YAML files found under {location}")
    return sources
