"""Event-driven, YAML-configurable data quality framework.

Flow:  EventBridge / SNS / S3 event  ->  Lambda handler  ->  resolve source YAML
       ->  pick engine by file size (DuckDB <= threshold < PySpark, pandas as last resort)
       ->  schema validation + data quality rules  ->  report + route file + notify (SNS)
"""

__version__ = "1.0.0"
