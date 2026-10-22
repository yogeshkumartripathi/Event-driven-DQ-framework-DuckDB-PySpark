"""Engine factory. Imports are lazy so a missing library only disables that engine."""

from __future__ import annotations

import os
from typing import Callable

from ..settings import Settings
from .base import Engine, EngineUnavailable, UnsupportedRule


def _duckdb(settings: Settings) -> Engine:
    from .duckdb_engine import DuckDBEngine

    return DuckDBEngine(memory_limit=settings.duckdb_memory_limit,
                        temp_dir=f"{settings.work_dir}/duckdb_spill")


def _spark(settings: Settings) -> Engine:
    from .spark_engine import SparkEngine

    return SparkEngine(master=settings.spark_master, driver_memory=settings.spark_driver_memory)


def _pandas(settings: Settings) -> Engine:
    from .pandas_engine import PandasEngine

    return PandasEngine()


ENGINE_FACTORIES: dict[str, Callable[[Settings], Engine]] = {
    "duckdb": _duckdb,
    "spark": _spark,
    "pandas": _pandas,
}


def register_engine(name: str, factory: Callable[[Settings], Engine]) -> None:
    """Plug in a custom engine without touching the framework."""
    ENGINE_FACTORIES[name.lower()] = factory


def create_engine(name: str, settings: Settings) -> Engine:
    # Failure injection for demos/tests: DQ_SIMULATE_ENGINE_FAILURE=duckdb,spark
    simulated = {e.strip().lower() for e in os.getenv("DQ_SIMULATE_ENGINE_FAILURE", "").split(",") if e.strip()}
    if name.lower() in simulated:
        raise EngineUnavailable(f"simulated failure of '{name}' (DQ_SIMULATE_ENGINE_FAILURE)")
    try:
        factory = ENGINE_FACTORIES[name.lower()]
    except KeyError as exc:
        raise EngineUnavailable(f"Unknown engine '{name}'. Known: {sorted(ENGINE_FACTORIES)}") from exc
    return factory(settings)


__all__ = ["Engine", "EngineUnavailable", "UnsupportedRule", "create_engine", "register_engine"]
