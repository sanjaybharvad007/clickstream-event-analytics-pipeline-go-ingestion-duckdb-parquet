"""The batch pipeline as a graph of tasks.

    compact ──► quality ──► sessions ──┬─► daily ─────┐
                                       ├─► funnel ────┤
                                       ├─► retention ─┼─► dashboard
                                       └─► products ──┘
"""
import json
import pathlib

from . import compact as compact_mod
from . import dashboard, quality, transform
from .dag import Dag


class QualityError(RuntimeError):
    pass


def build(raw_dir, warehouse, dedup: bool = True) -> Dag:
    warehouse = pathlib.Path(warehouse)
    version = lambda: compact_mod.load_manifest(warehouse)["version"]
    dag = Dag(warehouse / "_dag_state.json")
