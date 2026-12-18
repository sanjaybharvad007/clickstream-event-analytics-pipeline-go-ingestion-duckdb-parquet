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

    def check():
        checks = quality.run_checks(warehouse)
        (warehouse / "quality.json").write_text(json.dumps(checks, indent=1))
        bad = quality.failed(checks)
        if bad:
            raise QualityError("; ".join(f"{c['check']}={c['value']}" for c in bad))
        return {"checks": len(checks), "warnings": sum(c["status"] == "warn" for c in checks)}

    # compaction has work to do when there is a sealed segment the manifest does not list
    pending = lambda: sorted({compact_mod._segment_key(s) for s in compact_mod.sealed_segments(raw_dir)} - set(compact_mod.load_manifest(warehouse)["segments"]))
    dag.task("compact", lambda: compact_mod.compact(raw_dir, warehouse, dedup), fingerprint=pending, retries=2)
    dag.task("quality", check, deps=["compact"], fingerprint=version)
    dag.task("sessions", lambda: transform.build_sessions(warehouse), deps=["quality"], fingerprint=version, retries=1)
    for name, _ in transform.TABLES:
        dag.task(name, lambda name=name: transform.build_table(warehouse, name), deps=["sessions"], fingerprint=version, retries=1)
    dag.task("dashboard", lambda: str(dashboard.render(warehouse)), deps=[name for name, _ in transform.TABLES], fingerprint=version)
    return dag


def run(raw_dir, warehouse, force: bool = False, dedup: bool = True) -> dict:
    report = build(raw_dir, warehouse, dedup).run(force=force)
    (pathlib.Path(warehouse) / "last_run.json").write_text(json.dumps(report, indent=1, default=str))
    return report
