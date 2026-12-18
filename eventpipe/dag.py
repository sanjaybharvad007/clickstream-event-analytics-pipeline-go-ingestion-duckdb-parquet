"""A small task runner: dependencies, retries, and skipping work whose inputs have not changed.

    dag = Dag(state_path)
    dag.task("compact", fn, fingerprint=lambda: list_of_segments)
    dag.task("sessions", fn, deps=["compact"], fingerprint=lambda: version)
    report = dag.run()

A task runs when its fingerprint differs from the one stored after its last
success, or when any task it depends on ran in this run. If a task fails
after its retries, everything downstream of it is marked "upstream_failed"
and not run; unrelated branches still run.
"""
import hashlib
import json
import os
import pathlib
import time


class CycleError(ValueError):
    pass


class Dag:
    def __init__(self, state_path=None, sleep=time.sleep):
        self.tasks, self.state_path, self.sleep = {}, pathlib.Path(state_path) if state_path else None, sleep

    def task(self, name, fn, deps=(), fingerprint=None, retries: int = 0, backoff: float = 0.5):
        if name in self.tasks:
            raise ValueError(f"task {name!r} is defined twice")
        self.tasks[name] = {"fn": fn, "deps": list(deps), "fingerprint": fingerprint, "retries": retries, "backoff": backoff}
        return self

    def order(self) -> list:
        """Dependencies first. Ties are broken by definition order, so runs are repeatable."""
        for name, t in self.tasks.items():
            for d in t["deps"]:
                if d not in self.tasks:
                    raise ValueError(f"task {name!r} depends on unknown task {d!r}")
        done, out = set(), []
        while len(out) < len(self.tasks):
            ready = [n for n, t in self.tasks.items() if n not in done and all(d in done for d in t["deps"])]
            if not ready:
                raise CycleError("dependency cycle among: " + ", ".join(sorted(set(self.tasks) - done)))
            out.append(ready[0])
            done.add(ready[0])
        return out

    def _load(self) -> dict:
        return json.loads(self.state_path.read_text()) if self.state_path and self.state_path.exists() else {}

    def _save(self, state: dict):
        if self.state_path:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=1))
            os.replace(tmp, self.state_path)

    @staticmethod
    def _digest(value) -> str:
        return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()
