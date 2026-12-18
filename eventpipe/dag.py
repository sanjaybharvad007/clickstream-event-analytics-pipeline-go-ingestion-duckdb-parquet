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
