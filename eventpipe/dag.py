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

    def run(self, force: bool = False) -> dict:
        state, report, ran, broken = self._load(), {}, set(), set()
        began = time.perf_counter()
        for name in self.order():
            t = self.tasks[name]
            if any(d in broken for d in t["deps"]):
                broken.add(name)
                report[name] = {"status": "upstream_failed", "seconds": 0.0, "attempts": 0}
                continue
            digest = self._digest(t["fingerprint"]()) if t["fingerprint"] else None
            unchanged = digest is not None and state.get(name) == digest and not any(d in ran for d in t["deps"])
            if unchanged and not force:
                report[name] = {"status": "skipped", "seconds": 0.0, "attempts": 0}
                continue
            t0, attempts, error = time.perf_counter(), 0, None
            while attempts <= t["retries"]:
                attempts += 1
                try:
                    result = t["fn"]()
                    error = None
                    break
                except Exception as exc:                      # a task may fail in any way; the runner must survive it
                    error = f"{type(exc).__name__}: {exc}"
                    if attempts <= t["retries"]:
                        self.sleep(t["backoff"] * 2 ** (attempts - 1))
            entry = {"seconds": time.perf_counter() - t0, "attempts": attempts}
            if error is None:
                ran.add(name)
                entry.update(status="success", result=result)
                # the fingerprint may be changed by the task itself (compaction absorbs segments), so take it again
                state[name] = self._digest(t["fingerprint"]()) if t["fingerprint"] else None
                self._save(state)
            else:
                broken.add(name)
                entry.update(status="failed", error=error)
            report[name] = entry
        return {"tasks": report, "ok": not broken, "seconds": time.perf_counter() - began}
