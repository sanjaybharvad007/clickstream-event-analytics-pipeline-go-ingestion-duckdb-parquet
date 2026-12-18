"""The whole batch pipeline, and the whole system with the real Go collector."""
import json
import shutil
import signal
import socket
import subprocess
import time
import urllib.request

import pytest

from eventpipe import compact, dashboard, pipeline, transform, verify
from eventpipe.__main__ import main
from tests.conftest import DAY, HOUR, ROOT, T0, event, write_segment


def statuses(report):
    return {name: t["status"] for name, t in report["tasks"].items()}


def sample(n_days=4):
    events = []
    for d in range(n_days):
        for u in range(6):
            base = T0 + d * DAY + u * HOUR
            events += [event(f"{d}-{u}-a", user=f"u{u}", ts=base), event(f"{d}-{u}-b", user=f"u{u}", ts=base + 1000, type="product_view")]
            if u % 2 == 0:
                events += [event(f"{d}-{u}-c", user=f"u{u}", ts=base + 2000, type="add_to_cart"), event(f"{d}-{u}-d", user=f"u{u}", ts=base + 3000, type="purchase", amount=9.5)]
    return events


def test_full_run_then_nothing_to_do(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", sample())
    first = pipeline.run(raw, wh)
    assert first["ok"] and set(statuses(first).values()) == {"success"}
    assert list(statuses(first)) == ["compact", "quality", "sessions", "daily", "funnel", "retention", "products", "dashboard"]
    assert set(statuses(pipeline.run(raw, wh)).values()) == {"skipped"}
    assert (wh / "dashboard.html").exists() and (wh / "last_run.json").exists() and (wh / "quality.json").exists()


def test_new_segment_triggers_a_rebuild(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", sample(2))
    pipeline.run(raw, wh)
    before = int(transform.read(wh, "daily")["events"].sum())
    write_segment(raw, "seg-2", [event("late", user="u9", ts=T0 + 5 * HOUR)])
    report = pipeline.run(raw, wh)
    assert set(statuses(report).values()) == {"success"} and int(transform.read(wh, "daily")["events"].sum()) == before + 1


def test_quality_failure_stops_the_pipeline_before_any_table_is_built(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", sample(2) + [event("bad", type="refund")])
    report = pipeline.run(raw, wh)
    s = statuses(report)
    assert not report["ok"] and s["compact"] == "success" and s["quality"] == "failed" and "known_event_types" in report["tasks"]["quality"]["error"]
    assert all(s[name] == "upstream_failed" for name in ("sessions", "daily", "funnel", "retention", "products", "dashboard"))
    assert not (wh / "gold").exists()


def test_dashboard_data_matches_the_tables(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", sample())
    pipeline.run(raw, wh)
    d = dashboard.data(wh)
    assert d["users"] == 6 and len(d["daily"]) == 4 and [f["sessions"] for f in d["funnel"]] == [24, 24, 12, 12]
    assert sum(day["revenue_cents"] for day in d["daily"]) == 12 * 950 and all(c["status"] in ("pass", "warn") for c in d["quality"])
    html = (wh / "dashboard.html").read_text()
    assert "__DATA__" not in html and '"active_users"' in html


def test_dashboard_script_runs_under_node(dirs, tmp_path):
    if shutil.which("node") is None:
        pytest.skip("node is not installed")
    raw, wh = dirs
    write_segment(raw, "seg-1", sample())
    pipeline.run(raw, wh)
    script = (wh / "dashboard.html").read_text().split("<script>")[1].split("</script>")[0]
    harness = "const els = {}; global.document = { getElementById: id => els[id] ||= { innerHTML: '', textContent: '' } };\n" + script + \
              "\nfor (const id of ['tiles','dau','rev','funnel','quality','retention']) if (!els[id].innerHTML) throw new Error('empty ' + id);\nconsole.log('ok');"
    (tmp_path / "run.js").write_text(harness)
    assert subprocess.run(["node", str(tmp_path / "run.js")], capture_output=True, text=True).stdout.strip() == "ok"


def test_cli_run_verify_quality(dirs, capsys):
    raw, wh = dirs
    write_segment(raw, "seg-1", sample(1))
    assert main(["run", "--raw", str(raw), "--warehouse", str(wh)]) == 0
    assert main(["quality", "--warehouse", str(wh)]) == 0
    assert "compact" in capsys.readouterr().out


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
