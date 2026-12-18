"""Render the gold tables as one self-contained HTML page (no server, no external scripts)."""
import json
import pathlib

from . import transform

PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Product analytics</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
  :root { --ink:#191919; --muted:#666; --line:#e6e6e6; --blue:#257de0; --aqua:#00b894; }
  body { font:14px/1.45 system-ui,sans-serif; color:var(--ink); margin:0; background:#fafafa; }
  header { padding:16px 24px; background:#fff; border-bottom:1px solid var(--line); }
  h1 { font-size:18px; margin:0; } header span { color:var(--muted); }
  main { padding:24px; display:grid; gap:16px; grid-template-columns:repeat(auto-fit,minmax(340px,1fr)); }
  section { background:#fff; border:1px solid var(--line); border-radius:8px; padding:16px; }
  h2 { font-size:13px; margin:0 0 12px; color:var(--muted); text-transform:uppercase; letter-spacing:.04em; }
  .tiles { display:grid; grid-template-columns:repeat(4,1fr); gap:12px; } .tile b { display:block; font-size:22px; } .tile span { color:var(--muted); font-size:12px; }
  svg { width:100%; height:180px; } text { font-size:10px; fill:var(--muted); }
  table { border-collapse:collapse; width:100%; } td,th { padding:3px 6px; font-size:12px; text-align:right; } th:first-child,td:first-child { text-align:left; }
  .bar { height:22px; background:var(--blue); border-radius:3px; } .row { display:grid; grid-template-columns:110px 1fr 120px; gap:8px; align-items:center; margin:6px 0; }
  .ok { color:var(--aqua); } .warn { color:#b07a00; } .fail { color:#d94f10; }
</style></head><body>
<header><h1>Product analytics</h1><span id="sub"></span></header>
<main>
  <section style="grid-column:1/-1"><h2>Totals</h2><div class="tiles" id="tiles"></div></section>
  <section><h2>Daily active users</h2><svg id="dau" viewBox="0 0 400 180" preserveAspectRatio="none"></svg></section>
  <section><h2>Revenue per day</h2><svg id="rev" viewBox="0 0 400 180" preserveAspectRatio="none"></svg></section>
  <section><h2>Funnel (sessions reaching each step)</h2><div id="funnel"></div></section>
  <section><h2>Data quality</h2><table id="quality"></table></section>
  <section style="grid-column:1/-1"><h2>Retention: share of each signup cohort active N days later</h2><table id="retention"></table></section>
</main>
<script>
const DATA = __DATA__;
const $ = id => document.getElementById(id);
const fmt = n => n.toLocaleString("en-US");
const tile = (v, l) => `<div class="tile"><b>${v}</b><span>${l}</span></div>`;
const sum = k => DATA.daily.reduce((a, d) => a + d[k], 0);
$("sub").textContent = `${DATA.daily[0].date} to ${DATA.daily[DATA.daily.length - 1].date} · events table version ${DATA.version}`;
$("tiles").innerHTML = tile(fmt(sum("events")), "events") + tile(fmt(DATA.users), "users") + tile(fmt(sum("sessions")), "sessions") + tile("$" + fmt(Math.round(sum("revenue_cents") / 100)), "revenue");

function chart(id, key, bars) {
  const values = DATA.daily.map(d => d[key]), top = Math.max(1, ...values), n = values.length, w = 380 / n;
  const y = v => 160 - 150 * v / top;
  let body = `<line x1="10" y1="160" x2="390" y2="160" stroke="#e6e6e6"/><text x="10" y="10">${fmt(key === "revenue_cents" ? Math.round(top / 100) : top)}</text>`;
  if (bars) body += values.map((v, i) => `<rect x="${10 + i * w + 1}" y="${y(v)}" width="${Math.max(1, w - 2)}" height="${160 - y(v)}" fill="#257de0"><title>${DATA.daily[i].date}: ${fmt(Math.round(v / 100))}</title></rect>`).join("");
  else body += `<polyline fill="none" stroke="#257de0" stroke-width="2" points="${values.map((v, i) => `${10 + (i + 0.5) * w},${y(v)}`).join(" ")}"/>` +
               values.map((v, i) => `<circle cx="${10 + (i + 0.5) * w}" cy="${y(v)}" r="3" fill="#257de0"><title>${DATA.daily[i].date}: ${fmt(v)}</title></circle>`).join("");
  body += `<text x="10" y="175">${DATA.daily[0].date}</text><text x="390" y="175" text-anchor="end">${DATA.daily[n - 1].date}</text>`;
  $(id).innerHTML = body;
}
chart("dau", "active_users", false);
chart("rev", "revenue_cents", true);

const first = DATA.funnel[0].sessions;
$("funnel").innerHTML = DATA.funnel.map(f => `<div class="row"><span>${f.name.replace(/_/g, " ")}</span><div><div class="bar" style="width:${100 * f.sessions / first}%"></div></div><span>${fmt(f.sessions)} (${(100 * f.sessions / first).toFixed(1)}%)</span></div>`).join("");
$("quality").innerHTML = DATA.quality.map(c => `<tr><td>${c.check.replace(/_/g, " ")}</td><td class="${c.status === "pass" ? "ok" : c.status}">${c.status}</td><td>${c.value}</td></tr>`).join("");

const offsets = [0, 1, 2, 3, 5, 7, 10, 14].filter(o => DATA.retention.some(r => r.day_offset === o));
const cohorts = [...new Set(DATA.retention.map(r => r.cohort_date))];
const cell = (c, o) => { const r = DATA.retention.find(r => r.cohort_date === c && r.day_offset === o); if (!r) return "<td></td>";
  const share = r.users / r.cohort_size; return `<td style="background:rgba(37,125,224,${0.08 + 0.8 * share});color:${share > 0.5 ? "#fff" : "#191919"}">${(100 * share).toFixed(0)}%</td>`; };
$("retention").innerHTML = `<tr><th>Cohort</th><th>Users</th>${offsets.map(o => `<th>day ${o}</th>`).join("")}</tr>` +
  cohorts.map(c => `<tr><td>${c}</td><td>${fmt(DATA.retention.find(r => r.cohort_date === c).cohort_size)}</td>${offsets.map(o => cell(c, o)).join("")}</tr>`).join("");
</script></body></html>
"""


def data(warehouse) -> dict:
    """Everything the page shows, as plain JSON-able values."""
    warehouse = pathlib.Path(warehouse)
    daily = transform.read(warehouse, "daily")
    retention = transform.read(warehouse, "retention")
    quality_path, manifest = warehouse / "quality.json", warehouse / "_manifest.json"
    return {
        "version": json.loads(manifest.read_text())["version"] if manifest.exists() else 0,
        "users": int(retention[retention["day_offset"] == 0]["users"].sum()),
        "daily": [{"date": str(r["date"])[:10], **{k: int(r[k]) for k in ("events", "active_users", "sessions", "purchases", "revenue_cents")}} for r in daily.to_dict("records")],
        "funnel": [{"name": r["name"], "sessions": int(r["sessions"])} for r in transform.read(warehouse, "funnel").to_dict("records")],
        "retention": [{"cohort_date": str(r["cohort_date"])[:10], "day_offset": int(r["day_offset"]), "users": int(r["users"]), "cohort_size": int(r["cohort_size"])}
                      for r in retention.to_dict("records")],
        "quality": json.loads(quality_path.read_text()) if quality_path.exists() else [],
    }


def render(warehouse) -> pathlib.Path:
    out = pathlib.Path(warehouse) / "dashboard.html"
    out.write_text(PAGE.replace("__DATA__", json.dumps(data(warehouse))))
    return out
