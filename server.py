import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
from pipeline import run_pipeline

DATA = {}

CONSOLE_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>NOC Handover Console · NOC-7324</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 20px; }
    h1, h2 { margin: 0 0 12px; }
    .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 24px; }
    .card { background: #1e293b; padding: 14px; border-radius: 8px; border: 1px solid #334155; }
    .card .val { font-size: 1.5rem; font-weight: 700; color: #38bdf8; }
    .controls { margin-bottom: 12px; display: flex; gap: 8px; }
    button { background: #1e293b; color: #e2e8f0; border: 1px solid #475569; padding: 6px 12px; border-radius: 6px; cursor: pointer; }
    button.active { background: #2563eb; border-color: #3b82f6; }
    table { width: 100%; border-collapse: collapse; background: #1e293b; margin-bottom: 24px; font-size: 0.9rem; }
    th, td { padding: 10px; border-bottom: 1px solid #334155; text-align: left; }
    th { background: #0f172a; color: #94a3b8; }
    .badge-unplanned { background: #991b1b; color: #fecaca; padding: 2px 8px; border-radius: 4px; font-weight: 600; }
    .badge-planned { background: #1e40af; color: #bfdbfe; padding: 2px 8px; border-radius: 4px; font-weight: 600; }
    .legend { display: flex; gap: 16px; font-size: 0.85rem; margin-bottom: 8px; align-items: center; }
    .dot { display: inline-block; width: 12px; height: 12px; margin-right: 4px; vertical-align: middle; }
    canvas { width: 100%; height: 480px; background: #020617; border: 1px solid #334155; display: block; cursor: crosshair; }
    #hover-info { font-size: 0.85rem; color: #38bdf8; margin-bottom: 6px; min-height: 1.2em; }
  </style>
</head>
<body>
  <h1>Night Shift Handover Console <small style="color:#94a3b8">ref: NOC-7324</small></h1>
  <div class="cards" id="kpis"></div>

  <h2>Incidents (Site-Level, R4–R6)</h2>
  <div class="controls">
    <button class="active" onclick="filterInc('all', this)">All (31)</button>
    <button onclick="filterInc('unplanned', this)">Unplanned Only (24)</button>
    <button onclick="filterInc('planned', this)">Planned Only (7)</button>
  </div>
  <table>
    <thead><tr><th>ID</th><th>Site</th><th>Affected Cells</th><th>Start (UTC)</th><th>End (UTC)</th><th>Duration</th><th>Type</th><th>Ticket</th></tr></thead>
    <tbody id="inc-body"></tbody>
  </table>

  <h2>Sleeping Cell Suspects (Day 2 Zero-Traffic Anomaly)</h2>
  <table>
    <thead><tr><th>Cell</th><th>Site</th><th>Vendor</th><th>Band</th><th>Day 1 Traffic</th><th>Day 2 Traffic</th><th>Silent Window (UTC)</th><th>Evidence</th></tr></thead>
    <tbody id="sleep-body"></tbody>
  </table>

  <h2>480 Cells × 576 Intervals (48h Network Map)</h2>
  <div class="legend">
    <span><i class="dot" style="background:#10b981"></i>Up (avail=300)</span>
    <span><i class="dot" style="background:#ef4444"></i>Down (avail=0)</span>
    <span><i class="dot" style="background:#64748b"></i>Missing row</span>
    <span><i class="dot" style="background:#1e293b"></i>Decommissioned</span>
  </div>
  <div id="hover-info">Hover over the map to inspect cell &amp; interval</div>
  <canvas id="grid" width="1152" height="960"></canvas>

  <script>
    let allIncidents = [];
    function renderIncidents(list) {
      document.getElementById('inc-body').innerHTML = list.map(i => `
        <tr>
          <td>${i.incident_id}</td>
          <td>${i.site_id}</td>
          <td>${i.affected_cells.join(', ')}</td>
          <td>${i.start_utc}</td>
          <td>${i.end_utc}</td>
          <td>${i.duration_min} min</td>
          <td><span class="badge-${i.classification}">${i.classification.toUpperCase()}</span></td>
          <td>${i.maintenance_ticket || '—'}</td>
        </tr>`).join('');
    }
    function filterInc(type, btn) {
      document.querySelectorAll('.controls button').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      if (type === 'all') renderIncidents(allIncidents);
      else renderIncidents(allIncidents.filter(i => i.classification === type));
    }

    async function load() {
      const [sumRes, tlRes] = await Promise.all([fetch('/api/summary'), fetch('/api/timeline')]);
      const summary = await sumRes.json();
      const tlData = await tlRes.json();
      const m = summary.metrics;
      allIncidents = summary.incidents;

      document.getElementById('kpis').innerHTML = [
        ['Total Traffic', m.total_traffic_gb.toLocaleString() + ' GB'],
        ['Avg PRB Util', m.network_avg_prb_pct + '%'],
        ['Unplanned Incidents', m.unplanned_incidents],
        ['Planned Incidents', m.planned_incidents],
        ['Sleeping Suspects', m.sleeping_cells_count],
        ['Pipeline Throughput', m.rows_per_sec.toLocaleString() + ' rows/s']
      ].map(([k, v]) => `<div class="card"><div>${k}</div><div class="val">${v}</div></div>`).join('');

      renderIncidents(allIncidents);

      document.getElementById('sleep-body').innerHTML = summary.sleeping_cells.map(s => `
        <tr>
          <td><strong>${s.cell_id}</strong></td>
          <td>${s.site_id}</td>
          <td>${s.vendor}</td>
          <td>${s.band_mhz} MHz</td>
          <td>${s.day1_traffic_gb} GB</td>
          <td>${s.day2_traffic_gb} GB</td>
          <td>${s.silent_window_utc}</td>
          <td>${s.evidence}</td>
        </tr>`).join('');

      const canvas = document.getElementById('grid');
      const ctx = canvas.getContext('2d');
      const cids = Object.keys(tlData.timeline).sort();
      const colors = { U: '#10b981', D: '#ef4444', M: '#64748b', X: '#1e293b' };
      cids.forEach((cid, rowIdx) => {
        const str = tlData.timeline[cid];
        for (let col = 0; col < str.length; col++) {
          ctx.fillStyle = colors[str[col]] || '#64748b';
          ctx.fillRect(col * 2, rowIdx * 2, 2, 2);
        }
      });

      canvas.addEventListener('mousemove', (e) => {
        const rect = canvas.getBoundingClientRect();
        const x = Math.floor(((e.clientX - rect.left) / rect.width) * 576);
        const y = Math.floor(((e.clientY - rect.top) / rect.height) * 480);
        if (x >= 0 && x < 576 && y >= 0 && y < cids.length) {
          const cid = cids[y];
          const status = tlData.timeline[cid][x];
          const labels = { U: 'Up', D: 'Down', M: 'Missing', X: 'Decommissioned' };
          const dt = new Date(Date.UTC(2026, 11, 7, 0, 0) + x * 300000).toISOString().replace('.000Z', 'Z');
          document.getElementById('hover-info').textContent = `Cell: ${cid} | Interval: ${dt} | Status: ${labels[status] || status}`;
        }
      });
    }
    load();
  </script>
</body>
</html>"""


class NOCHandler(BaseHTTPRequestHandler):
    def _send_json(self, payload: dict, status: int = 200):
        # Output contract addendum: top-level "handover_ref": "NOC-7324" on every JSON document
        out = {"handover_ref": "NOC-7324", **payload}
        body = json.dumps(out).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html: str, status: int = 200):
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        d = DATA["result"]
        if path == "/" or path == "/index.html":
            self._send_html(CONSOLE_HTML)
        elif path == "/api/summary":
            self._send_json({
                "metrics": d["metrics"],
                "incidents": d["incidents"],
                "sleeping_cells": d["sleeping_cells"],
            })
        elif path == "/api/incidents":
            self._send_json({"incidents": d["incidents"]})
        elif path == "/api/sleeping-cells":
            self._send_json({"sleeping_cells": d["sleeping_cells"]})
        elif path == "/api/timeline":
            self._send_json({"timeline": d["timeline"]})
        elif path == "/api/cells":
            self._send_json({"cells": d["cells"]})
        else:
            self._send_json({"error": "Not found"}, status=404)

    def log_message(self, format, *args):
        pass


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f"Running 4-worker streaming pipeline...")
    DATA["result"] = run_pipeline("kpi_5min.csv", "cells.csv", "maintenance.csv", num_workers=4)
    m = DATA["result"]["metrics"]
    print(f"Loaded {m['total_rows_streamed']} rows in {m['elapsed_sec']}s ({m['rows_per_sec']} rows/s)")
    server = ThreadingHTTPServer(("0.0.0.0", port), NOCHandler)
    print(f"NOC Console running at http://localhost:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()