#!/usr/bin/env python3
"""
Druvex Lead Scraper Engine v3 - Unified CLI
Usage:
  python run.py                         # Full scrape (5 iterations)
  python run.py --iterations 3          # Custom iterations
  python run.py --quick                 # Quick test (1 iteration, 5 queries)
  python run.py --stats                 # Show stats
  python run.py --sources               # Show known sources & performance
  python run.py --web                   # Start web dashboard
  python run.py --export-csv            # Export all archived leads as CSV
"""
import asyncio
import json
import csv
import os
import sys
import argparse

# Ensure we're in the right directory
os.chdir(os.path.dirname(os.path.abspath(__file__)))

from memory_store import memory
from scraper_engine import main_loop, SOURCES, OUTPUT_DIR


async def cmd_stats():
    stats = memory.get_stats()
    print(json.dumps(stats, indent=2))
    print("\nBest Sources:")
    best = memory.get_best_sources(10)
    for s in best:
        print(f"  {s['source']}: {s['total_found']} found, {s['total_accepted']} accepted, avg {s.get('avg_score', 0):.1f}")

    print("\nKnown Sources:")
    for s in SOURCES:
        stat = memory.get_source(s.name)
        if stat:
            status = "ACTIVE" if stat.get("enabled") else "DISABLED"
            print(f"  [{status}] {s.name}: {stat['total_found']} found, {stat['rate_limit_hits']} rate limits")
        else:
            print(f"  [NEW] {s.name}: not yet used")


async def cmd_sources():
    print("Configured Sources:")
    for i, s in enumerate(SOURCES, 1):
        stat = memory.get_source(s.name)
        if stat:
            score = stat.get("avg_score", 0)
            hits = stat.get("rate_limit_hits", 0)
            found = stat.get("total_found", 0)
            print(f"  {i:2d}. {s.name:30s} found={found:5d}  avg={score:5.1f}  rate_limits={hits}")
        else:
            print(f"  {i:2d}. {s.name:30s} [not yet used]")

    candidates = memory.discover_new_sources()
    if candidates:
        print(f"\nUntried source candidates: {candidates}")


async def cmd_export_csv():
    conn = memory._conn
    rows = conn.execute(
        "SELECT lead_id, email, phone, name, company, title, location, website, source, score, found_at FROM leads_archive ORDER BY score DESC"
    ).fetchall()
    if not rows:
        print("No leads to export.")
        return
    path = os.path.join(OUTPUT_DIR, "leads_export.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["lead_id", "email", "phone", "name", "company", "title", "location", "website", "source", "score", "found_at"])
        for r in rows:
            w.writerow([r["lead_id"], r["email"], r["phone"], r["name"], r["company"], r["title"], r["location"], r["website"], r["source"], r["score"], r["found_at"]])
    print(f"Exported {len(rows)} leads to {path}")


async def cmd_web():
    print("Starting web dashboard on http://localhost:6060")
    print("Press Ctrl+C to stop.")
    from http.server import HTTPServer, BaseHTTPRequestHandler

    STATS_HTML = """<!DOCTYPE html>
<html><head><title>Druvex Scraper Dashboard</title>
<style>
body{font-family:monospace;margin:20px;background:#0d1117;color:#c9d1d9}
h1{color:#58a6ff}
table{border-collapse:collapse;width:100%;margin:10px 0}
th,td{text-align:left;padding:8px;border-bottom:1px solid #30363d}
th{color:#8b949e}
tr:hover{background:#161b22}
.stat{display:inline-block;margin:10px;padding:20px;background:#161b22;border-radius:8px;min-width:150px}
.stat h3{margin:0;color:#8b949e;font-size:14px}
.stat .val{margin:5px 0 0;font-size:28px;color:#58a6ff}
.refresh{margin:20px 0}
button{padding:8px 16px;background:#238636;color:#fff;border:none;border-radius:6px;cursor:pointer}
button:hover{background:#2ea043}
</style></head><body>
<h1>Druvex Lead Scraper Engine</h1>
<div id="stats"></div>
<div id="sources"></div>
<script>
async function refresh(){try{
let r=await fetch('/api/stats');let d=await r.json();
let html='<h2>Stats</h2>';
for(let k in d)html+='<div class=stat><h3>'+k.replace(/_/g,' ')+'</h3><div class=val>'+d[k]+'</div></div>';
document.getElementById('stats').innerHTML=html;
r=await fetch('/api/sources');d=await r.json();html='<h2>Sources</h2><table><tr><th>Source</th><th>Found</th><th>Accepted</th><th>Avg Score</th><th>Rate Limits</th></tr>';
for(let s of d)html+='<tr><td>'+s.source+'</td><td>'+s.total_found+'</td><td>'+s.total_accepted+'</td><td>'+(s.avg_score||0).toFixed(1)+'</td><td>'+s.rate_limit_hits+'</td></tr>';
document.getElementById('sources').innerHTML=html+'</table>';
}catch(e){}}
setInterval(refresh,3000);refresh();
</script></body></html>"""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/api/stats":
                stats = memory.get_stats()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(stats).encode())
            elif self.path == "/api/sources":
                best = memory.get_best_sources(20)
                rows = memory._conn.execute("SELECT * FROM source_stats ORDER BY total_found DESC").fetchall()
                data = [dict(r) for r in rows]
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())
            else:
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(STATS_HTML.encode())

    server = HTTPServer(("0.0.0.0", 6060), Handler)
    server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="Druvex Lead Scraper Engine v3")
    parser.add_argument("--iterations", type=int, default=5, help="Number of scrape iterations")
    parser.add_argument("--quick", action="store_true", help="Quick test: 1 iteration, 5 queries")
    parser.add_argument("--stats", action="store_true", help="Show stats and exit")
    parser.add_argument("--sources", action="store_true", help="Show known sources")
    parser.add_argument("--export-csv", action="store_true", help="Export leads as CSV")
    parser.add_argument("--web", action="store_true", help="Start web dashboard")
    parser.add_argument("--reset", action="store_true", help="Reset memory (clear dedup cache)")

    args = parser.parse_args()

    if args.reset:
        confirm = input("Reset ALL memory (dedup, leads, stats)? This cannot be undone. (yes/no): ")
        if confirm.lower() == "yes":
            os.remove(memory.db_path)
            print("Memory reset complete. Run again to recreate.")
        return

    if args.stats:
        asyncio.run(cmd_stats())
        return

    if args.sources:
        asyncio.run(cmd_sources())
        return

    if args.export_csv:
        asyncio.run(cmd_export_csv())
        return

    if args.web:
        asyncio.run(cmd_web())
        return

    if args.quick:
        asyncio.run(main_loop(iterations=1, max_queries=3))
    else:
        asyncio.run(main_loop(iterations=args.iterations))


if __name__ == "__main__":
    main()
