"""Turns benchmarks/results into the README chart and the website's data."""
from html import escape
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "benchmarks/results"
NAMES = {
    "get-4KiB": "GET 4 KiB",
    "get-64KiB": "GET 64 KiB",
    "get-8MiB": "GET 8 MiB",
    "put-64KiB": "PUT 64 KiB",
    "mixed-64KiB": "Mixed 64 KiB",
    "multipart-64MiB": "Multipart 64 MiB",
}
STYLE = """
.wc{--bar:#c9501f;--ink:#1d2731;--soft:#55656f;--grid:#c9d2cd;font-family:Barlow,system-ui,sans-serif}
@media (prefers-color-scheme:dark){.wc{--bar:#e8693d;--ink:#f4f7f5;--soft:#a9b5b0;--grid:#3a4852}}
.wc text{fill:var(--ink);font-size:14px}
.wc .soft{fill:var(--soft);font-size:13px}
.wc .head{font-weight:600;font-size:15px}
.wc .bar{fill:var(--bar)}
.wc .range{stroke:var(--ink);stroke-width:1.5}
.wc .ref{stroke:var(--soft);stroke-width:1.5;stroke-dasharray:4 3}
.wc .base{stroke:var(--grid)}
"""


def load(name):
    report = json.loads((RESULTS / name).read_text())
    assert report["complete"], name
    rows = []
    for key, entry in report["summary"].items():
        ratio = entry["anvil_vs_warp"]
        rows.append(dict(
            name=NAMES[key],
            s3anvil={k: entry["anvil"][k]["median"] for k in ("ops_s", "cpu_us_per_op", "peak_rss_kib")},
            warp={k: entry["warp"][k]["median"] for k in ("ops_s", "cpu_us_per_op", "peak_rss_kib")},
            throughput=ratio["ops_s"], cpu=ratio["cpu_us_per_op"], memory=ratio["peak_rss_kib"],
            pairs=entry["pairs"]))
    return rows


def panel(rows, metric, x, width, title, show, names):
    top, step, bar = 62, 34, 16
    limit = max(1.1, max(r[metric]["max"] for r in rows)) * 1.02
    scale = (width - 52) / limit
    one = x + scale
    bottom = top + step * len(rows) - 8
    out = [f'<text class="head" x="{x}" y="18">{escape(title)}</text>',
           f'<text class="soft" x="{one:.1f}" y="{top - 12}" text-anchor="middle">Warp</text>']
    for i, row in enumerate(rows):
        y, value = top + i * step, row[metric]
        end, low, high = (x + value[k] * scale for k in ("median", "min", "max"))
        middle = y + bar / 2
        if names:
            out.append(f'<text x="0" y="{middle + 5}">{escape(row["name"])}</text>')
        tip = f'{row["name"]}: {show(value["median"])} of Warp, {show(value["min"])} to {show(value["max"])} across {row["pairs"]} pairs'
        out.append(f'<g><title>{escape(tip)}</title>'
                   f'<path class="bar" d="M{x} {y}H{end - 4:.1f}q4 0 4 4v{bar - 8}q0 4 -4 4H{x}z"/>'
                   f'<path class="range" d="M{low:.1f} {middle}H{high:.1f}"/>'
                   f'<text x="{max(end, high) + 8:.1f}" y="{middle + 5}">{show(value["median"])}</text></g>')
    out.append(f'<path class="base" d="M{x} {top - 6}V{bottom}"/>')
    out.append(f'<path class="ref" d="M{one:.1f} {top - 6}V{bottom}"/>')
    return out, bottom


def chart(rows):
    left, bottom = panel(rows, "throughput", 130, 320, "Throughput (longer is better)", lambda v: f"{v:.1f}×", True)
    right, _ = panel(rows, "cpu", 490, 290, "CPU per request (shorter is better)", lambda v: f"{v:.0%}", False)
    height = math.ceil(bottom + 30)
    note = f'<text class="soft" x="0" y="{bottom + 22}">Median of {rows[0]["pairs"]} paired runs, one client CPU core. Thin lines show the range.</text>'
    label = "s3anvil compared with Warp. " + " ".join(
        f'{r["name"]}: {r["throughput"]["median"]:.1f} times the throughput, {r["cpu"]["median"]:.0%} of the CPU.' for r in rows)
    return "\n".join([f'<svg class="wc" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 {height}" role="img" aria-label="{escape(label)}">',
                      f"<style>{STYLE}</style>", *left, *right, note, "</svg>", ""])


closed = load("warp-closed-loop.json")
paced = load("warp-1000rps.json")
(ROOT / "docs/src/assets/warp-chart.svg").write_text(chart(closed))
(ROOT / "docs/src/data/benchmarks.json").write_text(json.dumps(dict(closed=closed, paced=paced), indent=1) + "\n")
for row in closed + paced:
    print(f'{row["name"]:18} {row["s3anvil"]["ops_s"]:9.1f} {row["warp"]["ops_s"]:9.1f}  '
          f'{row["throughput"]["median"]:.2f}x ({row["throughput"]["min"]:.2f}-{row["throughput"]["max"]:.2f})  '
          f'cpu {row["cpu"]["median"]:.0%} ({row["cpu"]["min"]:.0%}-{row["cpu"]["max"]:.0%})  rss {row["memory"]["median"]:.0%}')
