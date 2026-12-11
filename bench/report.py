#!/usr/bin/env python3
"""Prints the tables of docs/results.md from bench/results/*.json. Each figure is the median of the runs."""
import json, pathlib, statistics

RESULTS = pathlib.Path(__file__).resolve().parent / "results"


def load(name):
    cells = {}
    for r in json.loads((RESULTS / name).read_text()):
        cells.setdefault((r["case"], r["variant"]), []).append(r)
    return cells


def values(runs, get):
    v = [get(r) for r in runs]
    return statistics.median(v), min(v), max(v)


COLUMNS = [
    ("Requests/s", lambda r: r["rps"], "{:.0f}"),
    ("CPU per request (µs)", lambda r: r["cpu_us_per_request"], "{:.0f}"),
    ("CPU cores", lambda r: r["cpu_cores"]["bridge"], "{:.2f}"),
    ("p50 (ms)", lambda r: r["latency_ms"]["med"], "{:.1f}"),
    ("p95 (ms)", lambda r: r["latency_ms"]["p(95)"], "{:.1f}"),
    ("p99 (ms)", lambda r: r["latency_ms"]["p(99)"], "{:.1f}"),
    ("Memory (MB)", lambda r: r["memory_peak"]["anon"] / 1e6, "{:.0f}"),
]


def table(cells):
    cases = list(dict.fromkeys(c for c, _ in cells))
    for case in cases:
        print(f"\n**{case}**\n\n| Variant | " + " | ".join(c[0] for c in COLUMNS) + " |")
        print("|---|" + "---:|" * len(COLUMNS))
        for (c, variant), runs in sorted(cells.items(), key=lambda x: list(x[0])):
            if c == case:
                row = []
                for _, get, f in COLUMNS:
                    mid, low, high = values(runs, get)
                    spread = f" ({f.format(low)}–{f.format(high)})" if "p99" in _ or "per request" in _ else ""
                    row.append(f.format(mid) + spread)
                print(f"| {variant} | " + " | ".join(row) + " |")


def change(cells, case, get, base, other):
    a, b = (values(cells[(case, v)], get)[0] for v in (base, other))
    return (b / a - 1) * 100


def main():
    main_cells, linger0 = load("load.json"), load("load-linger0.json")
    table(main_cells)
    print("\n## linger.ms=0")
    table(linger0)
    for name in ("load-repeat.json", "load-norest.json"):
        if (RESULTS / name).exists():
            cells = load(name)
            print(f"\n## {name}")
            table(cells)
    for base, other in (("java", "rust"), ("java", "rust-per-connection"), ("java-g1", "rust")):
        print(f"\n### {other} against {base}\n\n| Case | CPU per request | Memory | p95 | p99 | Requests/s |\n|---|---:|---:|---:|---:|---:|")
        for label, cells in (("", main_cells), (" linger 0", linger0)):
            for case in dict.fromkeys(c for c, _ in cells):
                if (case, base) not in cells or (case, other) not in cells:
                    continue
                row = [change(cells, case, COLUMNS[i][1], base, other) for i in (1, 6, 4, 5, 0)]
                print(f"| {case}{label} | " + " | ".join(f"{x:+.0f} %" for x in row) + " |")
    both = [*main_cells.values(), *linger0.values()]
    bad = [(r["variant"], r["case"], r["run"], r["failed"]) for runs in both for r in runs if r["failed"]]
    print("\nFailed requests:", bad or "none")
    print("Load generator CPU, highest:", max((r["cpu_cores"]["k6"], r["variant"], r["case"]) for runs in both for r in runs))
    print("Broker CPU, highest:", max((r["cpu_cores"]["kafka"], r["variant"], r["case"]) for runs in both for r in runs))


if __name__ == "__main__":
    main()
