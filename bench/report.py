import csv
import math
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

METRICS = ["throughput", "p50_ms", "p99_ms", "step_p50_ms", "step_p99_ms"]
SERIES = {"durable-direct": ("durablegres", "#257de0"), "dbos-direct": ("DBOS", "#f47230")}
KEPT_UP = 0.99
INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
WIDTH, HEIGHT = 860, 480
LEFT, RIGHT, TOP, BOTTOM = 76, 30, 104, 62


def load(paths):
    groups = defaultdict(list)
    for path in paths:
        with open(path) as file:
            for row in csv.DictReader(file):
                key = (row["suite"], row["engine"], int(row["steps"]), int(row["rate"]))
                groups[key].append({name: float(row[name]) for name in METRICS})
    return groups


def middle(runs, name):
    return median(run[name] for run in runs)


def summary(groups):
    lines = [
        "Median of each metric, with the lowest and highest run in brackets.",
        "",
        "| suite | engine | steps | rate | runs | " + " | ".join(METRICS) + " |",
        "|" + "---|" * (5 + len(METRICS)),
    ]
    for (suite, engine, steps, rate), runs in groups.items():
        cells = [f"{suite} | {engine} | {steps} | {rate} | {len(runs)}"]
        for name in METRICS:
            values = [run[name] for run in runs]
            cells.append(f"{median(values):,.2f} ({min(values):,.2f} to {max(values):,.2f})")
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def knee_rate(points):
    best = None
    for rate, runs in points:
        if middle(runs, "throughput") < KEPT_UP * rate:
            break
        best = rate
    return best


def text(x, y, value, size=12, fill=MUTED, anchor="start", weight=400):
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}" '
        f'text-anchor="{anchor}" font-weight="{weight}">{value}</text>'
    )


def chart(groups):
    series = {}
    for engine in SERIES:
        points = sorted((key[3], runs) for key, runs in groups.items() if key[:2] == ("knee", engine))
        if points:
            series[engine] = points

    top_rate = max(points[-1][0] for points in series.values())
    top_rate = math.ceil(top_rate / 500) * 500
    values = [run["p99_ms"] for points in series.values() for _, runs in points for run in runs]
    low, high = math.floor(math.log10(min(values))), math.ceil(math.log10(max(values)))

    def x(rate):
        return LEFT + rate / top_rate * (WIDTH - LEFT - RIGHT)

    def y(ms):
        return HEIGHT - BOTTOM - (math.log10(ms) - low) / (high - low) * (HEIGHT - TOP - BOTTOM)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" role="img" '
        'aria-label="p99 latency against offered load" font-family="system-ui, sans-serif">',
        f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>',
        text(LEFT, 30, "p99 latency against offered load", 18, INK, weight=600),
        text(LEFT, 50, "10 steps per workflow, direct start, 64 connections. Line: median. Dots: single runs."),
    ]
    legend = LEFT
    for engine in series:
        name, color = SERIES[engine]
        parts.append(f'<rect x="{legend}" y="65" width="16" height="3" rx="1.5" fill="{color}"/>')
        parts.append(text(legend + 22, 71, name, fill=INK))
        legend += 120

    for power in range(low, high + 1):
        ms = 10**power
        color = AXIS if power == low else GRID
        parts.append(
            f'<line x1="{LEFT}" x2="{WIDTH - RIGHT}" y1="{y(ms):.1f}" y2="{y(ms):.1f}" stroke="{color}"/>'
        )
        label = f"{ms // 1000} s" if ms >= 1000 else f"{ms} ms"
        parts.append(text(LEFT - 10, y(ms) + 4, label, anchor="end"))
    for rate in range(0, top_rate + 1, 500):
        parts.append(text(x(rate), HEIGHT - BOTTOM + 20, f"{rate:,}", anchor="middle"))
    parts.append(text((LEFT + WIDTH - RIGHT) / 2, HEIGHT - 14, "Workflows offered per second", anchor="middle"))

    for engine, points in series.items():
        name, color = SERIES[engine]
        knee = knee_rate(points)
        if knee and knee < points[-1][0]:
            parts.append(
                f'<line x1="{x(knee):.1f}" x2="{x(knee):.1f}" y1="{TOP}" y2="{HEIGHT - BOTTOM}" '
                f'stroke="{MUTED}" stroke-width="1.5" stroke-dasharray="6 4"/>'
            )
            parts.append(text(x(knee) - 8, TOP + 10, f"{name} knee: {knee:,}/s", 12, INK, "end", 600))
        for rate, runs in points:
            for run in runs:
                parts.append(
                    f'<circle cx="{x(rate):.1f}" cy="{y(run["p99_ms"]):.1f}" r="3" fill="{color}" fill-opacity="0.35"/>'
                )
        path = " ".join(f"{x(rate):.1f},{y(middle(runs, 'p99_ms')):.1f}" for rate, runs in points)
        parts.append(
            f'<polyline points="{path}" fill="none" stroke="{color}" stroke-width="2" '
            'stroke-linejoin="round" stroke-linecap="round"/>'
        )
        for rate, runs in points:
            parts.append(
                f'<circle cx="{x(rate):.1f}" cy="{y(middle(runs, "p99_ms")):.1f}" r="4.5" '
                f'fill="{color}" stroke="#ffffff" stroke-width="2"/>'
            )
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main():
    folders = [Path(arg) for arg in sys.argv[1:]]
    groups = load([folder / "runs.csv" for folder in folders])
    (folders[0] / "summary.md").write_text(summary(groups))
    if any(key[0] == "knee" for key in groups):
        (folders[0] / "knee.svg").write_text(chart(groups))


main()
