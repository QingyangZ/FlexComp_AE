#!/usr/bin/env python3
"""Collect and plot the per-node throughput CSVs from a dLSM run."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from pathlib import Path
import shlex
import socket
import subprocess
import time

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import EngFormatter


def read_samples(node, path):
    if node == socket.gethostname().split(".")[0]:
        if not path.exists():
            return []
        raw = path.read_text(encoding="ascii")
    else:
        quoted = shlex.quote(str(path))
        raw = subprocess.check_output(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5",
             "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no", node,
             "if test -f {0}; then cat -- {0}; fi".format(quoted)],
            text=True, timeout=15)
    # A live reader can encounter the final line while it is being written.
    return list(csv.DictReader(raw[:raw.rfind("\n") + 1].splitlines()))


def render(case, samples):
    available = {node: rows for node, rows in samples.items() if rows}
    if not available:
        return

    columns = list(next(iter(available.values()))[0])
    csv_path = case / "throughput-all.csv"
    csv_temp = csv_path.with_suffix(".tmp")
    with csv_temp.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=["node"] + columns)
        writer.writeheader()
        for node, rows in available.items():
            writer.writerows(dict(row, node=node) for row in rows)
    csv_temp.replace(csv_path)

    fig, axes = plt.subplots(2, 2, figsize=(12, 6.8), sharex=True, sharey=True,
                             constrained_layout=True)
    colors = ("#176ca7", "#13745e", "#a34824", "#7a4891")
    for ax, (node, rows), color in zip(axes.flat, samples.items(), colors):
        ax.set_title(node, loc="left")
        if rows:
            elapsed = [float(row["elapsed_seconds"]) for row in rows]
            rates = [float(row["ops_per_second"]) for row in rows]
            ax.plot(elapsed, rates, color=color, linewidth=0.9)
        else:
            ax.text(0.5, 0.5, "Waiting for samples", transform=ax.transAxes,
                    ha="center", va="center")
        ax.set_xlim(left=0)
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(EngFormatter())
        ax.grid(alpha=0.24)

    fig.suptitle("dLSM update throughput by compute node", fontsize=16)
    fig.supxlabel("Seconds since the local transaction stage started")
    fig.supylabel("Completed operations per second")
    png = case / "throughput-per-node.png"
    png_temp = png.with_suffix(".tmp")
    fig.savefig(png_temp, format="png", dpi=160)
    plt.close(fig)
    png_temp.replace(png)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path, help="benchmark case directory on the controller")
    parser.add_argument("--watch", type=float, metavar="SECONDS",
                        help="refresh at this interval until the run summary exists")
    args = parser.parse_args()
    if args.watch is not None and args.watch <= 0:
        parser.error("--watch must be positive")
    case = args.case.resolve()
    if not case.is_dir():
        parser.error("case directory does not exist")

    nodes = ("skv-node6", "skv-node4", "skv-node3", "skv-node7")
    path = case / "work" / "throughput.csv"
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        while True:
            finished = (case.parent / "summary.json").is_file()
            pending = {node: pool.submit(read_samples, node, path) for node in nodes}
            samples = {}
            for node, batch in pending.items():
                try:
                    samples[node] = batch.result()
                except (OSError, subprocess.SubprocessError) as exc:
                    if not args.watch or finished:
                        raise
                    print("{}: {}".format(node, exc), flush=True)
                    samples[node] = []
            render(case, samples)
            print(", ".join("{}: {} samples".format(node, len(rows))
                            for node, rows in samples.items()), flush=True)
            if not args.watch or finished:
                if not all(samples.values()):
                    parser.exit(1, "One or more nodes did not produce throughput samples.\n")
                return
            time.sleep(args.watch)


if __name__ == "__main__":
    main()
