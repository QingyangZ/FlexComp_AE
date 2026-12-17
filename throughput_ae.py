#!/usr/bin/env python3
"""Run the four archived throughput configurations and regenerate the figure."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import csv
import fcntl
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import time


HERE = Path(__file__).resolve().parent
BUILD_ROOT = HERE / "build"
VARIANTS = {"RocksDB": 0, "dLSM": 1, "CaaSLSM": 2, "FlexComp": 1}
NODES = ("skv-node6", "skv-node4", "skv-node3", "skv-node7")
CONTROLLER = "skv-node7"
MEMORY_NODE = "skv-node2"
CONNECTION = "10.0.0.66 10.0.0.64 10.0.0.63 10.0.0.67\n10.0.0.62\n"
CASE = "01-zipfian-update-only-t5"
DURATION = 1500
SECOND_WORKLOADS = ("insert-only", "update-only", "read-only", "scan-only")
SECOND_RUN_WORKLOADS = SECOND_WORKLOADS
SSH = ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
       "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no")
ENV_KEYS = {
    "threads": "THREADS", "workloads": "WORKLOADS", "distributions": "DISTRIBUTIONS",
    "preload": "PRELOAD_OPS", "transactions": "TRAN_OPS", "run_seconds": "RUN_SECONDS",
    "post_run_seconds": "POST_RUN_SECONDS", "update_rate_per_cn": "UPDATE_RATE_PER_CN",
    "coros": "COROS", "memory": "SERVER_MEMORY_GB", "cpus": "SERVER_CPUS",
    "timeout": "TIMEOUT_SECONDS", "log_consolidation": "FLEXCOMP_LOG_CONSOLIDATION",
    "gc_high_water_gib": "FLEXCOMP_GC_HIGH_WATER_GIB",
    "gc_low_water_gib": "FLEXCOMP_GC_LOW_WATER_GIB",
    "gc_working_budget_gib": "FLEXCOMP_GC_WORKING_BUDGET_GIB",
    "verify_gc_reads": "FLEXCOMP_VERIFY_GC_READS",
    "stop_after_run_stats": "FLEXCOMP_STOP_AFTER_RUN_STATS",
    "disable_throughput_log": "FLEXCOMP_DISABLE_THROUGHPUT_LOG",
    "release_after_run_stats": "FLEXCOMP_RELEASE_AFTER_RUN_STATS",
}


def remote(node, *command, **kwargs):
    return subprocess.run([*SSH, node, shlex.join(map(str, command))],
                          check=True, timeout=35, **kwargs)


def configuration(name):
    return json.loads((HERE / "configs" / f"{name}.json").read_text())


def environment(config):
    # Benchmark-specific environment variables inherited from the shell would
    # make the archived configuration incomplete.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("DLSM_", "FLEXCOMP_", "YCSB_"))}
    for key, variable in ENV_KEYS.items():
        if key in config:
            value = config[key]
            env[variable] = (" ".join(map(str, value)) if isinstance(value, list)
                             else str(int(value)) if isinstance(value, bool)
                             else str(value))
    for workload, operations in config.get("transactions_by_workload", {}).items():
        env[workload.upper().replace("-", "_") + "_OPS"] = str(operations)
    if config.get("disable_throughput_log"):
        env["FLEXCOMP_DISABLE_THROUGHPUT_LOG"] = "1"
    return env


def binary_checksums(staging):
    return {name: hashlib.sha256((staging / "build" / name).read_bytes()).hexdigest()
            for name in ("Server", "ycsbc")}


def build(source, staging, mode, jobs):
    scripts = staging / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    launcher = source / "scripts/flexcomp_cluster.py"
    script = launcher.read_text()
    script, count = re.subn(r"^ROOT = .+$", "ROOT = Path(__file__).resolve().parents[1]",
                            script, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"Cannot relocate launcher {launcher}")
    (scripts / launcher.name).write_text(script)
    for name in ("summarize_scan_rdma.py", "summarize_flexcomp_stats.py"):
        helper = launcher.with_name(name)
        if helper.exists():
            shutil.copy2(helper, scripts / name)
    (staging / "connection.conf").write_text(CONNECTION)
    (staging / "ndc.h").write_text(
        '#include "port/port_posix.h"\n#undef NEARDATACOMPACTION\n'
        f'#define NEARDATACOMPACTION {mode}\n')
    (staging / "ndc.cmake").write_text(
        'set_property(SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/db/db_impl.cc"\n'
        '  "${CMAKE_CURRENT_SOURCE_DIR}/memory_node/memory_node_keeper.cpp"\n'
        '  APPEND PROPERTY COMPILE_OPTIONS "-include;${CMAKE_CURRENT_LIST_DIR}/ndc.h")\n')
    build_dir = staging / "build"
    with (staging / "build.log").open("w") as log:
        subprocess.run(
            ["cmake", "-S", str(source), "-B", str(build_dir), "-G", "Ninja",
             "-DCMAKE_BUILD_TYPE=Release",
             f"-DCMAKE_PROJECT_TimberSaw_INCLUDE={staging / 'ndc.cmake'}"],
            check=True, stdout=log, stderr=subprocess.STDOUT)
        subprocess.run(
            ["cmake", "--build", str(build_dir), "--parallel", str(jobs),
             "--target", "Server", "ycsbc"], check=True, stdout=log, stderr=subprocess.STDOUT)
    fingerprints = binary_checksums(staging)
    revision = None
    working_tree = None
    if (HERE / ".git").exists():
        result = subprocess.run(["git", "-C", str(HERE), "rev-parse", "HEAD"],
                                capture_output=True, text=True)
        if result.returncode == 0:
            revision = result.stdout.strip()
            working_tree = subprocess.check_output(
                ["git", "-C", str(HERE), "status", "--short", "--", str(source)],
                text=True).splitlines()
    (staging / "build.json").write_text(json.dumps({
        "source": str(source), "near_data_compaction": mode,
        "revision": revision, "working_tree": working_tree,
        "binary_sha256": fingerprints,
    }, indent=2) + "\n")


def deploy(staging, fingerprints):
    def install(node):
        binary = "Server" if node == MEMORY_NODE else "ycsbc"
        relative = Path("build") / binary
        bundle = io.BytesIO()
        with tarfile.open(fileobj=bundle, mode="w") as archive:
            for path in (Path("connection.conf"), Path("scripts"), relative):
                archive.add(staging / path, arcname=str(path))
        remote(node, "mkdir", "-p", staging)
        remote(node, "tar", "-xf", "-", "-C", staging, input=bundle.getvalue())
        result = remote(node, "sha256sum", staging / relative, capture_output=True, text=True)
        if result.stdout.split()[0] != fingerprints[binary]:
            raise ValueError(f"Binary checksum mismatch on {node}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(install, (MEMORY_NODE, *NODES[:-1])))


def read_csv(node, path):
    if node == CONTROLLER:
        try:
            return path.read_text()
        except FileNotFoundError:
            return ""
    quoted = shlex.quote(str(path))
    return remote(node, "sh", "-c", f"if test -f {quoted}; then cat {quoted}; fi",
                  capture_output=True, text=True).stdout


def rows_from_text(raw):
    return list(csv.DictReader(raw[:raw.rfind("\n") + 1].splitlines()))


def one_second_rates(rows, duration=DURATION):
    rates = {}
    for row in rows:
        elapsed = float(row["elapsed_seconds"])
        second = round(elapsed)
        interval = float(row["interval_seconds"])
        if not (1 <= second <= duration and abs(elapsed - second) < 0.5 and interval >= 0.8):
            continue
        rate = float(row["ops_per_second"])
        if second in rates or not math.isfinite(rate) or rate < 0:
            raise ValueError(f"Invalid or duplicate throughput at second {second}")
        rates[second] = rate
    return rates


def report(name, samples, last_second):
    rates = [one_second_rates(samples[node]) for node in NODES]
    for second in range(last_second + 15, DURATION + 1, 15):
        if not all(second in node for node in rates):
            break
        values = [node[second] for node in rates]
        by_node = " | ".join(f"{node} {rate:,.0f}" for node, rate in zip(NODES, values))
        print(f"{name} {second:4d}s | {by_node} | total {sum(values):,.0f} ops/s", flush=True)
        last_second = second
    return last_second


def save_samples(output, samples):
    columns = next((list(rows[0]) for rows in samples.values() if rows), None)
    if columns is None:
        return
    with (output / "throughput-all.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=["node", *columns])
        writer.writeheader()
        for node, rows in samples.items():
            writer.writerows(dict(row, node=node) for row in rows)


def remove_runtime(run_dir, summary):
    """Remove only the finished run after copying its results to the controller."""
    if not summary.get("cleanup_complete"):
        print(f"Process cleanup incomplete, retaining {run_dir} on all nodes", file=sys.stderr)
        return
    if (summary.get("run") != run_dir.name
            or not re.fullmatch(r"[0-9]{8}-[0-9]{6}-[0-9a-f]{8}", run_dir.name)
            or run_dir.parent.name != "runtime"):
        raise ValueError(f"Unexpected runtime directory: {run_dir}")

    # Use the same checks on each node, including the controller.
    script = """
import shutil
import sys
from pathlib import Path

path = Path(sys.argv[1])
if path.resolve() != path or path.is_symlink() or (path.parent / 'active.json').exists():
    raise RuntimeError(f'Unsafe or active runtime directory: {path}')
if path.exists():
    shutil.rmtree(path)
"""
    failures = []
    for node in (MEMORY_NODE, *NODES):
        try:
            if node == CONTROLLER:
                subprocess.run([sys.executable, "-c", script, run_dir], check=True)
            else:
                remote(node, "python3", "-c", script, run_dir)
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"{node} runtime cleanup failed: {exc}", file=sys.stderr)
            failures.append(node)
    if failures:
        raise OSError(f"Could not remove {run_dir} on {', '.join(failures)}")
    print(f"Removed temporary run {run_dir.name} on all nodes", flush=True)


def run_variant(name, staging, output, config, finite=False):
    launcher = [sys.executable, str(staging / "scripts/flexcomp_cluster.py")]
    logfile = output / "controller.log"
    samples = {node: [] for node in NODES}
    last_second = 0
    run_dir = None
    case = "01-{}-{}-t{}".format(config["distributions"][0], config["workloads"][0], config["threads"][0]) if finite else CASE
    with logfile.open("w") as log, ThreadPoolExecutor(max_workers=4) as pool:
        process = subprocess.Popen([*launcher, "run"], cwd=staging, env=environment(config),
                                   stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            if finite:
                process.wait()
                match = re.search(r"^Run: ([\w-]+)$", logfile.read_text(), re.MULTILINE)
                if match:
                    run_dir = staging / "runtime" / match[1]
            else:
                while True:
                    finished = process.poll() is not None
                    if run_dir is None:
                        match = re.search(r"^Run: ([\w-]+)$", logfile.read_text(), re.MULTILINE)
                        if match:
                            run_dir = staging / "runtime" / match[1]
                    if run_dir:
                        source = run_dir / case / "work/throughput.csv"
                        pending = {node: pool.submit(read_csv, node, source) for node in NODES}
                        for node, future in pending.items():
                            try:
                                samples[node] = rows_from_text(future.result())
                            except (OSError, subprocess.SubprocessError) as exc:
                                if finished and process.returncode == 0:
                                    raise
                                print(f"{name} {node} throughput fetch: {exc}", file=sys.stderr)
                        last_second = report(name, samples, last_second)
                    if finished:
                        break
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        pass
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait()
            if not finite:
                save_samples(output, samples)
            if run_dir is None:
                match = re.search(r"^Run: ([\w-]+)$", logfile.read_text(), re.MULTILINE)
                if match:
                    run_dir = staging / "runtime" / match[1]
            if run_dir:
                for file in ("parameters.json", "summary.json"):
                    source = run_dir / file
                    if source.exists():
                        shutil.copy2(source, output / file)
                saved_summary = output / "summary.json"
                if saved_summary.exists():
                    remove_runtime(run_dir, json.loads(saved_summary.read_text()))

    if process.returncode != 0 or run_dir is None:
        raise RuntimeError(f"{name} exited with code {process.returncode}; see {logfile}")
    summary = json.loads((output / "summary.json").read_text())
    if not summary["success"] or not summary["cleanup_complete"]:
        raise RuntimeError(f"{name} did not complete successfully; see {logfile}")
    if not finite:
        read_total(output / "throughput-all.csv")


def stop_stale_clients(staging):
    script = staging / "scripts/flexcomp_cluster.py"
    payload = base64.urlsafe_b64encode(json.dumps({}).encode()).decode()
    launcher = [sys.executable, str(script), "_node", "kill-stale-clients", payload]
    def stop_on_node(node):
        command = launcher if node == CONTROLLER else [*SSH, node, shlex.join(launcher)]
        return subprocess.run(command, check=True, timeout=35,
                              capture_output=True, text=True)

    with ThreadPoolExecutor(max_workers=len(NODES)) as pool:
        results = list(pool.map(stop_on_node, NODES))
    for result in results:
        if result.stdout.strip():
            print(result.stdout.strip(), flush=True)


def run_second(output, systems):
    if socket.gethostname().split(".")[0] != CONTROLLER:
        raise RuntimeError(f"Run benchmarks from {CONTROLLER}")
    if output.exists() and any(output.iterdir()):
        raise RuntimeError(f"Output directory is not empty: {output}")
    output.mkdir(parents=True, exist_ok=True)
    builds = {}
    for name in systems:
        staging = BUILD_ROOT / name
        manifest = staging / "build.json"
        if not manifest.is_file():
            raise RuntimeError(f"Missing {manifest}; run ./build.sh first")
        build_info = json.loads(manifest.read_text())
        if (build_info["near_data_compaction"] != VARIANTS[name]
                or build_info["binary_sha256"] != binary_checksums(staging)):
            raise RuntimeError(f"{name} build does not match {manifest}; run ./build.sh again")
        if (staging / "runtime/active.json").exists():
            raise RuntimeError(f"{name} has an active run under {staging}")
        builds[name] = build_info["binary_sha256"]

    case_index = 0
    for workload in SECOND_RUN_WORKLOADS:
        for name in systems:
            if case_index:
                print(f"Waiting 60 seconds before {name} {workload}", flush=True)
                time.sleep(60)
            case_index += 1
            staging = BUILD_ROOT / name
            destination = output / name / workload
            destination.mkdir(parents=True)
            deploy(staging, builds[name])
            stop_stale_clients(staging)
            config = configuration(name)
            config.update({"threads": [60], "workloads": [workload],
                           "distributions": ["zipfian"], "preload": 100000000,
                           "transactions": 100000000,
                           "transactions_by_workload": {
                               "insert-only": 80000000,
                               "update-only": 100000000,
                               "read-only": 100000000,
                               "scan-only": 1000000,
                           },
                           "run_seconds": 0, "post_run_seconds": 0,
                           "timeout": 86400, "stop_after_run_stats": True,
                           "release_after_run_stats": True,
                           "disable_throughput_log": True})
            shutil.copy2(staging / "build.json", destination / "build.json")
            print(f"Running {name} {workload}; controller log: {destination / 'controller.log'}", flush=True)
            run_variant(name, staging, destination, config, finite=True)
            params_file = destination / "parameters.json"
            params = json.loads(params_file.read_text())
            params["near_data_compaction"] = VARIANTS[name]
            params_file.write_text(json.dumps(params, indent=2) + "\n")
            run_summary = json.loads((destination / "summary.json").read_text())
            client_rows = next(iter(run_summary["cases"]))["clients"].values()
            if len([row for row in client_rows if row.get("run_mops") is not None]) != len(NODES):
                raise RuntimeError(f"Missing final throughput/latency results for {name} {workload}")
            print(f"Completed {name} {workload}", flush=True)

    plot_finite(output, output / "throughput-latency-2x2.pdf")


def read_total(csv_file):
    samples = {node: [] for node in NODES}
    with csv_file.open(newline="") as stream:
        for row in csv.DictReader(stream):
            samples[row["node"]].append(row)
    rates = {node: one_second_rates(rows) for node, rows in samples.items()}
    seconds = range(1, DURATION + 1)
    for node, points in rates.items():
        missing = set(seconds) - points.keys()
        if missing:
            raise ValueError(f"{csv_file}: {node} missing {len(missing)} seconds, first {min(missing)}")
    return [sum(rates[node][second] for node in NODES) / 1e6 for second in seconds]


def plot(data_dir, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    series = {}
    for name in VARIANTS:
        folder = data_dir / name
        csv_file = folder / "throughput-all.csv"
        if not csv_file.exists():
            csv_file = folder / CASE / csv_file.name
        series[name] = read_total(csv_file)
    plt.rcParams.update({"font.family": "DejaVu Sans", "axes.spines.top": False,
                         "pdf.fonttype": 42})
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), sharex=True, sharey=True)
    fig.subplots_adjust(left=0.105, right=0.947, bottom=0.135, top=0.93,
                        wspace=0.17, hspace=0.23)
    upper = max(8.75, max(max(values) for values in series.values()) * 1.12)
    for ax, (name, values) in zip(axes.flat, series.items()):
        average = sum(values) / DURATION
        ax.plot(range(1, DURATION + 1), values, color="#17648a", linewidth=0.65)
        ax.axhline(average, color="#ae4b25", linestyle=(0, (5, 3)), linewidth=1.05)
        ax.annotate(f"{average:.2f} MOPS", xy=(0.98, average),
                    xycoords=ax.get_yaxis_transform(), xytext=(0, 4),
                    textcoords="offset points", ha="right", va="bottom",
                    fontsize=20, color="#8f3c1d",
                    bbox=dict(facecolor="white", edgecolor="none", alpha=0.95, pad=1.5))
        label = "Disaggre-RocksDB" if name == "RocksDB" else name
        ax.set_title(label, fontsize=20, fontweight="bold", pad=6)
        ax.set(xlim=(0, DURATION), ylim=(0, upper))
        ax.set_xticks(range(0, DURATION + 1, 500))
        ax.set_yticks(range(0, int(upper) + 1, 2))
        ax.grid(color="#d8e1e8", linewidth=0.6)
        ax.set_axisbelow(True)
        ax.tick_params(labelsize=22)
    fig.supylabel("Throughput (MOPS)", x=0.012, y=0.533, fontsize=24)
    fig.supxlabel("Elapsed Time (s)", x=0.526, y=0.015, fontsize=24)
    fig.savefig(output)
    plt.close(fig)
    print(output, flush=True)


def build_all(jobs):
    for name, mode in VARIANTS.items():
        staging = BUILD_ROOT / name
        if (staging / "runtime/active.json").exists():
            raise RuntimeError(f"{name} has an active run under {staging}")
        source = HERE / ("FlexComp" if name == "FlexComp" else "baselines")
        print(f"Building {name} (NEARDATACOMPACTION={mode}) in {staging}", flush=True)
        try:
            build(source, staging, mode, jobs)
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f"{name} build failed; see {staging / 'build.log'}") from exc


def run_all(output, systems, finite=False):
    if socket.gethostname().split(".")[0] != CONTROLLER:
        raise RuntimeError(f"Run benchmarks from {CONTROLLER}")
    builds = {}
    for name in systems:
        mode = VARIANTS[name]
        if not finite and configuration(name)["run_seconds"] != DURATION:
            raise ValueError(f"Expected run_seconds={DURATION} in configs/{name}.json")
        staging = BUILD_ROOT / name
        if (staging / "runtime/active.json").exists():
            raise RuntimeError(f"{name} has an active run under {staging}")
        manifest = staging / "build.json"
        if not manifest.is_file():
            raise RuntimeError(f"Missing {manifest}; run ./build.sh first")
        config = json.loads(manifest.read_text())
        if config["near_data_compaction"] != mode or config["binary_sha256"] != binary_checksums(staging):
            raise RuntimeError(f"{name} build does not match {manifest}; run ./build.sh again")
        builds[name] = config["binary_sha256"]
    existing = [name for name in systems if (output / name).exists()]
    if existing:
        raise RuntimeError(f"Output already contains {', '.join(existing)}: {output}")
    output.mkdir(parents=True, exist_ok=True)
    print(f"Results: {output}", flush=True)
    failures = []
    for index, name in enumerate(systems):
        if index:
            print(f"Waiting 60 seconds before {name}", flush=True)
            with (output / "cooldown.log").open("a") as log:
                for phase in ("before", "after"):
                    if phase == "after":
                        time.sleep(60)
                    log.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {phase} cooldown for {name}\n")
                    log.flush()
                    try:
                        snapshot = remote(MEMORY_NODE, "free", "-m", capture_output=True, text=True)
                        log.write(snapshot.stdout)
                    except (OSError, subprocess.SubprocessError) as exc:
                        log.write(f"Memory snapshot failed: {exc}\n")
        mode = VARIANTS[name]
        destination = output / name
        destination.mkdir()
        staging = BUILD_ROOT / name
        config = configuration(name)
        if finite:
            config.update({"threads": [60], "workloads": list(SECOND_WORKLOADS),
                           "distributions": ["zipfian"], "preload": 100000000,
                           "transactions": 100000000,
                           "transactions_by_workload": {
                               "insert-only": 100000000,
                               "update-only": 100000000,
                               "read-only": 100000000,
                               "scan-only": 1000000,
                           },
                           "run_seconds": 0,
                           "post_run_seconds": 0, "timeout": 86400})
            if name == "FlexComp":
                config["stop_after_run_stats"] = True
        shutil.copy2(staging / "build.json", destination / "build.json")
        deploy(staging, builds[name])
        print(f"Running {name}; controller log: {destination / 'controller.log'}", flush=True)
        try:
            run_variant(name, staging, destination, config, finite=finite)
        except RuntimeError as exc:
            summary = destination / "summary.json"
            if not summary.exists() or not json.loads(summary.read_text()).get("cleanup_complete"):
                raise
            failures.append(name)
            print(str(exc), file=sys.stderr, flush=True)
        finally:
            effective = destination / "parameters.json"
            if effective.exists():
                params = json.loads(effective.read_text())
                params["near_data_compaction"] = mode
                effective.write_text(json.dumps(params, indent=2) + "\n")
    if failures:
        raise RuntimeError(f"Failed systems: {', '.join(failures)}")


def finite_stats(data_dir):
    stats = {workload: {} for workload in SECOND_WORKLOADS}
    for name in VARIANTS:
        for workload in SECOND_WORKLOADS:
            source_workload = workload
            stage = "run"
            summary_file = data_dir / name / source_workload / "summary.json"
            summary = json.loads(summary_file.read_text())
            case = summary["cases"][0]
            if not summary.get("success") or not summary.get("cleanup_complete") or not case.get("success"):
                raise ValueError(f"{name} {source_workload}: case did not complete successfully")
            clients = list(case["clients"].values())
            throughput_key = stage + "_mops"
            latency_key = stage + "_avg_latency_us"
            if len(clients) != len(NODES) or any(
                    not client.get("success") or client.get("returncode") != 0
                    or not isinstance(client.get(throughput_key), (int, float))
                    or not isinstance(client.get(latency_key), (int, float))
                    for client in clients):
                raise ValueError(f"{name} {workload}: summary lacks valid {stage.upper()} metrics")
            if any(not math.isfinite(client[key]) or client[key] < 0
                   for client in clients for key in (throughput_key, latency_key)):
                raise ValueError(f"{name} {workload}: invalid {stage.upper()} metrics")
            stats[workload][name] = {
                "throughput_mops": sum(client[throughput_key] for client in clients),
                "latency_us": sum(client[latency_key] for client in clients) / len(clients),
                "measurement_stage": stage.upper(),
                "source_workload": source_workload,
                "source_summary": str(summary_file),
            }
    return stats


def plot_finite(data_dir, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import ScalarFormatter

    stats = finite_stats(data_dir)
    labels = ["Disaggre-RocksDB" if name == "RocksDB" else name for name in VARIANTS]
    workloads = list(SECOND_WORKLOADS)
    plt.rcParams.update({"font.family": "DejaVu Sans", "axes.spines.top": False,
                         "pdf.fonttype": 42})
    fig, axes = plt.subplots(1, 2, figsize=(13.8, 5.6))
    colors = ["#17648a", "#d28b26", "#668c3c", "#ae4b25"]
    import numpy as np
    positions = np.arange(len(workloads))
    width = 0.8 / len(VARIANTS)
    for ax, key, ylabel in zip(axes, ("throughput_mops", "latency_us"),
                                  ("Throughput (MOPS)", "Average latency (us, log scale)")):
        bars_by_system = []
        for index, name in enumerate(VARIANTS):
            values = [stats[workload][name][key] for workload in workloads]
            bars_by_system.append(ax.bar(positions + (index - 1.5) * width, values,
                                         width=width, color=colors[index], label=labels[index]))
        ax.set_ylabel(ylabel, fontsize=16)
        ax.set_xticks(positions, ["Insert", "Update", "Read", "Scan"])
        ax.tick_params(axis="x", labelsize=12)
        ax.tick_params(axis="y", labelsize=12)
        ax.grid(axis="y", color="#d8e1e8", linewidth=0.6)
        ax.set_axisbelow(True)
        if key == "latency_us":
            ax.set_yscale("log")
            ax.yaxis.set_major_formatter(ScalarFormatter())
            minimum = min(stats[workload][name][key] for workload in workloads for name in VARIANTS)
            maximum = max(stats[workload][name][key] for workload in workloads for name in VARIANTS)
            ax.set_ylim(minimum * 0.5, maximum * 2)
        else:
            ax.margins(y=0.18)
        for bars in bars_by_system:
            for bar in bars:
                value = bar.get_height()
                precision = 2
                rotation = 0
                if key == "latency_us":
                    precision = 1
                elif value < 1:
                    precision = 3
                    rotation = 90
                label = f"{value:.{precision}f}"
                ax.annotate(label,
                            (bar.get_x() + bar.get_width() / 2, value),
                            xytext=(0, 4), textcoords="offset points", ha="center",
                            va="bottom", fontsize=8, rotation=rotation)
    handles, legend_labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, legend_labels, fontsize=11, ncol=4, loc="upper center",
               bbox_to_anchor=(0.5, 0.99), frameon=False)
    fig.subplots_adjust(left=0.075, right=0.98, bottom=0.14, top=0.84, wspace=0.27)
    fig.savefig(output)
    if output.suffix.lower() == ".pdf":
        fig.savefig(output.with_suffix(".png"), dpi=180)
    (data_dir / "throughput-latency.json").write_text(json.dumps(stats, indent=2) + "\n")
    plt.close(fig)
    print(output, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("build", "run", "plot", "plot-second", "second", "all"))
    destination = parser.add_mutually_exclusive_group()
    destination.add_argument("--output", type=Path, help="explicit experiment directory")
    destination.add_argument("--result-name",
                             help="store or read results under results/NAME/<experiment>")
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--systems", nargs="+", choices=tuple(VARIANTS),
                        help="run only these systems, in the standard order")
    args = parser.parse_args()
    if args.result_name is not None:
        if args.command == "build":
            parser.error("--result-name is for running or plotting experiments")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", args.result_name):
            parser.error("Use a name starting with a letter or digit, followed by letters, digits, '.', '_' or '-'")
        experiment = ("microbenchmark" if args.command in ("second", "plot-second")
                      else "sustained-update")
        args.output = HERE / "results" / args.result_name / experiment
        if args.output.resolve() != args.output:
            parser.error("Named result directories must not contain symbolic links")
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    if args.systems and args.command != "run":
        parser.error("--systems is available only with run")
    if args.command == "plot":
        if args.output:
            directory = args.output.resolve()
            plot(directory, directory / "throughput-total-2x2.pdf")
        else:
            plot(HERE / "reference", HERE / "throughput-total-2x2.pdf")
        return
    if args.command == "plot-second":
        directory = (args.output or HERE / "reference" / "operations").resolve()
        plot_finite(directory, directory / "throughput-latency-2x2.pdf")
        return
    if args.command == "second":
        if args.systems:
            parser.error("--systems is not available with second")
        output = (args.output or HERE / "results" / (time.strftime("%Y%m%d-%H%M%S") + "-60t" )).resolve()
        BUILD_ROOT.mkdir(exist_ok=True)
        with (BUILD_ROOT / "ae.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError("An AE build or run is already in progress") from exc
            run_second(output, list(VARIANTS))
        return
    output = (args.output or HERE / "results" / time.strftime("%Y%m%d-%H%M%S")).resolve()
    if args.command == "all":
        import matplotlib  # Check plotting dependencies before a long run.
    BUILD_ROOT.mkdir(exist_ok=True)
    with (BUILD_ROOT / "ae.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("An AE build or run is already in progress") from exc
        if args.command in ("build", "all"):
            build_all(args.jobs)
        if args.command in ("run", "all"):
            run_all(output, [name for name in VARIANTS if not args.systems or name in args.systems])
        if args.command == "all":
            plot(output, output / "throughput-total-2x2.pdf")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(f"AE failed: {exc}")
    except KeyboardInterrupt:
        sys.exit(130)
