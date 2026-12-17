# FlexComp Artifact Evaluation

This artifact reproduces the four-panel figure for aggregate update throughput.
The figure shows one-second samples from a 1,800-second Zipfian update-only run.
Each panel includes the average aggregate throughput over the same window.

| Panel | Source tree | `NEARDATACOMPACTION` |
| --- | --- | ---: |
| Disaggre-RocksDB | `baselines/` | 0 |
| dLSM | `baselines/` | 1 |
| CaaSLSM | `baselines/` | 2 |
| FlexComp | `FlexComp/` | 1 |

Disaggre-RocksDB uses the dLSM build with near-data compaction disabled
and is stored under the `RocksDB` system key. The three baseline modes share the
bundled dLSM source tree. Each build compiles its own `Server` and `ycsbc`.
The build script applies each variant's compaction mode to both
`db/db_impl.cc` and `memory_node/memory_node_keeper.cpp`, so the compute and
memory nodes use the same placement configuration.

## Reproduce the figure from archived data

With Python 3.8+ and Matplotlib 3.4+ installed, from the repository root run:

```bash
./plot.sh
```

This reads the four CSVs in `reference/` and writes
`throughput-total-2x2.pdf` at the repository root. Plotting requires no
RDMA cluster. The archived CSVs contain the final five-thread-per-node run
from December 16, 2026. The dLSM completion summary records the former
five-second exit-evidence timeout, while its CSV contains all 1,800 samples
from each of the four compute nodes.

## Run the experiments

The controller needs Bash, Python 3.8+, CMake 3.16+, Ninja, a C++17 compiler,
and the development packages for libibverbs, NUMA, Snappy, and gperftools
(on Ubuntu, `libibverbs-dev libnuma-dev libsnappy-dev libgoogle-perftools-dev`).
GoogleTest and Google Benchmark sources are included in `third_party/`
inside each source tree. The workers need Python 3, OpenSSH, tar, sha256sum,
compatible runtime libraries and RDMA devices. The memory node also needs
`numactl`.

On Ubuntu, install the controller build dependencies with:

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build python3 \
  libibverbs-dev libnuma-dev libsnappy-dev libgoogle-perftools-dev
```

Install Matplotlib 3.4 or newer for plotting. It can be installed in a virtual
environment with `python3 -m pip install 'matplotlib>=3.4'`.

### Deploy to another cluster

The checked-in cluster settings are specific to the AE cluster. Before running
on a different cluster, configure the controller and its SSH aliases in
`throughput_ae.py` (`NODES`, `CONTROLLER`, and `MEMORY_NODE`), and update the
RDMA address lists in `CONNECTION`. Update `COMPUTES`, `MEMORY_NODE`, and
`EXPECTED_CONFIG` in both source launchers
(`FlexComp/scripts/flexcomp_cluster.py` and
`baselines/scripts/flexcomp_cluster.py`) to match the node IDs, per-node client
IDs, and RDMA addresses. Update each system's resource and workload settings
in `configs/RocksDB.json`, `configs/dLSM.json`, `configs/CaaSLSM.json`, and
`configs/FlexComp.json`. Keep the controller, compute-node, memory-node, and
connection settings consistent across these files.

Set up passwordless SSH from the controller to the memory node and compute
nodes, with their host keys already present in `known_hosts`. The controller
and every worker must have this checkout at the same absolute path, writable
by the benchmark user. The `build/` and `results/` directories are generated
locally and need not be copied from another machine. Run the build command
below on the controller. It builds `Server` and `ycsbc` for all four variants
and the runner deploys the needed binaries and launcher scripts to the worker
nodes when a run starts. Install compatible runtime libraries and RDMA drivers
on the worker nodes, and install `numactl` on the memory node.

The packaged configuration uses `skv-node7` as the controller, `skv-node2`
as the memory node, and `skv-node6`, `skv-node4`, `skv-node3`, and
`skv-node7` as the compute nodes. Passwordless SSH with known host keys
is required from the controller. The runner uploads the relevant
binary and launcher to the same absolute path under the checkout on each
worker, so that path must be writable on each node. To use another cluster,
update the host names, controller, topology and RDMA addresses in
`throughput_ae.py`, both source launchers
(`FlexComp/scripts/flexcomp_cluster.py` and
`baselines/scripts/flexcomp_cluster.py`), and the files in `configs/`
together.

From the repository root on the controller:

```bash
./build.sh --jobs 8
./run.sh --output results/reproduction
./plot.sh --output results/reproduction
```

The four cases run sequentially, with a 60-second pause after cleanup
between cases. Memory-node snapshots before and after each pause are in
`cooldown.log`. Cleanup also stops any surviving `ycsbc` process that
matches the case's binary and working directory, which releases its threads.
A failed case with confirmed cleanup is recorded as a
failure and the remaining cases are attempted. Each uses five workers per compute node,
160 GB on the memory node, 100 million preload records, 1,800 seconds of
updates, and 120 seconds of post-run observation. The update phase alone
takes two hours across the four cases. The runner reports throughput
for all four compute nodes every 15 seconds. Omitting `--output` creates a
timestamped directory under `results/`. To run a subset, pass e.g.
`./run.sh --output results/reproduction --systems CaaSLSM FlexComp`.
An existing results directory can receive additional systems. The runner
refuses to overwrite an existing system subdirectory.

One command for build, run, and plot:

```bash
python3 throughput_ae.py all --output results/reproduction
```

## Run the 60-thread operation comparison

The second experiment reports Insert, Update, Read, and Scan for every system.
Each compute node uses 60 worker threads and the default 400-byte values.
Each case starts a fresh server and loads 100 million records across the four
compute nodes. Insert executes 80 million RUN operations. Update and Read each
execute 100 million RUN operations. Scan executes 1 million RUN operations.

All four chart categories use their respective RUN-stage throughput and average
latency. Aggregate throughput is the sum of the four per-node MOPS measurements.
Average latency is weighted equally across nodes, which each execute the same
number of operations. The summary JSON records the measurement stage and
source case for each bar.

Clients report LOAD and RUN throughput and latency before post-run
synchronization. Clients stay connected until the controller receives RUN
results from all four compute nodes, then the controller releases them together.
Each client flushes its output and exits immediately, bypassing database
teardown. The runner stops the memory server and verifies cleanup before
advancing. It suppresses one-second throughput logging, terminates leftover AE
`ycsbc` processes before each case, and waits 60 seconds between consecutive
cases. The complete matrix contains 16 cases and 15 cooldown intervals.

Build the binaries first if this is a fresh checkout, then run on the
configured controller:

```bash
./build.sh --jobs 8
python3 throughput_ae.py second --output results/operation-comparison
```

The archived final operation-comparison results are in `reference/operations/`.
Regenerate both bar charts from these results with the plotting-only command
below. To plot a new run, pass `--output results/operation-comparison`.

```bash
python3 throughput_ae.py plot-second
```

The archived Insert data comes from the successful 80M-insert run on December
17, 2026. Update, Read, and Scan come from the preceding successful full run on
the same date. Each system/workload directory retains its own parameters,
build manifest, run ID, and completion summary.

The output directory contains a `summary.json` and controller log for each
system/workload pair, plus `throughput-latency.json`,
`throughput-latency-2x2.pdf`, and its PNG preview. The latency chart uses a
logarithmic y-axis labeled in microseconds. The workload and thread settings for this
experiment are selected by the `second` command and do not modify the first
experiment's configuration files.

## Directory layout

| Path | Contents |
| --- | --- |
| `FlexComp/` | FlexComp source snapshot |
| `baselines/` | dLSM source snapshot used for the three baseline builds |
| `configs/` | Archived settings used by the runner |
| `reference/` | Final 5-thread, 1800-second CSVs and `operations/` completion summaries |
| `build/<system>/build/` | Local CMake build directory, including `Server` and `ycsbc` |
| `build/<system>/runtime/` | Launcher state and node-local logs |
| `results/<run>/` | Collected CSVs, configurations, checksums, summaries, and the generated PDF |

The root scripts are the AE entry points. They resolve paths relative to this
checkout. The source trees retain their respective license files. Generated
builds, run results, and the reference PDF are covered by `.gitignore`, so
they are not part of the source checkout.
