# FlexComp Artifact Evaluation

## 1. Overview

FlexComp is an LSM-based key-value store for write-intensive workloads on disaggregated memory. LSM compaction combines merge sorting with record rewriting, demanding both CPU and network bandwidth. FlexComp introduces logical-to-physical indirection to separate these tasks. Compute nodes merge metadata in parallel and install virtual sorted views, while memory nodes perform deferred data materialization through local memory copies without key comparisons. Fragmentation and garbage conditions determine when materialization runs, trading scan and space overhead for higher write throughput. Implemented atop RocksDB, FlexComp achieves 1.81×–8.85× higher write throughput in the paper's evaluation and scales better with additional writer threads, while maintaining comparable read and range-scan performance.

## 2. Evaluation Goals and Expected Results

This artifact evaluates FlexComp through two experiments against three baselines.

| Baseline | Compaction placement |
| --- | --- |
| Disaggre-RocksDB | Compute-side compaction |
| dLSM | Memory-side compaction |
| CaaSLSM | Dynamically scheduled compaction |

### Microbenchmark

The microbenchmark measures Insert, Update, Read, and Scan throughput and average latency using YCSB, with 60 worker threads per compute node. Each case first loads 100 million records with 400-byte values across four compute nodes. Insert, Update and Read then execute 100 million operations. Scan executes 1 million operations to shorten evaluation time.

The goal is to demonstrate improved write-intensive performance while maintaining read and scan performance comparable to the baselines. We expect a moderate improvement in Insert throughput, a substantial improvement in Update throughput, and competitive Read and Scan performance. Throughput is summed across the four compute nodes, and average latency is averaged across nodes. The latency chart uses a logarithmic y-axis.

![Microbenchmark throughput and average latency](reference/operations/throughput-latency-2x2.png)

### Sustained Update

This experiment measures aggregate throughput over a 1,500-second update-only workload, following a 100-million-record load. It uses five worker threads per compute node and four compute nodes.

The goal is to demonstrate that FlexComp sustains relatively stable throughput under prolonged write pressure, supporting the claim that its performance gains persist as deferred maintenance becomes necessary. We expect higher average throughput than the baselines and relatively stable performance throughout the run. Each panel shows one-second aggregate throughput samples and the average over the full interval.

The reference figure uses the first 1,500 seconds of each archived 1,800-second run.

![Sustained update throughput](reference/throughput-total-2x2.png)

## 3. Deployment and Dependencies

Our evaluation servers already have the dependencies installed and the artifact compiled. To request access, leave your SSH public key in the Comments section of the HotCRP submission or email it to [zhangqingyang@mail.ustc.edu.cn](mailto:zhangqingyang@mail.ustc.edu.cn).

**Only one evaluator can run experiments on the cluster at a time.** Please suggest a time window and include your time zone in the HotCRP Comments so we can coordinate access. On the controller (`skv-node7`), the artifact is in `/home/kvgroup/zqy/FlexComp_AE`. You can go directly to Section 5.

For deployment on your own cluster, clone the repository on the controller.

```bash
git clone https://github.com/QingyangZ/FlexComp_AE.git
cd FlexComp_AE
```

The controller requires Linux, Bash, Python 3.8+, CMake 3.16+, Ninja, a C++17 compiler, and the RDMA, NUMA, Snappy, and gperftools development libraries. On Ubuntu, install the dependencies with the following commands.

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build python3 python3-pip \
  python3-venv openssh-client libibverbs-dev libnuma-dev libsnappy-dev \
  libgoogle-perftools-dev numactl
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install 'matplotlib>=3.4'
```

The worker nodes require Python 3, OpenSSH, tar, sha256sum, compatible runtime libraries, and working RDMA devices. Install `numactl` on the memory node. GoogleTest and Google Benchmark sources are bundled with the artifact.

The supplied cluster uses `skv-node7` as the controller, `skv-node2` as the memory node, and `skv-node6`, `skv-node4`, `skv-node3`, and `skv-node7` as compute nodes. Configure passwordless SSH and known host keys from the controller to the workers. The checkout path must be writable at the same absolute location on every node. The experiment runner deploys the required binaries and launcher scripts automatically.

To use another cluster, update the following settings before compilation.

- In `throughput_ae.py`, update `NODES`, `CONTROLLER`, `MEMORY_NODE`, and `CONNECTION`.
- In both `FlexComp/scripts/flexcomp_cluster.py` and `baselines/scripts/flexcomp_cluster.py`, update `COMPUTES`, `MEMORY_NODE`, `EXPECTED_CONFIG`, and the controller/node-name handling in `require_controller()` and `rpc()`.
- In `configs/*.json`, update the recorded topology, RDMA addresses, memory allocation, and CPU binding to match your cluster. The supplied configuration uses a 160 GB memory-node allocation.

## 4. Compilation

Run the build command from the repository root on the controller.

```bash
./build.sh --jobs 8
```

This compiles separate `Server` and `ycsbc` binaries for all four systems under `build/<system>/build/`. Build logs are saved as `build/<system>/build.log`. The three baselines use the bundled `baselines/` source with compute-side, memory-side, or dynamic compaction placement. FlexComp uses `FlexComp/`.

## 5. Running the Experiments

On the controller, open the repository and choose a unique name for your results. Replace `reviewer7-run1` with your own name for this run. Use letters, digits, dots, underscores, or hyphens, starting with a letter or digit.

```bash
cd /home/kvgroup/zqy/FlexComp_AE  # On the supplied controller
RUN=reviewer7-run1
```

Use the same `RUN` for both experiments and their plots. Each experiment gets a separate directory under `results/$RUN/`. Choose a fresh name when repeating an experiment to avoid overwriting results. You can still use `--output PATH` instead of `--result-name "$RUN"` to specify an experiment directory directly.

The runner prints the current case and its log path. In a second terminal on the controller, run `tail -f` followed by that path. Press Ctrl+C in the **log terminal** to stop following the log. A 60-second pause between cases is normal. After saving the results and confirming that the processes have stopped, the runner removes that case's temporary runtime directory on all five nodes. The controller logs, parameters, and summaries remain in your results directory.

### Microbenchmark

**Allow about 75 minutes for all 16 cases.** Recent runs took about 57 minutes in total, plus 15 one-minute cooldowns and deployment time.

```bash
python3 throughput_ae.py second --result-name "$RUN"
```

Follow `results/$RUN/microbenchmark/<system>/<workload>/controller.log`. For example, the first case uses `RocksDB/insert-only/controller.log` under the microbenchmark directory. While waiting for final measurements, the launcher prints `RUN statistics received from ...; waiting for ...` about every 30 seconds. The same list may repeat during loading and execution. Look for `Completed <system> <workload>` in the original terminal after each case.

The runner generates `throughput-latency.json`, `throughput-latency-2x2.pdf`, and a PNG preview in `results/$RUN/microbenchmark/`. Refer to Section 2 for the expected results. To regenerate the charts, run the following command.

```bash
python3 throughput_ae.py plot-second --result-name "$RUN"
```

To plot the archived final results, run `python3 throughput_ae.py plot-second`. The archived Insert results come from the final 80-million-operation insert run, and Update, Read, and Scan come from the preceding successful full run.

### Sustained Update

**Allow about 2 hours 5 minutes for all four systems.** Each system runs 25 minutes of updates. The estimate includes loading, 120 seconds of post-run observation per system, and cooldowns.

```bash
./run.sh --result-name "$RUN"
./plot.sh --result-name "$RUN"
```

Follow `results/$RUN/sustained-update/<system>/controller.log` for status messages about every 30 seconds while the launcher waits for clients. During the update phase, the original terminal also reports per-node and total throughput at 15-second intervals as samples arrive. Look for increasing elapsed times up to `1500s`. Throughput reports pause during loading, post-run observation, and cooldowns.

Each system's directory contains `throughput-all.csv`, parameters, and a completion summary. The plot is saved as `results/$RUN/sustained-update/throughput-total-2x2.pdf`. Refer to Section 2 for the expected results.

To reproduce the reference figure, run `./plot.sh`. It uses seconds 1–1,500 of the original CSVs for both the traces and averages and writes `throughput-total-2x2.pdf` at the repository root. The archived dLSM run has complete 1,800-second throughput samples from all four compute nodes, while its completion summary records the earlier launcher's exit-evidence timeout.

## 6. Directory Structure

| Path | Contents |
| --- | --- |
| `FlexComp/` | FlexComp source |
| `baselines/` | Shared source for the three baselines |
| `configs/` | Sustained-update configurations |
| `throughput_ae.py` | Build, experiment, aggregation, and plotting entry points |
| `build.sh`, `run.sh`, `plot.sh` | Convenience scripts |
| `reference/<system>/` | Final sustained-update CSVs and metadata |
| `reference/operations/` | Final microbenchmark data and figures |
| `build/<system>/` | Generated binaries, build logs, and temporary node-local runtime files |
| `results/<run>/<experiment>/` | Collected experiment results and generated figures |

The source trees retain their license files. Generated `build/` and `results/` directories are excluded from Git.
