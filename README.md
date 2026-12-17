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

The microbenchmark measures Insert, Update, Read, and Scan throughput and average latency using YCSB, with 60 worker threads per compute node. Each case first loads 100 million records with 400-byte values across four compute nodes. Update and Read then execute 100 million operations. The packaged Insert case executes 80 million operations, matching the final archived run. Scan executes 1 million operations to shorten evaluation time.

The goal is to demonstrate improved write-intensive performance while maintaining read and scan performance comparable to the baselines. We expect a moderate improvement in Insert throughput, a substantial improvement in Update throughput, and competitive Read and Scan performance. Throughput is summed across the four compute nodes, and average latency is averaged across nodes. The latency chart uses a logarithmic y-axis.

![Microbenchmark throughput and average latency](reference/operations/throughput-latency-2x2.png)

### Sustained Update

This experiment measures aggregate throughput over a 1,800-second update-only workload, following a 100-million-record load. It uses five worker threads per compute node and four compute nodes.

The goal is to demonstrate that FlexComp sustains relatively stable throughput under prolonged write pressure, supporting the claim that its performance gains persist as deferred maintenance becomes necessary. We expect higher average throughput than the baselines and relatively stable performance throughout the run. Each panel shows one-second aggregate throughput samples and the average over the full interval.

![Sustained update throughput](reference/throughput-total-2x2.png)

## 3. Deployment and Dependencies

We can provide access to our evaluation servers, where deployment, dependency installation, and compilation have already been completed. To request access, leave your SSH public key in the Comments section of the HotCRP submission. Users of these servers can proceed directly to Section 5.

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

Run the commands below from the repository root on the controller. The systems run sequentially, with a 60-second cooldown between cases.

### Microbenchmark

```bash
python3 throughput_ae.py second --output results/microbenchmark
```

The runner executes all four systems and workloads, then automatically generates the throughput and latency bar charts. Results are saved under `results/microbenchmark/<system>/<workload>/`. The output directory also contains `throughput-latency.json`, `throughput-latency-2x2.pdf`, and its PNG preview. Refer to Section 2 for the expected results.

To regenerate the charts from this run, use the following command.

```bash
python3 throughput_ae.py plot-second --output results/microbenchmark
```

To plot the archived final results, run `python3 throughput_ae.py plot-second`. The archived Insert results come from the final 80-million-operation insert run, and Update, Read, and Scan come from the preceding successful full run.

### Sustained Update

```bash
./run.sh --output results/sustained-update
./plot.sh --output results/sustained-update
```

Results are saved under `results/sustained-update/<system>/`, including throughput CSVs, parameters, and completion summaries. The generated figure is `results/sustained-update/throughput-total-2x2.pdf`. The four update phases take two hours in total, plus loading, cooldown, and post-run observation. Refer to Section 2 for the expected results.

To plot the archived final results, run `./plot.sh`. This writes `throughput-total-2x2.pdf` at the repository root. The archived dLSM run has complete 1,800-second throughput samples from all four compute nodes, while its completion summary records the earlier launcher's exit-evidence timeout.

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
| `build/<system>/` | Generated binaries, build logs, and node-local runtime logs |
| `results/<run>/` | Collected experiment results and generated figures |

The source trees retain their license files. Generated `build/` and `results/` directories are excluded from Git.
