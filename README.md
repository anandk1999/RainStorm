# MP4-G02 — RainStorm Stream Processing System

This repository contains our RainStorm distributed stream processing implementation, built on top of HyDFS (MP3) and the failure detector (MP2).

## Quick Start

### 1. Compile the Code

```bash
# Build all binaries (main server, client, task_runner)
./scripts/build_all.sh

# Or manually:
go build -o mp4-g02 .
go build -o client .
go build -o task_runner ./cmd/task_runner/
```

### 2. Deploy to Cluster

```bash
# Sync code and binaries to all VMs
./scripts/cluster.sh setup
```

### 3. Start the Cluster

```bash
# Start all nodes (VM1 is introducer/leader)
./scripts/cluster.sh start

# Start with specific number of VMs (e.g., 5)
./scripts/cluster.sh start 5
```

### 4. Stop the Cluster

```bash
./scripts/cluster.sh stop
```

---

## Running RainStorm Jobs

### Command Format

```bash
./client -cmd rainstorm <introducer_addr> \
    <Nstages> <Ntasks_per_stage> \
    <op1_exe> <op1_args> ... \
    <hydfs_src_file> <hydfs_dest_file> \
    <exactly_once> <autoscale_enabled> \
    [INPUT_RATE] [LW] [HW]
```

### Parameters

| Parameter | Description |
|-----------|-------------|
| `Nstages` | Number of processing stages (1-3) |
| `Ntasks_per_stage` | Number of parallel tasks per stage |
| `op_exe` | Operator executable name (filter, transform, count, etc.) |
| `op_args` | Arguments for the operator |
| `hydfs_src_file` | Input file in HyDFS |
| `hydfs_dest_file` | Output file in HyDFS |
| `exactly_once` | Enable exactly-once semantics (true/false) |
| `autoscale_enabled` | Enable autoscaling (true/false) |
| `INPUT_RATE` | Source input rate (tuples/sec) - required if autoscale=true |
| `LW` | Low watermark for scaling down |
| `HW` | High watermark for scaling up |

### Example: Filter & Transform (grep + replace)

```bash
# 2-stage pipeline: filter lines containing "Traffic", then transform
./client -cmd rainstorm 172.22.94.193:18080 \
    2 3 \
    filter "Traffic" \
    transform "old_pattern" "new_pattern" \
    dataset2.csv output.csv \
    true false
```

### Example: Filter & Count with Autoscaling

```bash
# 2-stage pipeline with autoscaling enabled
./client -cmd rainstorm 172.22.94.193:18080 \
    2 3 \
    filter "Regulatory" \
    count "" \
    dataset1.csv output.csv \
    false true \
    100 50 150
```

---

## Demo Scripts

Pre-configured demo tests are available in `scripts/`:

```bash
# Demo Test 1: Basic RainStorm job
./scripts/demo_test1.sh

# Demo Test 2: Exactly-once semantics with task failure
./scripts/demo_test2.sh

# Demo Test 3: Autoscaling demo
./scripts/demo_test3.sh
```

---

## Monitoring & Debugging

### List Active Tasks

```bash
./client -cmd list_tasks <introducer_addr>
```

### Kill a Specific Task (for failure testing)

```bash
./client -cmd kill_task <vm_addr> <pid>
```

### View Logs

```bash
# Grep logs across cluster for specific patterns
./scripts/cluster.sh logs "ERROR|FAILED|panic"

# View task-specific logs (on any VM)
cat rainstorm_logs/task_*.log
```

### Distributed Log Query (MP1)

```bash
./client -cmd grep_logs "pattern"
```

---

## Running Benchmarks (RainStorm vs Spark)

### Run All Experiments

```bash
./run_experiments.sh
```

This runs 4 experiments × 3 runs each for both RainStorm and Spark:
- Exp1: Dataset1 + Filter & Count
- Exp2: Dataset1 + Filter & Transform
- Exp3: Dataset2 + Filter & Count
- Exp4: Dataset2 + Filter & Transform

### Generate Plots

```bash
python3 scripts/plot_metrics.py
```

Output: `benchmark_exp1.png`, `benchmark_exp2.png`, etc.

---

## Project Structure

```
mp4-g02/
├── main.go                 # Main server (MP2 + MP3 + MP4)
├── cmd/
│   └── task_runner/        # Task runner process
├── rainstorm/
│   ├── master.go           # Leader/scheduler logic
│   ├── worker.go           # Worker task management
│   ├── operators.go        # Built-in operators
│   ├── types.go            # Data structures
│   └── cli.go              # CLI parser
├── hydfs/                  # HyDFS (MP3)
├── detectors/              # Failure detector (MP2)
├── logquerier/             # Log querier (MP1)
├── scripts/                # Cluster management & tests
├── spark_apps/             # Spark Streaming applications
├── experiment_results/     # Benchmark JSON results
└── hosts.txt               # Cluster VM hostnames
```

---

## HyDFS Commands (MP3)

```bash
# Create a file in HyDFS
./client -cmd create <local_file> <hydfs_file>

# Get a file from HyDFS
./client -cmd get <hydfs_file> <local_file>

# Append to a file
./client -cmd append <local_file> <hydfs_file>

# Merge replicas
./client -cmd merge <hydfs_file>

# List file locations
./client -cmd ls <hydfs_file>

# List local store
./client -cmd liststore
```

---

## Membership Commands (MP2)

```bash
# List all members
./client -cmd list_mem

# List members with ring IDs
./client -cmd list_mem_ids

# Show current node info
./client -cmd list_self

# Leave the group voluntarily
./client -cmd leave
```

---
