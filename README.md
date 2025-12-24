# RainStorm: High-Throughput Distributed Stream Processing

![Go Version](https://img.shields.io/badge/go-1.21-blue)
![License](https://img.shields.io/badge/license-MIT-green)
![Build Status](https://img.shields.io/badge/build-passing-brightgreen)

**RainStorm** is a powerful, distributed stream processing engine built from scratch in Go. It provides a robust platform for real-time data analytics, offering features comparable to Apache Spark Streaming, including dynamic autoscaling, fault tolerance, and exactly-once processing guarantees.

---

## 🚀 Key Features

*   **Dynamic Autoscaling**: Automatically scales the number of task runners up or down based on input rate and processing latency, ensuring optimal resource utilization.
*   **Exactly-Once Semantics**: Implements distributed state tracking with barrier snapshots to ensure every tuple is processed exactly once, even in the face of node failures.
*   **Robust Fault Tolerance**:
    *   **Leader Election**: Automatic failover for the Master node.
    *   **Worker Recovery**: Failed worker tasks are instantly rescheduled on healthy nodes.
*   **Flexible Topologies**: Supports arbitrary DAG (Directed Acyclic Graph) topologies for complex processing pipelines (Source → Transform → Aggregation → Sink).
*   **Stateful Processing**: Built-in support for stateful operators (e.g., `Count`, `Window`) using a distributed state store.

---

## 🏗 System Architecture

RainStorm follows a Master-Worker architecture orchestrated over the HyDFS distributed file system.

*   **Leader (Master)**: Manages job scheduling, monitors cluster health (via SWIM), and handles autoscaling decisions.
*   **Worker**: Daemon process running on each node that manages local execution resources.
*   **Task Runner**: Lightweight process execution units that run specific operators (e.g., `Filter`, `Count`).

```mermaid
graph TD
    subgraph "Control Plane"
    Leader[Leader / Scheduler]
    end

    subgraph "Data Plane (Worker Nodes)"
    W1[Worker 1] -->|Spawns| T1[Task: Source]
    W2[Worker 2] -->|Spawns| T2[Task: Filter]
    W3[Worker 3] -->|Spawns| T3[Task: Count]
    end

    Leader -->|Assigns Tasks| W1
    Leader -->|Assigns Tasks| W2
    Leader -->|Assigns Tasks| W3

    T1 -->|Tuple Stream| T2
    T2 -->|Tuple Stream| T3
```

---

## 📊 Performance Benchmarks: RainStorm vs. Spark

We benchmarked RainStorm against Apache Spark Streaming across multiple workloads.

### Throughput Comparison
RainStorm demonstrates competitive throughput, maintaining stability at high input rates.

![Throughput Comparison](./readme/benchmark_throughput_all.png)

### Processing Latency
Low-latency processing is crucial for real-time applications. RainStorm achieves consistent low-latency performance.

![Processing Time Comparison](./readme/benchmark_processing_time_all.png)

*   **Result**: RainStorm matches Spark's performance for standard ETL workloads (Filter/Transform) and offers predictable scaling behavior.

---

## 🛠 Getting Started

### Prerequisites
*   Go 1.21+
*   HyDFS Cluster (MP3) running
*   `hosts.txt` configured

### 1. Build and Deploy
```bash
# Compile and sync all binaries to the cluster
./scripts/build_all.sh
./scripts/cluster.sh setup
```

### 2. Start the Cluster
```bash
# Start Master and Workers
./scripts/cluster.sh start
```

### 3. Submit a Job
Use the `rainstorm` CLI to submit a job.

**Example: Filter & Count with Autoscaling**
```bash
# Runs a Source -> Filter -> Count -> Sink pipeline
# Autoscaling enabled (true), Input Rate: 100 tuples/sec
./client -cmd rainstorm <leader_ip>:18080 \
    2 3 \
    filter "Regulatory" \
    count "" \
    dataset1.csv output.csv \
    false true \
    100 50 150
```

| Parameter | Value | Description |
| :--- | :--- | :--- |
| `2` | Stages | Number of operator stages (Filter, Count) |
| `3` | Tasks | Initial tasks per stage |
| `false` | Exactly-Once | Disable for lower latency (At-Least-Once) |
| `true` | Autoscale | Enable dynamic scaling |
| `100` | Rate | Source generation rate (tuples/sec) |

---

## 🧪 Demo Scenarios

We provide pre-packaged scripts to verify core system capabilities:

| Script | Scenario | Verified Feature |
| :--- | :--- | :--- |
| `demo_test1.sh` | **Basic Pipeline** | Verifies basic streaming correctness (Source -> Output). |
| `demo_test2.sh` | **Reliability** | Kills a task process mid-job to verify **Exactly-Once** recovery. |
| `demo_test3.sh` | **Autoscaling** | Varies input load to demonstrate dynamic scale-up and scale-down. |

---

## 📁 Project Structure

*   `rainstorm/`: Core stream processing engine (Master, Worker, Schedulers).
*   `hydfs/`: Underlying distributed file system for reliable storage.
*   `detectors/`: Failure detection module (SWIM).
*   `spark_apps/`: Reference Spark implementations for benchmarking.
*   `experiment_results/`: Raw JSON data from performance runs.
