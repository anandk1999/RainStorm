#!/usr/bin/env python3
import json
import matplotlib.pyplot as plt
import sys
import os
import numpy as np
import glob

def load_metrics(filepath):
    """Load metrics from a JSON file."""
    if not os.path.exists(filepath):
        print(f"Warning: File {filepath} not found.")
        return None
    try:
        with open(filepath, 'r') as f:
            return json.load(f)
    except Exception as e:
        print(f"Error loading {filepath}: {e}")
        return None

def get_average_metrics(system, exp_name, runs=3):
    """Calculate average metrics across multiple runs."""
    throughputs = []
    processing_times = []
    
    for i in range(1, runs + 1):
        filename = f"experiment_results/{system}_{exp_name}_run{i}.json"
        metrics = load_metrics(filename)
        if metrics:
            throughputs.append(metrics['throughput_tuples_per_sec'])
            processing_times.append(metrics['total_processing_time_ms'] / 1000.0)
    
    if not throughputs:
        return 0, 0, 0, 0
    
    avg_throughput = np.mean(throughputs)
    std_throughput = np.std(throughputs)
    avg_time = np.mean(processing_times)
    std_time = np.std(processing_times)
    
    return avg_throughput, std_throughput, avg_time, std_time

def plot_comparison(exp_name, title, output_file):
    """Generate comparison plots for a single experiment."""
    rs_tp, rs_tp_std, rs_time, rs_time_std = get_average_metrics("RainStorm", exp_name)
    spark_tp, spark_tp_std, spark_time, spark_time_std = get_average_metrics("Spark", exp_name)

    if rs_tp == 0 and spark_tp == 0:
        print(f"Skipping plot for {exp_name} due to missing data.")
        return

    labels = ['RainStorm', 'Spark Streaming']
    throughput = [rs_tp, spark_tp]
    throughput_err = [rs_tp_std, spark_tp_std]
    processing_time = [rs_time, spark_time]
    time_err = [rs_time_std, spark_time_std]

    x = np.arange(len(labels))
    width = 0.35

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

    # Plot Throughput
    rects1 = ax1.bar(x, throughput, width, yerr=throughput_err, capsize=5, color=['#1f77b4', '#ff7f0e'])
    ax1.set_ylabel('Throughput (tuples/sec)')
    ax1.set_title(f'{title}\nThroughput (Avg of 3 runs)')
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.bar_label(rects1, padding=3, fmt='%.1f')

    # Plot Processing Time
    rects2 = ax2.bar(x, processing_time, width, yerr=time_err, capsize=5, color=['#1f77b4', '#ff7f0e'])
    ax2.set_ylabel('Processing Time (seconds)')
    ax2.set_title(f'{title}\nTotal Duration (Avg of 3 runs)')
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels)
    ax2.bar_label(rects2, padding=3, fmt='%.1f')

    fig.tight_layout()
    plt.savefig(output_file)
    print(f"Generated plot: {output_file}")

def main():
    print("Generating performance comparison plots...")
    
    # Experiment 1: Dataset1 + Filter&Count
    plot_comparison("Exp1_FC_D1", "Exp 1: Dataset1 + Filter & Count", "benchmark_exp1.png")

    # Experiment 2: Dataset1 + Filter&Transform
    plot_comparison("Exp2_FT_D1", "Exp 2: Dataset1 + Filter & Transform", "benchmark_exp2.png")

    # Experiment 3: Dataset2 + Filter&Count
    plot_comparison("Exp3_FC_D2", "Exp 3: Dataset2 + Filter & Count", "benchmark_exp3.png")

    # Experiment 4: Dataset2 + Filter&Transform
    plot_comparison("Exp4_FT_D2", "Exp 4: Dataset2 + Filter & Transform", "benchmark_exp4.png")

if __name__ == "__main__":
    main()
