#!/usr/bin/env python3
import json
import matplotlib.pyplot as plt
import sys
import os
import numpy as np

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

def plot_consolidated_metric(metric_type, experiments, output_file):
    """Generate a single consolidated plot for a specific metric across all experiments."""
    
    # Data collection
    labels = [exp_label for _, exp_label in experiments]
    rs_means = []
    rs_stds = []
    spark_means = []
    spark_stds = []
    
    for exp_code, _ in experiments:
        rs_tp, rs_tp_std, rs_time, rs_time_std = get_average_metrics("RainStorm", exp_code)
        spark_tp, spark_tp_std, spark_time, spark_time_std = get_average_metrics("Spark", exp_code)
        
        if metric_type == "throughput":
            rs_means.append(rs_tp)
            rs_stds.append(rs_tp_std)
            spark_means.append(spark_tp)
            spark_stds.append(spark_tp_std)
            ylabel = 'Throughput (tuples/sec)'
            title = 'Throughput Comparison (RainStorm vs Spark)'
        else:
            rs_means.append(rs_time)
            rs_stds.append(rs_time_std)
            spark_means.append(spark_time)
            spark_stds.append(spark_time_std)
            ylabel = 'Processing Time (seconds)'
            title = 'Processing Time Comparison (RainStorm vs Spark)'

    x = np.arange(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(12, 6))
    
    rects1 = ax.bar(x - width/2, rs_means, width, yerr=rs_stds, label='RainStorm', capsize=5, color='#1f77b4')
    rects2 = ax.bar(x + width/2, spark_means, width, yerr=spark_stds, label='Spark Streaming', capsize=5, color='#ff7f0e')

    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.legend()

    ax.bar_label(rects1, padding=3, fmt='%.1f')
    ax.bar_label(rects2, padding=3, fmt='%.1f')

    fig.tight_layout()
    plt.savefig(output_file)
    print(f"Generated plot: {output_file}")

def main():
    print("Generating consolidated performance plots...")
    
    experiments = [
        ("Exp1_FC_D1", "Exp 1\n(FilterCount D1)"),
        ("Exp2_FT_D1", "Exp 2\n(FilterTransform D1)"),
        ("Exp3_FC_D2", "Exp 3\n(FilterCount D2)"),
        ("Exp4_FT_D2", "Exp 4\n(FilterTransform D2)")
    ]

    # Plot 1: Throughput
    plot_consolidated_metric("throughput", experiments, "benchmark_throughput_all.png")

    # Plot 2: Processing Time
    plot_consolidated_metric("processing_time", experiments, "benchmark_processing_time_all.png")

if __name__ == "__main__":
    main()
