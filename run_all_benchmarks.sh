#!/bin/bash

# Master script to run all benchmarks and generate plots
# Usage: ./run_all_benchmarks.sh

echo "========================================================"
echo "Starting Comprehensive Benchmark Suite"
echo "========================================================"
echo "This script will run:"
echo "1. RainStorm Test 1 (Filter & Count)"
echo "2. Spark Test 1 (Filter & Count)"
echo "3. RainStorm Test 3 (Filter & Transform)"
echo "4. Spark Test 3 (Filter & Transform)"
echo "5. Generate Comparison Plots"
echo "========================================================"

# Ensure scripts are executable
chmod +x scripts/demo_test1.sh
chmod +x scripts/spark_demo_test1.sh
chmod +x scripts/demo_test3.sh
chmod +x scripts/spark_demo_test3.sh
chmod +x scripts/plot_metrics.py

# 1. RainStorm Test 1
echo ""
echo ">>> Running RainStorm Test 1..."
./scripts/demo_test1.sh "Regulatory" 3
if [ $? -ne 0 ]; then
    echo "ERROR: RainStorm Test 1 failed"
    exit 1
fi

# 2. Spark Test 1
echo ""
echo ">>> Running Spark Test 1..."
./scripts/spark_demo_test1.sh "Regulatory" 3
if [ $? -ne 0 ]; then
    echo "ERROR: Spark Test 1 failed"
    exit 1
fi

# 3. RainStorm Test 3
echo ""
echo ">>> Running RainStorm Test 3..."
# Pattern="Traffic", Rate=200, LW=50, HW=150
./scripts/demo_test3.sh "Traffic" 200 50 150
if [ $? -ne 0 ]; then
    echo "ERROR: RainStorm Test 3 failed"
    exit 1
fi

# 4. Spark Test 3
echo ""
echo ">>> Running Spark Test 3..."
# Same parameters as RainStorm Test 3
./scripts/spark_demo_test3.sh "Traffic" 200 50 150
if [ $? -ne 0 ]; then
    echo "ERROR: Spark Test 3 failed"
    exit 1
fi

# 5. Generate Plots
echo ""
echo ">>> Generating Comparison Plots..."
python3 scripts/plot_metrics.py
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to generate plots"
    exit 1
fi

echo ""
echo "========================================================"
echo "Benchmark Suite Completed Successfully!"
echo "========================================================"
echo "Results:"
echo "- RainStorm Metrics: rainstorm_metrics_1.json, rainstorm_metrics_3.json"
echo "- Spark Metrics:     spark_metrics_1.json, spark_metrics_3.json"
echo "- Comparison Plots:  benchmark_test1.png, benchmark_test3.png"
echo "========================================================"
