#!/bin/bash

# Benchmark Test 2/4: Filter & Transform (supports both datasets)
# Usage: ./benchmark_filter_transform.sh <experiment_num> <run_num> <dataset> <pattern> <fields>
# Example: ./benchmark_filter_transform.sh 2 1 dataset1.csv "Regulatory" "1,2,3"
# Example: ./benchmark_filter_transform.sh 4 1 dataset2.csv "Traffic" "1,2,3"

if [ "$#" -ne 5 ]; then
    echo "Usage: $0 <experiment_num> <run_num> <dataset> <pattern> <fields>"
    echo ""
    echo "Experiments:"
    echo "  Exp 2: Dataset1 + Filter&Transform    ./benchmark_filter_transform.sh 2 1 dataset1.csv 'Regulatory' '1,2,3'"
    echo "  Exp 4: Dataset2 + Filter&Transform    ./benchmark_filter_transform.sh 4 1 dataset2.csv 'Traffic' '1,2,3'"
    echo ""
    echo "Run each experiment 3 times (run_num = 1, 2, 3)"
    exit 1
fi

EXP_NUM=$1
RUN_NUM=$2
DATASET=$3
PATTERN=$4
FIELDS=$5
INPUT_RATE=100  # Fixed for benchmark consistency

# Generate output filenames with experiment and run number
OUTPUT_FILE="exp${EXP_NUM}_run${RUN_NUM}_output.txt"
RESULT_FILE="exp${EXP_NUM}_run${RUN_NUM}_result.txt"
METRICS_FILE_LOCAL="exp${EXP_NUM}_run${RUN_NUM}_metrics.json"

echo "========================================="
echo "Benchmark: Filter & Transform Application"
echo "Experiment: $EXP_NUM  Run: $RUN_NUM"
echo "Dataset: $DATASET"
echo "Pattern: $PATTERN"
echo "Fields: $FIELDS"
echo "Input Rate: $INPUT_RATE tuples/sec"
echo "========================================="

INTRODUCER="fa25-cs425-0201.cs.illinois.edu"

# Upload dataset to HyDFS
echo "[1] Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET" 2>/dev/null
echo "✓ Dataset uploaded"

# Delete old output file if exists
echo "[2] Cleaning up old output files..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete $OUTPUT_FILE" 2>/dev/null || true

# Run RainStorm job (autoscaling disabled for consistent benchmarking)
echo "[3] Starting RainStorm Filter & Transform job..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN\" transform_fields \"$FIELDS\" $DATASET $OUTPUT_FILE 1 0 $INPUT_RATE 5 10"
echo "✓ Job submitted"

# Wait based on dataset size
if [[ "$DATASET" == "dataset1.csv" ]]; then
    WAIT_TIME=45  # 3001 lines / 100 tuples/sec + buffer
else
    WAIT_TIME=100  # 9000 lines / 100 tuples/sec + buffer
fi

echo "[4] Waiting for job to complete ($WAIT_TIME seconds)..."
sleep $WAIT_TIME

# Download result
echo "[5] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get $OUTPUT_FILE $RESULT_FILE" 2>/dev/null
scp saik2@$INTRODUCER:mp4-g02/$RESULT_FILE . 2>/dev/null

# Get metrics file and rename it
echo "[6] Fetching metrics file..."
REMOTE_METRICS=$(ssh saik2@$INTRODUCER "cd mp4-g02 && ls -t rainstorm_metrics_*.json 2>/dev/null | head -1")
if [ -n "$REMOTE_METRICS" ]; then
    scp saik2@$INTRODUCER:mp4-g02/$REMOTE_METRICS "$METRICS_FILE_LOCAL" 2>/dev/null
    echo "✓ Metrics saved as: $METRICS_FILE_LOCAL"
    
    # Display key metrics
    echo ""
    echo "========================================="
    echo "PERFORMANCE METRICS - Exp $EXP_NUM Run $RUN_NUM"
    echo "========================================="
    cat "$METRICS_FILE_LOCAL" | python3 -c "
import sys, json
data = json.load(sys.stdin)
print(f\"Processing Time: {data['total_processing_time_ms']} ms\")
print(f\"Throughput: {data['throughput_tuples_per_sec']:.2f} tuples/sec\")
print(f\"Total Tuples: {data['total_tuples_emitted']}\")
" 2>/dev/null || cat "$METRICS_FILE_LOCAL"
else
    echo "⚠ No metrics file found"
fi

# Verify results
if [ -f "$RESULT_FILE" ]; then
    LINE_COUNT=$(wc -l < "$RESULT_FILE" | tr -d ' ')
    echo ""
    echo "[7] Results: $LINE_COUNT lines saved to $RESULT_FILE"
else
    echo "⚠ Results file not found"
fi

echo ""
echo "✓ Experiment $EXP_NUM Run $RUN_NUM completed!"
echo "Files: $METRICS_FILE_LOCAL, $RESULT_FILE"
