#!/bin/bash

# RainStorm Benchmark: Filter & Transform
# Usage: ./rainstorm_filter_transform.sh <dataset> <pattern> <fields>
# Example: ./rainstorm_filter_transform.sh dataset1.csv "Regulatory" "1,2,3"

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <dataset> <pattern> <fields>"
    exit 1
fi

DATASET=$1
PATTERN=$2
FIELDS=$3
INTRODUCER="fa25-cs425-0201.cs.illinois.edu"

echo "========================================="
echo "RainStorm Benchmark: Filter & Transform"
echo "Dataset: $DATASET"
echo "Pattern: $PATTERN"
echo "Fields: $FIELDS"
echo "========================================="

# Upload dataset to HyDFS
echo "[1] Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete $DATASET"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"

# Create job
echo "[2] Starting Job..."
INPUT_RATE=100
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm $INTRODUCER:18080 2 3 filter \"pattern=$PATTERN\" transform_fields \"$FIELDS\" $DATASET output_ft.txt 1 0 $INPUT_RATE 5 10"

if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start job"
    exit 1
fi

# Run for 60 seconds
echo "[3] Running for 60 seconds..."
sleep 60

# Download metrics
echo "[4] Downloading metrics..."
METRICS_FILE=$(ssh saik2@$INTRODUCER "ls mp4-g02/rainstorm_metrics_*.json | head -n 1")
if [ -n "$METRICS_FILE" ]; then
    scp saik2@$INTRODUCER:$METRICS_FILE rainstorm_metrics.json
    ssh saik2@$INTRODUCER "rm $METRICS_FILE"
    echo "✓ Metrics saved to rainstorm_metrics.json"
else
    echo "WARNING: No metrics file found"
fi

# Cleanup output
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete output_ft.txt"

echo "Done."
