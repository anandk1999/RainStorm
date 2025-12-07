#!/bin/bash

# RainStorm Benchmark: Filter & Count
# Usage: ./rainstorm_filter_count.sh <dataset> <pattern> <column>
# Example: ./rainstorm_filter_count.sh dataset1.csv "Regulatory" 3

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <dataset> <pattern> <column>"
    exit 1
fi

DATASET=$1
PATTERN=$2
COLUMN=$3
INTRODUCER="fa25-cs425-0201.cs.illinois.edu"

echo "========================================="
echo "RainStorm Benchmark: Filter & Count"
echo "Dataset: $DATASET"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "========================================="

# Upload dataset to HyDFS
echo "[1] Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete $DATASET"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"

# Create job
echo "[2] Starting Job..."
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
# Using default rate 10000 (max speed) for benchmarking? Or fixed rate?
# User didn't specify rate for Exp 1/2, but did for Exp 3/4 in previous chats. 
# The user's prompt for this specific request didn't specify rate. 
# I will assume a high rate or the default from previous tests (100).
# Actually, for benchmarking max throughput, we might want higher. 
# But to match Spark, let's stick to 100 or what was used before.
# Wait, previous demo_test1 used 100.
# I'll use 100 for consistency unless specified.
INPUT_RATE=100

ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm $INTRODUCER:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" $DATASET output_fc.txt 1 0 $INPUT_RATE 5 10"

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
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete output_fc.txt"

echo "Done."
