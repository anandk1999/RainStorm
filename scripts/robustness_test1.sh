#!/bin/bash

# Robustness Test 1: High Load Stability Test
# Usage: ./robustness_test1.sh <pattern> <column_number>
# Example: ./robustness_test1.sh "Regulatory" 3

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <pattern> <column_number>"
    echo "Example: $0 'Regulatory' 3"
    exit 1
fi

PATTERN=$1
COLUMN=$2

echo "========================================="
echo "Robustness Test 1: High Load Stability"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Dataset: dataset1.csv (3001 lines)"
echo "Input Rate: 500 tuples/sec (5x normal)"
echo "========================================="

INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
DATASET="dataset1.csv"

# Upload dataset to HyDFS
echo "[1] Uploading dataset1.csv to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload dataset1.csv"
    exit 1
fi
echo "✓ Dataset uploaded"

# Create job configuration
echo "[2] Creating High Load Filter & Count job..."
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" dataset1.csv output_robust1.txt 1 0 500 5 10"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started"

# Wait for job to process (dataset has 3001 lines, at 500 tuples/sec = ~6 seconds + flush)
# Giving it 30 seconds to be safe and allow for backpressure handling
echo "[3] Waiting for job to complete (30 seconds)..."
sleep 30

# Download result
echo "[4] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output_robust1.txt output_robust1_result.txt"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
scp saik2@$INTRODUCER:mp4-g02/output_robust1_result.txt .
echo "✓ Results downloaded to output_robust1_result.txt"

# Display results (aggregated)
echo "[5] Results (Aggregated):"
echo "----------------------------------------"
sort -t, -k1,1 -k2,2nr output_robust1_result.txt | awk -F, '!seen[$1]++' > output_robust1_final.txt
cat output_robust1_final.txt
echo "----------------------------------------"

# Verify data integrity
LINE_COUNT=$(wc -l < output_robust1_final.txt)
echo "[6] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Counts grouped by column $COLUMN for rows matching '$PATTERN'"

echo ""
echo "✓ Robustness Test 1 completed!"
