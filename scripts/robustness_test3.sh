#!/bin/bash

# Robustness Test 3: Mixed Workload (Autoscaling + High Load)
# Usage: ./robustness_test3.sh <pattern> <input_rate>
# Example: ./robustness_test3.sh "Traffic" 300

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <pattern> <input_rate>"
    echo "Example: $0 'Traffic' 300"
    exit 1
fi

PATTERN=$1
INPUT_RATE=$2

echo "========================================="
echo "Robustness Test 3: Mixed Workload"
echo "Pattern: $PATTERN"
echo "Input Rate: $INPUT_RATE tuples/sec"
echo "Autoscaling: ENABLED"
echo "Dataset: dataset2.csv (Large dataset)"
echo "========================================="

INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
DATASET="dataset2.csv"

# Upload dataset to HyDFS
echo "[1] Uploading dataset2.csv to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload dataset2.csv"
    exit 1
fi
echo "✓ Dataset uploaded"

# Delete output file if it exists
echo "[1.5] Deleting old output file output_robust3.txt..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete output_robust3.txt" || true


# Create job configuration
echo "[2] Creating Autoscaling Filter & Transform job..."
# Stage 1: Filter by pattern
# Stage 2: Transform fields (1,2,3)
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
# Note: Exactly-once is DISABLED for autoscaling as per spec
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN\" transform_fields \"1,2,3\" dataset2.csv output_robust3.txt 0 1 $INPUT_RATE 100 200"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started"

# Monitor for scaling events
echo "[3] Monitoring for scaling events (45 seconds)..."
echo "Checking task count every 5 seconds..."

for i in {1..9}; do
    sleep 5
    TASK_LIST=$(ssh saik2@$INTRODUCER "curl -s http://localhost:18080/rainstorm/list_tasks")
    TASK_COUNT=$(echo "$TASK_LIST" | jq '. | length')
    echo "Time: ${i}*5s | Total Tasks: $TASK_COUNT"
done

# Wait for completion
echo "[4] Waiting for job to complete (60 seconds)..."
sleep 60

# Download result
echo "[5] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output_robust3.txt output_robust3_result.txt"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
scp saik2@$INTRODUCER:mp4-g02/output_robust3_result.txt .
echo "✓ Results downloaded to output_robust3_result.txt"

# Verify output
LINE_COUNT=$(wc -l < output_robust3_result.txt)
echo "[6] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Check if output contains 3 comma-separated fields"
head -n 5 output_robust3_result.txt

echo ""
echo "✓ Robustness Test 3 completed!"
