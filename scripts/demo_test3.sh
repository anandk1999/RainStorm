#!/bin/bash

# Demo Test 3: Filter & Transform with Autoscaling (dataset2.csv)
# Usage: ./demo_test3.sh <pattern> <input_rate> <low_watermark> <high_watermark>
# Example: ./demo_test3.sh "Traffic" 200 50 150

if [ "$#" -ne 4 ]; then
    echo "Usage: $0 <pattern> <input_rate> <low_watermark> <high_watermark>"
    echo "Example: $0 'Traffic' 200 50 150"
    exit 1
fi

PATTERN=$1
INPUT_RATE=$2
LOW_WATERMARK=$3
HIGH_WATERMARK=$4

echo "========================================="
echo "Demo Test 3: Filter & Transform with Autoscaling"
echo "Pattern: $PATTERN"
echo "Dataset: dataset2.csv (9000 lines)"
echo "Input Rate: $INPUT_RATE tuples/sec"
echo "Low Watermark: $LOW_WATERMARK tuples/sec"
echo "High Watermark: $HIGH_WATERMARK tuples/sec"
echo "========================================="

# Upload dataset to HyDFS
echo "[1] Uploading dataset2.csv to HyDFS..."
./mp4-node put dataset2.csv dataset2.csv
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload dataset2.csv"
    exit 1
fi
echo "✓ Dataset uploaded"

# Create job configuration with autoscaling enabled
echo "[2] Creating Filter & Transform job with autoscaling..."
# Stage 1: Filter by pattern
# Stage 2: Transform (extract fields 1-3)
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
./mp4-node rainstorm 2 2 filter "$PATTERN" transform_fields "1,2,3" dataset2.csv output3.txt 1 1 $INPUT_RATE $LOW_WATERMARK $HIGH_WATERMARK
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started with autoscaling enabled"

# Monitor autoscaling behavior
echo "[3] Monitoring autoscaling (every 5 seconds for 60 seconds)..."
for i in {1..12}; do
    ELAPSED=$((i * 5))
    echo "--- At $ELAPSED seconds ---"
    TASK_LIST=$(curl -s http://localhost:18080/rainstorm/list_tasks)
    TASK_COUNT=$(echo "$TASK_LIST" | jq '.tasks | length')
    echo "Active tasks: $TASK_COUNT"
    echo "$TASK_LIST" | jq -r '.tasks[] | "\(.task_id) on \(.vm) (PID \(.pid))"'
    sleep 5
done

# Wait for job to complete
echo "[4] Waiting for job to complete (additional 30 seconds)..."
sleep 30

# Download result
echo "[5] Downloading results from HyDFS..."
./mp4-node get output3.txt output3_result.txt
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
echo "✓ Results downloaded to output3_result.txt"

# Display sample results
echo "[6] Sample Results (first 20 lines):"
echo "----------------------------------------"
head -20 output3_result.txt
echo "----------------------------------------"

# Verify data
LINE_COUNT=$(wc -l < output3_result.txt)
echo "[7] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Filtered rows with only 3 fields (columns 1-3)"

# Check autoscaling logs
echo "[8] Checking autoscaling activity in leader logs..."
LEADER_LOG=$(ls -t rainstorm_logs/leader_*.log 2>/dev/null | head -1)
if [ -n "$LEADER_LOG" ]; then
    echo "Leader log: $LEADER_LOG"
    echo "Autoscale events:"
    grep "AUTOSCALE" "$LEADER_LOG" | tail -10
else
    echo "No leader log found"
fi

echo ""
echo "✓ Test 3 completed successfully!"
echo "Check output3_result.txt for detailed results"
echo "Check rainstorm_logs/ for autoscaling logs"
