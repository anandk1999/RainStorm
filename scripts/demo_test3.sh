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

# Upload dataset to HyDFS via introducer
INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
DATASET="dataset2.csv"

echo "[1] Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete $DATASET"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload $DATASET"
    exit 1
fi
echo "✓ Dataset uploaded"

# Delete output file if it exists (to prevent appending)
echo "[1.5] Deleting old output file output3.txt..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete output3.txt" || true


# Create job with autoscaling enabled
# Stage 1: filter by pattern, Stage 2: transform (extract fields 1-3)
# Command format matches demo_test2 (rainstorm localhost:18080 ...)
echo "[2] Creating Filter & Transform job with autoscaling..."
JOB_CMD="cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN\" transform_fields \"1,2,3\" $DATASET output3.txt 1 1 $INPUT_RATE $LOW_WATERMARK $HIGH_WATERMARK"
JOB_OUTPUT=$(ssh saik2@$INTRODUCER "$JOB_CMD")
echo "$JOB_OUTPUT"

JOB_ID=$(echo "$JOB_OUTPUT" | grep -o "job-[0-9]*-[0-9]*")
if [ -z "$JOB_ID" ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started with autoscaling enabled (ID: $JOB_ID)"

# Monitor autoscaling behavior (every 5 seconds for 60 seconds)
echo "[3] Monitoring autoscaling (every 5 seconds for 60 seconds)..."
for i in {1..12}; do
    ELAPSED=$((i * 5))
    echo "--- At $ELAPSED seconds ---"
    TASK_LIST=$(ssh saik2@$INTRODUCER "curl -s http://localhost:18080/rainstorm/list_tasks")
    if [ -z "$TASK_LIST" ] || [ "$TASK_LIST" = "null" ]; then
        echo "No task info returned"
    else
        TASK_COUNT=$(echo "$TASK_LIST" | jq 'length')
        echo "Active tasks: $TASK_COUNT"
        echo "$TASK_LIST" | jq -r '.[] | "\(.task_id) on \(.vm) (PID \(.pid))"'
    fi
    sleep 5
done

# Wait a bit for job to finish
echo "[4] Waiting for job to complete (additional 30 seconds)..."
sleep 30

# Download result
echo "[5] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output3.txt output3_result.txt"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
scp saik2@$INTRODUCER:mp4-g02/output3_result.txt .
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
ssh saik2@$INTRODUCER "cd mp4-g02 && grep 'AUTOSCALE' \$(ls -t rainstorm_logs/leader_*.log 2>/dev/null | head -1) 2>/dev/null | tail -10" || echo "No leader log found or no autoscale events"

# Download metrics
echo ""
echo "[9] Downloading metrics..."
METRICS_FILE="rainstorm_metrics_${JOB_ID}.json"

# Retry loop for metrics file (wait up to 10 seconds)
FOUND=0
for i in {1..10}; do
    if ssh saik2@$INTRODUCER "[ -f mp4-g02/$METRICS_FILE ]"; then
        FOUND=1
        break
    fi
    echo "Waiting for metrics file... ($i/10)"
    sleep 1
done

if [ $FOUND -eq 1 ]; then
    scp saik2@$INTRODUCER:mp4-g02/$METRICS_FILE rainstorm_metrics_3.json
    if [ $? -eq 0 ]; then
        echo "✓ Metrics downloaded to rainstorm_metrics_3.json"
        echo ""
        echo "[10] Performance Metrics:"
        echo "----------------------------------------"
        cat rainstorm_metrics_3.json
        echo "----------------------------------------"
        
        # Cleanup remote metrics file
        ssh saik2@$INTRODUCER "rm mp4-g02/$METRICS_FILE"
    else
        echo "WARNING: Failed to download metrics file"
    fi
else
    echo "WARNING: Metrics file $METRICS_FILE not found on leader after 10 seconds"
fi

echo ""
echo "✓ Test 3 completed successfully!"
echo "Check output3_result.txt for detailed results"
echo "Check rainstorm_logs/ for autoscaling logs"
echo "Metrics: rainstorm_metrics_3.json"
