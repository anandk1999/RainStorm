#!/bin/bash

# Robustness Test 2: Multiple Failures Recovery Test
# Usage: ./robustness_test2.sh <pattern> <column_number> <delay_seconds>
# Example: ./robustness_test2.sh "Regulatory" 3 10

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <pattern> <column_number> <delay_seconds>"
    echo "Example: $0 'Regulatory' 3 10"
    exit 1
fi

PATTERN=$1
COLUMN=$2
DELAY=$3

echo "========================================="
echo "Robustness Test 2: Multiple Failures Recovery"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Dataset: dataset1.csv (3001 lines)"
echo "Failure 1: Kill a 'filter' task after $DELAY seconds"
echo "Failure 2: Kill another 'filter' task after another $DELAY seconds"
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
echo "[2] Creating Filter & Count job..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" dataset1.csv output_robust2.txt 1 0 100 5 10"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started"

# Function to kill a task
kill_filter_task() {
    echo "Querying task list to find a 'filter' task..."
    TASK_LIST=$(ssh saik2@$INTRODUCER "curl -s http://localhost:18080/rainstorm/list_tasks")
    INTRODUCER_IP=$(ssh saik2@$INTRODUCER "hostname -I | awk '{print \$1}'")
    
    # Find a victim that is NOT the introducer
    TARGET_VICTIM=$(echo "$TASK_LIST" | jq -r --arg intro_ip "$INTRODUCER_IP" '.[] | select(.op_exe == "filter" and (.vm | contains($intro_ip) | not)) | "\(.vm) \(.pid)"' | head -1)
    
    if [ -z "$TARGET_VICTIM" ]; then
        echo "WARNING: No suitable 'filter' task found! Trying any filter task..."
        TARGET_VICTIM=$(echo "$TASK_LIST" | jq -r '.[] | select(.op_exe == "filter") | "\(.vm) \(.pid)"' | head -1)
    fi

    if [ -z "$TARGET_VICTIM" ]; then
        echo "WARNING: No 'filter' task found! Cannot inject failure."
        return 1
    fi

    VM_TO_KILL=$(echo "$TARGET_VICTIM" | awk '{print $1}')
    TASK_PID=$(echo "$TARGET_VICTIM" | awk '{print $2}')
    
    echo "Killing 'filter' task with PID $TASK_PID on VM $VM_TO_KILL..."
    ssh saik2@$INTRODUCER "curl -X POST \"http://$VM_TO_KILL/rainstorm/kill_task?vm=$VM_TO_KILL&pid=$TASK_PID\"" 2>&1 || echo "Note: Worker may have exited"
    echo "✓ Task kill signal sent"
}

# First Failure
echo "[3] Waiting $DELAY seconds before first failure..."
sleep $DELAY
echo "[4] Injecting First Failure..."
kill_filter_task

# Second Failure
echo "[5] Waiting $DELAY seconds before second failure..."
sleep $DELAY
echo "[6] Injecting Second Failure..."
kill_filter_task

# Wait for job to complete with recovery
echo "[7] Waiting for job to complete with recovery (60 seconds)..."
sleep 60

# Download result
echo "[8] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output_robust2.txt output_robust2_result.txt"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
scp saik2@$INTRODUCER:mp4-g02/output_robust2_result.txt .
echo "✓ Results downloaded to output_robust2_result.txt"

# Display results (aggregated)
echo "[9] Results (Aggregated):"
echo "----------------------------------------"
sort -t, -k1,1 -k2,2nr output_robust2_result.txt | awk -F, '!seen[$1]++' > output_robust2_final.txt
cat output_robust2_final.txt
echo "----------------------------------------"

# Verify data integrity
LINE_COUNT=$(wc -l < output_robust2_final.txt)
echo "[10] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Same counts as Test 1 (exactly-once semantics preserved)"

echo ""
echo "✓ Robustness Test 2 completed!"
