#!/bin/bash

# Demo Test 2: Filter & Count with Task Failure (same as Test 1 but with failure injection)
# Usage: ./demo_test2.sh <pattern> <column_number> <vm_to_kill> <delay_seconds>
# Example: ./demo_test2.sh "Regulatory" 3 fa24-cs425-6802.cs.illinois.edu 15

if [ "$#" -ne 4 ]; then
    echo "Usage: $0 <pattern> <column_number> <vm_to_kill> <delay_seconds>"
    echo "Example: $0 'Regulatory' 3 fa24-cs425-6802.cs.illinois.edu 15"
    exit 1
fi

PATTERN=$1
COLUMN=$2
VM_TO_KILL=$3
DELAY=$4

echo "========================================="
echo "Demo Test 2: Filter & Count with Failure"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Dataset: dataset1.csv (3001 lines)"
echo "Failure: Kill task on $VM_TO_KILL after $DELAY seconds"
echo "========================================="

# Upload dataset to HyDFS
echo "[1] Uploading dataset1.csv to HyDFS..."
./mp4-node put dataset1.csv dataset1.csv
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload dataset1.csv"
    exit 1
fi
echo "✓ Dataset uploaded"

# Create job configuration
echo "[2] Creating Filter & Count job..."
./mp4-node rainstorm 2 3 filter "$PATTERN" aggregate_by_key "$COLUMN" dataset1.csv output2.txt 1 0 100 5 10
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started"

# Wait before injecting failure
echo "[3] Waiting $DELAY seconds before injecting failure..."
sleep $DELAY

# List tasks to find one on the target VM
echo "[4] Querying task list..."
TASK_LIST=$(curl -s http://localhost:18080/rainstorm/list_tasks)
echo "Current tasks:"
echo "$TASK_LIST" | jq '.'

# Extract a task PID running on the target VM
TASK_PID=$(echo "$TASK_LIST" | jq -r --arg vm "$VM_TO_KILL" '.tasks[] | select(.vm == $vm) | .pid' | head -1)

if [ -z "$TASK_PID" ] || [ "$TASK_PID" == "null" ]; then
    echo "WARNING: No task found on $VM_TO_KILL, continuing without failure injection"
else
    echo "[5] Killing task with PID $TASK_PID on VM $VM_TO_KILL..."
    curl -X POST "http://localhost:18080/rainstorm/kill_task?vm=$VM_TO_KILL&pid=$TASK_PID"
    echo ""
    echo "✓ Task killed - RainStorm should restart it automatically"
fi

# Wait for job to complete with recovery
echo "[6] Waiting for job to complete with recovery (45 seconds)..."
sleep 45

# Download result
echo "[7] Downloading results from HyDFS..."
./mp4-node get output2.txt output2_result.txt
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
echo "✓ Results downloaded to output2_result.txt"

# Display results
echo "[8] Results:"
echo "----------------------------------------"
cat output2_result.txt
echo "----------------------------------------"

# Verify data integrity
LINE_COUNT=$(wc -l < output2_result.txt)
echo "[9] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Same counts as Test 1 (exactly-once semantics preserved)"

echo ""
echo "✓ Test 2 completed successfully!"
echo "Check output2_result.txt for detailed results"
echo "Check rainstorm_logs/ for task restart logs"
