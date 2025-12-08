#!/bin/bash

# Demo Test 2: Filter & Count with Task Failure (same as Test 1 but with failure injection)
# Usage: ./demo_test2.sh <pattern> <column_number> <vm_to_kill> <delay_seconds>
# Example: ./demo_test2.sh "Regulatory" 3 fa24-cs425-6802.cs.illinois.edu 15

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <pattern> <column_number> <delay_seconds>"
    echo "Example: $0 'Regulatory' 3 15"
    exit 1
fi

PATTERN=$1
COLUMN=$2
DELAY=$3

echo "========================================="
echo "Demo Test 2: Filter & Count with Failure"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Dataset: dataset1.csv (3001 lines)"
echo "Failure: Will kill a 'filter' task after $DELAY seconds"
echo "========================================="

INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
DATASET="dataset1.csv"

# Upload dataset to HyDFS
echo "[1] Uploading dataset1.csv to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd delete $DATASET"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to upload dataset1.csv"
    exit 1
fi
echo "✓ Dataset uploaded"

# Create job configuration
echo "[2] Creating Filter & Count job..."
JOB_CMD="cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" dataset1.csv output2.txt 1 0 100 5 10"
JOB_OUTPUT=$(ssh saik2@$INTRODUCER "$JOB_CMD")
echo "$JOB_OUTPUT"

JOB_ID=$(echo "$JOB_OUTPUT" | grep -o "job-[0-9]*-[0-9]*")
if [ -z "$JOB_ID" ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started (ID: $JOB_ID)"

# Wait before injecting failure
echo "[3] Waiting $DELAY seconds before injecting failure..."
sleep $DELAY

# List tasks to find a victim
echo "[4] Querying task list to find a 'filter' task..."
# Run curl on the introducer (Master)
TASK_LIST=$(ssh saik2@$INTRODUCER "curl -s http://localhost:18080/rainstorm/list_tasks")
echo "Current tasks:"
echo "$TASK_LIST" | jq '.'

# Dynamically find a filter task (avoid killing tasks on introducer to keep master alive)
# We select a task where op_exe is 'filter' and vm is NOT the introducer
# Get introducer IP first
INTRODUCER_IP=$(ssh saik2@$INTRODUCER "hostname -I | awk '{print \$1}'")
echo "Introducer IP: $INTRODUCER_IP"

TARGET_VICTIM=$(echo "$TASK_LIST" | jq -r --arg intro_ip "$INTRODUCER_IP" '.[] | select(.op_exe == "filter" and (.vm | contains($intro_ip) | not)) | "\(.vm) \(.pid)"' | head -1)

if [ -z "$TARGET_VICTIM" ]; then
    echo "WARNING: No suitable 'filter' task found (excluding introducer)! Trying any filter task..."
    TARGET_VICTIM=$(echo "$TASK_LIST" | jq -r '.[] | select(.op_exe == "filter") | "\(.vm) \(.pid)"' | head -1)
fi

if [ -z "$TARGET_VICTIM" ]; then
    echo "WARNING: No 'filter' task found! Cannot inject failure."
else
    # Split the target victim string into VM and PID
    VM_TO_KILL=$(echo "$TARGET_VICTIM" | awk '{print $1}')
    TASK_PID=$(echo "$TARGET_VICTIM" | awk '{print $2}')
    
    echo "DEBUG: Target VM: '$VM_TO_KILL', Target PID: '$TASK_PID'"

    if [ -z "$VM_TO_KILL" ] || [ -z "$TASK_PID" ]; then
         echo "ERROR: Failed to extract VM or PID from target: '$TARGET_VICTIM'"
    else
        echo "[5] Killing 'filter' task with PID $TASK_PID on VM $VM_TO_KILL..."
        
        # Extract the VM hostname/IP from VM_TO_KILL (format: IP:PORT)
        TARGET_VM_IP=$(echo "$VM_TO_KILL" | cut -d':' -f1)
        TARGET_VM_PORT=$(echo "$VM_TO_KILL" | cut -d':' -f2)
        
        # The kill_task endpoint should be called on the worker that runs the task
        # We need to find the actual VM hostname from the IP
        # For now, send the request to the target VM's control port via the introducer
        ssh saik2@$INTRODUCER "curl -X POST \"http://$VM_TO_KILL/rainstorm/kill_task?vm=$VM_TO_KILL&pid=$TASK_PID\"" 2>&1 || echo "Note: Worker may have exited"
        echo ""
        echo "✓ Task kill signal sent - RainStorm should restart it automatically"
    fi
fi

# Wait for job to complete with recovery
echo "[6] Waiting for job to complete with recovery (60 seconds)..."
sleep 60

# Download result
echo "[7] Downloading results from HyDFS..." # Download and read file in one go to reduce latency
OUTPUT=$(ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output2.txt /tmp/output2_check.txt >/dev/null 2>&1 && cat /tmp/output2_check.txt" || echo "")
if [ -z "$OUTPUT" ]; then
    echo "ERROR: Failed to download results or results are empty"
    exit 1
fi
echo "$OUTPUT" > output2_result.txt
echo "✓ Results downloaded to output2_result.txt"

# Display results (aggregated)
echo "[8] Results (Aggregated):"
echo "----------------------------------------"
# Sort by key, then by count (descending) to get the latest cumulative count if multiple flushes occurred
# Then use awk to print only the first occurrence of each key
sort -t, -k1,1 -k2,2nr output2_result.txt | awk -F, '!seen[$1]++' > output2_final.txt
cat output2_final.txt
echo "----------------------------------------"

# Verify data integrity
LINE_COUNT=$(wc -l < output2_final.txt)
echo "[9] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Same counts as Test 1 (exactly-once semantics preserved)"

echo ""
echo "✓ Test 2 completed successfully!"
echo "Check output2_final.txt for detailed results"
echo "Check rainstorm_logs/ for task restart logs"

# Download metrics
echo ""
echo "[10] Downloading metrics..."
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
    scp saik2@$INTRODUCER:mp4-g02/$METRICS_FILE rainstorm_metrics_2.json
    if [ $? -eq 0 ]; then
        echo "✓ Metrics downloaded to rainstorm_metrics_2.json"
        echo ""
        echo "[11] Performance Metrics:"
        echo "----------------------------------------"
        cat rainstorm_metrics_2.json
        echo "----------------------------------------"
        
        # Cleanup remote metrics file
        ssh saik2@$INTRODUCER "rm mp4-g02/$METRICS_FILE"
    else
        echo "WARNING: Failed to download metrics file"
    fi
else
    echo "WARNING: Metrics file $METRICS_FILE not found on leader after 10 seconds"
fi
