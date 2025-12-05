#!/bin/bash

# Demo Test 4: Show exactly-once HyDFS log file for a task
# Usage: ./demo_test4.sh [job_id] [task_type]
# Example: ./demo_test4.sh 1733416200 filter

echo "=============================================="
echo "Demo Test 4: Exactly-Once Log File Inspection"
echo "=============================================="

INTRODUCER="fa25-cs425-0201.cs.illinois.edu"

# Step 1: List all tasks to find task IDs
echo "[1] Fetching current task list from leader..."
TASK_LIST=$(ssh saik2@$INTRODUCER "curl -s http://localhost:18080/rainstorm/list_tasks")
echo "Available tasks:"
echo "$TASK_LIST" | jq -r '.[] | "\(.task_id) | \(.op_exe) | \(.vm)"'
echo ""

# Step 2: Get the job ID from task names (format: task-<jobID>-<stage>-<num>)
if [ -n "$1" ]; then
    JOB_ID=$1
else
    # Extract job ID from first task
    JOB_ID=$(echo "$TASK_LIST" | jq -r '.[0].task_id' | sed 's/task-\([0-9]*\)-.*/\1/')
fi
echo "[2] Using Job ID: $JOB_ID"

# Step 3: Determine which task to show
if [ -n "$2" ]; then
    TASK_TYPE=$2
else
    TASK_TYPE="filter"
fi

# Find a filter task (or specified type)
TARGET_TASK=$(echo "$TASK_LIST" | jq -r --arg type "$TASK_TYPE" '.[] | select(.op_exe == $type) | .task_id' | head -1)

if [ -z "$TARGET_TASK" ]; then
    echo "No $TASK_TYPE task found. Using first available task..."
    TARGET_TASK=$(echo "$TASK_LIST" | jq -r '.[0].task_id')
fi

echo "[3] Target task: $TARGET_TASK"
echo ""

# Step 4: Fetch the HyDFS log file for this task
# There are two possible log file formats:
#   1. task-<taskID>.log - checkpoint snapshots (from task_runner)
#   2. log-<taskID> - processed tuple IDs (from worker)

echo "=============================================="
echo "Fetching Exactly-Once Log Files from HyDFS"
echo "=============================================="
echo ""

# Log format 1: Checkpoint snapshots
echo ">>> Checkpoint Log (task-${TARGET_TASK}.log):"
echo "-------------------------------------------"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get task-${TARGET_TASK}.log /tmp/eo_checkpoint.log 2>/dev/null" && \
ssh saik2@$INTRODUCER "cat /tmp/eo_checkpoint.log 2>/dev/null | head -20" || echo "(No checkpoint log found)"
echo ""

# Log format 2: Processed tuple IDs
echo ">>> Processed Tuples Log (log-${TARGET_TASK}):"
echo "-------------------------------------------"
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get log-${TARGET_TASK} /tmp/eo_processed.log 2>/dev/null" && \
ssh saik2@$INTRODUCER "cat /tmp/eo_processed.log 2>/dev/null | head -20" || echo "(No processed log found)"
echo ""

# Stats
echo "=============================================="
echo "Log File Statistics"
echo "=============================================="
CHECKPOINT_LINES=$(ssh saik2@$INTRODUCER "wc -l < /tmp/eo_checkpoint.log 2>/dev/null" || echo "0")
PROCESSED_LINES=$(ssh saik2@$INTRODUCER "wc -l < /tmp/eo_processed.log 2>/dev/null" || echo "0")
echo "Checkpoint entries: $CHECKPOINT_LINES"
echo "Processed tuples logged: $PROCESSED_LINES"
echo ""

echo "=============================================="
echo "How to Explain This to the TA"
echo "=============================================="
cat << 'EXPLANATION'
The exactly-once log file on HyDFS contains:

1. CHECKPOINT ENTRIES (task-<id>.log):
   - JSON records with checkpoint_id, task_id, processed_ids array
   - Written periodically when barrier checkpoints pass through
   - Contains the complete set of processed tuple IDs at checkpoint time

2. PROCESSED ENTRIES (log-<id>):  
   - Simple "PROCESSED <tuple_id>" lines
   - Appended to HyDFS as tuples are processed
   - Used on task restart to rebuild the processedIDs set

On restart:
- Task reads log-<id> from HyDFS (replayLog function)
- Populates processedIDs map with previously seen tuple IDs
- When duplicate tuple arrives, it's found in processedIDs → rejected

This is how HyDFS provides exactly-once: durable storage of processed
tuple IDs that survives task failures.
EXPLANATION

echo ""
echo "✓ Test 4 inspection complete!"
