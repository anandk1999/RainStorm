#!/bin/bash

# Demo Test 1: Filter & Count (dataset1.csv with pattern and column parameters)
# Usage: ./demo_test1.sh <pattern> <column_number>
# Example: ./demo_test1.sh "Regulatory" 3

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <pattern> <column_number>"
    echo "Example: $0 'Regulatory' 3"
    exit 1
fi

PATTERN=$1
COLUMN=$2

echo "========================================="
echo "Demo Test 1: Filter & Count Application"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Dataset: dataset1.csv (3001 lines)"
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
# Stage 1: Filter by pattern
# Stage 2: Aggregate by column N (count)
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
JOB_OUTPUT=$(ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" dataset1.csv output1.txt 1 0 100 5 10")
echo "$JOB_OUTPUT"
# Extract job ID from output (format: "Job job-XXXXX-XXXX submitted successfully")
JOB_ID=$(echo "$JOB_OUTPUT" | grep -oE 'job-[0-9]+-[0-9]+')
if [ -z "$JOB_ID" ]; then
    echo "ERROR: Failed to extract job ID from output"
    exit 1
fi
echo "✓ Job started (ID: $JOB_ID)"


# Stream output in real-time (check every 1 second for 30 seconds)
echo "[3] Streaming output in real-time (30 seconds)..."
echo "Watching for new lines being written to output file..."
echo "========================================================"
echo ""

PREV_LINES=0
START_TIME=$(date +%s)
DURATION=30

while [ $(($(date +%s) - START_TIME)) -lt $DURATION ]; do
    # Download file silently
    ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output1.txt /tmp/output1_check.txt" &>/dev/null
    OUTPUT=$(ssh saik2@$INTRODUCER "cat /tmp/output1_check.txt 2>/dev/null" || echo "")
    
    if [ -n "$OUTPUT" ]; then
        CURR_LINES=$(echo "$OUTPUT" | wc -l | tr -d ' ')
        
        # Show only the NEW lines since last check
        if [ $CURR_LINES -gt $PREV_LINES ]; then
            NEW_COUNT=$((CURR_LINES - PREV_LINES))
            ELAPSED=$(($(date +%s) - START_TIME))
            echo "[t=${ELAPSED}s] +$NEW_COUNT new lines written (total: $CURR_LINES):"
            echo "$OUTPUT" | tail -n $NEW_COUNT
            echo ""
        fi
        
        PREV_LINES=$CURR_LINES
    fi
    
    sleep 1
done

echo "========================================================"
echo "Streaming complete after 30 seconds"


# Download result
echo "[4] Downloading results from HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output1.txt output1_result.txt"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to download results"
    exit 1
fi
scp saik2@$INTRODUCER:mp4-g02/output1_result.txt .
echo "✓ Results downloaded to output1_result.txt"

# Display results (aggregated)
echo "[5] Results (Aggregated):"
echo "----------------------------------------"
# Sort by key, then by count (descending) to get the latest cumulative count if multiple flushes occurred
# Then use awk to print only the first occurrence of each key
sort -t, -k1,1 -k2,2nr output1_result.txt | awk -F, '!seen[$1]++' > output1_final.txt
cat output1_final.txt
echo "----------------------------------------"

# Verify data integrity
LINE_COUNT=$(wc -l < output1_final.txt)
echo "[6] Verification:"
echo "   Output lines: $LINE_COUNT"
echo "   Expected: Counts grouped by column $COLUMN for rows matching '$PATTERN'"

echo ""
echo "✓ Test 1 completed successfully!"
echo "Check output1_final.txt for detailed results"

# Download metrics
echo ""
echo "[7] Downloading metrics..."
# Use the captured job ID to get the correct metrics file
METRICS_FILE="mp4-g02/rainstorm_metrics_${JOB_ID}.json"
echo "Looking for metrics file: $METRICS_FILE"
if ssh saik2@$INTRODUCER "test -f $METRICS_FILE"; then
    scp saik2@$INTRODUCER:$METRICS_FILE rainstorm_metrics_1.json
    if [ $? -eq 0 ]; then
        echo "✓ Metrics downloaded to rainstorm_metrics_1.json"
        echo ""
        echo "[8] Performance Metrics:"
        echo "----------------------------------------"
        cat rainstorm_metrics_1.json
        echo "----------------------------------------"
        
        # Cleanup remote metrics file to avoid confusion in next run
        ssh saik2@$INTRODUCER "rm $METRICS_FILE"
    else
        echo "WARNING: Failed to download metrics file"
    fi
else
    echo "WARNING: Metrics file not found for job $JOB_ID"
    echo "Checking for any available metrics files..."
    ssh saik2@$INTRODUCER "ls -la mp4-g02/rainstorm_metrics_*.json 2>/dev/null || echo 'None found'"
fi


echo ""
echo "========================================="
echo "RainStorm Test 1 Complete"
echo "Total Duration: ${DURATION}s"
echo "Output: output1_final.txt"
echo "Metrics: rainstorm_metrics_1.json"
echo "========================================="
