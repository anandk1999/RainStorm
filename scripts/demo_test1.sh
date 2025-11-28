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
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 2 3 filter \"pattern=$PATTERN,key_column=$COLUMN\" aggregate_by_key \"column=$COLUMN\" dataset1.csv output1.txt 1 0 100 5 10"
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to start RainStorm job"
    exit 1
fi
echo "✓ Job started"

# Wait for job to process (dataset has 3001 lines, at 100 tuples/sec = ~30 seconds + 2s flush)
echo "[3] Monitoring continuous output (60 seconds)..."
echo "Showing output file contents every 10 seconds to demonstrate continuous writes:"
echo ""

# Monitor for 60 seconds, showing actual content every 5 seconds
for i in {1..12}; do
    sleep 5
    echo "--- At $((i*5)) seconds ---"
    # Download file and then display it separately
    ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get output1.txt /tmp/output1_check.txt" &>/dev/null
    OUTPUT=$(ssh saik2@$INTRODUCER "cat /tmp/output1_check.txt 2>/dev/null" || echo "")
    
    if [ -n "$OUTPUT" ]; then
        LINE_COUNT=$(echo "$OUTPUT" | wc -l | tr -d ' ')
        echo "Lines written: $LINE_COUNT"
        echo "Sample output (first 5 lines):"
        echo "$OUTPUT" | head -5
    else
        echo "File not yet available (first flush happens at ~3 seconds)"
    fi
    echo ""
done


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
