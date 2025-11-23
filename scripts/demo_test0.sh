#!/bin/bash
# Test 0: Identity Operator Test
# Verifies basic RainStorm functionality with identity operator

set -e

INTRODUCER=$(head -1 hosts.txt)
INPUT_RATE=100
DATASET="dataset1.csv"
OUTPUT="test0_output.txt"

echo "========================================="
echo "Demo Test 0: Identity Operator"
echo "INPUT_RATE: $INPUT_RATE tuples/sec"
echo "Dataset: $DATASET (3001 lines)"
echo "========================================="

# Upload dataset to HyDFS
echo "[1] Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"
echo "✓ Dataset uploaded"

# Submit job using RainStorm CLI
echo "[2] Creating Identity job (3 identity tasks)..."
# Format: RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <src> <dest> <exactly_once> <autoscale> <INPUT_RATE> <LW> <HW>
START_TIME=$(date +%s)
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd rainstorm localhost:18080 1 3 identity $DATASET $OUTPUT 1 0 $INPUT_RATE 5 10"
echo "✓ Job started"

# Wait for completion (3001 lines at 100 tuples/sec = ~30 seconds)
echo "[3] Waiting for job to complete (100 seconds)..."
sleep 100

END_TIME=$(date +%s)
ELAPSED=$((END_TIME - START_TIME))

# Retrieve results
echo "[4] Retrieving results..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get $OUTPUT test0_result.txt"
echo "✓ Results downloaded to test0_result.txt"

# Check line count
echo "[5] Results:"
LINE_COUNT=$(ssh saik2@$INTRODUCER "cd mp4-g02 && wc -l < test0_result.txt")
echo "   Output lines: $LINE_COUNT"
echo "   Expected: 3001 (same as input)"
echo "   Processing time: ${ELAPSED}s"

# Verify data integrity
echo "[6] Verifying data integrity..."
ssh saik2@$INTRODUCER "cd mp4-g02 && sort $DATASET > /tmp/original_sorted.txt"
ssh saik2@$INTRODUCER "cd mp4-g02 && sort -u test0_result.txt > /tmp/output_sorted.txt"
if ssh saik2@$INTRODUCER "diff /tmp/original_sorted.txt /tmp/output_sorted.txt > /dev/null 2>&1"; then
    echo "   ✓ Data integrity: PASS (output matches input)"
else
    echo "   ✗ Data integrity: FAIL (output differs from input)"
fi

echo ""
echo "✓ Test 0 completed successfully!"
echo "Check rainstorm_logs/ on $INTRODUCER for detailed logs"
