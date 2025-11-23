#!/bin/bash
# Test 0: Pre-test with Identity operator
# Verifies basic RainStorm functionality

set -e

INTRODUCER=$(head -1 hosts.txt)
INPUT_RATE=100
DATASET="dataset1.csv"
OUTPUT="test0_output.txt"

echo "=== Test 0: Identity Operator (Basic RainStorm) ==="
echo "INPUT_RATE: $INPUT_RATE tuples/sec"
echo "Dataset: $DATASET"
echo ""

# Upload dataset to HyDFS
echo "Uploading $DATASET to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create $DATASET $DATASET"

# Create job definition for Application 0
echo "Creating job for Application 0..."
ssh saik2@$INTRODUCER << EOF
cd mp4-g02
cat > test0_job.json << 'JOBEOF'
{
    "ID": "job-test0-identity",
    "Name": "Test 0: Identity Operator",
    "Tasks": [
        {
            "ID": "task-source",
            "OperatorID": "op-source",
            "Type": "source",
            "Executable": "csv_source",
            "InputStreams": [],
            "Config": {
                "input_file": "$DATASET",
                "input_rate": "$INPUT_RATE",
                "skip_header": "true"
            }
        },
        {
            "ID": "task-identity-1",
            "OperatorID": "op-identity",
            "Type": "transform",
            "Executable": "identity",
            "InputStreams": ["op-source"]
        },
        {
            "ID": "task-identity-2",
            "OperatorID": "op-identity",
            "Type": "transform",
            "Executable": "identity",
            "InputStreams": ["op-source"]
        },
        {
            "ID": "task-identity-3",
            "OperatorID": "op-identity",
            "Type": "transform",
            "Executable": "identity",
            "InputStreams": ["op-source"]
        },
        {
            "ID": "task-sink",
            "OperatorID": "op-sink",
            "Type": "sink",
            "Executable": "write_output",
            "InputStreams": ["op-identity"],
            "Config": {
                "output_file": "$OUTPUT"
            }
        }
    ]
}
JOBEOF
echo "Job definition created"
EOF

# Submit job
echo "Submitting job..."
START_TIME=\$(date +%s)
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd submit_job test0_job.json localhost:18080"

# Wait for completion
echo "Waiting for job to complete..."
sleep 35

END_TIME=\$(date +%s)
ELAPSED=\$((END_TIME - START_TIME))

# Retrieve results
echo "Retrieving results..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get $OUTPUT test0_result.txt"

# Check line count
echo ""
echo "=== Results ==="
LINE_COUNT=\$(ssh saik2@$INTRODUCER "cd mp4-g02 && wc -l < test0_result.txt")
echo "Output lines: \$LINE_COUNT"
echo "Processing time: \${ELAPSED}s"
echo ""

# Verify data integrity (compare with original minus header)
echo "Verifying data integrity..."
ssh saik2@$INTRODUCER "cd mp4-g02 && tail -n +2 $DATASET | sort > /tmp/original_sorted.txt"
ssh saik2@$INTRODUCER "cd mp4-g02 && sort test0_result.txt > /tmp/output_sorted.txt"
ssh saik2@$INTRODUCER "diff /tmp/original_sorted.txt /tmp/output_sorted.txt && echo 'Data integrity: PASS' || echo 'Data integrity: FAIL'"

echo ""
echo "=== Test 0 Complete ==="
