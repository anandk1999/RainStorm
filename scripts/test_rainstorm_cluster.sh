#!/bin/bash
# Run RainStorm WordCount test on the cluster

set -e

# Read introducer from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

INTRODUCER=$(head -1 hosts.txt)

echo "=== RainStorm WordCount Test ==="
echo "Using introducer: $INTRODUCER"

# Create input file on the remote VM
echo "Creating test input file on $INTRODUCER..."
ssh saik2@$INTRODUCER << 'ENDSSH'
cat > /tmp/wordcount_input.txt << 'EOF'
hello world from rainstorm
distributed stream processing system
hello hello world world world
rainstorm is a powerful framework
stream processing enables real time analytics
distributed systems are complex but powerful
hello rainstorm hello world
EOF
echo "Input file created with $(wc -l < /tmp/wordcount_input.txt) lines"
ENDSSH

# Upload to HyDFS on introducer
echo "Uploading input to HyDFS..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd create /tmp/wordcount_input.txt wordcount_input.txt"

# Verify upload
echo "Verifying upload..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd ls wordcount_input.txt"

# Create job definition
echo "Creating job definition..."
ssh saik2@$INTRODUCER << 'ENDSSH'
cd mp4-g02
cat > rainstorm_job.json << 'EOF'
{
    "ID": "job-wordcount-distributed",
    "Name": "Distributed WordCount",
    "Tasks": [
        {
            "ID": "task-source",
            "OperatorID": "op-source",
            "Type": "source",
            "Executable": "word_source",
            "InputStreams": [],
            "Config": {
                "input_file": "wordcount_input.txt"
            }
        },
        {
            "ID": "task-count",
            "OperatorID": "op-count",
            "Type": "transform",
            "Executable": "word_count",
            "InputStreams": ["op-source"]
        },
        {
            "ID": "task-sink",
            "OperatorID": "op-sink",
            "Type": "sink",
            "Executable": "write_output",
            "InputStreams": ["op-count"],
            "Config": {
                "output_file": "wordcount_result.txt"
            }
        }
    ]
}
EOF
echo "Job definition created"
ENDSSH

# Submit job
echo "Submitting WordCount job..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd submit_job rainstorm_job.json localhost:18080"

# Wait for processing
# Wait for processing
echo "Waiting 2 seconds for job to complete..."
sleep 2

# Check for output
echo "Checking for output file..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd ls wordcount_result.txt" || echo "Output file not found yet"

# Retrieve output
echo "Retrieving results..."
ssh saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd get wordcount_result.txt wordcount_output.txt && cat wordcount_output.txt" || echo "Failed to retrieve output"

# Check logs
echo ""
echo "=== Checking RainStorm logs on introducer ==="
ssh saik2@$INTRODUCER "cd mp4-g02 && tail -50 node.log | grep -i 'rainstorm\|operator\|task\|job' | tail -20"

echo ""
echo "=== Test Complete ==="
