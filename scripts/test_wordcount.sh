#!/bin/bash
set -e

echo "=== RainStorm WordCount End-to-End Test ==="

# Cleanup
pkill -f mp4-node || true
sleep 2
rm -rf test_single

# Create working directory
mkdir -p test_single

# Build
echo "Building mp4-node..."
go build -o mp4-node main.go

# Start single node (redirect to log file)
echo "Starting node..."
( cd test_single && ../mp4-node -port 8090 -is-introducer -control-port 18090 -foreground > node.log 2>&1 ) &
NODE_PID=$!

# Wait for startup
echo "Waiting 10 seconds for node to start..."
sleep 10

# Check if node is running
if ! kill -0 $NODE_PID 2>/dev/null; then
    echo "ERROR: Node failed to start. Check logs:"
    cat test_single/node.log
    exit 1
fi

# Upload input file to HyDFS
echo "Uploading input file to HyDFS..."
./mp4-node -cmd create examples/wordcount_input.txt wordcount_input.txt -control-port 18090

# Verify upload
echo "Verifying upload..."
./mp4-node -cmd ls wordcount_input.txt -control-port 18090

# Submit job
echo "Submitting WordCount job..."
./mp4-node -cmd submit_job test_job.json loc localhost:18090 -control-port 18090

# Wait for job to complete
echo "Waiting 10 seconds for job processing..."
sleep 10

# Check for output file
echo "Checking for output file..."
./mp4-node -cmd ls wordcount_output.txt -control-port 18090 || echo "Output file not found yet"

# Get output
echo "Retrieving output..."
./mp4-node -cmd get wordcount_output.txt test_single/output.txt -control-port 18090 || echo "Failed to get output"

# Display results
if [ -f test_single/output.txt ]; then
    echo "=== Word Count Results ==="
    cat test_single/output.txt
else
    echo "No output file generated. Checking logs..."
    tail -100 test_single/node.log | grep -i "rainstorm\|operator\|task"
fi

# Cleanup
echo "Cleaning up..."
kill $NODE_PID 2>/dev/null || true
rm -f mp4-node

echo "Test complete!"
