#!/bin/bash
set -e

# Build the project
echo "Building mp4-node..."
go build -o mp4-node main.go

# Cleanup any existing instances
echo "Cleaning up old processes..."
pkill -f mp4-node || true
sleep 5

# Create test directories
mkdir -p test_cluster/node1 test_cluster/node2 test_cluster/node3
cp mp4-node test_cluster/node1/
cp mp4-node test_cluster/node2/
cp mp4-node test_cluster/node3/

# Start nodes
echo "Starting 3-node cluster..."
(cd test_cluster/node1 && ./mp4-node -port 8080 -is-introducer -foreground > node1.log 2>&1) &
PID1=$!

(cd test_cluster/node2 && ./mp4-node -port 8081 -introducer 127.0.0.1:8080 -foreground > node2.log 2>&1) &
PID2=$!

(cd test_cluster/node3 && ./mp4-node -port 8082 -introducer 127.0.0.1:8080 -foreground > node3.log 2>&1) &
PID3=$!

# Wait for cluster to stabilize
echo "Waiting 20 seconds for cluster to stabilize..."
sleep 20

# Run verification
echo "Running concurrent append verification..."
go run scripts/verify_concurrent_append.go
EXIT_CODE=$?

# Cleanup processes
echo "Cleaning up processes..."
kill $PID1 $PID2 $PID3

if [ $EXIT_CODE -eq 0 ]; then
    echo "Test PASSED. Cleaning up files..."
    rm -rf test_cluster
    rm mp4-node
else
    echo "Test FAILED. Logs preserved in test_cluster/"
fi

exit $EXIT_CODE
