#!/bin/bash
set -e

echo "Simple concurrent append test (single-node simulation)"

# Build the project
echo "Building mp4-node..."
go build -o mp4-node main.go

# Cleanup
echo "Cleaning up old processes..."
pkill -f mp4-node || true
sleep 2

# Start a single node
echo "Starting single node..."
mkdir -p test_single/node1
cp mp4-node test_single/node1/
(cd test_single/node1 && ./mp4-node -port 8090 -is-introducer -foreground > node.log 2>&1) &
PID=$!

# Wait for startup
echo "Waiting 5 seconds for node to start..."
sleep 5

# Create test file
echo "test block" > /tmp/test_block.txt

# Test: Create file
echo "Creating file..."
./mp4-node -cmd create /tmp/test_block.txt concurrent_test.txt localhost:18090

# Perform 20 sequential appends (simulating what would happen with proper serialization)
echo "Performing 20 appends..."
for i in {1..20}; do
  ./mp4-node -cmd append /tmp/test_block.txt concurrent_test.txt localhost:18090 > /dev/null 2>&1 &
done

# Wait for all appends to complete
wait

# Check result
echo "Checking result..."
./mp4-node -cmd ls concurrent_test.txt localhost:18090

# Cleanup
kill $PID
rm -rf test_single
rm mp4-node /tmp/test_block.txt

echo "Test completed!"
