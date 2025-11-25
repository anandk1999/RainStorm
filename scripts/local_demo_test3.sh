#!/bin/bash

# Local Demo Test 3: Filter & Transform with Autoscaling
# Usage: ./local_demo_test3.sh <pattern> <input_rate> <low_watermark> <high_watermark>

if [ "$#" -ne 4 ]; then
    echo "Usage: $0 <pattern> <input_rate> <low_watermark> <high_watermark>"
    exit 1
fi

PATTERN=$1
INPUT_RATE=$2
LOW_WATERMARK=$3
HIGH_WATERMARK=$4
DATASET="dataset2.csv"

# Start the cluster (Introducer + 1 Worker for simplicity, or just one node acting as both)
# Assuming mp4-node can start the system.
# We need to know how to start the system locally.
# Usually: ./mp4-node -config config.json or similar.
# Or maybe just ./mp4-node to start the shell/server.

# Let's assume we can run the commands against the local binary if it exposes the CLI.
# But we need the server running.
# I'll try to start the server in background.

echo "[0] Starting local RainStorm node..."
# We need to check how to start it. 
# Based on previous context, maybe just running it starts the shell?
# But we need it to listen.
# Let's assume ./mp4-node starts the node.
# We'll run it in background and redirect output.
./mp4-node -is-introducer > node.log 2>&1 &
NODE_PID=$!
echo "Node started with PID $NODE_PID"
sleep 5

echo "[1] Uploading $DATASET to HyDFS..."
./mp4-node -cmd create $DATASET $DATASET
sleep 2

echo "[2] Creating Filter & Transform job..."
./mp4-node -cmd rainstorm localhost:18080 2 1 \
    filter "pattern=$PATTERN" transform_fields "1,2,3" $DATASET output3.txt 1 1 $INPUT_RATE $LOW_WATERMARK $HIGH_WATERMARK

echo "[3] Monitoring for 30 seconds..."
for i in {1..6}; do
    sleep 5
    echo "--- Status ---"
    curl -s http://localhost:18080/rainstorm/list_tasks | jq .
done

echo "[4] Downloading results..."
./mp4-node -cmd get output3.txt output3_local.txt

echo "[5] Stopping node..."
kill $NODE_PID

echo "[6] Verification:"
wc -l output3_local.txt
head -5 output3_local.txt
