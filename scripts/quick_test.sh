#!/bin/bash
# Quick test script - rebuild, restart, test

cd ~/Desktop/Fall\ 2025\ Semester\ \(UIUC\)/Distributed\ Systems/Machine\ Problems/MP4/mp4-g02

echo "=== Building locally ==="
go build -o mp4-node main.go

echo "=== Deploying to cluster ==="
./scripts/build_all.sh

echo "=== Restarting cluster ==="
./scripts/stop_cluster.sh
sleep 2
./scripts/start_cluster.sh

echo "=== Running test ==="
./scripts/test_rainstorm_cluster.sh
