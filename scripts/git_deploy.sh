#!/bin/bash
# Git-based deployment script

VMS="fa25-cs425-0201.cs.illinois.edu fa25-cs425-0202.cs.illinois.edu fa25-cs425-0203.cs.illinois.edu fa25-cs425-0204.cs.illinois.edu fa25-cs425-0205.cs.illinois.edu fa25-cs425-0206.cs.illinois.edu fa25-cs425-0207.cs.illinois.edu fa25-cs425-0208.cs.illinois.edu fa25-cs425-0209.cs.illinois.edu fa25-cs425-0210.cs.illinois.edu"

echo "=== Deploying via Git ==="

for vm in $VMS; do
    echo "Deploying to $vm..."
    ssh saik2@$vm "cd mp4-g02 && git pull && go build -o mp4-node . && go build -o task_runner cmd/task_runner/*.go" &
done

wait
echo "=== Deployment Complete ==="
