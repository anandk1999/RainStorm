#!/bin/bash
# Push local code to all VMs

if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Pushing code to all VMs ==="

for vm in $VMS; do
    echo "Pushing to $vm..."
    # Create directory if not exists (should exist)
    ssh saik2@$vm "mkdir -p mp4-g02/cmd/task_runner mp4-g02/cmd/op_exe"
    
    # Copy files
    scp -r cmd rainstorm hydfs utils main.go saik2@$vm:~/mp4-g02/ &
done

wait

echo "=== Push Complete ==="
