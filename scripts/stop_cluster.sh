#!/bin/bash
# Stop all nodes in the cluster

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Stopping cluster ==="
echo "VMs: $VMS"

for vm in $VMS; do
    echo "Stopping $vm..."
    ssh saik2@$vm "pkill -f mp4-node || true; pkill -f task_runner || true" &
done

wait

echo "=== All nodes stopped ==="
