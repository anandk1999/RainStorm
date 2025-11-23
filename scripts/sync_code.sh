#!/bin/bash
# Sync local code changes to all VMs

set -e

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Syncing code to all VMs ==="

for vm in $VMS; do
    echo "Syncing to $vm..."
    
    # Sync operators.go
    scp rainstorm/operators.go saik2@$vm:~/mp4-g02/rainstorm/
    
    # Sync start_cluster.sh (so it has the build command)
    scp scripts/start_cluster.sh saik2@$vm:~/mp4-g02/scripts/
    
    echo "✓ Synced to $vm"
done

echo "=== Sync Complete ==="
