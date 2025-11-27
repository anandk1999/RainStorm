#!/bin/bash
# Build mp4-node on all VMs

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Building mp4-node on all VMs ==="

for vm in $VMS; do
    echo "Building on $vm..."
    ssh saik2@$vm "cd mp4-g02 && go build -o mp4-node main.go && go build -o task_runner ./cmd/task_runner && echo '✓ Build successful on $vm'" &
done

wait

echo ""
echo "=== Build Complete ==="
