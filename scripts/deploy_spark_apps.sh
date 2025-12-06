#!/bin/bash

# Deploy Spark applications to VMs
# This script copies the Spark applications to all VMs

if [ ! -f "hosts.txt" ]; then
    echo "ERROR: hosts.txt not found"
    exit 1
fi

echo "========================================="
echo "Deploying Spark Applications to VMs"
echo "========================================="

# Read VMs from hosts.txt
mapfile -t VMS < hosts.txt
INTRODUCER="${VMS[0]}"

echo "Introducer: $INTRODUCER"
echo "Total VMs: ${#VMS[@]}"

# Create spark_apps directory on each VM
echo ""
echo "[1] Creating spark_apps directory on VMs..."
for vm in "${VMS[@]}"; do
    echo "  - $vm"
    ssh "saik2@$vm" "mkdir -p ~/mp4-g02/spark_apps" &
done
wait
echo "✓ Directories created"

# Copy Spark applications
echo ""
echo "[2] Copying Spark applications..."
for vm in "${VMS[@]}"; do
    echo "  - Copying to $vm"
    scp spark_apps/*.py "saik2@$vm:~/mp4-g02/spark_apps/" &
done
wait
echo "✓ Applications deployed"

# Make scripts executable
echo ""
echo "[3] Making scripts executable..."
for vm in "${VMS[@]}"; do
    ssh "saik2@$vm" "chmod +x ~/mp4-g02/spark_apps/*.py" &
done
wait
echo "✓ Scripts are executable"

echo ""
echo "========================================="
echo "Deployment complete!"
echo "========================================="
