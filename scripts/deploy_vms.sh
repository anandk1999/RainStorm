#!/bin/bash
# Deploy MP4 to all VMs

set -e

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')
REPO_URL="https://gitlab.engr.illinois.edu/saik2/mp4-g02.git"

echo "=== Deploying MP4 to all VMs ==="
echo "VMs: $VMS"

for vm in $VMS; do
    echo ""
    echo ">>> Deploying to $vm..."
    
    # Use -T to disable pseudo-terminal allocation
    ssh saik2@$vm "
        # Kill any existing processes
        pkill -f mp4-node || true
        
        # Remove old directory if exists
        if [ -d "mp4-g02" ]; then
            echo "Removing old mp4-g02 directory..."
            rm -rf mp4-g02
        fi
        
        # Clone the repo
        echo "Cloning repository..."
        git clone https://gitlab.engr.illinois.edu/saik2/mp4-g02.git
        
        cd mp4-g02
        
        # Build
        echo "Building mp4-node..."
        go build -o mp4-node main.go
        
        echo "Deployment complete on $(hostname)"
    "
    
    if [ $? -eq 0 ]; then
        echo "✓ $vm deployed successfully"
    else
        echo "✗ $vm deployment failed"
    fi
done

echo ""
echo "=== Deployment Complete ==="
