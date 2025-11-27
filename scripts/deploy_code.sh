#!/bin/bash
# Deploy code to all VMs using scp

if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Deploying code to all VMs ==="

for vm in $VMS; do
    echo "Deploying to $vm..."
    # Create directory if it doesn't exist
    ssh saik2@$vm "mkdir -p mp4-g02/cmd/task_runner"
    
    # Copy files
    scp rainstorm/worker.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/master.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/types.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/demo_operators.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/server.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/cli.go saik2@$vm:mp4-g02/rainstorm/
    scp rainstorm/logging.go saik2@$vm:mp4-g02/rainstorm/
    scp hydfs/server.go saik2@$vm:mp4-g02/hydfs/
    scp cmd/task_runner/main.go saik2@$vm:mp4-g02/cmd/task_runner/
    scp cmd/task_runner/source.go saik2@$vm:mp4-g02/cmd/task_runner/
    scp main.go saik2@$vm:mp4-g02/
    scp scripts/build_all.sh saik2@$vm:mp4-g02/scripts/
    
    echo "✓ Deployed to $vm" &
done

wait
echo "=== Deployment Complete ==="
