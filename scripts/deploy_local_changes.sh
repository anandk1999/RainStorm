#!/bin/bash
# Deploy local changes to all VMs and rebuild

set -e

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Deploying local changes to all VMs ==="

for vm in $VMS; do
    echo ">>> Deploying to $vm..."
    
    # Sync modified files
    scp rainstorm/demo_operators.go saik2@$vm:~/mp4-g02/rainstorm/
    scp rainstorm/cli.go saik2@$vm:~/mp4-g02/rainstorm/
    scp rainstorm/master.go saik2@$vm:~/mp4-g02/rainstorm/
    scp rainstorm/types.go saik2@$vm:~/mp4-g02/rainstorm/
    scp rainstorm/worker.go saik2@$vm:~/mp4-g02/rainstorm/
    scp rainstorm/server.go saik2@$vm:~/mp4-g02/rainstorm/
    scp scripts/demo_test0.sh saik2@$vm:~/mp4-g02/scripts/
    scp scripts/demo_test2.sh saik2@$vm:~/mp4-g02/scripts/
    scp scripts/demo_test3.sh saik2@$vm:~/mp4-g02/scripts/
    scp main.go saik2@$vm:~/mp4-g02/
    
    scp cmd/task_runner/main.go saik2@$vm:~/mp4-g02/cmd/task_runner/
    scp cmd/task_runner/source.go saik2@$vm:~/mp4-g02/cmd/task_runner/
    
    # Rebuild on VM
    ssh saik2@$vm "cd mp4-g02 && go build -o mp4-node main.go && go build -o task_runner ./cmd/task_runner"
    
    echo "✓ Deployed and built on $vm"
done

echo "=== Deployment Complete === "
