#!/bin/bash
# Start 10-node cluster for RainStorm testing

set -e

# Read VMs from hosts.txt
if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')
INTRODUCER=$(head -1 hosts.txt)

# SSH options
SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10"

echo "=== Starting cluster ==="
echo "Introducer: $INTRODUCER"
echo "VMs: $VMS"

# Start introducer first
echo "Starting introducer on $INTRODUCER..."
ssh $SSH_OPTS -T saik2@$INTRODUCER bash << 'ENDSSH' &
    cd mp4-g02
    go build -o mp4-node .
    go build -o task_runner ./cmd/task_runner
    pkill -f mp4-node || true
    nohup ./mp4-node -port 8080 -control-port 18080 -is-introducer -foreground > node.log 2>&1 &
    echo "Introducer started"
ENDSSH

sleep 5

# Start other nodes
for i in {2..10}; do
    # Get the i-th line from hosts.txt (1-indexed)
    vm=$(sed -n "${i}p" hosts.txt)
    
    if [ -z "$vm" ]; then
        echo "Error: Could not find host for index $i"
        continue
    fi
    
    # Calculate port: 8080 + (i-1)
    # VM1=8080, VM2=8081, ..., VM10=8089
    port=$((8080 + i - 1))
    
    echo "Starting node on $vm (port $port)..."
    ssh $SSH_OPTS -T saik2@$vm bash << ENDSSH &
        cd mp4-g02
    go build -o mp4-node .
    go build -o task_runner ./cmd/task_runner
        pkill -f mp4-node || true
        nohup ./mp4-node -port $port -control-port 18080 -introducer $INTRODUCER:8080 -foreground > node.log 2>&1 &
        echo "Node started on \$(hostname)"
ENDSSH
done

echo ""
echo "Waiting 20 seconds for cluster to stabilize..."
sleep 20

echo ""
echo "=== Cluster Status ==="
ssh $SSH_OPTS saik2@$INTRODUCER "cd mp4-g02 && ./mp4-node -cmd list_mem"

echo ""
echo "=== Cluster Ready ==="
