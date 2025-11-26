#!/bin/bash
# Force kill all task_runner processes on all VMs

if [ ! -f "hosts.txt" ]; then
    echo "Error: hosts.txt not found!"
    exit 1
fi

VMS=$(grep -v '^$' hosts.txt | tr '\n' ' ')

echo "=== Killing task_runner on all VMs ==="

for vm in $VMS; do
    echo "Cleaning $vm..."
    ssh saik2@$vm "killall -9 task_runner mp4-node main 2>/dev/null; pkill -9 -f task_runner; pkill -9 -f mp4-node; pkill -9 -f main" &
done

wait
echo "=== Cleanup Complete ==="
