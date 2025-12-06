#!/bin/zsh
#
# Cleanup existing Spark installations on all VMs before fresh install
#

readonly VMS=("${(@f)$(cat hosts.txt)}")

cleanup_vm() {
    local vm_host=$1
    
    echo "--- [CLEANUP] $vm_host ---"
    
    ssh "$vm_host" <<'EOF'
        # Remove existing Spark directories
        rm -rf "$HOME/spark" 2>/dev/null
        rm -rf /opt/spark 2>/dev/null
        
        # Clean up tarball in /tmp if present
        rm -f /tmp/spark-*.tgz 2>/dev/null
        
        echo "Cleanup complete on $(hostname)"
EOF
    
    local exit_code=$?
    if [ $exit_code -eq 0 ]; then
        echo "--- [CLEANED] $vm_host ---"
    else
        echo "--- [CLEANUP WARNING] $vm_host (Exit Code: $exit_code) ---"
    fi
}

# Run cleanup in parallel
for vm in "${VMS[@]}"; do
    cleanup_vm "$vm" &
done

# Wait for all background jobs to complete
wait

echo "All VMs cleaned up. Ready for fresh Spark installation."
