# Quick Start - RainStorm VM Deployment

## 🚀 Three Steps to Test RainStorm

```bash
# Step 1: Deploy to all VMs
./scripts/deploy_vms.sh

# Step 2: Start the cluster  
./scripts/start_cluster.sh

# Step 3: Run WordCount test
./scripts/test_rainstorm_cluster.sh
```

## 🛑 To Stop

```bash
./scripts/stop_cluster.sh
```

## 📋 What Each Script Does

### `deploy_vms.sh`
- Clones mp4-g02 repo on all 10 VMs
- Builds `mp4-node` binary
- Takes ~2-3 minutes

### `start_cluster.sh`
- Starts VM01 as introducer (master)
- Starts VM02-10 as workers
- Waits 20s for cluster formation
- Shows membership list

### `test_rainstorm_cluster.sh`
- Uploads wordcount input to HyDFS
- Submits RainStorm job
- Waits 15s for completion
- Displays results

### `stop_cluster.sh`
- Kills all mp4-node processes
- Clean shutdown

## ✅ Expected Output

After `test_rainstorm_cluster.sh`, you should see:
```
=== Word Count Results ===
hello    5
world    4
rainstorm    3
distributed    2
...
```

## 🔍 Debug Commands

```bash
# Check if nodes are running
ssh saik2@fa24-cs425-5801.cs.illinois.edu "ps aux | grep mp4-node"

# View logs
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && tail -50 node.log"

# Check membership
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && ./mp4-node -cmd list_mem"
```

## ⚠️ Important Notes

1. **Repo URL**: Scripts use `https://gitlab.engr.illinois.edu/saik2/mp4-g02.git`
   - Make sure you've pushed your latest changes!
   
2. **VM Configuration**: Scripts read from `hosts.txt` and `mapping.txt`
   - `hosts.txt` contains one hostname per line (currently 10 VMs: fa25-cs425-0201 to 0210)
   - First VM in `hosts.txt` is used as the introducer
   - Update these files if your VMs change
   
3. **SSH Username**: All SSH commands use `saik2@` prefix
   - Update scripts if your username is different

4. **First Run**: May take longer for cluster to stabilize
   - If test fails, wait 30s more and retry

5. **Ports**: Using default ports (8080 UDP, 18080 HTTP)
   - Ensure no other processes using these ports
