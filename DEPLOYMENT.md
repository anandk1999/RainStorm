# RainStorm VM Deployment & Testing

## Step-by-Step Guide

### 1. Deploy to All VMs
```bash
cd /Users/ASUS1/Desktop/Fall\ 2025\ Semester\ \(UIUC\)/Distributed\ Systems/Machine\ Problems/MP4/mp4-g02
./scripts/deploy_vms.sh
```

This will:
- Clone the repo on all 10 VMs
- Build `mp4-node` on each VM
- Clean up any existing processes

### 2. Start the Cluster
```bash
./scripts/start_cluster.sh
```

This will:
- Start VM01 as introducer
- Start VM02-10 as workers joining the introducer
- Wait for cluster to stabilize
- Show membership status

### 3. Run WordCount Test
```bash
./scripts/test_rainstorm_cluster.sh
```

This will:
- Upload test input to HyDFS
- Submit WordCount job to RainStorm
- Wait for processing
- Retrieve and display results

### 4. Stop the Cluster
```bash
./scripts/stop_cluster.sh
```

## Manual Commands

If you need to run commands manually:

### Check cluster status:
```bash
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && ./mp4-node -cmd list_mem"
```

### Submit a job:
```bash
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && ./mp4-node -cmd submit_job job.json localhost:18080"
```

### Check HyDFS files:
```bash
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && ./mp4-node -cmd liststore"
```

### View logs:
```bash
ssh saik2@fa24-cs425-5801.cs.illinois.edu "cd mp4-g02 && tail -100 node.log"
```

## Troubleshooting

### If cluster doesn't form:
- Wait longer (try 30-40 seconds)
- Check logs: `ssh VM "cd mp4-g02 && tail node.log"`
- Verify nodes are running: `ssh VM "ps aux | grep mp4-node"`

### If job submission fails:
- Ensure cluster has 3+ nodes (check `list_mem`)
- Verify HyDFS is working: `./mp4-node -cmd liststore`
- Check introducer logs for errors

### If no output:
- Check if tasks started: `grep -i "task" node.log`
- Verify topology was built: `grep -i "topology" node.log`
- Check for operator errors: `grep -i "operator" node.log`
