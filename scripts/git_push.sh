#!/bin/bash

# git_push.sh - Commit and push all changes, then deploy to cluster
# Usage: ./scripts/git_push.sh "Commit message"

if [ -z "$1" ]; then
    COMMIT_MSG="Updates from local development"
else
    COMMIT_MSG="$1"
fi

echo "==================================="
echo "Git Push & Deploy Script"
echo "==================================="
echo ""

# Step 1: Stage all changes
echo "[1] Staging all changes..."
git add -A
if [ $? -ne 0 ]; then
    echo "ERROR: git add failed"
    exit 1
fi
echo "✓ Changes staged"

# Step 2: Commit
echo ""
echo "[2] Committing with message: $COMMIT_MSG"
git commit -m "$COMMIT_MSG"
if [ $? -ne 0 ]; then
    echo "WARNING: Nothing to commit or commit failed"
fi

# Step 3: Push
echo ""
echo "[3] Pushing to remote..."
git push
if [ $? -ne 0 ]; then
    echo "ERROR: git push failed"
    exit 1
fi
echo "✓ Changes pushed to remote"

echo ""
echo "==================================="
echo "Git push complete!"
echo ""
echo "To deploy to cluster, run:"
echo "  ./scripts/kill_all_tasks.sh && cd scripts && ./pull.sh && cd .. && ./scripts/build_all.sh && ./scripts/stop_cluster.sh && ./scripts/start_cluster.sh"
echo "==================================="
