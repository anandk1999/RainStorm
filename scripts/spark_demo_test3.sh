#!/bin/bash

# Run Spark Filter & Transform Application (equivalent to demo_test3)
# Usage: ./spark_demo_test3.sh <pattern> <fields>

# Source .env for REMOTE_USER
if [ -f "$(dirname "$0")/.env" ]; then
    source "$(dirname "$0")/.env"
fi
REMOTE_USER=${REMOTE_USER:-pnj2}

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <pattern> <fields>"
    echo "Example: $0 'pattern' '1,2,3'"
    exit 1
fi

PATTERN=$1
FIELDS=$2

echo "========================================="
echo "Spark Demo Test 3: Filter & Transform"
echo "Pattern: $PATTERN"
echo "Fields: $FIELDS"
echo "Dataset: dataset2.csv"
echo "========================================="

# Get introducer from hosts.txt
INTRODUCER=$(head -1 hosts.txt)

# Configuration
SPARK_HOME="~/spark"
APP_FILE="spark_apps/filter_transform.py"
INPUT_FILE="dataset2.csv"
OUTPUT_FILE="spark_output3.txt"
BATCH_INTERVAL=1

echo ""
echo "[1] Preparing dataset on introducer VM..."
scp dataset2.csv "$REMOTE_USER@$INTRODUCER:~/mp4-g02/"
echo "✓ Dataset copied"

echo ""
echo "[2] Starting Spark Streaming application..."
echo "Command: spark-submit --master local[4] $APP_FILE $INPUT_FILE $OUTPUT_FILE $PATTERN $FIELDS $BATCH_INTERVAL"
echo ""

# Record start time
START_TIME=$(date +%s)

# Distribute dataset to all nodes (simulating HDFS)
echo "Distributing dataset to all cluster nodes..."
while read -r host; do
    echo "  -> Copying to $host..."
    scp $INPUT_FILE saik2@$host:~/mp4-g02/
done < hosts.txt
echo "✓ Dataset distributed"

# Run Spark application on introducer
ssh saik2@$INTRODUCER << EOF
cd ~/mp4-g02
export SPARK_HOME=$SPARK_HOME
export PATH=\$SPARK_HOME/bin:\$PATH

# Run with timing
echo "Starting Spark application at \$(date)"
time \$SPARK_HOME/bin/spark-submit \
    --master spark://fa25-cs425-0201.cs.illinois.edu:7077 \
    --num-executors 10 \
    --executor-cores 1 \
    --total-executor-cores 10 \
    --conf spark.default.parallelism=3 \
    --conf spark.streaming.stopGracefullyOnShutdown=true \
    --conf spark.ui.showConsoleProgress=false \
    $APP_FILE $INPUT_FILE $OUTPUT_FILE "$PATTERN" "$FIELDS" $BATCH_INTERVAL

echo "Spark application completed at \$(date)"
EOF

# Record end time
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))

echo ""
echo "✓ Spark application completed in ${DURATION}s"

echo ""
echo "[3] Downloading results..."
scp "$REMOTE_USER@$INTRODUCER:~/mp4-g02/$OUTPUT_FILE" .
if [ $? -eq 0 ]; then
    echo "✓ Results downloaded to $OUTPUT_FILE"
    echo ""
    echo "[4] Results preview:"
    echo "----------------------------------------"
    head -20 "$OUTPUT_FILE"
    if [ $(wc -l < "$OUTPUT_FILE") -gt 20 ]; then
        echo "... ($(wc -l < "$OUTPUT_FILE") total lines)"
    fi
else
    echo "ERROR: Failed to download results"
    exit 1
fi

echo ""
echo "========================================="
echo "Spark Test 3 Complete"
echo "Total Duration: ${DURATION}s"
echo "Output: $OUTPUT_FILE"
echo "========================================="
