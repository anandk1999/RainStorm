#!/bin/bash

# Spark Benchmark: Filter & Count
# Usage: ./spark_filter_count.sh <dataset> <pattern> <column>
# Example: ./spark_filter_count.sh dataset1.csv "Regulatory" 3

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <dataset> <pattern> <column>"
    exit 1
fi

DATASET=$1
PATTERN=$2
COLUMN=$3
INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
REMOTE_USER="saik2"
HADOOP_HOME="/home/$REMOTE_USER/hadoop"
SPARK_HOME="/home/$REMOTE_USER/spark"
APP_PATH="mp4-g02/spark_apps/filter_count.py"
OUTPUT_FILE="spark_output_fc.txt"

echo "========================================="
echo "Spark Benchmark: Filter & Count"
echo "Dataset: $DATASET"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "========================================="

# 1. Distribute dataset to HDFS
echo "[1] Preparing dataset on HDFS..."
# Check if HDFS is running, if not start it (or assume it's running? Better to be safe)
# For benchmarking speed, we assume HDFS is up or we start it once. 
# But let's just do the upload.
ssh $REMOTE_USER@$INTRODUCER "$HADOOP_HOME/bin/hdfs dfs -test -e /$DATASET"
if [ $? -ne 0 ]; then
    echo "Uploading $DATASET to HDFS..."
    scp $DATASET $REMOTE_USER@$INTRODUCER:~/mp4-g02/
    ssh $REMOTE_USER@$INTRODUCER "$HADOOP_HOME/bin/hdfs dfs -put -f ~/mp4-g02/$DATASET /$DATASET"
else
    echo "Dataset $DATASET already exists in HDFS"
fi

# 2. Run Spark Job
echo "[2] Starting Spark Streaming application..."
# Remove old output
ssh $REMOTE_USER@$INTRODUCER "rm ~/mp4-g02/$OUTPUT_FILE" 2>/dev/null

# Copy updated application to introducer
echo "Copying updated filter_count.py to introducer..."
scp spark_apps/filter_count.py $REMOTE_USER@$INTRODUCER:~/mp4-g02/spark_apps/

# Submit job
ssh $REMOTE_USER@$INTRODUCER "cd mp4-g02 && $SPARK_HOME/bin/spark-submit \
    --master spark://$INTRODUCER:7077 \
    --conf spark.default.parallelism=3 \
    --conf spark.executor.memory=512m \
    --conf spark.cores.max=10 \
    --conf spark.streaming.backpressure.enabled=true \
    --conf spark.streaming.backpressure.initialRate=100 \
    --conf spark.streaming.stopGracefullyOnShutdown=true \
    --conf spark.ui.showConsoleProgress=false \
    spark_apps/filter_count.py \
    hdfs://$INTRODUCER:9000/$DATASET \
    $OUTPUT_FILE \
    \"$PATTERN\" \
    $COLUMN \
    1"

if [ $? -ne 0 ]; then
    echo "ERROR: Spark job failed"
    exit 1
fi

# 3. Download Metrics
echo "[3] Downloading metrics..."
scp $REMOTE_USER@$INTRODUCER:~/mp4-g02/spark_metrics_1.json spark_metrics.json
if [ $? -eq 0 ]; then
    echo "✓ Metrics saved to spark_metrics.json"
else
    echo "WARNING: Failed to download metrics"
fi

echo "Done."
