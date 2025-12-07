#!/bin/bash

# Spark Benchmark: Filter & Transform
# Usage: ./spark_filter_transform.sh <dataset> <pattern> <fields>
# Example: ./spark_filter_transform.sh dataset1.csv "Regulatory" "1,2,3"

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <dataset> <pattern> <fields>"
    exit 1
fi

DATASET=$1
PATTERN=$2
FIELDS=$3
INTRODUCER="fa25-cs425-0201.cs.illinois.edu"
REMOTE_USER="saik2"
HADOOP_HOME="/home/$REMOTE_USER/hadoop"
SPARK_HOME="/home/$REMOTE_USER/spark"
OUTPUT_FILE="spark_output_ft.txt"

echo "========================================="
echo "Spark Benchmark: Filter & Transform"
echo "Dataset: $DATASET"
echo "Pattern: $PATTERN"
echo "Fields: $FIELDS"
echo "========================================="

# 1. Distribute dataset to HDFS
echo "[1] Preparing dataset on HDFS..."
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
echo "Copying updated filter_transform.py to introducer..."
scp spark_apps/filter_transform.py $REMOTE_USER@$INTRODUCER:~/mp4-g02/spark_apps/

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
    spark_apps/filter_transform.py \
    hdfs://$INTRODUCER:9000/$DATASET \
    $OUTPUT_FILE \
    \"$PATTERN\" \
    \"$FIELDS\" \
    1"

if [ $? -ne 0 ]; then
    echo "ERROR: Spark job failed"
    exit 1
fi

# 3. Download Metrics
echo "[3] Downloading metrics..."
scp $REMOTE_USER@$INTRODUCER:~/mp4-g02/spark_metrics_3.json spark_metrics.json
if [ $? -eq 0 ]; then
    echo "✓ Metrics saved to spark_metrics.json"
else
    echo "WARNING: Failed to download metrics"
fi

echo "Done."
