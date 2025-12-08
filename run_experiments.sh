#!/bin/bash

# Master Experiment Runner
# Runs 4 experiments x 3 runs each for RainStorm and Spark
# Usage: ./run_experiments.sh

mkdir -p experiment_results

run_benchmark() {
    SYSTEM=$1
    EXP_NAME=$2
    SCRIPT=$3
    DATASET=$4
    ARG2=$5
    ARG3=$6
    RUN_NUM=$7

    echo "--------------------------------------------------------"
    echo "Running $SYSTEM - $EXP_NAME - Run $RUN_NUM"
    echo "Command: ./scripts/$SCRIPT $DATASET \"$ARG2\" \"$ARG3\""
    echo "--------------------------------------------------------"

    ./scripts/$SCRIPT $DATASET "$ARG2" "$ARG3"
    
    if [ $? -eq 0 ]; then
        # Move metrics file
        SYSTEM_LOWER=$(echo "$SYSTEM" | tr '[:upper:]' '[:lower:]')
        METRICS_SRC="${SYSTEM_LOWER}_metrics.json" # rainstorm_metrics.json or spark_metrics.json
        METRICS_DEST="experiment_results/${SYSTEM}_${EXP_NAME}_run${RUN_NUM}.json"
        
        if [ -f "$METRICS_SRC" ]; then
            mv "$METRICS_SRC" "$METRICS_DEST"
            echo "✓ Metrics saved to $METRICS_DEST"
        else
            echo "WARNING: Metrics file not found after run"
        fi
    else
        echo "ERROR: Run failed"
        exit 1
    fi
    
    # Sleep briefly between runs to allow cleanup
    sleep 5
}

# Ensure scripts are executable
chmod +x scripts/rainstorm_filter_count.sh
chmod +x scripts/rainstorm_filter_transform.sh
chmod +x scripts/spark_filter_count.sh
chmod +x scripts/spark_filter_transform.sh

# Experiment 1: Dataset1 + Filter&Count
for i in {1..3}; do
    run_benchmark "RainStorm" "Exp1_FC_D1" "rainstorm_filter_count.sh" "dataset1.csv" "Regulatory" "3" $i
    run_benchmark "Spark" "Exp1_FC_D1" "spark_filter_count.sh" "dataset1.csv" "Regulatory" "3" $i
done

# Experiment 2: Dataset1 + Filter&Transform
for i in {1..3}; do
    run_benchmark "RainStorm" "Exp2_FT_D1" "rainstorm_filter_transform.sh" "dataset1.csv" "Regulatory" "1,2,3" $i
    run_benchmark "Spark" "Exp2_FT_D1" "spark_filter_transform.sh" "dataset1.csv" "Regulatory" "1,2,3" $i
done

# Experiment 3: Dataset2 + Filter&Count
for i in {1..3}; do
    run_benchmark "RainStorm" "Exp3_FC_D2" "rainstorm_filter_count.sh" "dataset2.csv" "Traffic" "2" $i
    run_benchmark "Spark" "Exp3_FC_D2" "spark_filter_count.sh" "dataset2.csv" "Traffic" "2" $i
done

# Experiment 4: Dataset2 + Filter&Transform
for i in {1..3}; do
    run_benchmark "RainStorm" "Exp4_FT_D2" "rainstorm_filter_transform.sh" "dataset2.csv" "Traffic" "1,2,3" $i
    run_benchmark "Spark" "Exp4_FT_D2" "spark_filter_transform.sh" "dataset2.csv" "Traffic" "1,2,3" $i
done

echo "========================================================"
echo "All Experiments Completed!"
echo "Results saved in experiment_results/"
echo "========================================================"

# Generate plots
echo "Generating plots..."
python3.12 scripts/plot_metrics.py
