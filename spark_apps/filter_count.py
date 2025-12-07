#!/usr/bin/env python3
"""
Spark Streaming Application: Filter & Count
Equivalent to RainStorm demo_test1 (Filter by pattern + Aggregate by key)
"""

import sys
import time
import csv
from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

def parse_args():
    """Parse command-line arguments"""
    if len(sys.argv) < 6:
        print("Usage: filter_count.py <input_file> <output_file> <pattern> <column_number> <batch_interval>")
        print("Example: filter_count.py dataset1.csv output1.txt 'Regulatory' 3 1")
        sys.exit(1)
    
    return {
        'input_file': sys.argv[1],
        'output_file': sys.argv[2],
        'pattern': sys.argv[3],
        'column': int(sys.argv[4]),
        'batch_interval': int(sys.argv[5])
    }

def parse_line(line):
    """Parse a CSV line safely, respecting quotes and commas."""
    try:
        return next(csv.reader([line]))
    except Exception:
        return []

def filter_by_pattern(fields, pattern, column_idx):
    """Filter CSV rows by pattern in specified column (case-sensitive to mirror demo rules)."""
    if len(fields) <= column_idx:
        return False
    return pattern in fields[column_idx]

def extract_key(fields, column_idx):
    """Extract key from specified column or fallback to empty string (treat missing as its own key)."""
    if len(fields) <= column_idx:
        return ""
    return fields[column_idx].strip()

def main():
    args = parse_args()
    
    print(f"Starting Spark Streaming Filter & Count Application")
    print(f"Input: {args['input_file']}")
    print(f"Output: {args['output_file']}")
    print(f"Pattern: {args['pattern']}")
    print(f"Column: {args['column']}")
    print(f"Batch Interval: {args['batch_interval']}s")
    
    # Configure Spark
    conf = SparkConf().setAppName("FilterCount")
    sc = SparkContext(conf=conf)
    ssc = StreamingContext(sc, args['batch_interval'])
    
    # Note: Skipping checkpointing - not needed for simple per-batch aggregation
    # If stateful operations are needed, set up HDFS for cluster mode
    master = sc.master
    print(f"Running with master: {master}")
    
    # Read input file and create DStream by simulating streaming
    # Since Spark Streaming needs a stream source, we'll use textFileStream
    # or read file and create RDD batches
    
    # Read entire file
    lines_rdd = sc.textFile(args['input_file'])
    
    # For true streaming simulation, we need to split into batches
    # Collect all lines
    all_lines = lines_rdd.collect()
    total_lines = len(all_lines)
    
    print(f"Total lines in dataset: {total_lines}")
    
    # Create a queue of RDDs to simulate streaming
    queue = []
    batch_size = 100  # Process 100 lines per batch
    
    for i in range(0, total_lines, batch_size):
        batch = all_lines[i:i+batch_size]
        queue.append(sc.parallelize(batch))
    
    # Create DStream from queue
    dstream = ssc.queueStream(queue)
    
    # Parse and normalize once to avoid repeated split/parse work
    parsed = dstream.map(parse_line)
    parsed = parsed.filter(lambda fields: len(fields) > args['column'])

    # Stage 1: Filter by pattern
    filtered = parsed.filter(lambda fields: filter_by_pattern(fields, args['pattern'], args['column']))
    
    # Stage 2: Extract key and count
    keyed = filtered.map(lambda fields: (extract_key(fields, args['column']), 1))
    
    # Aggregate by key with per-batch count (no checkpoint needed)
    counts = keyed.reduceByKey(lambda a, b: a + b)
    
    # Use per-batch counts (stateless - no checkpoint required)
    running_counts = counts
    
    # Output to console
    running_counts.pprint()
    
    # Track processing time
    start_time = time.time()
    
    # In cluster mode, use saveAsTextFiles; in local mode, collect to driver
    output_dir = args['output_file'].replace('.txt', '_parts')
    
    # Format as CSV and save
    formatted = running_counts.map(lambda kv: f"{kv[0]},{kv[1]}")
    formatted.saveAsTextFiles(output_dir)
    
    # Start streaming
    print("\nStarting streaming context...")
    ssc.start()
    
    # Run for specified duration or until queue is empty
    # Wait for completion (or timeout after 120 seconds)
    try:
        ssc.awaitTerminationOrTimeout(120)
    except KeyboardInterrupt:
        print("\nStopping due to keyboard interrupt...")
    
    end_time = time.time()
    processing_time = end_time - start_time
    
    ssc.stop(stopSparkContext=False, stopGraceFully=True)
    
    # Consolidate output files
    import glob
    import os
    
    output_file = args['output_file']
    print(f"\nConsolidating output to {output_file}")
    
    # Find all part files and merge them
    with open(output_file, 'w') as outf:
        part_dirs = sorted(glob.glob(f"{output_dir}-*"))
        unique_lines = set()
        for part_dir in part_dirs:
            part_files = glob.glob(f"{part_dir}/part-*")
            for pf in part_files:
                with open(pf, 'r') as inf:
                    for line in inf:
                        line = line.strip()
                        if line and line not in unique_lines:
                            unique_lines.add(line)
                            outf.write(line + '\n')
    
    # Cleanup part directories
    import shutil
    for part_dir in glob.glob(f"{output_dir}-*"):
        shutil.rmtree(part_dir, ignore_errors=True)
    
    # Print metrics
    print(f"\nApplication completed!")
    print(f"Processing Time: {processing_time:.2f} seconds")
    print(f"Output written to: {output_file}")
    
    # Stop SparkContext
    sc.stop()

if __name__ == "__main__":
    main()
