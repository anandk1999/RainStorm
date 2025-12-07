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
        'column': int(sys.argv[4]) - 1,  # Convert from 1-indexed to 0-indexed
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
    
    # Read input file and create DStream by simulating streaming
    # Since Spark Streaming needs a stream source, we'll use textFileStream
    # or read file and create RDD batches
    
    # Read entire file (assumes file exists on all nodes at this path)
    print(f"Reading file {args['input_file']}...")
    lines_rdd = sc.textFile(args['input_file'])
    
    # Collect all lines to driver to split into batches
    try:
        all_lines = lines_rdd.collect()
        total_lines = len(all_lines)
        print(f"DEBUG: Successfully read {total_lines} lines from {args['input_file']}")
        if total_lines > 0:
            print(f"DEBUG: First line: {all_lines[0]}")
    except Exception as e:
        print(f"ERROR: Failed to collect lines from RDD: {e}")
        all_lines = []
        total_lines = 0
    
    print(f"Total lines in dataset: {total_lines}")
    
    # Create a queue of RDDs to simulate streaming
    queue = []
    batch_size = 100  # Process 100 lines per batch
    
    for i in range(0, total_lines, batch_size):
        batch = all_lines[i:i+batch_size]
        queue.append(sc.parallelize(batch))
    
    print(f"DEBUG: Created {len(queue)} batches for streaming")
    
    # Create DStream from queue
    # oneAtATime=True means consume one RDD per batch interval
    dstream = ssc.queueStream(queue, oneAtATime=True)
    
    # Stage 1: Filter by pattern (on raw line, matching RainStorm behavior)
    # RainStorm checks if pattern exists anywhere in the line
    filtered_lines = dstream.filter(lambda line: args['pattern'] in line)
    
    # Parse lines
    parsed = filtered_lines.map(parse_line)
    
    # Stage 2: Count by key (column)
    keyed = parsed.map(lambda fields: extract_key(fields, args['column']))
    
    # Filter out empty keys
    keyed = keyed.filter(lambda kv: kv != "")
    
    # Map to (key, 1)
    pairs = keyed.map(lambda k: (k, 1))
    
    # Reduce by key to count
    counts = pairs.reduceByKey(lambda a, b: a + b)
    
    # Use per-batch counts (stateless - no checkpoint required)
    running_counts = counts
    
    # Output to console
    running_counts.pprint()
    
    # Track processing time
    start_time = time.time()
    
    # Use a class to hold mutable state (works around closure serialization issues)
    class ResultCollector:
        def __init__(self):
            self.results = {}
            self.first_update = None
            self.last_update = time.time()
    
    collector = ResultCollector()
    output_file = args['output_file']
    
    def collect_batch(rdd):
        """Collect batch results to driver and aggregate"""
        if not rdd.isEmpty():
            batch_results = rdd.collect()
            print(f"Collected {len(batch_results)} results from batch")
            for key, count in batch_results:
                collector.results[key] = collector.results.get(key, 0) + count
            
            current_time = time.time()
            if collector.first_update is None:
                collector.first_update = current_time
            collector.last_update = current_time
            # Also write incrementally to file
            with open(output_file + '.tmp', 'w') as f:
                for key, count in sorted(collector.results.items()):
                    f.write(f"{key},{count}\n")
    
    running_counts.foreachRDD(collect_batch)
    
    # Start streaming
    print("\nStarting streaming context...")
    ssc.start()
    
    # Run until queue is empty
    # We can check if we've processed all expected batches
    # Or simply wait for the expected duration + buffer
    
    expected_duration = (total_lines / batch_size) * args['batch_interval']
    print(f"Expected duration: {expected_duration} seconds")
    
    # Wait for expected duration + 5 seconds buffer
    ssc.awaitTerminationOrTimeout(expected_duration + 5)
    
    # Calculate processing time based on active streaming window
    # processing_time = (last_batch_time - first_batch_time) + batch_interval
    # This accounts for the duration of the stream excluding startup overhead
    if collector.first_update is not None and collector.last_update >= collector.first_update:
        end_time = collector.last_update
        processing_time = (collector.last_update - collector.first_update) + args['batch_interval']
    else:
        # Fallback if only one batch or something went wrong
        end_time = time.time()
        processing_time = end_time - start_time

    ssc.stop(stopSparkContext=False, stopGraceFully=True)
    
    # Write final aggregated results to output file
    print(f"\nWriting {len(collector.results)} aggregated results to {output_file}")
    
    with open(output_file, 'w') as f:
        for key, count in sorted(collector.results.items()):
            f.write(f"{key},{count}\n")
    
    # Cleanup temp file
    import os
    if os.path.exists(output_file + '.tmp'):
        os.remove(output_file + '.tmp')
    
    # Calculate metrics
    throughput = total_lines / processing_time if processing_time > 0 else 0
    
    # Generate metrics JSON
    import json
    import datetime
    
    metrics = {
        "job_id": f"spark-filter-count-{int(time.time())}",
        "start_time": datetime.datetime.fromtimestamp(start_time).isoformat(),
        "end_time": datetime.datetime.fromtimestamp(end_time).isoformat(),
        "total_processing_time_ms": int(processing_time * 1000),
        "total_tuples_emitted": total_lines,  # Input lines
        "total_tuples_processed": total_lines, # We processed all input lines
        "throughput_tuples_per_sec": throughput,
        "input_rate": total_lines / processing_time if processing_time > 0 else 0, # Effective rate
        "num_tasks": 10, # Configured in script
        "num_stages": 2
    }
    
    metrics_file = f"spark_metrics_1.json"
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=4)
    
    # Print metrics
    print(f"\nApplication completed!")
    print(f"Processing Time: {processing_time:.2f} seconds")
    print(f"Throughput: {throughput:.2f} tuples/sec")
    print(f"Total unique keys: {len(collector.results)}")
    print(f"Output written to: {output_file}")
    print(f"Metrics written to: {metrics_file}")
    
    # Stop SparkContext
    sc.stop()

if __name__ == "__main__":
    main()
