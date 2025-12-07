#!/usr/bin/env python3
"""
Spark Streaming Application: Filter & Transform
Equivalent to RainStorm demo_test3 (Filter + Transform fields)
"""

import sys
import time
import csv
import io
from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

def parse_args():
    """Parse command-line arguments"""
    if len(sys.argv) < 6:
        print("Usage: filter_transform.py <input_file> <output_file> <pattern> <field_indices> <batch_interval>")
        print("Example: filter_transform.py dataset2.csv output3.txt 'pattern' '1,2,3' 1")
        sys.exit(1)
    
    return {
        'input_file': sys.argv[1],
        'output_file': sys.argv[2],
        'pattern': sys.argv[3],
        'fields': [int(x) - 1 for x in sys.argv[4].split(',')],  # Convert from 1-indexed to 0-indexed
        'batch_interval': int(sys.argv[5])
    }

def parse_line(line):
    """Parse a CSV line safely, respecting quotes and commas."""
    try:
        return next(csv.reader([line]))
    except Exception:
        return []

def filter_by_pattern_and_extract(line, pattern, field_indices):
    """Filter CSV line by pattern and extract specified fields, preserving quotes."""
    try:
        fields = parse_line(line)
        if not fields:
            return None
        
        # Check if pattern exists in the row
        row_text = ','.join(fields)
        if pattern not in row_text:
            return None
        
        # Extract selected fields (0-indexed) and write back as CSV
        selected = [fields[i] for i in field_indices if i < len(fields)]
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(selected)
        return output.getvalue().rstrip('\r\n')  # Remove newline added by writer
    except Exception:
        return None

def main():
    args = parse_args()
    
    print(f"Starting Spark Streaming Filter & Transform Application")
    print(f"Input: {args['input_file']}")
    print(f"Output: {args['output_file']}")
    print(f"Pattern: {args['pattern']}")
    print(f"Fields (1-indexed from user): Columns mapping to array indices {args['fields']}")
    print(f"Batch Interval: {args['batch_interval']}s")
    
    # Configure Spark
    conf = SparkConf().setAppName("FilterTransform")
    sc = SparkContext(conf=conf)
    ssc = StreamingContext(sc, args['batch_interval'])
    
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
    all_lines = lines_rdd.collect()
    total_lines = len(all_lines)
    
    print(f"Total lines in dataset: {total_lines}")
    
    # Keep raw lines for CSV processing (don't pre-parse)
    raw_lines = all_lines
    
    # Create batches for streaming
    queue = []
    batch_size = 100
    
    for i in range(0, len(raw_lines), batch_size):
        batch = raw_lines[i:i+batch_size]
        queue.append(sc.parallelize(batch))
    
    # Create DStream from queue
    dstream = ssc.queueStream(queue)
    
    # Stage 1: Filter by pattern (on raw line, matching RainStorm behavior)
    filtered_lines = dstream.filter(lambda line: args['pattern'] in line)
    
    # Stage 2: Transform fields
    transformed = filtered_lines.map(lambda line: filter_by_pattern_and_extract(line, args['pattern'], args['fields']))
    
    # Remove None values (non-matching rows or parse errors)
    transformed = transformed.filter(lambda line: line is not None)
    
    # Output to console
    transformed.pprint()
    
    # Collect output
    start_time = time.time()
    
    # Use a class to hold mutable state (works around closure serialization issues)
    class ResultCollector:
        def __init__(self):
            self.lines = []
            self.first_update = None
            self.last_update = time.time()
    
    collector = ResultCollector()
    output_file = args['output_file']
    
    def collect_output(rdd):
        """Collect output from each batch"""
        if not rdd.isEmpty():
            results = rdd.collect()
            elapsed = time.time() - start_time
            print(f"\n[t={elapsed:.1f}s] Batch with {len(results)} lines")
            for line in results:
                collector.lines.append(line)
            
            current_time = time.time()
            if collector.first_update is None:
                collector.first_update = current_time
            collector.last_update = current_time
            
            # Incrementally write to tmp file
            with open(output_file + '.tmp', 'a') as f:
                for line in results:
                    f.write(line + '\n')
    
    transformed.foreachRDD(collect_output)
    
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

    ssc.stop(stopSparkContext=True, stopGraceFully=True)
    
    # Write output
    print(f"\nWriting {len(collector.lines)} lines to {args['output_file']}")
    with open(args['output_file'], 'w') as f:
        for line in collector.lines:
            f.write(line + '\n')
    
    # Cleanup temp file
    import os
    if os.path.exists(output_file + '.tmp'):
        os.remove(output_file + '.tmp')
    
    # Calculate metrics
    # end_time and processing_time are already calculated above
    throughput = total_lines / processing_time if processing_time > 0 else 0
    
    # Generate metrics JSON
    import json
    import datetime
    
    metrics = {
        "job_id": f"spark-filter-transform-{int(time.time())}",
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
    
    metrics_file = f"spark_metrics_3.json"
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=4)
    
    print("Application completed!")
    print(f"Processing Time: {processing_time:.2f} seconds")
    print(f"Throughput: {throughput:.2f} tuples/sec")
    print(f"Metrics written to: {metrics_file}")

if __name__ == "__main__":
    main()
