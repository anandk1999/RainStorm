#!/usr/bin/env python3
"""
Spark Streaming Application: Filter & Transform
Equivalent to RainStorm demo_test3 (Filter + Transform fields)
"""

import sys
import time
import csv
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
        'fields': [int(x) for x in sys.argv[4].split(',')],
        'batch_interval': int(sys.argv[5])
    }

def parse_line(line):
    """Parse a CSV line safely, respecting quotes and commas."""
    try:
        return next(csv.reader([line]))
    except Exception:
        return []

def filter_by_pattern(fields, pattern):
    """Filter CSV rows by pattern in any field (case-sensitive per demo rules)."""
    row_text = ','.join(fields)
    return pattern in row_text

def transform_fields(fields, field_indices):
    """Extract and transform specified fields (0-indexed)."""
    try:
        selected = [fields[i].strip() for i in field_indices if i < len(fields)]
        return ','.join(selected)
    except Exception:
        return ""

def main():
    args = parse_args()
    
    print(f"Starting Spark Streaming Filter & Transform Application")
    print(f"Input: {args['input_file']}")
    print(f"Output: {args['output_file']}")
    print(f"Pattern: {args['pattern']}")
    print(f"Fields: {args['fields']}")
    print(f"Batch Interval: {args['batch_interval']}s")
    
    # Configure Spark
    conf = SparkConf().setAppName("FilterTransform")
    sc = SparkContext(conf=conf)
    ssc = StreamingContext(sc, args['batch_interval'])
    
    # Read input file
    lines_rdd = sc.textFile(args['input_file'])
    all_lines = lines_rdd.collect()
    total_lines = len(all_lines)
    
    print(f"Total lines in dataset: {total_lines}")
    
    # Parse lines once to avoid repeated parsing
    parsed_lines = [parse_line(line) for line in all_lines]
    parsed_lines = [fields for fields in parsed_lines if len(fields) > 0]
    
    # Create batches for streaming
    queue = []
    batch_size = 100
    
    for i in range(0, len(parsed_lines), batch_size):
        batch = parsed_lines[i:i+batch_size]
        queue.append(sc.parallelize(batch))
    
    # Create DStream
    dstream = ssc.queueStream(queue)
    
    # Stage 1: Filter by pattern
    filtered = dstream.filter(lambda fields: filter_by_pattern(fields, args['pattern']))
    
    # Stage 2: Transform fields
    transformed = filtered.map(lambda fields: transform_fields(fields, args['fields']))
    
    # Remove empty lines
    transformed = transformed.filter(lambda line: len(line) > 0)
    
    # Output to console
    transformed.pprint()
    
    # Collect output
    start_time = time.time()
    output_lines = []
    
    def collect_output(rdd):
        """Collect output from each batch"""
        if not rdd.isEmpty():
            results = rdd.collect()
            elapsed = time.time() - start_time
            print(f"\n[t={elapsed:.1f}s] Batch with {len(results)} lines")
            for line in results:
                output_lines.append(line)
    
    transformed.foreachRDD(collect_output)
    
    # Start streaming
    print("\nStarting streaming context...")
    ssc.start()
    
    try:
        ssc.awaitTerminationOrTimeout(120)
    except KeyboardInterrupt:
        print("\nStopping due to keyboard interrupt...")
    
    ssc.stop(stopSparkContext=True, stopGraceFully=True)
    
    # Write output
    print(f"\nWriting {len(output_lines)} lines to {args['output_file']}")
    with open(args['output_file'], 'w') as f:
        for line in output_lines:
            f.write(line + '\n')
    
    print("Application completed!")

if __name__ == "__main__":
    main()
