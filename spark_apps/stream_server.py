#!/usr/bin/env python3
"""
Stream Server for Spark Benchmarking
Reads a CSV file and streams it line-by-line over a TCP socket.
Used to feed data to Spark Streaming applications in a distributed setting.
"""

import sys
import socket
import time
import threading
import argparse

def stream_data(conn, input_file, rate_limit):
    """Stream data from file to connection with rate limiting"""
    print(f"Starting stream from {input_file} at {rate_limit} lines/sec")
    
    try:
        with open(input_file, 'r') as f:
            lines = f.readlines()
        
        total_lines = len(lines)
        print(f"Loaded {total_lines} lines")
        
        sent_count = 0
        start_time = time.time()
        
        # Calculate sleep time between lines to match rate
        if rate_limit > 0:
            interval = 1.0 / rate_limit
        else:
            interval = 0
            
        for line in lines:
            if not line.strip():
                continue
                
            try:
                # Send line with newline
                data = line.strip() + '\n'
                conn.sendall(data.encode('utf-8'))
                sent_count += 1
                
                # Rate limiting
                if rate_limit > 0:
                    # Simple sleep-based rate limiting
                    # For higher precision, we could use a token bucket, but this is sufficient for ~100/sec
                    time.sleep(interval)
                    
                if sent_count % 100 == 0:
                    print(f"Sent {sent_count} lines...")
                    
            except BrokenPipeError:
                print("Client disconnected")
                break
                
        duration = time.time() - start_time
        print(f"Finished streaming {sent_count} lines in {duration:.2f}s")
        print(f"Average rate: {sent_count/duration:.2f} lines/sec")
        
    except Exception as e:
        print(f"Error streaming data: {e}")
    finally:
        conn.close()

def main():
    parser = argparse.ArgumentParser(description='Stream CSV data over TCP')
    parser.add_argument('input_file', help='Path to input CSV file')
    parser.add_argument('port', type=int, help='Port to listen on')
    parser.add_argument('--rate', type=float, default=100.0, help='Rate limit in lines/sec')
    
    args = parser.parse_args()
    
    # Create socket
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        server_socket.bind(('0.0.0.0', args.port))
        server_socket.listen(1)
        print(f"Listening on port {args.port}...")
        
        # Accept one connection (Spark driver/receiver)
        conn, addr = server_socket.accept()
        print(f"Connected by {addr}")
        
        stream_data(conn, args.input_file, args.rate)
        
    except KeyboardInterrupt:
        print("\nStopping server...")
    except Exception as e:
        print(f"Server error: {e}")
    finally:
        server_socket.close()

if __name__ == "__main__":
    main()
