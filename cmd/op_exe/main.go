package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"mp4-g02/rainstorm"
	"os"
	"strings"
)

func main() {
	// Configure logging to stderr so it doesn't interfere with stdout (data channel)
	log.SetOutput(os.Stderr)
	log.SetPrefix(fmt.Sprintf("[op_exe PID=%d] ", os.Getpid()))

	if len(os.Args) < 2 {
		log.Fatal("Usage: op_exe <operator_name> [key=value ...]")
	}

	opName := os.Args[1]
	config := make(map[string]string)

	// Parse config args
	for _, arg := range os.Args[2:] {
		parts := strings.SplitN(arg, "=", 2)
		if len(parts) == 2 {
			config[parts[0]] = parts[1]
		}
	}

	operatorFunc, exists := rainstorm.GetOperator(opName)
	if !exists {
		log.Fatalf("Unknown operator: %s", opName)
	}

	// Emit function that writes to stdout
	emit := func(tuple *rainstorm.Tuple) {
		jsonBytes, err := json.Marshal(tuple)
		if err != nil {
			log.Printf("Failed to marshal tuple: %v", err)
			return
		}
		fmt.Println(string(jsonBytes))
	}

	log.Printf("Starting operator %s with config: %v", opName, config)

	// Check if it's a source operator
	// We can infer this if the operator name ends with "_source" or check specific names
	// Or we can just try to read from stdin.
	// But source operators like WordSourceOperator don't read from stdin, they generate data.
	// However, the current implementation of WordSourceOperator takes 'input *Tuple'.
	// If input is nil, it acts as source.

	if strings.HasSuffix(opName, "_source") {
		// Source operator: run once with nil input
		operatorFunc(nil, emit, config)
	} else {
		// Transform/Sink operator: read from stdin
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}

			var tuple rainstorm.Tuple
			if err := json.Unmarshal([]byte(line), &tuple); err != nil {
				log.Printf("Failed to unmarshal tuple: %v (line: %s)", err, line)
				continue
			}

			operatorFunc(&tuple, emit, config)

			// Emit ACK for the input tuple
			ackTuple := &rainstorm.Tuple{
				ID:    "ACK",
				Key:   tuple.ID,     // Input Tuple ID
				Value: tuple.TaskID, // Input Tuple Sender Task ID (stored in Value for convenience)
			}
			jsonBytes, _ := json.Marshal(ackTuple)
			fmt.Println(string(jsonBytes))
		}

		if err := scanner.Err(); err != nil {
			log.Printf("Error reading stdin: %v", err)
		}
	}

	log.Printf("Operator %s finished", opName)
}
