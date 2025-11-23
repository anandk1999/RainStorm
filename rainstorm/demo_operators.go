package rainstorm

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// CSVSourceOperator reads CSV file from HyDFS or local filesystem and emits tuples at specified rate
func CSVSourceOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	inputFile := config["input_file"]
	if inputFile == "" {
		log.Printf("[Operator] csv_source: missing input_file config")
		return
	}

	// Get input rate (tuples/sec)
	inputRate := 100.0 // Default
	if rateStr := config["input_rate"]; rateStr != "" {
		if _, err := fmt.Sscanf(rateStr, "%f", &inputRate); err != nil {
			log.Printf("[Operator] csv_source: invalid input_rate: %s", rateStr)
		}
	}

	// Determine if reading from HyDFS or local filesystem
	useLocal := config["use_local_fs"] == "true"
	var scanner *bufio.Scanner

	if useLocal {
		// Read from local filesystem
		file, err := os.Open(inputFile)
		if err != nil {
			log.Printf("[Operator] csv_source: failed to open local file %s: %v", inputFile, err)
			return
		}
		defer file.Close()
		scanner = bufio.NewScanner(file)
	} else {
		// Read from HyDFS via HTTP GET
		port := config["control_port"]
		if port == "" {
			port = "18080" // Default
		}
		resp, err := http.Get(fmt.Sprintf("http://localhost:%s/get?hydfsfile=%s", port, inputFile))
		if err != nil {
			log.Printf("[Operator] csv_source: failed to read %s from HyDFS: %v", inputFile, err)
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			log.Printf("[Operator] csv_source: HTTP error %d for %s", resp.StatusCode, inputFile)
			return
		}
		scanner = bufio.NewScanner(resp.Body)
	}

	// Calculate delay between tuples for rate limiting
	delayBetweenTuples := time.Duration(0)
	if inputRate > 0 {
		delayBetweenTuples = time.Duration(float64(time.Second) / inputRate)
	}

	lineNum := 0
	startTime := time.Now()

	for scanner.Scan() {
		line := scanner.Text()
		lineNum++

		// Skip header if this is the first line
		if lineNum == 1 && config["skip_header"] == "true" {
			continue
		}

		tuple := &Tuple{
			ID:    fmt.Sprintf("csv-line-%d", lineNum),
			Key:   fmt.Sprintf("%d", lineNum),
			Value: line,
		}

		log.Printf("[Operator] csv_source: emitting tuple %s", tuple.ID)
		emit(tuple)

		// Rate limiting
		if delayBetweenTuples > 0 {
			time.Sleep(delayBetweenTuples)
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("[Operator] csv_source: scanner error: %v", err)
	}

	elapsed := time.Since(startTime).Seconds()
	actualRate := float64(lineNum) / elapsed
	log.Printf("[Operator] csv_source: completed, emitted %d lines in %.2f seconds (%.2f tuples/sec, target: %.2f)",
		lineNum, elapsed, actualRate, inputRate)
}

// IdentityOperator passes through input tuples without modification
func IdentityOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	// Output the tuple as-is
	tuple := &Tuple{
		ID:    fmt.Sprintf("identity-%s", input.ID),
		Key:   input.Key,
		Value: input.Value,
	}

	log.Printf("[Operator] identity: passing through tuple %s", input.ID)
	emit(tuple)
}

// FilterOperator accepts lines containing a specified pattern
func FilterOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	pattern := config["pattern"]
	if pattern == "" {
		log.Printf("[Operator] filter: missing pattern config")
		return
	}

	// Check if line contains the pattern
	if strings.Contains(input.Value, pattern) {
		tuple := &Tuple{
			ID:    fmt.Sprintf("filter-%s", input.ID),
			Key:   input.Key,
			Value: input.Value,
		}

		log.Printf("[Operator] filter: accepted tuple %s (matches '%s')", input.ID, pattern)
		emit(tuple)
	} else {
		log.Printf("[Operator] filter: rejected tuple %s (no match for '%s')", input.ID, pattern)
	}
}

// AggregateByKeyOperator groups by Nth column and counts occurrences
var (
	aggregateState   = make(map[string]int)
	aggregateMu      sync.Mutex
	aggregateTimer   *time.Timer
	aggregateTimerMu sync.Mutex
	aggregateOutput  string
	aggregatePort    string = "18080"
)

func AggregateByKeyOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	// Get column number to group by
	columnStr := config["column"]
	if columnStr == "" {
		log.Printf("[Operator] aggregate: missing column config")
		return
	}

	var column int
	if _, err := fmt.Sscanf(columnStr, "%d", &column); err != nil {
		log.Printf("[Operator] aggregate: invalid column: %s", columnStr)
		return
	}

	// Parse CSV line
	reader := csv.NewReader(strings.NewReader(input.Value))
	fields, err := reader.Read()
	if err != nil {
		log.Printf("[Operator] aggregate: CSV parse error: %v", err)
		return
	}

	// Get the key (Nth column, 1-indexed)
	var key string
	if column > 0 && column <= len(fields) {
		key = fields[column-1]
	} else {
		key = "" // Missing data treated as empty string
	}

	// Treat single space as separate key (keep as is)
	// Empty string is also a valid key

	// Aggregate count
	aggregateMu.Lock()
	aggregateState[key]++
	count := aggregateState[key]
	aggregateMu.Unlock()

	log.Printf("[Operator] aggregate: key='%s' -> count=%d", key, count)

	// Store output file info
	if outputFile := config["output_file"]; outputFile != "" {
		aggregateOutput = outputFile
	}
	if port := config["control_port"]; port != "" {
		aggregatePort = port
	}

	// Set up flush timer (2 seconds after last tuple)
	aggregateTimerMu.Lock()
	if aggregateTimer != nil {
		aggregateTimer.Stop()
	}
	aggregateTimer = time.AfterFunc(2*time.Second, func() {
		log.Printf("[Operator] aggregate: flushing after 2s timeout")
		if err := FlushAggregateResults(aggregateOutput); err != nil {
			log.Printf("[Operator] aggregate: flush error: %v", err)
		}
	})
	aggregateTimerMu.Unlock()
}

// FlushAggregateResults writes aggregated counts to HyDFS
func FlushAggregateResults(outputFile string) error {
	aggregateMu.Lock()
	defer aggregateMu.Unlock()

	if len(aggregateState) == 0 {
		log.Printf("[Operator] aggregate: no data to flush")
		return nil
	}

	// Format output as "key,count"
	var output bytes.Buffer
	for key, count := range aggregateState {
		output.WriteString(fmt.Sprintf("%s,%d\n", key, count))
	}

	// Write to HyDFS using same logic as WriteOutputOperator
	sendRequest := func(endpoint string) (*http.Response, error) {
		body := &bytes.Buffer{}
		writer := multipart.NewWriter(body)

		_ = writer.WriteField("hydfsfile", outputFile)

		part, err := writer.CreateFormFile("localfile", "aggregate_output.txt")
		if err != nil {
			return nil, err
		}
		if _, err := io.Copy(part, bytes.NewReader(output.Bytes())); err != nil {
			return nil, err
		}
		writer.Close()

		req, err := http.NewRequest("POST", endpoint, body)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", writer.FormDataContentType())

		client := &http.Client{Timeout: 10 * time.Second}
		return client.Do(req)
	}

	// Try Append -> Create -> Append
	resp, err := sendRequest(fmt.Sprintf("http://localhost:%s/append?hydfsfile=%s", aggregatePort, outputFile))

	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		log.Printf("[Operator] aggregate: append failed, trying create for %s", outputFile)

		resp, err = sendRequest(fmt.Sprintf("http://localhost:%s/create?hydfsfile=%s", aggregatePort, outputFile))

		if err != nil || resp.StatusCode != http.StatusOK {
			if resp != nil {
				resp.Body.Close()
			}
			log.Printf("[Operator] aggregate: create failed, retrying append for %s", outputFile)

			resp, err = sendRequest(fmt.Sprintf("http://localhost:%s/append?hydfsfile=%s", aggregatePort, outputFile))
		}
	}

	if err != nil {
		return fmt.Errorf("failed to write output: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("HTTP error %d: %s", resp.StatusCode, string(bodyBytes))
	}

	log.Printf("[Operator] aggregate: flushed %d keys to %s", len(aggregateState), outputFile)

	// Don't clear state - accumulate across flushes
	return nil
}

// TransformFieldsOperator outputs fields 1-3 of CSV line
func TransformFieldsOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	// Parse CSV line
	reader := csv.NewReader(strings.NewReader(input.Value))
	fields, err := reader.Read()
	if err != nil {
		log.Printf("[Operator] transform_fields: CSV parse error: %v", err)
		return
	}

	// Extract fields 1-3
	var outputFields []string
	for i := 0; i < 3 && i < len(fields); i++ {
		outputFields = append(outputFields, fields[i])
	}

	// Join with commas
	output := strings.Join(outputFields, ",")

	tuple := &Tuple{
		ID:    fmt.Sprintf("transform-%s", input.ID),
		Key:   input.Key,
		Value: output,
	}

	log.Printf("[Operator] transform_fields: transformed tuple %s -> %s", input.ID, output)
	emit(tuple)
}

// Global HTTP client for sink operator to reuse connections
var sinkClient = &http.Client{
	Timeout: 10 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	},
}

// SimpleSinkOperator writes tuples directly to HyDFS without aggregation
// This is used for identity and other tests where we want raw tuple output
func SimpleSinkOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	outputFile := config["output_file"]
	if outputFile == "" {
		log.Printf("[Operator] simple_sink: missing output_file config")
		return
	}

	controlPort := config["control_port"]
	if controlPort == "" {
		controlPort = "18080"
	}

	// Write tuple value directly to HyDFS
	// Use append to add this line to the file
	endpoint := fmt.Sprintf("http://localhost:%s/append", controlPort)

	// Create multipart form with the line data
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	// Add the data as a file part
	// HyDFS expects "localfile" as the file part name
	part, err := writer.CreateFormFile("localfile", "data.txt")
	if err != nil {
		log.Printf("[Operator] simple_sink: failed to create form file: %v", err)
		return
	}

	// Write tuple value plus newline
	line := input.Value + "\n"
	if _, err := part.Write([]byte(line)); err != nil {
		log.Printf("[Operator] simple_sink: failed to write data: %v", err)
		return
	}

	// Add filename field
	// HyDFS expects "hydfsfile" as the filename field
	if err := writer.WriteField("hydfsfile", outputFile); err != nil {
		log.Printf("[Operator] simple_sink: failed to write filename field: %v", err)
		return
	}

	if err := writer.Close(); err != nil {
		log.Printf("[Operator] simple_sink: failed to close writer: %v", err)
		return
	}

	// Capture the body bytes so we can reuse them if needed
	bodyBytes := buf.Bytes()

	// Send append request
	req, err := http.NewRequest("POST", endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		log.Printf("[Operator] simple_sink: failed to create request: %v", err)
		return
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	resp, err := sinkClient.Do(req)

	// If append failed or returned 404 (Not Found), try create
	shouldTryCreate := false
	if err != nil {
		log.Printf("[Operator] simple_sink: append failed: %v", err)
		shouldTryCreate = true
	} else {
		if resp.StatusCode != http.StatusOK {
			// If not OK, it might be because file doesn't exist
			// HyDFS returns 400 or 404 usually
			shouldTryCreate = true
			body, _ := io.ReadAll(resp.Body)
			log.Printf("[Operator] simple_sink: append returned status %d: %s. Trying create...", resp.StatusCode, string(body))
		}
		resp.Body.Close()
	}

	if shouldTryCreate {
		// Try create if append failed (file might not exist)
		createEndpoint := fmt.Sprintf("http://localhost:%s/create", controlPort)
		req2, _ := http.NewRequest("POST", createEndpoint, bytes.NewReader(bodyBytes))
		req2.Header.Set("Content-Type", writer.FormDataContentType())
		resp2, err2 := sinkClient.Do(req2)
		if err2 != nil {
			log.Printf("[Operator] simple_sink: create also failed: %v", err2)
			return
		}
		defer resp2.Body.Close()

		if resp2.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp2.Body)
			log.Printf("[Operator] simple_sink: create returned status %d: %s", resp2.StatusCode, string(body))
		}
		return
	}
}

// Register demo operators
func init() {
	OperatorRegistry["csv_source"] = CSVSourceOperator
	OperatorRegistry["identity"] = IdentityOperator
	OperatorRegistry["filter"] = FilterOperator
	OperatorRegistry["aggregate_by_key"] = AggregateByKeyOperator
	OperatorRegistry["transform_fields"] = TransformFieldsOperator
	OperatorRegistry["simple_sink"] = SimpleSinkOperator
}
