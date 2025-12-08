package rainstorm

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// OperatorRegistry maps operator names to their implementations
var OperatorRegistry = make(map[string]OperatorFunc)

// CSVSourceOperator reads CSV file from HyDFS or local filesystem and emits tuples at specified rate
func CSVSourceOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	// DEBUG: Log the config we receive
	log.Printf("[Operator] csv_source: Starting with config: %+v", config)

	inputFile := config["input_file"]
	if inputFile == "" {
		log.Printf("[Operator] csv_source: missing input_file config")
		return
	}
	log.Printf("[Operator] csv_source: input_file=%s", inputFile)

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
		url := fmt.Sprintf("http://localhost:%s/get?hydfsfile=%s", port, inputFile)
		log.Printf("[Operator] csv_source: Fetching from HyDFS: %s", url)
		resp, err := http.Get(url)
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

	// Rate limiting using Ticker
	var ticker *time.Ticker
	if delayBetweenTuples > 0 {
		ticker = time.NewTicker(delayBetweenTuples)
		defer ticker.Stop()
	}

	for scanner.Scan() {
		// Wait for tick before processing (except first one)
		if ticker != nil && lineNum > 0 {
			<-ticker.C
		}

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

		// log.Printf("[Operator] csv_source: emitting tuple %s", tuple.ID)
		emit(tuple)
	}

	if err := scanner.Err(); err != nil {
		log.Printf("[Operator] csv_source: scanner error: %v", err)
	}

	endTime := time.Now()
	elapsed := endTime.Sub(startTime).Seconds()
	actualRate := float64(lineNum) / elapsed
	log.Printf("[Operator] csv_source: completed, emitted %d lines in %.2f seconds (%.2f tuples/sec, target: %.2f)",
		lineNum, elapsed, actualRate, inputRate)

	// Report completion to master for performance metrics
	reportSourceComplete(config, startTime, endTime, int64(lineNum), inputRate)
}

// reportSourceComplete sends completion metrics to the master
func reportSourceComplete(config map[string]string, startTime, endTime time.Time, tuplesTotal int64, inputRate float64) {
	jobID := config["job_id"]
	if jobID == "" {
		log.Printf("[Operator] csv_source: job_id not in config, skipping metrics report")
		return
	}

	masterAddr := config["master_addr"]
	if masterAddr == "" {
		// Try to use control port
		port := config["control_port"]
		if port == "" {
			port = "18080"
		}
		masterAddr = "localhost:" + port
	}

	// Get number of stages from config
	numStages := 2 // Default
	if numStr := config["num_stages"]; numStr != "" {
		if n, err := strconv.Atoi(numStr); err == nil {
			numStages = n
		}
	}

	report := struct {
		JobID       string  `json:"job_id"`
		TuplesTotal int64   `json:"tuples_total"`
		StartTimeMs int64   `json:"start_time_ms"`
		EndTimeMs   int64   `json:"end_time_ms"`
		InputRate   float64 `json:"input_rate"`
		NumStages   int     `json:"num_stages"`
	}{
		JobID:       jobID,
		TuplesTotal: tuplesTotal,
		StartTimeMs: startTime.UnixMilli(),
		EndTimeMs:   endTime.UnixMilli(),
		InputRate:   inputRate,
		NumStages:   numStages,
	}

	reportJSON, err := json.Marshal(report)
	if err != nil {
		log.Printf("[Operator] csv_source: failed to marshal report: %v", err)
		return
	}

	url := fmt.Sprintf("http://%s/rainstorm/source_complete", masterAddr)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(url, "application/json", bytes.NewReader(reportJSON))
	if err != nil {
		log.Printf("[Operator] csv_source: failed to report completion: %v", err)
		return
	}
	defer resp.Body.Close()

	log.Printf("[Operator] csv_source: reported completion to master (job=%s, tuples=%d, time=%dms)",
		jobID, tuplesTotal, endTime.UnixMilli()-startTime.UnixMilli())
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

	// log.Printf("[Operator] identity: passing through tuple %s", input.ID)
	emit(tuple)
}

// FilterOperator filters tuples based on a pattern and optionally sets the key based on a column
func FilterOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	pattern := config["pattern"]
	if pattern == "" {
		log.Printf("[Operator] filter: missing pattern config")
		return
	}

	if strings.Contains(input.Value, pattern) {
		// Check if we need to re-key the tuple based on a column
		if colStr, ok := config["key_column"]; ok && colStr != "" {
			var column int
			if _, err := fmt.Sscanf(colStr, "%d", &column); err == nil {
				// Parse CSV line to extract key
				reader := csv.NewReader(strings.NewReader(input.Value))
				fields, err := reader.Read()
				if err == nil && column > 0 && column <= len(fields) {
					// Create new tuple with extracted key
					newTuple := &Tuple{
						ID:       input.ID, // Keep same ID? Or new? Keep same for tracking.
						Key:      fields[column-1],
						Value:    input.Value,
						SourceID: input.SourceID,
						TaskID:   input.TaskID,
					}
					log.Printf("[Operator] filter: accepted tuple %s (matches '%s'), re-keyed to '%s'", input.ID, pattern, newTuple.Key)
					emit(newTuple)
					return
				}
			}
		}
		// Default: emit input tuple as is if no re-keying or re-keying failed
		log.Printf("[Operator] filter: accepted tuple %s (matches '%s')", input.ID, pattern)

		// Clone tuple to avoid modifying input tuple which is needed for ACKing
		newTuple := &Tuple{
			ID:       input.ID,
			Key:      input.Key,
			Value:    input.Value,
			Metadata: input.Metadata,
		}
		emit(newTuple)
	} else {
		log.Printf("[Operator] filter: rejected tuple %s (no match for '%s')", input.ID, pattern)
	}
}

// AggregateByKeyOperator groups by Nth column and counts occurrences
var (
	aggregateMu      sync.Mutex
	aggregateState   = make(map[string]int)
	flushedState     = make(map[string]int) // Track last flushed count for each key
	aggregateTimerMu sync.Mutex
	aggregateTimer   *time.Timer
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

	// Set up flush timer (3 seconds after last tuple for continuous output)
	aggregateTimerMu.Lock()
	// Reset timer
	if aggregateTimer != nil {
		aggregateTimer.Stop()
	}
	aggregateTimer = time.AfterFunc(100*time.Millisecond, func() {
		log.Printf("[Operator] aggregate: flushing after 3s timeout")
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

	// Only write keys that are new or have been updated since last flush
	var output bytes.Buffer
	newOrUpdatedCount := 0
	for key, count := range aggregateState {
		lastFlushed, wasFlushed := flushedState[key]
		if !wasFlushed || count != lastFlushed {
			output.WriteString(fmt.Sprintf("%s,%d\n", key, count))
			flushedState[key] = count
			newOrUpdatedCount++
		}
	}

	if newOrUpdatedCount == 0 {
		log.Printf("[Operator] aggregate: no new updates to flush")
		return nil
	}

	log.Printf("[Operator] aggregate: flushing %d new/updated keys", newOrUpdatedCount)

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

// TransformFieldsOperator outputs specified fields from CSV line
func TransformFieldsOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	// Get fields spec from config (e.g., "1,2,3")
	fieldsSpec := config["fields"]
	if fieldsSpec == "" {
		// Default to first 3 fields if not specified
		fieldsSpec = "1,2,3"
	}

	// Parse field indices
	fieldIndices := []int{}
	for _, s := range strings.Split(fieldsSpec, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		idx, err := strconv.Atoi(s)
		if err != nil {
			log.Printf("[Operator] transform_fields: invalid field index '%s': %v", s, err)
			continue
		}
		if idx < 1 {
			log.Printf("[Operator] transform_fields: field index must be >= 1, got %d", idx)
			continue
		}
		fieldIndices = append(fieldIndices, idx-1) // Convert to 0-indexed
	}

	if len(fieldIndices) == 0 {
		log.Printf("[Operator] transform_fields: no valid field indices")
		return
	}

	// Parse CSV line
	reader := csv.NewReader(strings.NewReader(input.Value))
	fields, err := reader.Read()
	if err != nil {
		log.Printf("[Operator] transform_fields: CSV parse error: %v", err)
		return
	}

	// Extract specified fields
	var outputFields []string
	for _, idx := range fieldIndices {
		if idx < len(fields) {
			field := fields[idx]
			// If field contains comma, wrap it in double quotes to preserve CSV format
			if strings.Contains(field, ",") {
				field = "\"" + field + "\""
			}
			outputFields = append(outputFields, field)
		}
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

// Buffer for batching sink writes
type SinkBuffer struct {
	lines       []string
	lastFlush   time.Time
	mu          sync.Mutex
	controlPort string
	outputFile  string
	taskID      string
}

var (
	sinkBuffers   = make(map[string]*SinkBuffer)
	sinkBuffersMu sync.Mutex
)

// FlushAllSinks flushes all pending sink buffers
// This is called by task_runner on shutdown
func FlushAllSinks() {
	sinkBuffersMu.Lock()
	defer sinkBuffersMu.Unlock()

	for _, buffer := range sinkBuffers {
		flushSinkBuffer(buffer.taskID, buffer, buffer.controlPort, buffer.outputFile)
	}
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

	taskID := config["task_id"]
	if taskID == "" {
		// Fallback if task_id not provided (should not happen with updated cli.go)
		taskID = "default-sink"
	}

	controlPort := config["control_port"]
	if controlPort == "" {
		controlPort = "18080"
	}

	// Get or create buffer for this task
	sinkBuffersMu.Lock()
	buffer, exists := sinkBuffers[taskID]
	if !exists {
		buffer = &SinkBuffer{
			lines:       make([]string, 0, 100),
			lastFlush:   time.Now(),
			controlPort: controlPort,
			outputFile:  outputFile,
			taskID:      taskID,
		}
		sinkBuffers[taskID] = buffer

		// Start background flusher for this task if it's new
		go func(tid string, buf *SinkBuffer, port, file string) {
			ticker := time.NewTicker(1 * time.Second)
			defer ticker.Stop()
			for range ticker.C {
				flushSinkBuffer(tid, buf, port, file)
			}
		}(taskID, buffer, controlPort, outputFile)
	}
	sinkBuffersMu.Unlock()

	// Add to buffer
	buffer.mu.Lock()
	buffer.lines = append(buffer.lines, input.Value)
	shouldFlush := len(buffer.lines) >= 100 // Flush on 100 tuples
	buffer.mu.Unlock()

	if shouldFlush {
		flushSinkBuffer(taskID, buffer, controlPort, outputFile)
	}
}

func flushSinkBuffer(taskID string, buffer *SinkBuffer, controlPort, outputFile string) {
	buffer.mu.Lock()
	if len(buffer.lines) == 0 {
		buffer.mu.Unlock()
		return
	}

	// Copy lines to flush and clear buffer
	data := strings.Join(buffer.lines, "\n") + "\n"
	buffer.lines = buffer.lines[:0]
	buffer.lastFlush = time.Now()
	buffer.mu.Unlock()

	// Write batch to HyDFS
	// Use append to add this batch to the file
	endpoint := fmt.Sprintf("http://localhost:%s/append", controlPort)

	// Create multipart form with the line data
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	// Add the data as a file part
	part, err := writer.CreateFormFile("localfile", "data.txt")
	if err != nil {
		log.Printf("[Operator] simple_sink: failed to create form file: %v", err)
		return
	}

	if _, err := part.Write([]byte(data)); err != nil {
		log.Printf("[Operator] simple_sink: failed to write data: %v", err)
		return
	}

	// Add filename field
	if err := writer.WriteField("hydfsfile", outputFile); err != nil {
		log.Printf("[Operator] simple_sink: failed to write filename field: %v", err)
		return
	}

	if err := writer.Close(); err != nil {
		log.Printf("[Operator] simple_sink: failed to close writer: %v", err)
		return
	}

	// Send append request
	req, err := http.NewRequest("POST", endpoint, &buf)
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
			shouldTryCreate = true
			// body, _ := io.ReadAll(resp.Body)
			// log.Printf("[Operator] simple_sink: append returned status %d: %s. Trying create...", resp.StatusCode, string(body))
		}
		resp.Body.Close()
	}

	if shouldTryCreate {
		// Re-create body for retry (buffer was consumed)
		// Since we consumed the buffer, we need to rebuild it.
		// This is expensive but rare (only on first write).
		// Ideally we should have kept the bytes, but for simplicity let's rebuild.

		var buf2 bytes.Buffer
		writer2 := multipart.NewWriter(&buf2)
		part2, _ := writer2.CreateFormFile("localfile", "data.txt")
		part2.Write([]byte(data))
		writer2.WriteField("hydfsfile", outputFile)
		writer2.Close()

		createEndpoint := fmt.Sprintf("http://localhost:%s/create", controlPort)
		req2, _ := http.NewRequest("POST", createEndpoint, &buf2)
		req2.Header.Set("Content-Type", writer2.FormDataContentType())
		resp2, err2 := sinkClient.Do(req2)
		if err2 != nil {
			log.Printf("[Operator] simple_sink: create also failed: %v", err2)
			return
		}
		defer resp2.Body.Close()
	}
}

// OperatorFunc represents a stream processing operator function
// input: the incoming tuple (nil for source operators)
// emit: function to emit output tuples to downstream operators
type OperatorFunc func(input *Tuple, emit func(*Tuple), config map[string]string)

// GetOperator returns the operator function for a given name
func GetOperator(name string) (OperatorFunc, bool) {
	op, exists := OperatorRegistry[name]
	return op, exists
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
