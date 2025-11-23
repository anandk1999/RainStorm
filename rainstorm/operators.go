package rainstorm

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"
)

// OperatorFunc represents a stream processing operator function
// input: the incoming tuple (nil for source operators)
// emit: function to emit output tuples to downstream operators
type OperatorFunc func(input *Tuple, emit func(*Tuple), config map[string]string)

// OperatorRegistry maps operator names to their implementations
var OperatorRegistry = map[string]OperatorFunc{
	"word_source":  WordSourceOperator,
	"word_count":   WordCountOperator,
	"write_output": WriteOutputOperator,
}

// WordSourceOperator reads lines from a HyDFS file and emits them as tuples
func WordSourceOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	inputFile := config["input_file"]
	if inputFile == "" {
		log.Printf("[Operator] word_source: missing input_file config")
		return
	}

	// Read from HyDFS via HTTP GET
	port := config["control_port"]
	if port == "" {
		port = "18080" // Default
	}
	resp, err := http.Get(fmt.Sprintf("http://localhost:%s/get?hydfsfile=%s", port, inputFile))
	if err != nil {
		log.Printf("[Operator] word_source: failed to read %s: %v", inputFile, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("[Operator] word_source: HTTP error %d for %s", resp.StatusCode, inputFile)
		return
	}

	// Read line by line and emit tuples
	scanner := bufio.NewScanner(resp.Body)
	lineNum := 0
	for scanner.Scan() {
		line := scanner.Text()
		lineNum++

		tuple := &Tuple{
			ID:    fmt.Sprintf("line-%d", lineNum),
			Key:   fmt.Sprintf("%d", lineNum),
			Value: line,
		}

		log.Printf("[Operator] word_source: emitting tuple %s: %s", tuple.ID, tuple.Value)
		emit(tuple)
	}

	if err := scanner.Err(); err != nil {
		log.Printf("[Operator] word_source: scanner error: %v", err)
	}

	log.Printf("[Operator] word_source: completed, emitted %d lines", lineNum)
}

// WordCountOperator counts word occurrences and emits aggregated counts
func WordCountOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	// Split line into words and count
	words := strings.Fields(input.Value)

	for i, word := range words {
		// Normalize word (lowercase, remove punctuation)
		word = strings.ToLower(strings.Trim(word, ".,!?;:\"'"))
		if word == "" {
			continue
		}

		// Emit a count tuple for this word
		// Use index to ensure unique IDs for multiple occurrences of the same word
		tuple := &Tuple{
			ID:    fmt.Sprintf("count-%s-%d-%s", input.ID, i, word),
			Key:   word,
			Value: "1", // Count of 1 for this occurrence
		}

		emit(tuple)
	}
}

// WriteOutputOperator writes tuples to a HyDFS file
// Uses a mutex to ensure thread-safe access to the word count state
var (
	wordCountState   = make(map[string]int)
	wordCountMu      sync.Mutex
	flushTimer       *time.Timer
	flushTimerMu     sync.Mutex
	flushOutputFile  string
	flushControlPort string = "18080"
)

func WriteOutputOperator(input *Tuple, emit func(*Tuple), config map[string]string) {
	if input == nil {
		return
	}

	outputFile := config["output_file"]
	if outputFile == "" {
		log.Printf("[Operator] write_output: missing output_file config")
		return
	}

	port := config["control_port"]
	if port != "" {
		flushControlPort = port
	}

	// Store output file for flush
	flushOutputFile = outputFile

	// Aggregate counts in memory
	wordCountMu.Lock()
	word := input.Key
	wordCountState[word]++
	currentCount := wordCountState[word]
	wordCountMu.Unlock()

	log.Printf("[Operator] write_output: %s -> %d", word, currentCount)

	// Set up a timer to flush if no more tuples arrive for 2 seconds
	flushTimerMu.Lock()
	if flushTimer != nil {
		flushTimer.Stop()
	}
	flushTimer = time.AfterFunc(2*time.Second, func() {
		log.Printf("[Operator] write_output: flushing after 2s timeout")
		if err := FlushWordCounts(flushOutputFile); err != nil {
			log.Printf("[Operator] write_output: flush error: %v", err)
		}
	})
	flushTimerMu.Unlock()
}

// FlushWordCounts writes the aggregated word counts to HyDFS
func FlushWordCounts(outputFile string) error {
	wordCountMu.Lock()
	defer wordCountMu.Unlock()

	if len(wordCountState) == 0 {
		log.Printf("[Operator] write_output: no data to flush")
		return nil
	}

	// Format output
	var output bytes.Buffer
	for word, count := range wordCountState {
		output.WriteString(fmt.Sprintf("%s\t%d\n", word, count))
	}

	// Helper to send multipart request
	sendRequest := func(endpoint string) (*http.Response, error) {
		body := &bytes.Buffer{}
		writer := multipart.NewWriter(body)

		// Add hydfsfile field (though it's also in query param, some endpoints might check form)
		_ = writer.WriteField("hydfsfile", outputFile)

		// Create form file
		part, err := writer.CreateFormFile("localfile", "output.txt")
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

	// Robust logic: Try Append -> If fails, Try Create -> If fails, Retry Append

	// 1. Try Append
	resp, err := sendRequest(fmt.Sprintf("http://localhost:%s/append?hydfsfile=%s", flushControlPort, outputFile))

	// If append failed (likely file doesn't exist), try Create
	if err != nil || resp.StatusCode != http.StatusOK {
		if resp != nil {
			resp.Body.Close()
		}
		log.Printf("[Operator] write_output: append failed, trying create for %s", outputFile)

		// 2. Try Create
		resp, err = sendRequest(fmt.Sprintf("http://localhost:%s/create?hydfsfile=%s", flushControlPort, outputFile))

		// If create failed (maybe race condition, someone else created it), retry Append
		if err != nil || resp.StatusCode != http.StatusOK {
			if resp != nil {
				resp.Body.Close()
			}
			log.Printf("[Operator] write_output: create failed, retrying append for %s", outputFile)

			// 3. Retry Append
			resp, err = sendRequest(fmt.Sprintf("http://localhost:%s/append?hydfsfile=%s", flushControlPort, outputFile))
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

	log.Printf("[Operator] write_output: flushed %d words to %s", len(wordCountState), outputFile)

	// Don't clear state after flushing - accumulate counts across all flushes
	// This ensures we don't lose data if more tuples arrive after a flush
	// wordCountState = make(map[string]int)  // REMOVED

	return nil
}

// GetOperator returns the operator function for a given name
func GetOperator(name string) (OperatorFunc, bool) {
	op, exists := OperatorRegistry[name]
	return op, exists
}
