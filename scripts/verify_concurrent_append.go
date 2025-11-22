package main

import (
	"bytes"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	NumRequests = 20
	Filename    = "concurrent_test.txt"
	LocalFile   = "test_block.txt"
)

var Ports = []int{18080, 18081, 18082} // Control ports for the 3 nodes

func main() {
	// Create a dummy local file to append
	os.WriteFile(LocalFile, []byte("some data block\n"), 0644)
	defer os.Remove(LocalFile)

	// Create the file first
	fmt.Println("Creating file...")
	if err := uploadFile("create", Ports[0]); err != nil {
		fmt.Printf("Failed to create file: %v\n", err)
		os.Exit(1)
	}

	// Launch concurrent appends
	fmt.Printf("Launching %d concurrent appends...\n", NumRequests)
	var wg sync.WaitGroup
	var failCount int32
	start := time.Now()

	for i := 0; i < NumRequests; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// Pick a random node to send the request to
			port := Ports[id%len(Ports)]
			if err := uploadFile("append", port); err != nil {
				fmt.Printf("Append %d failed: %v\n", id, err)
				atomic.AddInt32(&failCount, 1)
			} else {
				// fmt.Printf("Append %d success\n", id)
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)
	fmt.Printf("All appends completed in %v\n", duration)

	if failCount > 0 {
		fmt.Printf("Test FAILED: %d/%d appends failed\n", failCount, NumRequests)
		os.Exit(1)
	}

	// Verify results (check file size/blocks)
	// We can use 'ls' or 'get' to check
	// For simplicity, let's just check the block count via a get-meta call (internal API)
	// or just use the client 'ls' command if we had it wrapped.
	// Let's just print the 'ls' output from one node.

	resp, err := http.Get(fmt.Sprintf("http://localhost:%d/ls?hydfsfile=%s", Ports[0], Filename))
	if err != nil {
		fmt.Printf("Failed to ls: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Println("Final LS Output:")
	fmt.Println(string(body))
}

func uploadFile(op string, port int) error {
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	writer.WriteField("hydfsfile", Filename)
	part, _ := writer.CreateFormFile("localfile", LocalFile)
	fileContent, _ := os.ReadFile(LocalFile)
	part.Write(fileContent)
	writer.Close()

	url := fmt.Sprintf("http://localhost:%d/%s", port, op)
	req, _ := http.NewRequest("POST", url, body)
	req.Header.Set("Content-Type", writer.FormDataContentType())

	// Increase timeout to 60s to handle serialization delay
	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	return nil
}
