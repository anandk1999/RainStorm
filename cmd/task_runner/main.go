package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"mime/multipart"
	"mp4-g02/rainstorm"
	"net"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

var (
	taskID     = flag.String("task_id", "", "Task ID")
	opID       = flag.String("op_id", "", "Operator ID")
	opExe      = flag.String("op_exe", "", "Operator Executable Name")
	port       = flag.Int("port", 0, "Port to listen on")
	masterAddr = flag.String("master", "", "Master address")
	hyDFSPort  = flag.String("hydfs_port", "", "HyDFS Control Port")
	isSource   = flag.Bool("is_source", false, "Is source operator")

	// Global state
	topology  *rainstorm.JobTopology
	routing   map[string]map[string]string // OpID -> TaskID -> WorkerAddr
	routingMu sync.RWMutex                 // Protects routing map
	config    map[string]string

	// Duplicate detection
	processedIDs   = make(map[string]bool)
	processedIDsMu sync.Mutex // Protects processedIDs

	// Exactly-once: Track unacked tuples for retransmission
	unackedTuples = make(map[string]*rainstorm.Tuple)
	unackedMu     sync.RWMutex

	// Metrics tracking for autoscaling
	tuplesReceived   int64
	tuplesEmitted    int64
	metricsStartTime time.Time
	metricsMu        sync.Mutex

	// Barrier-based	// Checkpoint state
	lastCheckpointID          int64
	lastCompletedCheckpointID int64 // Track last completed checkpoint to ignore late barriers
	checkpointStateMu         sync.RWMutex
	pendingBarriers           map[string]int64   // sourceID -> checkpointID
	bufferedTuples            []*rainstorm.Tuple // Tuples buffered during barrier alignment
	upstreamSources           map[string]bool    // Set of upstream task addresses

	// Shutdown state
	shuttingDown bool
	shutdownMu   sync.RWMutex
)

func main() {
	flag.Parse()

	if *taskID == "" || *opExe == "" || *port == 0 {
		log.Fatal("Missing required arguments: -task_id, -op_exe, -port")
	}

	// Parse config from remaining args (key=value)
	config = make(map[string]string)
	for _, arg := range flag.Args() {
		parts := bytes.SplitN([]byte(arg), []byte("="), 2)
		if len(parts) == 2 {
			config[string(parts[0])] = string(parts[1])
		}
	}

	// Add HyDFS port to config if provided
	if *hyDFSPort != "" {
		config["control_port"] = *hyDFSPort
	}

	// Add task_id to config
	config["task_id"] = *taskID

	// Initialize checkpoint maps
	pendingBarriers = make(map[string]int64)
	upstreamSources = make(map[string]bool)

	// Setup logging
	log.SetPrefix(fmt.Sprintf("[TaskRunner %s] ", *taskID))
	log.Printf("Starting task runner for op %s on port %d", *opExe, *port)

	// Start retransmission goroutine for exactly-once
	go retransmitLoop()

	// Start barrier injection for source operators
	if *isSource {
		go startBarrierInjection()
	}

	// Start metrics reporter
	metricsStartTime = time.Now()
	go metricsReporter()

	// Check if source
	// isSource flag is parsed by flag.Parse()

	// Start HTTP server
	http.HandleFunc("/tuple", handleTuple)

	http.HandleFunc("/ack", handleAck)
	http.HandleFunc("/set_topology", handleSetTopology)
	http.HandleFunc("/set_routing", handleSetRouting)
	http.HandleFunc("/reset", handleReset)
	http.HandleFunc("/stop", func(w http.ResponseWriter, r *http.Request) {
		log.Printf("Received stop signal, initiating graceful shutdown...")

		// 1. Stop accepting new tuples
		shutdownMu.Lock()
		shuttingDown = true
		shutdownMu.Unlock()

		// 2. Flush sinks
		rainstorm.FlushAllSinks()

		// 3. Wait for unacked tuples to drain (max 30 seconds)
		timeout := time.After(30 * time.Second)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		drained := false
		for !drained {
			select {
			case <-timeout:
				log.Printf("Shutdown timeout reached, some tuples may be unacked")
				drained = true
			case <-ticker.C:
				unackedMu.RLock()
				count := len(unackedTuples)
				unackedMu.RUnlock()
				if count == 0 {
					log.Printf("All tuples acked, proceeding to exit")
					drained = true
				}
			}
		}

		w.WriteHeader(http.StatusOK)
		go func() {
			time.Sleep(100 * time.Millisecond)
			log.Printf("Exiting...")
			os.Exit(0)
		}()
	})

	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), nil))
}

// handleTuple processes an incoming tuple
func handleTuple(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	shutdownMu.RLock()
	if shuttingDown {
		shutdownMu.RUnlock()
		http.Error(w, "Service Unavailable: Shutting down", http.StatusServiceUnavailable)
		return
	}
	shutdownMu.RUnlock()

	var tuple rainstorm.Tuple
	if err := json.NewDecoder(r.Body).Decode(&tuple); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Track metrics (count all received tuples including barriers)
	metricsMu.Lock()
	tuplesReceived++
	metricsMu.Unlock()

	// Handle barriers separately
	if tuple.IsBarrier {
		handleBarrier(&tuple)
		w.WriteHeader(http.StatusOK)
		return
	}

	// Check for duplicates (exactly-once)
	processedIDsMu.Lock()
	if processedIDs[tuple.ID] {
		processedIDsMu.Unlock()
		// Log duplicate rejection for demo (exactly-once verification)
		log.Printf("[DUPLICATE_REJECTED] Task %s: Tuple %s already processed", *taskID, tuple.ID)
		// Already processed, send ACK and skip
		sendAck(tuple.SourceTaskAddr, tuple.ID)
		w.WriteHeader(http.StatusOK)
		return
	}
	processedIDs[tuple.ID] = true
	processedIDsMu.Unlock()

	// Get operator function
	opFunc, exists := rainstorm.GetOperator(*opExe)
	if !exists {
		log.Fatalf("Operator not found: %s", *opExe)
	}

	// Process tuple through operator with emit callback
	emitWithMetrics := func(t *rainstorm.Tuple) {
		// Log output tuple for demo (continuous output verification)
		log.Printf("[OUTPUT] Task %s emitted tuple: key=%s value=%s", *taskID, t.Key, t.Value)
		emitTuple(t)
		metricsMu.Lock()
		tuplesEmitted++
		metricsMu.Unlock()
	}

	opFunc(&tuple, emitWithMetrics, config)

	// Send ACK back to source for exactly-once
	sendAck(tuple.SourceTaskAddr, tuple.ID)

	w.WriteHeader(http.StatusOK)
}

// emitTuple forwards a tuple to the next stage with exactly-once tracking
func emitTuple(tuple *rainstorm.Tuple) {
	// Barriers don't need ACK tracking
	if tuple.IsBarrier {
		log.Printf("[DEBUG-EMIT] Emitting BARRIER %d from task %s", tuple.CheckpointID, *taskID)
		// Set source address for routing
		localIP := getLocalIP()
		tuple.SourceTaskAddr = fmt.Sprintf("%s:%d", localIP, *port)
		tuple.SourceTaskID = *taskID
	} else {
		// Normal tuple: set timestamp for timeout tracking
		tuple.Timestamp = time.Now()

		// Set source task address for ACK return path
		// CRITICAL: Must use Worker IP, not localhost, for distributed ACKs
		localIP := getLocalIP()
		tuple.SourceTaskAddr = fmt.Sprintf("%s:%d", localIP, *port)
		tuple.SourceTaskID = *taskID

		// Track as unacked
		unackedMu.Lock()
		unackedTuples[tuple.ID] = tuple
		count := len(unackedTuples)
		unackedMu.Unlock()
		if count%100 == 0 {
			log.Printf("[DEBUG-ACK] Added tuple %s to unacked (total: %d)", tuple.ID, count)
		}
	}

	// If no topology/routing yet, we can't emit
	routingMu.RLock()
	hasRouting := routing != nil
	routingMu.RUnlock()

	if topology == nil || !hasRouting {
		log.Printf("[DEBUG-EMIT] ERROR: Cannot emit tuple, missing topology/routing (topology=%v, routing=%v)", topology != nil, hasRouting)
		return
	}

	if !tuple.IsBarrier {
		log.Printf("[DEBUG-EMIT] Emitting NORMAL tuple %s with key=%s from task %s", tuple.ID, tuple.Key, *taskID)
	}

	// Find current stage in topology
	var currentStage string
	var nextStage string

	// Iterate stages to find where we are
	// Note: This is inefficient, better to store current stage in config or args
	// For now, let's look up by OpID
	for stage, op := range topology.Tasks {
		if op == *opID {
			currentStage = stage
			break
		}
	}

	if currentStage == "" {
		log.Printf("[DEBUG-EMIT] ERROR: Could not find current stage for OpID '%s' (len=%d)", *opID, len(*opID))
		log.Printf("[DEBUG-EMIT] ERROR: Topology Tasks: %+v", topology.Tasks)
		return
	}

	log.Printf("[DEBUG-EMIT] Current stage: %s, OpID: %s", currentStage, *opID)

	// Find next stage(s)
	// Topology structure: Tasks map[stage]opID, Edges map[srcStage][]dstStage
	// We need to handle multiple downstream stages
	downstreamStages, ok := topology.Edges[currentStage]
	if !ok || len(downstreamStages) == 0 {
		// Sink or end of pipeline
		log.Printf("[DEBUG-EMIT] No downstream stages (sink task), dropping tuple")
		return
	}

	log.Printf("[DEBUG-EMIT] Downstream stages: %v", downstreamStages)

	for _, nextStage = range downstreamStages {
		nextOpID := topology.Tasks[nextStage]

		// Get tasks for next operator
		routingMu.RLock()
		nextTasks := routing[nextOpID]
		routingMu.RUnlock()

		if len(nextTasks) == 0 {
			log.Printf("Warning: No tasks found for next stage %s (OpID %s)", nextStage, nextOpID)

			// Debug: Print available keys
			routingMu.RLock()
			keys := make([]string, 0, len(routing))
			for k := range routing {
				keys = append(keys, k)
			}
			routingMu.RUnlock()
			log.Printf("Available routing keys: %v", keys)

			continue
		}

		// Sort task IDs for consistent hashing/iteration
		var taskIDs []string
		for tid := range nextTasks {
			taskIDs = append(taskIDs, tid)
		}
		sort.Strings(taskIDs)

		// BARRIER BROADCAST: Send to ALL downstream tasks
		if tuple.IsBarrier {
			log.Printf("[Barrier] Broadcasting barrier %d to stage %s (%d tasks)", tuple.CheckpointID, nextStage, len(taskIDs))
			for _, targetTaskID := range taskIDs {
				targetWorkerAddr := nextTasks[targetTaskID]
				sendTupleToWorker(targetWorkerAddr, targetTaskID, tuple)
			}
			continue
		}

		// NORMAL TUPLE: Hash partition using consistent hashing
		hash := 0
		for i := 0; i < len(tuple.Key); i++ {
			hash = 31*hash + int(tuple.Key[i])
		}
		if hash < 0 {
			hash = -hash
		}

		// Select target task using Jump Hash for consistent partitioning
		// This minimizes reassignment when tasks are added/removed during autoscaling
		targetIndex := jumpHash(uint64(hash), len(taskIDs))
		targetTaskID := taskIDs[targetIndex]
		targetWorkerAddr := nextTasks[targetTaskID]

		sendTupleToWorker(targetWorkerAddr, targetTaskID, tuple)
	}
}

// handleSetTopology processes topology updates
func handleSetTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var topo rainstorm.JobTopology
	if err := json.NewDecoder(r.Body).Decode(&topo); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	topology = &topo
	log.Printf("Updated topology: %+v", topology)

	// If we are a source and have routing, start the operator
	routingMu.RLock()
	hasRouting := routing != nil
	routingMu.RUnlock()

	if *isSource && hasRouting {
		go startSourceOperator()
	}

	w.WriteHeader(http.StatusOK)
}

// handleSetRouting processes routing updates
func handleSetRouting(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var route map[string]map[string]string
	if err := json.NewDecoder(r.Body).Decode(&route); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	routingMu.Lock()
	routing = route
	routingMu.Unlock()

	log.Printf("[DEBUG-ROUTING] Updated routing for task %s:", *taskID)
	for opID, tasks := range route {
		log.Printf("[DEBUG-ROUTING]   OpID '%s' has %d tasks: %v", opID, len(tasks), tasks)
	}

	// If we are a source and have topology, start the operator
	if *isSource && topology != nil {
		go startSourceOperator()
	}

	w.WriteHeader(http.StatusOK)
}

// handleReset clears all global state for reuse across jobs
func handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	log.Printf("[Reset] Clearing all global state for task %s", *taskID)

	// Clear duplicate detection
	processedIDsMu.Lock()
	processedIDs = make(map[string]bool)
	processedIDsMu.Unlock()

	// Clear unacked tuples
	unackedMu.Lock()
	unackedTuples = make(map[string]*rainstorm.Tuple)
	unackedMu.Unlock()

	// Reset metrics
	metricsMu.Lock()
	tuplesReceived = 0
	tuplesEmitted = 0
	metricsStartTime = time.Now()
	metricsMu.Unlock()

	// Clear checkpoint state
	checkpointStateMu.Lock()
	lastCheckpointID = 0
	lastCompletedCheckpointID = 0
	pendingBarriers = make(map[string]int64)
	bufferedTuples = nil
	upstreamSources = make(map[string]bool)
	checkpointStateMu.Unlock()

	log.Printf("[Reset] State cleared successfully")
	w.WriteHeader(http.StatusOK)
}

// sendAck sends an ACK message back to the source task
func sendAck(sourceAddr string, tupleID string) {
	ack := rainstorm.AckMessage{
		TupleID: tupleID,
		TaskID:  *taskID,
	}

	jsonBytes, err := json.Marshal(ack)
	if err != nil {
		log.Printf("Failed to marshal ACK: %v", err)
		return
	}

	url := fmt.Sprintf("http://%s/ack", sourceAddr)
	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		// Don't log error for every failed ACK to avoid spam
		return
	}
	defer resp.Body.Close()
}

func sendTupleToWorker(addr string, targetTaskID string, tuple *rainstorm.Tuple) {
	url := fmt.Sprintf("http://%s/tuple?task_id=%s", addr, targetTaskID)
	jsonBytes, _ := json.Marshal(tuple)

	// Retry configuration
	maxRetries := 10
	baseDelay := 100 * time.Millisecond
	maxDelay := 2 * time.Second

	for i := 0; i < maxRetries; i++ {
		resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))

		shouldRetry := false
		if err != nil {
			log.Printf("Failed to send tuple to %s (attempt %d/%d): %v", url, i+1, maxRetries, err)
			shouldRetry = true
		} else {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				log.Printf("Emitted tuple: %s to %s", tuple.ID, targetTaskID)
				return
			}

			// Retry on 503 (Shutting down) or 500s
			if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode >= 500 {
				log.Printf("Failed to send tuple to %s (attempt %d/%d): status %d", url, i+1, maxRetries, resp.StatusCode)
				shouldRetry = true
			} else {
				log.Printf("Failed to send tuple to %s: status %d (non-retriable)", url, resp.StatusCode)
				return
			}
		}

		if shouldRetry {
			if i == maxRetries-1 {
				log.Printf("ERROR: Max retries reached for tuple %s to %s. Tuple dropped.", tuple.ID, targetTaskID)
				return
			}

			// Exponential backoff with jitter
			delay := baseDelay * time.Duration(1<<i)
			if delay > maxDelay {
				delay = maxDelay
			}
			// Add jitter
			delay += time.Duration(rand.Intn(50)) * time.Millisecond

			time.Sleep(delay)
		}
	}
}

// handleAck removes tuples from unacked map when ACK is received
func handleAck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var ack rainstorm.AckMessage
	if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Remove from unacked
	unackedMu.Lock()
	delete(unackedTuples, ack.TupleID)
	count := len(unackedTuples)
	unackedMu.Unlock()

	// log.Printf("ACK received for tuple %s", ack.TupleID)
	if count%100 == 0 {
		log.Printf("[DEBUG-ACK] ACK received for %s (remaining unacked: %d)", ack.TupleID, count)
	}
	w.WriteHeader(http.StatusOK)
}

// retransmitLoop periodically checks for timed-out unacked tuples and retransmits them
func retransmitLoop() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		unackedMu.RLock()
		var toRetransmit []*rainstorm.Tuple
		count := len(unackedTuples)
		var maxAge time.Duration
		for _, tuple := range unackedTuples {
			age := time.Since(tuple.Timestamp)
			if age > maxAge {
				maxAge = age
			}
			if age > 3*time.Second {
				toRetransmit = append(toRetransmit, tuple)
			}
		}
		unackedMu.RUnlock()

		if count > 0 {
			log.Printf("[DEBUG-ACK] Retransmit check: %d unacked, %d timed out, max age: %v", count, len(toRetransmit), maxAge)
		}

		if len(toRetransmit) > 0 {
			log.Printf("Retransmitting %d timed-out tuples", len(toRetransmit))
			for _, tuple := range toRetransmit {
				// Update timestamp to prevent immediate re-retransmission
				tuple.Timestamp = time.Now()
				emitTuple(tuple)
			}
		}
	}
}

// startBarrierInjection periodically injects checkpoint barriers from source
func startBarrierInjection() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	log.Printf("[Barrier] Starting barrier injection (every 5s)")

	for range ticker.C {
		checkpointStateMu.Lock()
		lastCheckpointID++
		checkpointID := lastCheckpointID
		checkpointStateMu.Unlock()

		barrier := &rainstorm.Tuple{
			ID:            fmt.Sprintf("barrier-%d-%s", checkpointID, *taskID),
			IsBarrier:     true,
			CheckpointID:  checkpointID,
			BarrierSource: *taskID,
			SourceTaskID:  *taskID,
			Timestamp:     time.Now(),
		}

		log.Printf("[Barrier] Injecting checkpoint barrier %d", checkpointID)
		emitTuple(barrier)
	}
}

// getLocalIP returns the non-loopback local IP of the host
func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "localhost"
	}
	for _, address := range addrs {
		if ipnet, ok := address.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "localhost"
}

// jumpHash implements Google's Jump Consistent Hash algorithm
// This provides consistent hashing with minimal key reassignment during autoscaling
// Only ~1/N keys move when adding the Nth bucket
// metricsReporter periodically reports task metrics to the Master
func metricsReporter() {
	if masterAddr == nil || *masterAddr == "" {
		log.Printf("[Metrics] Master address not set, skipping metrics reporting")
		return
	}

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		metricsMu.Lock()
		received := tuplesReceived
		emitted := tuplesEmitted
		elapsed := time.Since(metricsStartTime).Seconds()
		metricsMu.Unlock()

		// Calculate input rate (tuples per second)
		var inputRate float64
		if elapsed > 0 {
			inputRate = float64(received) / elapsed
		}

		metrics := rainstorm.TaskMetrics{
			TaskID:         *taskID,
			TuplesReceived: received,
			TuplesEmitted:  emitted,
			LastUpdate:     time.Now(),
			InputRate:      inputRate,
		}

		metricsJSON, err := json.Marshal(metrics)
		if err != nil {
			log.Printf("[Metrics] Failed to marshal: %v", err)
			continue
		}

		url := fmt.Sprintf("http://%s/report_metrics", *masterAddr)
		client := &http.Client{Timeout: 2 * time.Second}
		resp, err := client.Post(url, "application/json", bytes.NewReader(metricsJSON))
		if err != nil {
			// Silently ignore - Master might be temporarily unavailable
			continue
		}
		resp.Body.Close()
	}
}

func jumpHash(key uint64, numBuckets int) int {
	var b int64 = -1
	var j int64 = 0
	for j < int64(numBuckets) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(b)
}

// handleBarrier processes a checkpoint barrier
func handleBarrier(barrier *rainstorm.Tuple) {
	checkpointStateMu.Lock()
	defer checkpointStateMu.Unlock()

	sourceID := barrier.SourceTaskID
	if sourceID == "" {
		// Fallback for backward compatibility or if missing
		sourceID = barrier.SourceTaskAddr
	}
	checkpointID := barrier.CheckpointID

	log.Printf("[Barrier] Received barrier %d from %s", checkpointID, sourceID)

	// Check if already completed
	if checkpointID <= lastCompletedCheckpointID {
		log.Printf("[Barrier] Ignoring barrier %d from %s (already completed %d)", checkpointID, sourceID, lastCompletedCheckpointID)
		return
	}

	// SOURCE TASKS: Skip alignment, forward immediately (no upstreams)
	if *isSource {
		log.Printf("[Barrier] Source task - forwarding barrier %d immediately", checkpointID)
		lastCompletedCheckpointID = checkpointID
		snapshotState(checkpointID)
		emitTuple(barrier)
		return
	}

	// NON-SOURCE TASKS: Track barriers from upstreams
	// Record barrier from this source
	pendingBarriers[sourceID] = checkpointID
	upstreamSources[sourceID] = true

	// Check if all inputs have sent this barrier
	if allInputsAligned(checkpointID) {
		log.Printf("[Barrier] Alignment complete for checkpoint %d", checkpointID)

		// Update completed ID
		lastCompletedCheckpointID = checkpointID

		// Snapshot state
		snapshotState(checkpointID)

		// Forward barrier downstream
		emitTuple(barrier)

		// Clear pending for this checkpoint
		clearPendingBarriers(checkpointID)

		// Process buffered tuples
		processBufferedTuples()
	}
}

// allInputsAligned checks if all upstream sources have sent the barrier
func allInputsAligned(checkpointID int64) bool {
	// Sources bypassed in handleBarrier(), should never reach here
	// Single-input tasks: always aligned (one barrier is enough)
	if len(upstreamSources) <= 1 {
		return true
	}

	// Multi-input tasks: need barriers from ALL upstreams
	for source := range upstreamSources {
		barrierID, exists := pendingBarriers[source]
		if !exists || barrierID < checkpointID {
			return false
		}
	}
	return true
}

// clearPendingBarriers clears barriers for completed checkpoint
func clearPendingBarriers(checkpointID int64) {
	for source, bid := range pendingBarriers {
		if bid == checkpointID {
			delete(pendingBarriers, source)
		}
	}
}

// isBarrierAlignmentPending checks if we're waiting for barriers
func isBarrierAlignmentPending() bool {
	checkpointStateMu.RLock()
	defer checkpointStateMu.RUnlock()

	// Sources don't block (handled in handleBarrier)
	if *isSource {
		return false
	}

	// Single-input tasks don't need alignment
	if len(upstreamSources) <= 1 {
		return false
	}

	// Multi-input: pending if we have some barriers but not all
	isPending := len(pendingBarriers) > 0 && len(pendingBarriers) < len(upstreamSources)

	if isPending {
		log.Printf("[DEBUG-BLOCK] Barrier alignment PENDING: have %d/%d barriers. Upstreams=%v, Pending=%v",
			len(pendingBarriers), len(upstreamSources), getMapKeys(upstreamSources), pendingBarriers)
	}

	return isPending
}

// Helper to get map keys for logging
func getMapKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// bufferTuple adds a tuple to the buffer during barrier alignment
func bufferTuple(tuple *rainstorm.Tuple) {
	checkpointStateMu.Lock()
	defer checkpointStateMu.Unlock()
	bufferedTuples = append(bufferedTuples, tuple)
	log.Printf("[Barrier] Buffered tuple %s (total: %d)", tuple.ID, len(bufferedTuples))
}

// processBufferedTuples processes tuples that were buffered
func processBufferedTuples() {
	tuples := bufferedTuples
	bufferedTuples = nil

	log.Printf("[Barrier] Processing %d buffered tuples", len(tuples))

	// Unlock before processing to avoid deadlock
	checkpointStateMu.Unlock()

	// Get operator
	opFunc, exists := rainstorm.GetOperator(*opExe)
	if !exists {
		log.Printf("[Barrier] Warning: operator %s not found", *opExe)
		checkpointStateMu.Lock()
		return
	}

	for _, tuple := range tuples {
		// Check duplicates
		processedIDsMu.Lock()
		if !processedIDs[tuple.ID] {
			processedIDs[tuple.ID] = true
			processedIDsMu.Unlock()

			// Process tuple
			opFunc(tuple, emitTuple, config)

			// Send ACK
			if tuple.SourceTaskAddr != "" {
				go sendAck(tuple.SourceTaskAddr, tuple.ID)
			}
		} else {
			processedIDsMu.Unlock()
		}
	}

	checkpointStateMu.Lock()
}

// snapshotState saves task state for checkpoint recovery
func snapshotState(checkpointID int64) {
	log.Printf("[Checkpoint] Snapshotting state for checkpoint %d", checkpointID)

	// Collect processedIDs
	processedIDsMu.Lock()
	processedIDsCopy := make([]string, 0, len(processedIDs))
	for id := range processedIDs {
		processedIDsCopy = append(processedIDsCopy, id)
	}
	processedIDsMu.Unlock()

	state := map[string]interface{}{
		"checkpoint_id":      checkpointID,
		"task_id":            *taskID,
		"processed_ids":      processedIDsCopy,
		"timestamp":          time.Now().Unix(),
		"last_checkpoint_id": checkpointID,
	}

	// Save to HyDFS (append-only log)
	logFilename := fmt.Sprintf("task-%s.log", *taskID)

	// Create a log entry wrapper
	logEntry := struct {
		Type      string      `json:"type"`
		Timestamp int64       `json:"timestamp"`
		Data      interface{} `json:"data"`
	}{
		Type:      "checkpoint",
		Timestamp: time.Now().UnixNano(),
		Data:      state,
	}

	entryJSON, err := json.Marshal(logEntry)
	if err != nil {
		log.Printf("[Checkpoint] Failed to marshal log entry: %v", err)
		return
	}

	// Append newline for readability/parsing
	entryJSON = append(entryJSON, '\n')

	// Write to HyDFS
	if err := appendToHyDFS(logFilename, entryJSON); err != nil {
		log.Printf("[Checkpoint] Failed to append to HyDFS: %v", err)
		// Don't return, still try to notify completion so we don't stall
		// In a real system, we might want to retry or fail hard
	} else {
		log.Printf("[Checkpoint] Successfully appended state to %s in HyDFS", logFilename)
	}

	// Notify Master
	notifyCheckpointComplete(checkpointID)

	log.Printf("[Checkpoint] Snapshot complete for checkpoint %d", checkpointID)
}

// appendToHyDFS appends data to a file in HyDFS
func appendToHyDFS(filename string, data []byte) error {
	if config["control_port"] == "" {
		return fmt.Errorf("HyDFS control port not set")
	}

	// Construct multipart request
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	// Add hydfsfile field
	if err := writer.WriteField("hydfsfile", filename); err != nil {
		return fmt.Errorf("failed to write hydfsfile field: %v", err)
	}

	// Add localfile field (the data)
	part, err := writer.CreateFormFile("localfile", "append_data")
	if err != nil {
		return fmt.Errorf("failed to create form file: %v", err)
	}
	if _, err := part.Write(data); err != nil {
		return fmt.Errorf("failed to write data to form: %v", err)
	}

	if err := writer.Close(); err != nil {
		return fmt.Errorf("failed to close writer: %v", err)
	}

	// Send request to local HyDFS agent
	url := fmt.Sprintf("http://localhost:%s/append", config["control_port"])
	req, err := http.NewRequest(http.MethodPost, url, body)
	if err != nil {
		return fmt.Errorf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Read body for error message
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("HyDFS append failed with status %d: %s", resp.StatusCode, string(respBody))
	}

	return nil
}

// notifyCheckpointComplete tells Master this task finished checkpointing
func notifyCheckpointComplete(checkpointID int64) {
	if *masterAddr == "" {
		return
	}

	// Run in goroutine to avoid blocking the checkpoint lock
	go func() {
		ack := map[string]interface{}{
			"checkpoint_id": checkpointID,
			"task_id":       *taskID,
		}

		jsonBytes, _ := json.Marshal(ack)
		masterURL := fmt.Sprintf("http://%s/checkpoint/ack", *masterAddr)

		resp, err := http.Post(masterURL, "application/json", bytes.NewReader(jsonBytes))
		if err != nil {
			log.Printf("[Checkpoint] Failed to notify master: %v", err)
			return
		}
		defer resp.Body.Close()

		log.Printf("[Checkpoint] Notified master of checkpoint %d completion", checkpointID)
	}()
}

// recoverFromCheckpoint restores state from a checkpoint (for future use)
func recoverFromCheckpoint(checkpointID int64) error {
	filename := fmt.Sprintf("checkpoint-%s-%d.json", *taskID, checkpointID)

	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}

	var state map[string]interface{}
	json.Unmarshal(data, &state)

	// Restore processedIDs
	if pids, ok := state["processed_ids"].([]interface{}); ok {
		processedIDsMu.Lock()
		for _, pid := range pids {
			if pidStr, ok := pid.(string); ok {
				processedIDs[pidStr] = true
			}
		}
		processedIDsMu.Unlock()
	}

	log.Printf("[Recovery] Recovered from checkpoint %d", checkpointID)
	return nil
}
