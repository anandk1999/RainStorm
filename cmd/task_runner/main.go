package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"mp4-g02/rainstorm"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// TaskRunner manages the execution of an operator process
type TaskRunner struct {
	TaskID       string
	OperatorID   string
	OperatorExe  string
	Args         []string
	Port         int
	MasterAddr   string
	HyDFSControl int

	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	inputChan chan *rainstorm.Tuple
	stopChan  chan struct{}

	// Routing info
	mu       sync.RWMutex
	topology map[string][]string
	routing  map[string]map[string]string // OpID -> TaskID -> Addr

	// Tracking
	unackedMu     sync.RWMutex
	unackedTuples map[string]*rainstorm.Tuple // TupleID -> Tuple
	processedIDs  map[string]bool             // TupleID -> true (deduplication)

	// Metrics
	metrics *rainstorm.TaskMetrics
}

func main() {
	taskID := flag.String("task_id", "", "Task ID")
	opID := flag.String("op_id", "", "Operator ID (e.g. op-stage1)")
	opExe := flag.String("op_exe", "", "Operator executable name (e.g. word_count)")
	port := flag.Int("port", 0, "Port to listen on")
	masterAddr := flag.String("master", "", "Master address")
	hydfsPort := flag.Int("hydfs_port", 18080, "HyDFS control port")

	flag.Parse()

	if *taskID == "" || *opID == "" || *opExe == "" || *port == 0 {
		log.Fatal("Usage: task_runner -task_id <id> -op_id <oid> -op_exe <name> -port <port> [op_args...]")
	}

	// Remaining args are operator config
	opArgs := flag.Args()

	runner := &TaskRunner{
		TaskID:        *taskID,
		OperatorID:    *opID,
		OperatorExe:   *opExe,
		Args:          opArgs,
		Port:          *port,
		MasterAddr:    *masterAddr,
		HyDFSControl:  *hydfsPort,
		inputChan:     make(chan *rainstorm.Tuple, 1000),
		stopChan:      make(chan struct{}),
		topology:      make(map[string][]string),
		routing:       make(map[string]map[string]string),
		unackedTuples: make(map[string]*rainstorm.Tuple),
		processedIDs:  make(map[string]bool),
		metrics: &rainstorm.TaskMetrics{
			TaskID:     *taskID,
			LastUpdate: time.Now(),
		},
	}

	// Start HTTP server
	go runner.startServer()

	// Start Operator Process
	if err := runner.startOperator(); err != nil {
		log.Fatalf("Failed to start operator: %v", err)
	}

	// Start retransmit loop
	go runner.retransmitLoop()

	// Wait for stop signal or process exit
	<-runner.stopChan
}

func (tr *TaskRunner) startServer() {
	mux := http.NewServeMux()
	mux.HandleFunc("/tuple", tr.handleTuple)
	mux.HandleFunc("/set_topology", tr.handleSetTopology)
	mux.HandleFunc("/set_routing", tr.handleSetRouting)
	mux.HandleFunc("/ack", tr.handleAck)

	addr := fmt.Sprintf(":%d", tr.Port)
	log.Printf("TaskRunner %s listening on %s", tr.TaskID, addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("HTTP server failed: %v", err)
	}
}

func (tr *TaskRunner) startOperator() error {
	// Construct command: ./op_exe <op_name> <args...>
	cmdArgs := append([]string{tr.OperatorExe}, tr.Args...)
	// Add hydfs control port to config if not present
	hasControlPort := false
	for _, arg := range tr.Args {
		if strings.HasPrefix(arg, "control_port=") {
			hasControlPort = true
			break
		}
	}
	if !hasControlPort {
		cmdArgs = append(cmdArgs, fmt.Sprintf("control_port=%d", tr.HyDFSControl))
	}

	tr.cmd = exec.Command("./op_exe", cmdArgs...)

	var err error
	tr.stdin, err = tr.cmd.StdinPipe()
	if err != nil {
		return err
	}

	tr.stdout, err = tr.cmd.StdoutPipe()
	if err != nil {
		return err
	}

	// Redirect stderr to parent stderr for logging
	tr.cmd.Stderr = os.Stderr

	log.Printf("Starting operator process: ./op_exe %v", cmdArgs)
	if err := tr.cmd.Start(); err != nil {
		return err
	}

	// Start output reader
	go tr.readOutput()

	// Start input feeder (if not source)
	if !strings.HasSuffix(tr.OperatorExe, "_source") {
		go tr.feedInput()
	}

	return nil
}

func (tr *TaskRunner) feedInput() {
	for tuple := range tr.inputChan {
		// Deduplication
		tr.unackedMu.Lock()
		if tr.processedIDs[tuple.ID] {
			tr.unackedMu.Unlock()
			// Already processed, just ack it back to sender to be safe
			go tr.sendAck(tuple.SourceID, tuple.ID, tuple.TaskID)
			continue
		}
		tr.processedIDs[tuple.ID] = true
		tr.unackedMu.Unlock()

		jsonBytes, err := json.Marshal(tuple)
		if err != nil {
			log.Printf("Failed to marshal tuple: %v", err)
			continue
		}

		_, err = fmt.Fprintln(tr.stdin, string(jsonBytes))
		if err != nil {
			log.Printf("Failed to write to operator stdin: %v", err)
			return
		}

		tr.metrics.TuplesReceived++
	}
}

func (tr *TaskRunner) readOutput() {
	scanner := bufio.NewScanner(tr.stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}

		var tuple rainstorm.Tuple
		if err := json.Unmarshal([]byte(line), &tuple); err != nil {
			log.Printf("Failed to unmarshal output tuple: %v", err)
			continue
		}

		// Check for ACK marker
		if tuple.ID == "ACK" {
			inputTupleID := tuple.Key
			senderTaskID := tuple.Value // We stored SenderTaskID in Value

			if senderTaskID != "" {
				go tr.sendAck(senderTaskID, inputTupleID, tr.TaskID)
			}
			continue
		}

		tr.emitTuple(&tuple)
		tr.metrics.TuplesEmitted++
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading operator stdout: %v", err)
	}

	// If operator exits, we stop
	close(tr.stopChan)
}

func (tr *TaskRunner) handleTuple(w http.ResponseWriter, r *http.Request) {
	var tuple rainstorm.Tuple
	if err := json.NewDecoder(r.Body).Decode(&tuple); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	select {
	case tr.inputChan <- &tuple:
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "Input buffer full", http.StatusServiceUnavailable)
	}
}

func (tr *TaskRunner) handleSetTopology(w http.ResponseWriter, r *http.Request) {
	var topology map[string][]string
	if err := json.NewDecoder(r.Body).Decode(&topology); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}
	tr.mu.Lock()
	tr.topology = topology
	tr.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (tr *TaskRunner) handleSetRouting(w http.ResponseWriter, r *http.Request) {
	var routing map[string]map[string]string
	if err := json.NewDecoder(r.Body).Decode(&routing); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}
	tr.mu.Lock()
	tr.routing = routing
	tr.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (tr *TaskRunner) handleAck(w http.ResponseWriter, r *http.Request) {
	var ack rainstorm.AckMessage
	if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	tr.unackedMu.Lock()
	if _, exists := tr.unackedTuples[ack.TupleID]; exists {
		delete(tr.unackedTuples, ack.TupleID)
		// log.Printf("Acked tuple %s", ack.TupleID)
	}
	tr.unackedMu.Unlock()

	w.WriteHeader(http.StatusOK)
}

func (tr *TaskRunner) emitTuple(tuple *rainstorm.Tuple) {
	// Add to unacked
	tuple.Timestamp = time.Now()
	tr.unackedMu.Lock()
	tr.unackedTuples[tuple.ID] = tuple
	tr.unackedMu.Unlock()

	tr.mu.RLock()
	downstreamOps := tr.topology[tr.OperatorID]
	routing := tr.routing
	tr.mu.RUnlock()

	if len(downstreamOps) == 0 {
		// Sink or end of chain
		// If we are sink, we should ack ourselves immediately?
		// Or maybe sink operator handles writing and then we ack?
		// If op_exe is sink, it emits ACK marker.
		// But sink doesn't emit tuples to downstream.
		// So this function is called for tuples emitted BY op_exe.
		// If op_exe is sink, it emits nothing (except ACK marker).
		// So we are good.
		return
	}

	for _, downstreamOp := range downstreamOps {
		tasksForOp, exists := routing[downstreamOp]
		if !exists || len(tasksForOp) == 0 {
			continue
		}

		// Hash partition
		targetTaskID := tr.hashPartition(tuple.Key, tasksForOp)
		targetAddr := tasksForOp[targetTaskID]

		// Send tuple
		go tr.sendTuple(targetAddr, targetTaskID, tuple)
	}
}

func (tr *TaskRunner) hashPartition(key string, tasks map[string]string) string {
	var taskIDs []string
	for taskID := range tasks {
		taskIDs = append(taskIDs, taskID)
	}
	// Sort for consistency
	for i := 0; i < len(taskIDs)-1; i++ {
		for j := i + 1; j < len(taskIDs); j++ {
			if taskIDs[i] > taskIDs[j] {
				taskIDs[i], taskIDs[j] = taskIDs[j], taskIDs[i]
			}
		}
	}

	hash := 0
	for _, c := range key {
		hash = hash*31 + int(c)
	}
	if hash < 0 {
		hash = -hash
	}

	index := hash % len(taskIDs)
	return taskIDs[index]
}

func (tr *TaskRunner) sendTuple(addr string, taskID string, tuple *rainstorm.Tuple) {
	if strings.HasPrefix(addr, ":") {
		addr = "localhost" + addr
	}

	jsonBytes, _ := json.Marshal(tuple)
	url := fmt.Sprintf("http://%s/tuple?task_id=%s", addr, taskID)

	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		log.Printf("Failed to send tuple to %s: %v", url, err)
		return
	}
	resp.Body.Close()
}

func (tr *TaskRunner) sendAck(targetOperatorID string, tupleID string, senderTaskID string) {
	// We need to find the address of the sender task.
	// We have routing map: OpID -> TaskID -> Addr
	// But we don't know the OpID of the sender task easily.
	// Wait, senderTaskID is unique. We can search all ops?
	// Or we can assume we know the upstream op?
	// We don't have upstream topology info here.
	// BUT, we have the full routing table!
	// We can search for senderTaskID in tr.routing.

	tr.mu.RLock()
	var targetAddr string
	found := false
	for _, tasks := range tr.routing {
		if addr, ok := tasks[senderTaskID]; ok {
			targetAddr = addr
			found = true
			break
		}
	}
	tr.mu.RUnlock()

	if !found {
		log.Printf("Could not find address for sender task %s to ack tuple %s", senderTaskID, tupleID)
		return
	}

	if strings.HasPrefix(targetAddr, ":") {
		targetAddr = "localhost" + targetAddr
	}

	ack := rainstorm.AckMessage{
		TupleID: tupleID,
		TaskID:  tr.TaskID, // We are the one acking
	}
	ackJSON, _ := json.Marshal(ack)
	url := fmt.Sprintf("http://%s/ack", targetAddr)

	resp, err := http.Post(url, "application/json", bytes.NewReader(ackJSON))
	if err != nil {
		log.Printf("Failed to send ack to %s: %v", url, err)
		return
	}
	resp.Body.Close()
}

func (tr *TaskRunner) retransmitLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			tr.unackedMu.RLock()
			var toResend []*rainstorm.Tuple
			for _, tuple := range tr.unackedTuples {
				if time.Since(tuple.Timestamp) > 5*time.Second {
					toResend = append(toResend, tuple)
				}
			}
			tr.unackedMu.RUnlock()

			for _, tuple := range toResend {
				// log.Printf("Retransmitting tuple %s", tuple.ID)
				tr.emitTuple(tuple) // Re-emit (will re-send to downstream)
			}
		case <-tr.stopChan:
			return
		}
	}
}
