package rainstorm

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"mp4-g02/hydfs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var workerClient = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	},
}

type Worker struct {
	mu          sync.RWMutex
	activeTasks map[string]*Task             // Map of TaskID -> Task
	nodeAddress string                       // Worker's address (for routing)
	jobTopology map[string][]string          // OperatorID -> downstream OperatorIDs
	taskRouting map[string]map[string]string // OperatorID -> (TaskID -> WorkerAddress)
	hyDFS       *hydfs.Server
	masterAddr  string // Address of the master for reporting metrics
}

func NewWorker(nodeAddress string, hyDFS *hydfs.Server) *Worker {
	w := &Worker{
		activeTasks: make(map[string]*Task),
		nodeAddress: nodeAddress,
		jobTopology: make(map[string][]string),
		taskRouting: make(map[string]map[string]string),
		hyDFS:       hyDFS,
	}

	// Start metrics reporting
	go w.metricsReporter()

	return w
}

// metricsReporter periodically reports task metrics to the master
func (w *Worker) metricsReporter() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		w.mu.RLock()
		tasks := make([]*Task, 0, len(w.activeTasks))
		for _, task := range w.activeTasks {
			tasks = append(tasks, task)
		}
		masterAddr := w.masterAddr
		w.mu.RUnlock()

		if masterAddr == "" {
			continue
		}

		client := &http.Client{Timeout: 2 * time.Second}
		for _, task := range tasks {
			if task.Metrics == nil {
				continue
			}

			metricsJSON, _ := json.Marshal(task.Metrics)
			url := fmt.Sprintf("http://%s/report_metrics", masterAddr)
			_, err := client.Post(url, "application/json", bytes.NewReader(metricsJSON))
			if err != nil {
				// Silently ignore errors
			}
		}
	}
}

// SetMasterAddress sets the address of the master for metric reporting
func (w *Worker) SetMasterAddress(addr string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.masterAddr = addr
}

// SetJobTopology stores the job topology for tuple routing
func (w *Worker) SetJobTopology(topology map[string][]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.jobTopology = topology
	log.Printf("[Worker] Updated job topology: %v", topology)
}

// SetTaskRouting stores the task-to-worker mapping for remote delivery
// taskRouting: OperatorID -> (TaskID -> WorkerAddress)
func (w *Worker) SetTaskRouting(taskRouting map[string]map[string]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.taskRouting = taskRouting
	log.Printf("[Worker] Updated task routing: %v", taskRouting)
}

// StartTask receives a task assignment and starts execution
func (w *Worker) StartTask(task *Task) error {
	w.mu.Lock()

	// Initialize runtime channels
	task.InputChannel = make(chan *Tuple, 1000)
	task.StopChannel = make(chan struct{})

	// Initialize tracking
	task.PendingAcks = make(map[string]*Tuple)
	task.PendingOutputCounts = make(map[string]int)
	task.UnackedTuples = make(map[string]*Tuple)
	task.ProcessedIDs = make(map[string]bool)
	task.AckChannel = make(chan AckMessage, 1000)

	// Initialize metrics
	task.Metrics = &TaskMetrics{
		TaskID:     task.ID,
		LastUpdate: time.Now(),
	}

	// Initialize demo fields
	task.PID = os.Getpid()
	hostname, _ := os.Hostname()
	task.VM = hostname
	task.StartTime = time.Now()

	// Initialize per-task logger
	taskLogger, err := NewTaskLogger(task.ID)
	if err != nil {
		log.Printf("[Worker] Failed to create task logger: %v", err)
	} else {
		task.Logger = taskLogger
		task.LogFile = taskLogger.GetFilePath()
		task.Logger.LogStart(task.Executable)
	}

	// Initialize log buffer
	task.LogBuffer = make([]string, 0, 100)
	task.LogTicker = time.NewTicker(1 * time.Second)

	// Inject control port for operators to access HyDFS
	if task.Config == nil {
		task.Config = make(map[string]string)
	}
	task.Config["control_port"] = fmt.Sprintf("%d", w.hyDFS.ControlPort)

	w.activeTasks[task.ID] = task
	w.mu.Unlock()

	log.Printf("[Worker] Starting task: %s (Op: %s, Type: %s, Executable: %s) on VM %s with PID %d",
		task.ID, task.OperatorID, task.Type, task.Executable, task.VM, task.PID)

	// Launch goroutine to execute task logic
	go w.runTask(task)

	// Launch retransmit loop for unacknowledged tuples
	go w.retransmitLoop(task)

	// Launch log flusher
	go w.logFlusher(task)

	// Report status to master
	go func() {
		// Retry a few times in case master is busy
		for i := 0; i < 3; i++ {
			url := fmt.Sprintf("http://%s/rainstorm/update_task_status?task_id=%s&vm=%s&pid=%d",
				w.masterAddr, task.ID, task.VM, task.PID)
			resp, err := http.Post(url, "application/json", nil)
			if err == nil {
				resp.Body.Close()
				return
			}
			log.Printf("[Worker] Failed to update task status (attempt %d): %v", i+1, err)
			time.Sleep(1 * time.Second)
		}
	}()

	return nil
}

func (w *Worker) runTask(task *Task) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Worker] Task %s panicked: %v", task.ID, r)
		}
	}()

	// Get the operator function
	log.Printf("[Worker] Task %s looking up operator '%s', config: %v", task.ID, task.Executable, task.Config)
	operatorFunc, exists := GetOperator(task.Executable)
	if !exists {
		log.Printf("[Worker] Unknown operator: %s", task.Executable)
		return
	}
	log.Printf("[Worker] Task %s found operator '%s'", task.ID, task.Executable)

	// Start retransmission loop
	go w.retransmitLoop(task)

	if task.Type == OpSource {
		// Source task: run operator once to generate tuples
		log.Printf("[Worker] Running source operator: %s", task.Executable)

		emit := func(tuple *Tuple) {
			tuple.SourceID = task.OperatorID
			tuple.TaskID = task.ID
			tuple.Timestamp = time.Now()

			w.mu.Lock()
			if task.ProcessedIDs[tuple.ID] {
				w.mu.Unlock()
				return
			}
			task.UnackedTuples[tuple.ID] = tuple
			w.mu.Unlock()

			w.emitTuple(task, tuple)
		}

		go func() {
			operatorFunc(nil, emit, task.Config)
			log.Printf("[Worker] Source operator %s completed", task.Executable)

			// Flush output if this is write_output
			if task.Executable == "write_output" {
				if outputFile, ok := task.Config["output_file"]; ok {
					FlushWordCounts(outputFile)
				}
			}
		}()

		// Handle acks for source
		for {
			select {
			case ack := <-task.AckChannel:
				w.mu.Lock()
				delete(task.UnackedTuples, ack.TupleID)
				isNew := !task.ProcessedIDs[ack.TupleID]
				if isNew {
					task.ProcessedIDs[ack.TupleID] = true
				}
				w.mu.Unlock()

				if isNew {
					w.logProcessed(task, ack.TupleID)
				}
			case <-task.StopChannel:
				return
			}
		}

	} else {
		// Transform/Sink task: process incoming tuples
		log.Printf("[Worker] Waiting for tuples on task %s", task.ID)

		for {
			select {
			case tuple := <-task.InputChannel:
				if tuple == nil {
					log.Printf("[Worker] Task %s received nil tuple, stopping", task.ID)
					return
				}

				// Check duplicate
				if task.ProcessedIDs[tuple.ID] {
					// Log duplicate rejection with distinct marker
					if task.Logger != nil {
						task.Logger.LogDuplicateRejection(tuple.ID)
					}
					w.sendAck(tuple.SourceID, tuple.ID, tuple.TaskID)
					continue
				}

				// Update metrics
				if task.Metrics != nil {
					task.Metrics.TuplesReceived++
					elapsed := time.Since(task.Metrics.LastUpdate).Seconds()
					if elapsed > 0 {
						task.Metrics.InputRate = float64(task.Metrics.TuplesReceived) / elapsed
					}
				}

				// log.Printf("[Worker] Task %s processing tuple: %s", task.ID, tuple.ID)

				pendingOutputs := make([]string, 0)

				emit := func(outTuple *Tuple) {
					outTuple.SourceID = task.OperatorID
					outTuple.TaskID = task.ID
					outTuple.Timestamp = time.Now()
					// Deterministic ID generation could be added here
					// outTuple.ID = fmt.Sprintf("%s-%d", tuple.ID, len(pendingOutputs))

					pendingOutputs = append(pendingOutputs, outTuple.ID)

					w.mu.Lock()
					task.PendingAcks[outTuple.ID] = tuple
					task.UnackedTuples[outTuple.ID] = outTuple
					w.mu.Unlock()

					// Update metrics
					if task.Metrics != nil {
						task.Metrics.TuplesEmitted++
					}

					// Log tuple output
					if task.Logger != nil {
						task.Logger.LogTupleOutput(outTuple.ID, outTuple.Value)
					}

					w.emitTuple(task, outTuple)
				}

				operatorFunc(tuple, emit, task.Config)

				if len(pendingOutputs) == 0 {
					// No output, ack immediately
					w.sendAck(tuple.SourceID, tuple.ID, tuple.TaskID)
					task.ProcessedIDs[tuple.ID] = true
					w.logProcessed(task, tuple.ID)
				} else {
					task.PendingOutputCounts[tuple.ID] = len(pendingOutputs)
				}

			case ack := <-task.AckChannel:
				w.mu.Lock()
				delete(task.UnackedTuples, ack.TupleID)

				if inputTuple, ok := task.PendingAcks[ack.TupleID]; ok {
					delete(task.PendingAcks, ack.TupleID)

					count := task.PendingOutputCounts[inputTuple.ID]
					count--
					if count <= 0 {
						delete(task.PendingOutputCounts, inputTuple.ID)
						w.mu.Unlock()

						w.sendAck(inputTuple.SourceID, inputTuple.ID, inputTuple.TaskID)
						task.ProcessedIDs[inputTuple.ID] = true
						w.logProcessed(task, inputTuple.ID)
					} else {
						task.PendingOutputCounts[inputTuple.ID] = count
						w.mu.Unlock()
					}
				} else {
					w.mu.Unlock()
				}

			case <-task.StopChannel:
				log.Printf("[Worker] Task %s received stop signal", task.ID)
				return
			}
		}
	}
}

// emitTuple sends a tuple to downstream operators using hash partitioning
func (w *Worker) emitTuple(task *Task, tuple *Tuple) {
	w.mu.RLock()
	downstreamOps := w.jobTopology[task.OperatorID]
	taskRouting := w.taskRouting
	w.mu.RUnlock()

	if len(downstreamOps) == 0 {
		log.Printf("[Worker] No downstream operators for %s, tuple dropped", task.OperatorID)
		return
	}

	for _, downstreamOp := range downstreamOps {
		// Get all tasks for this downstream operator
		tasksForOp, exists := taskRouting[downstreamOp]
		if !exists || len(tasksForOp) == 0 {
			log.Printf("[Worker] No task routing info for %s", downstreamOp)
			continue
		}

		// Hash partition: select task based on tuple key
		targetTaskID := w.hashPartition(tuple.Key, downstreamOp, tasksForOp)
		targetWorkerAddr := tasksForOp[targetTaskID]

		// Check if target is local or remote
		if targetWorkerAddr == w.nodeAddress || targetWorkerAddr == "localhost:18080" {
			// Local delivery
			w.mu.RLock()
			var targetTask *Task
			for _, t := range w.activeTasks {
				if t.ID == targetTaskID {
					targetTask = t
					break
				}
			}
			w.mu.RUnlock()

			if targetTask != nil {
				// log.Printf("[Worker] Local delivery: %s -> %s (task %s)", task.OperatorID, downstreamOp, targetTaskID)
				select {
				case targetTask.InputChannel <- tuple:
					// Success
				default:
					// Backpressure: block with timeout
					select {
					case targetTask.InputChannel <- tuple:
						// Success after wait
					case <-time.After(500 * time.Millisecond):
						log.Printf("[Worker] Warning: input channel full for task %s (dropped after timeout)", targetTask.ID)
					}
				}
			} else {
				log.Printf("[Worker] Warning: local task %s not found", targetTaskID)
			}
		} else {
			// Remote delivery via HTTP
			// log.Printf("[Worker] Remote delivery: %s -> %s (task %s @ %s)", task.OperatorID, downstreamOp, targetTaskID, targetWorkerAddr)
			go w.sendTupleRemote(targetWorkerAddr, targetTaskID, tuple)
		}
	}
}

// hashPartition selects a task ID based on hash of the key
func (w *Worker) hashPartition(key string, operatorID string, tasks map[string]string) string {
	// Get sorted list of task IDs for consistent partitioning
	var taskIDs []string
	for taskID := range tasks {
		taskIDs = append(taskIDs, taskID)
	}

	// Sort for consistency
	// Using simple string sorting
	for i := 0; i < len(taskIDs)-1; i++ {
		for j := i + 1; j < len(taskIDs); j++ {
			if taskIDs[i] > taskIDs[j] {
				taskIDs[i], taskIDs[j] = taskIDs[j], taskIDs[i]
			}
		}
	}

	// Hash the key
	hash := 0
	for _, c := range key {
		hash = hash*31 + int(c)
	}
	if hash < 0 {
		hash = -hash
	}

	// Select task using modulo
	index := hash % len(taskIDs)
	return taskIDs[index]
}

// sendTupleRemote sends a tuple to a remote worker via HTTP
func (w *Worker) sendTupleRemote(workerAddr string, taskID string, tuple *Tuple) {
	tupleJSON, err := json.Marshal(tuple)
	if err != nil {
		log.Printf("[Worker] Failed to marshal tuple: %v", err)
		return
	}

	url := fmt.Sprintf("http://%s/tuple?task_id=%s", workerAddr, taskID)
	resp, err := workerClient.Post(url, "application/json", bytes.NewReader(tupleJSON))
	if err != nil {
		log.Printf("[Worker] Failed to send tuple to %s: %v", workerAddr, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("[Worker] Remote tuple delivery failed with status %d", resp.StatusCode)
	}
}

// ProcessTuple handles an incoming tuple for a specific task
func (w *Worker) ProcessTuple(taskID string, tuple *Tuple) {
	w.mu.RLock()
	task, exists := w.activeTasks[taskID]
	w.mu.RUnlock()

	if !exists {
		log.Printf("[Worker] Received tuple for unknown task: %s", taskID)
		return
	}

	// log.Printf("[Worker] Delivering tuple %s to task %s", tuple.ID, task.ID)

	select {
	case task.InputChannel <- tuple:
		// Delivered
	default:
		// Backpressure: block with timeout instead of dropping immediately
		select {
		case task.InputChannel <- tuple:
			// Delivered after wait
		case <-time.After(500 * time.Millisecond):
			log.Printf("[Worker] Warning: input channel full for task %s (dropped after timeout)", task.ID)
		}
	}
}

// StopTask gracefully stops a running task
func (w *Worker) StopTask(taskID string) error {
	w.mu.Lock()
	task, exists := w.activeTasks[taskID]
	if !exists {
		w.mu.Unlock()
		return fmt.Errorf("task not found: %s", taskID)
	}
	delete(w.activeTasks, taskID)
	w.mu.Unlock()

	close(task.StopChannel)
	log.Printf("[Worker] Stopped task: %s", taskID)
	return nil
}

// ReceiveAck handles an incoming ack message
func (w *Worker) ReceiveAck(ack *AckMessage) {
	w.mu.RLock()
	task, exists := w.activeTasks[ack.TaskID]
	w.mu.RUnlock()

	if !exists {
		// This might happen if task moved or restarted?
		// For now just log warning
		// log.Printf("[Worker] Received ack for unknown task: %s", ack.TaskID)
		return
	}

	select {
	case task.AckChannel <- *ack:
	default:
		log.Printf("[Worker] Warning: ack channel full for task %s", task.ID)
	}
}

// sendAck sends an acknowledgement to the sender task
func (w *Worker) sendAck(targetOperatorID string, tupleID string, senderTaskID string) {
	// We need to find where the sender task is.
	// But we don't know the sender task ID from just OperatorID?
	// Wait, Tuple has TaskID (sender task ID).
	// So we should use that.

	// But we need to know the address of that task.
	// We have taskRouting map: OperatorID -> TaskID -> Address.
	// So we can look up the address using senderTaskID and targetOperatorID.

	w.mu.RLock()
	tasksForOp, exists := w.taskRouting[targetOperatorID]
	w.mu.RUnlock()

	if !exists {
		log.Printf("[Worker] No routing info for operator %s", targetOperatorID)
		return
	}

	targetAddr, ok := tasksForOp[senderTaskID]
	if !ok {
		log.Printf("[Worker] No address for task %s", senderTaskID)
		return
	}

	ack := AckMessage{
		TupleID: tupleID,
		TaskID:  senderTaskID,
	}

	if targetAddr == w.nodeAddress || targetAddr == "localhost:18080" {
		w.ReceiveAck(&ack)
	} else {
		go w.sendAckRemote(targetAddr, &ack)
	}
}

func (w *Worker) sendAckRemote(addr string, ack *AckMessage) {
	ackJSON, _ := json.Marshal(ack)
	url := fmt.Sprintf("http://%s/ack", addr) // Need to add /ack endpoint to ControlServer
	resp, err := http.Post(url, "application/json", bytes.NewReader(ackJSON))
	if err != nil {
		log.Printf("[Worker] Failed to send ack to %s: %v", addr, err)
		return
	}
	resp.Body.Close()
}

func (w *Worker) retransmitLoop(task *Task) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.mu.RLock()
			var toResend []*Tuple
			for _, tuple := range task.UnackedTuples {
				if time.Since(tuple.Timestamp) > 5*time.Second {
					toResend = append(toResend, tuple)
				}
			}
			w.mu.RUnlock()

			for _, tuple := range toResend {
				// log.Printf("[Worker] Retransmitting tuple %s", tuple.ID)
				w.emitTuple(task, tuple)
			}

		case <-task.StopChannel:
			return
		}
	}
}

func (w *Worker) logProcessed(task *Task, tupleID string) {
	task.LogBufferMu.Lock()
	task.LogBuffer = append(task.LogBuffer, tupleID)
	shouldFlush := len(task.LogBuffer) >= 100
	task.LogBufferMu.Unlock()

	if shouldFlush {
		w.flushLogBuffer(task)
	}
}

func (w *Worker) logFlusher(task *Task) {
	for {
		select {
		case <-task.LogTicker.C:
			w.flushLogBuffer(task)
		case <-task.StopChannel:
			task.LogTicker.Stop()
			w.flushLogBuffer(task) // Flush remaining
			return
		}
	}
}

func (w *Worker) flushLogBuffer(task *Task) {
	task.LogBufferMu.Lock()
	if len(task.LogBuffer) == 0 {
		task.LogBufferMu.Unlock()
		return
	}

	// Copy buffer
	ids := make([]string, len(task.LogBuffer))
	copy(ids, task.LogBuffer)
	task.LogBuffer = task.LogBuffer[:0]
	task.LogBufferMu.Unlock()

	// Create log content
	var content strings.Builder
	for _, id := range ids {
		content.WriteString(fmt.Sprintf("PROCESSED %s\n", id))
	}

	filename := fmt.Sprintf("log-%s", task.ID)

	tmpFile, err := os.CreateTemp("", "rainstorm-log-")
	if err != nil {
		log.Printf("[Worker] Failed to create temp log file: %v", err)
		return
	}
	defer os.Remove(tmpFile.Name())

	if _, err := tmpFile.WriteString(content.String()); err != nil {
		log.Printf("[Worker] Failed to write to temp log file: %v", err)
		tmpFile.Close()
		return
	}
	tmpFile.Close()

	port := w.hyDFS.ControlPort
	url := fmt.Sprintf("http://localhost:%d/append", port)

	w.appendLogRemote(url, filename, tmpFile.Name())
}

func (w *Worker) appendLogRemote(fullURL string, hydfsFilename string, localFilename string) {
	file, err := os.Open(localFilename)
	if err != nil {
		log.Printf("[Worker] Failed to open local file %s: %v", localFilename, err)
		return
	}
	defer file.Close()

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	if err := writer.WriteField("hydfsfile", hydfsFilename); err != nil {
		log.Printf("[Worker] Failed to write field: %v", err)
		return
	}

	part, err := writer.CreateFormFile("localfile", filepath.Base(localFilename))
	if err != nil {
		log.Printf("[Worker] Failed to create form file: %v", err)
		return
	}
	if _, err := io.Copy(part, file); err != nil {
		log.Printf("[Worker] Failed to copy file: %v", err)
		return
	}

	if err := writer.Close(); err != nil {
		log.Printf("[Worker] Failed to close writer: %v", err)
		return
	}

	req, err := http.NewRequest(http.MethodPost, fullURL, body)
	if err != nil {
		log.Printf("[Worker] Failed to create request: %v", err)
		return
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	resp, err := workerClient.Do(req)
	if err != nil {
		log.Printf("[Worker] Failed to append log: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// log.Printf("[Worker] Append log failed with status: %s", resp.Status)
	}
}

func (w *Worker) replayLog(task *Task) {
	filename := fmt.Sprintf("log-%s", task.ID)
	port := w.hyDFS.ControlPort
	url := fmt.Sprintf("http://localhost:%d/get?hydfsfile=%s", port, filename)

	resp, err := workerClient.Get(url)
	if err != nil {
		// Log might not exist if new task
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return
	}

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "PROCESSED ") {
			id := strings.TrimPrefix(line, "PROCESSED ")
			task.ProcessedIDs[id] = true
		}
	}
	log.Printf("[Worker] Replayed log for task %s, found %d processed tuples", task.ID, len(task.ProcessedIDs))
}

// KillTask kills a task by its PID
func (w *Worker) KillTask(vm, pidStr string) {
	log.Printf("[Worker] Kill task requested: VM=%s, PID=%s. Exiting process to simulate failure.", vm, pidStr)
	// Simulate crash by exiting the process
	// In a real system with separate processes, we would kill the specific PID.
	// Here, since tasks run in the worker process, we kill the worker.
	os.Exit(1)
}
