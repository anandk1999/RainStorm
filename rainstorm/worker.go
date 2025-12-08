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
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var portCounter int32 = 20000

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
	jobTopology *JobTopology                 // Full job topology
	taskRouting map[string]map[string]string // OperatorID -> (TaskID -> WorkerAddress)
	hyDFS       *hydfs.Server
	masterAddr  string // Address of the master for reporting metrics
}

func NewWorker(nodeAddress string, hyDFS *hydfs.Server) *Worker {
	w := &Worker{
		activeTasks: make(map[string]*Task),
		nodeAddress: nodeAddress,
		jobTopology: nil,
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
func (w *Worker) SetJobTopology(topology *JobTopology) {
	w.mu.Lock()
	w.jobTopology = topology
	// Copy active tasks to avoid holding lock while sending
	tasks := make([]*Task, 0, len(w.activeTasks))
	for _, t := range w.activeTasks {
		tasks = append(tasks, t)
	}
	w.mu.Unlock()

	log.Printf("[Worker] Updated job topology: %v", topology)

	// Forward topology to all active tasks immediately
	for _, t := range tasks {
		go w.sendTopologyToTask(t.Port)
	}
}

// SetTaskRouting stores the task-to-worker mapping for remote delivery
// taskRouting: OperatorID -> (TaskID -> WorkerAddress)
func (w *Worker) SetTaskRouting(taskRouting map[string]map[string]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.taskRouting = taskRouting
	log.Printf("[Worker] Updated task routing: %v", taskRouting)

	// Also send updated routing to all active task runners
	for _, task := range w.activeTasks {
		go w.sendRoutingToTask(task.Port)
	}
}

// StartTask receives a task assignment and starts execution
func (w *Worker) StartTask(task *Task) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	log.Printf("DEBUG: WORKER START TASK 12345")

	// Find a free port for the task runner
	// Use atomic counter to avoid collisions
	port := int(atomic.AddInt32(&portCounter, 1))

	// Prepare arguments for task_runner
	// Usage: task_runner -task_id <id> -op_id <oid> -op_exe <name> -port <port> [op_args...]
	args := []string{
		"-task_id", task.ID,
		"-op_id", task.OperatorID,
		"-op_exe", task.Executable,
		"-port", fmt.Sprintf("%d", port),
		"-master", w.masterAddr,
		"-hydfs_port", fmt.Sprintf("%d", w.hyDFS.ControlPort),
	}

	if task.Type == OpSource {
		args = append(args, "-is_source")
	}

	// Add operator config as key=value args
	for k, v := range task.Config {
		args = append(args, fmt.Sprintf("%s=%s", k, v))
	}

	// Create log file for this task
	logDir := "rainstorm_logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		log.Printf("[Worker] Failed to create log dir: %v", err)
	}

	logFileName := fmt.Sprintf("task_%s_%d.log", task.ID, time.Now().UnixNano())
	logFilePath := filepath.Join(logDir, logFileName)
	logFile, err := os.Create(logFilePath)

	cmd := exec.Command("./task_runner", args...)

	if err != nil {
		log.Printf("[Worker] Failed to create log file: %v", err)
		// Fallback to stdout
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
	} else {
		task.LogFile = logFilePath // Store for list_tasks
		cmd.Stdout = logFile
		cmd.Stderr = logFile
	}

	log.Printf("[Worker] Spawning task runner: ./task_runner %v", args)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start task runner: %v", err)
	}

	task.PID = cmd.Process.Pid
	task.Port = port // We need to add Port to Task struct

	w.activeTasks[task.ID] = task

	// Report PID and log file to Master (capture values to avoid race condition)
	masterAddr := w.masterAddr
	taskID := task.ID
	nodeAddr := w.nodeAddress
	pid := task.PID
	logFilePath = task.LogFile
	go func() {
		if masterAddr == "" {
			log.Printf("[Worker] Cannot report task %s status: master address not set", taskID)
			return
		}
		url := fmt.Sprintf("http://%s/update_task_status?task_id=%s&vm=%s&pid=%d&log_file=%s", masterAddr, taskID, nodeAddr, pid, logFilePath)
		resp, err := http.Post(url, "application/json", nil)
		if err != nil {
			log.Printf("[Worker] Failed to report task status to master: %v", err)
			return
		}
		resp.Body.Close()
		log.Printf("[Worker] Reported task %s status to master: PID=%d, LogFile=%s", taskID, pid, logFilePath)
	}()

	// Monitor process exit
	go func() {
		err := cmd.Wait()
		log.Printf("[Worker] Task %s exited: %v", task.ID, err)
		w.mu.Lock()
		delete(w.activeTasks, task.ID)
		masterAddr := w.masterAddr
		w.mu.Unlock()

		// Notify Master about task failure
		if masterAddr != "" {
			client := &http.Client{Timeout: 3 * time.Second}
			url := fmt.Sprintf("http://%s/rainstorm/task_failed?task_id=%s", masterAddr, task.ID)
			resp, notifyErr := client.Post(url, "application/json", nil)
			if notifyErr != nil {
				log.Printf("[Worker] Failed to notify Master about task %s failure: %v", task.ID, notifyErr)
			} else {
				resp.Body.Close()
				log.Printf("[Worker] Notified Master about task %s failure", task.ID)
			}
		}
	}()

	// Send initial topology and routing to the new task
	// Give it a moment to start up
	go func() {
		time.Sleep(1 * time.Second)
		w.sendTopologyToTask(port)
		w.sendRoutingToTask(port)
	}()

	return nil
}

func (w *Worker) sendTopologyToTask(port int) {
	w.mu.RLock()
	topology := w.jobTopology
	w.mu.RUnlock()

	if topology == nil {
		// Don't send nil topology
		return
	}

	jsonBytes, _ := json.Marshal(topology)
	url := fmt.Sprintf("http://localhost:%d/set_topology", port)
	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		log.Printf("[Worker] Failed to send topology to task runner on port %d: %v", port, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Printf("[Worker] Failed to send topology to task runner on port %d, status: %s", port, resp.Status)
	}
}

func (w *Worker) sendRoutingToTask(port int) {
	w.mu.RLock()
	routing := w.taskRouting
	w.mu.RUnlock()

	jsonBytes, _ := json.Marshal(routing)
	url := fmt.Sprintf("http://localhost:%d/set_routing", port)
	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		log.Printf("[Worker] Failed to send routing to task runner on port %d: %v", port, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Printf("[Worker] Failed to send routing to task runner on port %d, status: %s", port, resp.Status)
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

	// Forward to task runner
	jsonBytes, _ := json.Marshal(tuple)
	url := fmt.Sprintf("http://localhost:%d/tuple", task.Port)

	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		log.Printf("[Worker] Failed to forward tuple to task %s: %v", taskID, err)
		return
	}
	resp.Body.Close()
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

	// Signal the task runner to stop
	url := fmt.Sprintf("http://localhost:%d/stop", task.Port)
	resp, err := http.Post(url, "application/json", nil)
	if err != nil {
		log.Printf("[Worker] Failed to send stop signal to task runner %s on port %d: %v", taskID, task.Port, err)
		// Attempt to kill the process if HTTP stop failed
		if task.PID != 0 {
			process, pErr := os.FindProcess(task.PID)
			if pErr == nil {
				process.Kill()
				log.Printf("[Worker] Force killed task runner %s (PID %d)", taskID, task.PID)
			}
		}
		return fmt.Errorf("failed to stop task runner %s: %v", taskID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Printf("[Worker] Failed to stop task runner %s on port %d, status: %s", taskID, task.Port, resp.Status)
		return fmt.Errorf("failed to stop task runner %s, status: %s", taskID, resp.Status)
	}

	log.Printf("[Worker] Stopped task: %s", taskID)
	return nil
}

// ReceiveAck handles an incoming ack message
func (w *Worker) ReceiveAck(ack *AckMessage) {
	w.mu.RLock()
	task, exists := w.activeTasks[ack.TaskID]
	w.mu.RUnlock()

	if !exists {
		log.Printf("[Worker] Received ack for unknown task: %s", ack.TaskID)
		return
	}

	// Forward ack to task runner
	jsonBytes, _ := json.Marshal(ack)
	url := fmt.Sprintf("http://localhost:%d/ack", task.Port)
	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
	if err != nil {
		log.Printf("[Worker] Failed to forward ack to task %s: %v", ack.TaskID, err)
		return
	}
	resp.Body.Close()
}

// sendAck sends an acknowledgement to the sender task
func (w *Worker) sendAck(targetOperatorID string, tupleID string, senderTaskID string) {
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
		// Local delivery to a task runner on this worker
		w.mu.RLock()
		task, exists := w.activeTasks[senderTaskID]
		w.mu.RUnlock()

		if exists {
			jsonBytes, _ := json.Marshal(ack)
			url := fmt.Sprintf("http://localhost:%d/ack", task.Port)
			resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBytes))
			if err != nil {
				log.Printf("[Worker] Failed to send local ack to task %s: %v", senderTaskID, err)
				return
			}
			resp.Body.Close()
		} else {
			log.Printf("[Worker] Local task %s not found for ack delivery", senderTaskID)
		}
	} else {
		go w.sendAckRemote(targetAddr, &ack)
	}
}

func (w *Worker) sendAckRemote(addr string, ack *AckMessage) {
	ackJSON, _ := json.Marshal(ack)
	url := fmt.Sprintf("http://%s/ack", addr)
	resp, err := workerClient.Post(url, "application/json", bytes.NewReader(ackJSON))
	if err != nil {
		log.Printf("[Worker] Failed to send remote ack to %s: %v", addr, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("[Worker] Remote ack delivery failed with status %d", resp.StatusCode)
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

// ... (removed duplicate methods)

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
				log.Printf("[Worker] Retransmitting tuple %s (deprecated)", tuple.ID)
				// w.emitTuple(task, tuple) // Deprecated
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
	pid, err := strconv.Atoi(pidStr)
	if err != nil {
		log.Printf("[Worker] KillTask: Invalid PID %s", pidStr)
		return
	}

	log.Printf("[Worker] Kill task requested: VM=%s, PID=%d. Sending SIGKILL...", vm, pid)

	// Find the process
	process, err := os.FindProcess(pid)
	if err != nil {
		log.Printf("[Worker] KillTask: Process %d not found: %v", pid, err)
		return
	}

	// Kill it
	if err := process.Kill(); err != nil {
		log.Printf("[Worker] KillTask: Failed to kill process %d: %v", pid, err)
	} else {
		log.Printf("[Worker] KillTask: Successfully killed process %d", pid)
	}
}
