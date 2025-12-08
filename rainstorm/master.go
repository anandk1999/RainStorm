package rainstorm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mp4-g02/utils"
	"net/http"
	"os"
	"sync"
	"time"
)

type Master struct {
	mu          sync.RWMutex
	workers     map[string]*WorkerState // Map of NodeID -> WorkerState
	jobs        map[string]*Job         // Map of JobID -> Job
	membership  *utils.MembershipList
	controlPort int // Port for worker communication

	// Autoscaling
	autoscaleEnabled       bool
	resourceManagerRunning bool                     // Flag to track if RM is running
	inputRate              float64                  // Source input rate (tuples/sec)
	lowWatermark           float64                  // Low watermark (tuples/sec per task)
	highWatermark          float64                  // High watermark (tuples/sec per task)
	stageMetrics           map[string]*StageMetrics // OperatorID -> StageMetrics
	lastScaleTime          map[string]time.Time     // OperatorID -> last scale time

	// Leader logging
	leaderLogger *LeaderLogger

	// Checkpointing
	coordinator *CheckpointCoordinator
}

func NewMaster(membership *utils.MembershipList) *Master {
	return &Master{
		workers:       make(map[string]*WorkerState),
		jobs:          make(map[string]*Job),
		membership:    membership,
		controlPort:   18080, // Default control port
		stageMetrics:  make(map[string]*StageMetrics),
		lastScaleTime: make(map[string]time.Time),
		coordinator:   NewCheckpointCoordinator(),
	}
}

// Start starts the master background tasks
func (m *Master) Start() {
	log.Println("RainStorm Master started")

	// Start resource manager for autoscaling
	if m.autoscaleEnabled {
		go m.resourceManager()
		log.Printf("[RM] Autoscaling enabled: LW=%.2f, HW=%.2f, InputRate=%.2f",
			m.lowWatermark, m.highWatermark, m.inputRate)
	}
}

// EnableAutoscaling configures autoscaling parameters
func (m *Master) EnableAutoscaling(inputRate, lowWatermark, highWatermark float64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.autoscaleEnabled = true
	m.inputRate = inputRate
	m.lowWatermark = lowWatermark
	m.highWatermark = highWatermark

	// Initialize lastScaleTime to prevent immediate scaling
	for opID := range m.stageMetrics {
		m.lastScaleTime[opID] = time.Now()
	}

	log.Printf("[Master] Autoscaling configured: InputRate=%.2f, LW=%.2f, HW=%.2f",
		inputRate, lowWatermark, highWatermark)

	// Start resource manager if not already running
	if !m.resourceManagerRunning {
		m.resourceManagerRunning = true
		go m.resourceManager()
		log.Println("[Master] Resource Manager started via EnableAutoscaling")
	}
}

// resourceManager monitors task loads and triggers autoscaling
func (m *Master) resourceManager() {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[RM] Recovered from panic in resourceManager: %v", r)
			m.mu.Lock()
			m.resourceManagerRunning = false
			m.mu.Unlock()
		}
	}()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	log.Println("[RM] Resource Manager started")

	for range ticker.C {
		m.mu.Lock()

		// Compute stage metrics from task metrics
		for opID, stageMetrics := range m.stageMetrics {
			if stageMetrics.TaskCount == 0 {
				continue
			}

			avgRate := stageMetrics.TotalInputRate / float64(stageMetrics.TaskCount)
			stageMetrics.AvgInputRate = avgRate

			log.Printf("[RM] Stage %s: Tasks=%d, TotalRate=%.2f, AvgRate=%.2f (LW=%.2f, HW=%.2f)",
				opID, stageMetrics.TaskCount, stageMetrics.TotalInputRate, avgRate,
				m.lowWatermark, m.highWatermark)

			// Check if we need to scale
			lastScale, exists := m.lastScaleTime[opID]
			if exists && time.Since(lastScale) < 10*time.Second {
				// Too soon to scale again
				continue
			}

			// Scale down if average rate < low watermark
			if avgRate < m.lowWatermark && stageMetrics.TaskCount > 1 {
				log.Printf("[RM] Scaling DOWN stage %s (avgRate=%.2f < LW=%.2f)", opID, avgRate, m.lowWatermark)
				m.scaleStage(opID, -1)
				m.lastScaleTime[opID] = time.Now()
			} else if avgRate > m.highWatermark {
				// Scale up if average rate > high watermark
				log.Printf("[RM] Scaling UP stage %s (avgRate=%.2f > HW=%.2f)", opID, avgRate, m.highWatermark)
				m.scaleStage(opID, 1)
				m.lastScaleTime[opID] = time.Now()
			}
		}

		m.mu.Unlock()
	}
}

// scaleStage adds or removes tasks from a stage
// delta: +1 to add a task, -1 to remove a task
func (m *Master) scaleStage(operatorID string, delta int) {
	// Find job containing this operator
	var targetJob *Job
	for _, job := range m.jobs {
		for _, task := range job.Tasks {
			if task.OperatorID == operatorID {
				targetJob = job
				break
			}
		}
		if targetJob != nil {
			break
		}
	}

	if targetJob == nil {
		log.Printf("[RM] Cannot find job for operator %s", operatorID)
		return
	}

	if delta > 0 {
		// Add a new task
		m.addTaskToStage(targetJob, operatorID)
	} else if delta < 0 {
		// Remove a task
		m.removeTaskFromStage(targetJob, operatorID)
	}
}

// addTaskToStage adds a new task to a specific stage
func (m *Master) addTaskToStage(job *Job, operatorID string) {
	// Find a template task from this operator
	var templateTask *Task
	for _, task := range job.Tasks {
		if task.OperatorID == operatorID {
			templateTask = task
			break
		}
	}

	if templateTask == nil {
		return
	}

	// Create new task
	newTaskID := fmt.Sprintf("%s-task-%d", operatorID, time.Now().UnixNano())
	newTask := &Task{
		ID:           newTaskID,
		OperatorID:   operatorID,
		Type:         templateTask.Type,
		Executable:   templateTask.Executable,
		InputStreams: templateTask.InputStreams,
		Config:       templateTask.Config,
	}

	// Schedule the new task
	aliveWorkers := m.getAliveWorkers()
	if len(aliveWorkers) == 0 {
		log.Printf("[RM] No alive workers to schedule new task")
		return
	}

	targetWorker := aliveWorkers[0] // Simple: assign to first worker
	newTask.VM = targetWorker       // Set VM

	// Add to job
	job.Tasks = append(job.Tasks, newTask)

	// Update routing
	if m.workers[targetWorker] == nil {
		m.workers[targetWorker] = &WorkerState{
			NodeID:      targetWorker,
			ActiveTasks: []string{},
		}
	}
	// Append only if not already present
	already := false
	for _, tID := range m.workers[targetWorker].ActiveTasks {
		if tID == newTaskID {
			already = true
			break
		}
	}
	if !already {
		m.workers[targetWorker].ActiveTasks = append(m.workers[targetWorker].ActiveTasks, newTaskID)
	}

	log.Printf("[RM] Adding task %s to operator %s on worker %s", newTaskID, operatorID, targetWorker)

	// Log autoscale event for demo
	if m.leaderLogger != nil {
		avgRate := float64(0)
		if m.stageMetrics[operatorID] != nil {
			avgRate = m.stageMetrics[operatorID].AvgInputRate
		}
		m.leaderLogger.LogAutoscale("UPSCALE", newTaskID, fmt.Sprintf("avgRate=%.2f tuples/sec exceeds HW=%.2f", avgRate, m.highWatermark))
	}

	// Send task to worker asynchronously
	go func(worker string, task *Task) {
		client := &http.Client{Timeout: 5 * time.Second}
		taskJSON, _ := json.Marshal(task)
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/assign_task", worker),
			bytes.NewReader(taskJSON))
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			log.Printf("[RM] Failed to assign new task: %v", err)
		} else {
			resp.Body.Close()
		}
	}(targetWorker, newTask)

	// Update stage metrics
	if m.stageMetrics[operatorID] != nil {
		m.stageMetrics[operatorID].TaskCount++
	}

	// Broadcast updated routing
	m.broadcastRouting()
}

// removeTaskFromStage removes a task from a specific stage
func (m *Master) removeTaskFromStage(job *Job, operatorID string) {
	// Find a task to remove from this operator
	var taskToRemove *Task
	var taskIndex int
	for i, task := range job.Tasks {
		if task.OperatorID == operatorID {
			taskToRemove = task
			taskIndex = i
			break
		}
	}

	if taskToRemove == nil {
		return
	}

	log.Printf("[RM] Removing task %s from operator %s", taskToRemove.ID, operatorID)

	// Log autoscale event for demo
	if m.leaderLogger != nil {
		avgRate := float64(0)
		if m.stageMetrics[operatorID] != nil {
			avgRate = m.stageMetrics[operatorID].AvgInputRate
		}
		m.leaderLogger.LogAutoscale("DOWNSCALE", taskToRemove.ID, fmt.Sprintf("avgRate=%.2f tuples/sec below LW=%.2f", avgRate, m.lowWatermark))
	}

	// CRITICAL: We must wait for the task to fully stop BEFORE updating routing
	// Otherwise, upstream tasks get the new routing while the task is still processing,
	// causing tuple loss
	if taskToRemove.VM != "" {
		// Send stop signal SYNCHRONOUSLY and wait for it to complete
		client := &http.Client{Timeout: 35 * time.Second}
		url := fmt.Sprintf("http://%s/rainstorm/stop_task?task_id=%s", taskToRemove.VM, taskToRemove.ID)
		req, _ := http.NewRequest(http.MethodPost, url, nil)
		resp, err := client.Do(req)
		if err != nil {
			log.Printf("[RM] Failed to stop task: %v", err)
			// Even if it failed, continue with removal after a delay
			time.Sleep(5 * time.Second)
		} else {
			resp.Body.Close()
			log.Printf("[RM] Gracefully stopped task %s on %s", taskToRemove.ID, taskToRemove.VM)
		}
	}

	// Remove from job.Tasks
	job.Tasks = append(job.Tasks[:taskIndex], job.Tasks[taskIndex+1:]...)

	// Remove from worker state
	for _, workerState := range m.workers {
		for i, taskID := range workerState.ActiveTasks {
			if taskID == taskToRemove.ID {
				workerState.ActiveTasks = append(workerState.ActiveTasks[:i], workerState.ActiveTasks[i+1:]...)
				break
			}
		}
	}

	// Update stage metrics
	if m.stageMetrics[operatorID] != nil {
		m.stageMetrics[operatorID].TaskCount--
	}

	// Broadcast updated routing
	m.broadcastRouting()
}

// UpdateTaskMetrics updates the metrics for a specific task
func (m *Master) UpdateTaskMetrics(metrics *TaskMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Find the operator ID for this task
	var operatorID string
	for _, job := range m.jobs {
		for _, task := range job.Tasks {
			if task.ID == metrics.TaskID {
				operatorID = task.OperatorID
				break
			}
		}
		if operatorID != "" {
			break
		}
	}

	if operatorID == "" {
		return
	}

	// Update or create stage metrics
	if m.stageMetrics[operatorID] == nil {
		m.stageMetrics[operatorID] = &StageMetrics{
			OperatorID: operatorID,
			TaskCount:  0,
			TaskRates:  make(map[string]float64),
		}
	} else if m.stageMetrics[operatorID].TaskRates == nil {
		m.stageMetrics[operatorID].TaskRates = make(map[string]float64)
	}

	// Update rate for this task
	m.stageMetrics[operatorID].TaskRates[metrics.TaskID] = metrics.InputRate

	// Recalculate total rate
	var totalRate float64
	for _, rate := range m.stageMetrics[operatorID].TaskRates {
		totalRate += rate
	}
	m.stageMetrics[operatorID].TotalInputRate = totalRate
}

// SubmitJob accepts a new job and schedules it
func (m *Master) SubmitJob(job *Job) error {
	m.mu.Lock()

	log.Printf("Received job submission: %s", job.ID)

	// CRITICAL FIX: Stop all existing jobs before starting new one
	// This prevents multiple jobs from running concurrently and corrupting results
	if len(m.jobs) > 0 {
		log.Printf("[Master] Stopping %d existing jobs before starting new job %s", len(m.jobs), job.ID)

		// Collect all tasks from all existing jobs
		var tasksToStop []*Task
		for existingJobID, existingJob := range m.jobs {
			log.Printf("[Master] Collecting tasks from job %s to stop", existingJobID)
			tasksToStop = append(tasksToStop, existingJob.Tasks...)
		}

		// Clear existing jobs
		m.jobs = make(map[string]*Job)

		// Clear worker states
		m.workers = make(map[string]*WorkerState)

		m.mu.Unlock()

		// Stop all tasks (send stop signals)
		client := &http.Client{Timeout: 5 * time.Second}
		for _, task := range tasksToStop {
			if task.VM != "" && task.Port > 0 {
				stopURL := fmt.Sprintf("http://%s:%d/stop", task.VM, task.Port)
				go func(url string) {
					resp, err := client.Post(url, "", nil)
					if err == nil {
						resp.Body.Close()
					}
				}(stopURL)
			}
		}

		// Give tasks time to stop
		time.Sleep(1 * time.Second)

		m.mu.Lock()
	}

	m.jobs[job.ID] = job

	// Create leader logger for this job
	leaderLogger, err := NewLeaderLogger(job.ID)
	if err != nil {
		log.Printf("[Master] Failed to create leader logger: %v", err)
	} else {
		m.leaderLogger = leaderLogger
		m.leaderLogger.LogJobStart(job.ID, len(job.Tasks))
	}

	m.mu.Unlock()

	// Build topology map
	topology := m.buildTopology(job)
	log.Printf("Built job topology: %v", topology)

	// Schedule tasks
	if err := m.scheduleJob(job, topology); err != nil {
		return fmt.Errorf("failed to schedule job: %v", err)
	}

	// Start metrics logging goroutine
	go m.logMetricsPeriodically(job.ID)

	return nil
}

// buildTopology creates a JobTopology struct
func (m *Master) buildTopology(job *Job) *JobTopology {
	topo := &JobTopology{
		Tasks: make(map[string]string),
		Edges: make(map[string][]string),
	}

	// Map OperatorID to itself as the stage name for simplicity
	for _, task := range job.Tasks {
		topo.Tasks[task.OperatorID] = task.OperatorID
	}

	// Build edges
	for _, task := range job.Tasks {
		// Find tasks that depend on this task's operator
		for _, otherTask := range job.Tasks {
			for _, inputStream := range otherTask.InputStreams {
				if inputStream == task.OperatorID {
					// Add edge: task.OperatorID -> otherTask.OperatorID
					// Check if edge already exists
					exists := false
					for _, dest := range topo.Edges[task.OperatorID] {
						if dest == otherTask.OperatorID {
							exists = true
							break
						}
					}
					if !exists {
						topo.Edges[task.OperatorID] = append(topo.Edges[task.OperatorID], otherTask.OperatorID)
					}
				}
			}
		}
	}

	return topo
}

func (m *Master) scheduleJob(job *Job, topology *JobTopology) error {
	// Get alive workers from membership
	aliveWorkers := m.getAliveWorkers()
	if len(aliveWorkers) == 0 {
		return fmt.Errorf("no alive workers available")
	}

	log.Printf("Scheduling tasks across %d workers: %v", len(aliveWorkers), aliveWorkers)

	// Inject master address into task config so tasks can report back
	masterAddr := fmt.Sprintf("%s:%d", m.membership.LocalNode.IP, m.controlPort)
	for _, task := range job.Tasks {
		if task.Config == nil {
			task.Config = make(map[string]string)
		}
		task.Config["master_addr"] = masterAddr
	}

	// Build task routing map: OperatorID -> (TaskID -> WorkerAddress)
	taskRouting := make(map[string]map[string]string)
	taskToWorker := make(map[string]string) // TaskID -> WorkerAddress

	// Distribute tasks round-robin across workers
	workerIndex := 0
	for _, task := range job.Tasks {
		workerAddr := aliveWorkers[workerIndex%len(aliveWorkers)]
		task.VM = workerAddr
		taskToWorker[task.ID] = workerAddr
		log.Printf("[Master] Assigned task %s to VM %s", task.ID, task.VM)

		// Add to routing map
		if taskRouting[task.OperatorID] == nil {
			taskRouting[task.OperatorID] = make(map[string]string)
		}
		taskRouting[task.OperatorID][task.ID] = workerAddr

		// Update WorkerState
		m.mu.Lock()
		if m.workers[workerAddr] == nil {
			m.workers[workerAddr] = &WorkerState{
				NodeID:      workerAddr,
				ActiveTasks: []string{},
			}
		}
		// Append only if not already present
		already := false
		for _, tID := range m.workers[workerAddr].ActiveTasks {
			if tID == task.ID {
				already = true
				break
			}
		}
		if !already {
			m.workers[workerAddr].ActiveTasks = append(m.workers[workerAddr].ActiveTasks, task.ID)
		}
		m.mu.Unlock()

		workerIndex++
	}

	// Verify routing completeness
	for _, task := range job.Tasks {
		if len(taskRouting[task.OperatorID]) == 0 {
			log.Printf("[Master] Warning: Operator %s has no tasks in routing table!", task.OperatorID)
		}
	}

	log.Printf("Task routing map: %v", taskRouting)

	// Send topology and routing to all workers
	client := &http.Client{Timeout: 5 * time.Second}
	for _, workerAddr := range aliveWorkers {
		// Send topology
		topologyJSON, _ := json.Marshal(topology)
		topologyReq, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/set_topology", workerAddr),
			bytes.NewReader(topologyJSON))
		topologyReq.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(topologyReq)
		if err != nil {
			log.Printf("Warning: failed to send topology to %s: %v", workerAddr, err)
		} else {
			resp.Body.Close()
		}

		// Send task routing
		routingJSON, _ := json.Marshal(taskRouting)
		routingReq, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/set_routing", workerAddr),
			bytes.NewReader(routingJSON))
		routingReq.Header.Set("Content-Type", "application/json")

		resp, err = client.Do(routingReq)
		if err != nil {
			log.Printf("Warning: failed to send routing to %s: %v", workerAddr, err)
		} else {
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				log.Printf("Warning: failed to send routing to %s: status %d, body: %s", workerAddr, resp.StatusCode, string(body))
			}
			resp.Body.Close()
		}
	}

	// Assign each task to its designated worker
	for _, task := range job.Tasks {
		workerAddr := taskToWorker[task.ID]
		log.Printf("Assigning task %s (%s) to worker %s", task.ID, task.OperatorID, workerAddr)

		// Send task to worker via HTTP
		taskJSON, _ := json.Marshal(task)
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/assign_task", workerAddr),
			bytes.NewReader(taskJSON))
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("failed to assign task %s: %v", task.ID, err)
		}
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("task assignment failed with status %d", resp.StatusCode)
		}
	}

	log.Printf("Successfully assigned %d tasks for job %s", len(job.Tasks), job.ID)

	// Initialize stage metrics for autoscaling
	for opID, tasks := range taskRouting {
		if m.stageMetrics[opID] == nil {
			m.stageMetrics[opID] = &StageMetrics{
				OperatorID: opID,
				TaskCount:  len(tasks),
			}
		} else {
			m.stageMetrics[opID].TaskCount = len(tasks)
		}
	}

	// Give tasks a moment to initialize before they start processing
	time.Sleep(500 * time.Millisecond)

	return nil
}

func (m *Master) getAliveWorkers() []string {
	// All workers use the same control port (18080 by default)
	// regardless of their membership port
	var alive []string
	members := m.membership.GetAllMembers()
	for _, member := range members {
		if member.Status == utils.Alive {
			// Use the master's control port for all workers
			workerAddr := fmt.Sprintf("%s:%d", member.ID.IP, m.controlPort)
			alive = append(alive, workerAddr)
		}
	}
	return alive
}

// HandleWorkerFailure is called when a node failure is detected
func (m *Master) HandleWorkerFailure(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	log.Printf("Master handling failure of worker: %s", nodeID)

	workerState, exists := m.workers[nodeID]
	if !exists {
		log.Printf("Worker %s not found in state", nodeID)
		return
	}

	// Use a set to deduplicate task IDs
	taskSet := make(map[string]struct{})
	for _, tID := range workerState.ActiveTasks {
		taskSet[tID] = struct{}{}
	}
	delete(m.workers, nodeID)

	if len(taskSet) == 0 {
		return
	}

	log.Printf("Rescheduling %d tasks from failed worker %s", len(taskSet), nodeID)

	aliveWorkers := m.getAliveWorkers()
	if len(aliveWorkers) == 0 {
		log.Printf("No alive workers to reschedule tasks")
		return
	}

	var tasksToReschedule []*Task
	for taskID := range taskSet {
		// Find the task in the job list
		found := false
		for _, job := range m.jobs {
			for _, task := range job.Tasks {
				if task.ID == taskID {
					tasksToReschedule = append(tasksToReschedule, task)
					found = true
					break
				}
			}
			if found {
				break
			}
		}
	}

	client := &http.Client{Timeout: 5 * time.Second}
	i := 0
	for _, task := range tasksToReschedule {
		targetWorker := aliveWorkers[i%len(aliveWorkers)]
		i++
		if m.workers[targetWorker] == nil {
			m.workers[targetWorker] = &WorkerState{
				NodeID:      targetWorker,
				ActiveTasks: []string{},
			}
		}
		m.workers[targetWorker].ActiveTasks = append(m.workers[targetWorker].ActiveTasks, task.ID)

		log.Printf("Reassigning task %s to %s", task.ID, targetWorker)

		taskJSON, _ := json.Marshal(task)
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/assign_task", targetWorker),
			bytes.NewReader(taskJSON))
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			log.Printf("Failed to assign task %s to %s: %v", task.ID, targetWorker, err)
		} else {
			resp.Body.Close()
		}
	}

	// Rebuild and broadcast routing info
	m.broadcastRouting()
}

// HandleTaskFailure handles the failure of a single task
func (m *Master) HandleTaskFailure(taskID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	log.Printf("[Master] Handling failure of task: %s", taskID)

	// Find the task and its current worker
	var task *Task
	var currentWorker string
	found := false

	for _, job := range m.jobs {
		for _, t := range job.Tasks {
			if t.ID == taskID {
				task = t
				found = true
				break
			}
		}
		if found {
			break
		}
	}

	if !found {
		log.Printf("[Master] Task %s not found", taskID)
		return
	}

	// Find which worker thinks it has this task
	for wAddr, state := range m.workers {
		for i, tID := range state.ActiveTasks {
			if tID == taskID {
				currentWorker = wAddr
				// Remove from this worker's active tasks
				state.ActiveTasks = append(state.ActiveTasks[:i], state.ActiveTasks[i+1:]...)
				break
			}
		}
		if currentWorker != "" {
			break
		}
	}

	if currentWorker != "" {
		log.Printf("[Master] Removing task %s from worker %s", taskID, currentWorker)
	} else {
		log.Printf("[Master] Warning: Task %s was not assigned to any worker in state", taskID)
	}

	// Reschedule
	aliveWorkers := m.getAliveWorkers()
	if len(aliveWorkers) == 0 {
		log.Printf("[Master] No alive workers to reschedule task %s", taskID)
		return
	}

	// Simple round-robin or random assignment
	// For now, just pick a random one or the first one
	targetWorker := aliveWorkers[time.Now().UnixNano()%int64(len(aliveWorkers))]

	if m.workers[targetWorker] == nil {
		m.workers[targetWorker] = &WorkerState{
			NodeID:      targetWorker,
			ActiveTasks: []string{},
		}
	}
	m.workers[targetWorker].ActiveTasks = append(m.workers[targetWorker].ActiveTasks, task.ID)
	task.VM = targetWorker

	log.Printf("[Master] Reassigning task %s to %s", task.ID, targetWorker)

	// Log task restart for demo
	if m.leaderLogger != nil {
		m.leaderLogger.LogTaskRestart(task.ID, currentWorker, targetWorker, "task failure detected")
	}

	// Send assignment to new worker
	go func(worker string, t *Task) {
		client := &http.Client{Timeout: 5 * time.Second}
		taskJSON, _ := json.Marshal(t)
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/assign_task", worker),
			bytes.NewReader(taskJSON))
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			log.Printf("[Master] Failed to assign task %s to %s: %v", t.ID, worker, err)
		} else {
			resp.Body.Close()
		}
	}(targetWorker, task)

	// Broadcast routing
	m.broadcastRouting()
}

func (m *Master) broadcastRouting() {
	// Rebuild routing map from current worker state
	taskRouting := make(map[string]map[string]string)

	for workerAddr, state := range m.workers {
		for _, taskID := range state.ActiveTasks {
			// Find task to get OperatorID
			var task *Task
			for _, job := range m.jobs {
				for _, t := range job.Tasks {
					if t.ID == taskID {
						task = t
						break
					}
				}
				if task != nil {
					break
				}
			}

			if task != nil {
				if taskRouting[task.OperatorID] == nil {
					taskRouting[task.OperatorID] = make(map[string]string)
				}
				taskRouting[task.OperatorID][task.ID] = workerAddr
			}
		}
	}

	aliveWorkers := m.getAliveWorkers()

	// Send asynchronously to avoid blocking the master lock
	go func(workers []string, routing map[string]map[string]string) {
		client := &http.Client{Timeout: 5 * time.Second}
		routingJSON, _ := json.Marshal(routing)

		for _, workerAddr := range workers {
			req, _ := http.NewRequest(http.MethodPost,
				fmt.Sprintf("http://%s/set_routing", workerAddr),
				bytes.NewReader(routingJSON))
			req.Header.Set("Content-Type", "application/json")

			resp, err := client.Do(req)
			if err != nil {
				log.Printf("Warning: failed to send routing to %s: %v", workerAddr, err)
			} else {
				resp.Body.Close()
			}
		}
	}(aliveWorkers, taskRouting)
}

// GetTaskList returns information about all active tasks
func (m *Master) GetTaskList() []TaskInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var taskList []TaskInfo

	for _, job := range m.jobs {
		for _, task := range job.Tasks {
			// Debug log
			if task.VM == "" {
				log.Printf("[Master] GetTaskList: Task %s has empty VM!", task.ID)
			}
			info := TaskInfo{
				TaskID:    task.ID,
				VM:        task.VM,
				PID:       task.PID,
				OpExe:     task.Executable,
				LogFile:   task.LogFile,
				StartTime: task.StartTime.Format(time.RFC3339),
				Status:    "running",
			}
			taskList = append(taskList, info)
		}
	}

	return taskList
}

// UpdateTaskStatus updates the VM and PID for a task
func (m *Master) UpdateTaskStatus(taskID, vm string, pid int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, job := range m.jobs {
		for _, task := range job.Tasks {
			if task.ID == taskID {
				task.VM = vm
				task.PID = pid
				log.Printf("[Master] Updated task %s status: VM=%s, PID=%d", taskID, vm, pid)

				// Log task start for demo (includes VM, PID, operator, log file)
				if m.leaderLogger != nil {
					m.leaderLogger.LogTaskStart(taskID, vm, task.Executable, pid, task.LogFile)
				}
				return
			}
		}
	}
	log.Printf("[Master] Warning: UpdateTaskStatus called for unknown task %s", taskID)
}

// logMetricsPeriodically logs tuples/sec metrics every second for each task
func (m *Master) logMetricsPeriodically(jobID string) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		<-ticker.C

		m.mu.RLock()
		job, exists := m.jobs[jobID]
		if !exists {
			m.mu.RUnlock()
			return
		}

		// Log metrics for each task
		for _, task := range job.Tasks {
			if task.Metrics != nil {
				elapsed := time.Since(task.Metrics.LastUpdate).Seconds()
				tuplesPerSec := 0.0
				if elapsed > 0 {
					tuplesPerSec = float64(task.Metrics.TuplesEmitted) / elapsed
				}

				if m.leaderLogger != nil {
					m.leaderLogger.LogMetrics(task.ID, tuplesPerSec,
						task.Metrics.TuplesReceived, task.Metrics.TuplesEmitted)
				}
			}
		}
		m.mu.RUnlock()
	}
}

// SourceCompleteReport contains the data from a source completion report
type SourceCompleteReport struct {
	JobID       string  `json:"job_id"`
	TuplesTotal int64   `json:"tuples_total"`
	StartTimeMs int64   `json:"start_time_ms"`
	EndTimeMs   int64   `json:"end_time_ms"`
	InputRate   float64 `json:"input_rate"`
	NumStages   int     `json:"num_stages"`
}

// HandleSourceComplete is called when the source operator finishes emitting all tuples
func (m *Master) HandleSourceComplete(report *SourceCompleteReport) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, exists := m.jobs[report.JobID]
	if !exists {
		log.Printf("[Master] HandleSourceComplete: job %s not found", report.JobID)
		return
	}

	// Calculate metrics
	processingTimeMs := report.EndTimeMs - report.StartTimeMs
	throughput := float64(0)
	if processingTimeMs > 0 {
		throughput = float64(report.TuplesTotal) / (float64(processingTimeMs) / 1000.0)
	}

	// Create job metrics
	metrics := &JobMetrics{
		JobID:                  report.JobID,
		StartTime:              time.UnixMilli(report.StartTimeMs),
		EndTime:                time.UnixMilli(report.EndTimeMs),
		TotalProcessingTimeMs:  processingTimeMs,
		TotalTuplesEmitted:     report.TuplesTotal,
		TotalTuplesProcessed:   report.TuplesTotal, // Assuming all emitted are processed
		ThroughputTuplesPerSec: throughput,
		InputRate:              report.InputRate,
		NumTasks:               len(job.Tasks),
		NumStages:              report.NumStages,
	}

	// Store metrics in job
	job.Metrics = metrics

	// Log to leader log
	if m.leaderLogger != nil {
		m.leaderLogger.LogJobMetrics(metrics)
		m.leaderLogger.LogJobEnd(report.JobID)
	}

	log.Printf("[Master] Job %s completed: ProcessingTime=%dms Throughput=%.2f tuples/sec TotalTuples=%d",
		report.JobID, processingTimeMs, throughput, report.TuplesTotal)

	// Write metrics to JSON file
	m.WriteMetricsFile(metrics)
}

// WriteMetricsFile writes job performance metrics to a JSON file
func (m *Master) WriteMetricsFile(metrics *JobMetrics) {
	filename := fmt.Sprintf("rainstorm_metrics_%s.json", metrics.JobID)

	data, err := json.MarshalIndent(metrics, "", "  ")
	if err != nil {
		log.Printf("[Master] Failed to marshal metrics: %v", err)
		return
	}

	if err := os.WriteFile(filename, data, 0644); err != nil {
		log.Printf("[Master] Failed to write metrics file: %v", err)
		return
	}

	log.Printf("[Master] Metrics written to %s", filename)
}

// CheckpointCoordinator manages distributed checkpoints
type CheckpointCoordinator struct {
	currentCheckpointID  int64
	pendingCheckpoints   map[int64]*CheckpointState
	completedCheckpoints map[int64]time.Time
	lastCompletedID      int64
	mu                   sync.RWMutex
}

// CheckpointState tracks the progress of a single checkpoint
type CheckpointState struct {
	checkpointID int64
	startTime    time.Time
	tasksAcked   map[string]bool // taskID -> acked
	totalTasks   int
}

// NewCheckpointCoordinator creates a new checkpoint coordinator
func NewCheckpointCoordinator() *CheckpointCoordinator {
	return &CheckpointCoordinator{
		currentCheckpointID:  0,
		pendingCheckpoints:   make(map[int64]*CheckpointState),
		completedCheckpoints: make(map[int64]time.Time),
		lastCompletedID:      0,
	}
}

// TriggerCheckpoint initiates a new checkpoint
func (cc *CheckpointCoordinator) TriggerCheckpoint(totalTasks int) int64 {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	cc.currentCheckpointID++
	checkpointID := cc.currentCheckpointID

	cc.pendingCheckpoints[checkpointID] = &CheckpointState{
		checkpointID: checkpointID,
		startTime:    time.Now(),
		tasksAcked:   make(map[string]bool),
		totalTasks:   totalTasks,
	}

	log.Printf("[Checkpoint] Triggered checkpoint %d for %d tasks", checkpointID, totalTasks)
	return checkpointID
}

// TaskCheckpointed records that a task has completed its checkpoint
func (cc *CheckpointCoordinator) TaskCheckpointed(checkpointID int64, taskID string) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	state, exists := cc.pendingCheckpoints[checkpointID]
	if !exists {
		log.Printf("[Checkpoint] Warning: ACK for unknown checkpoint %d from task %s", checkpointID, taskID)
		return false
	}

	state.tasksAcked[taskID] = true
	log.Printf("[Checkpoint] Task %s ACKed checkpoint %d (%d/%d)", taskID, checkpointID, len(state.tasksAcked), state.totalTasks)

	// Check if complete
	if len(state.tasksAcked) >= state.totalTasks {
		cc.completedCheckpoints[checkpointID] = time.Now()
		cc.lastCompletedID = checkpointID
		delete(cc.pendingCheckpoints, checkpointID)

		duration := time.Since(state.startTime)
		log.Printf("[Checkpoint] Checkpoint %d COMPLETE in %v", checkpointID, duration)
		return true
	}

	return false
}

// IsCheckpointComplete checks if a checkpoint is complete
func (cc *CheckpointCoordinator) IsCheckpointComplete(checkpointID int64) bool {
	cc.mu.RLock()
	defer cc.mu.RUnlock()

	_, exists := cc.completedCheckpoints[checkpointID]
	return exists
}

// GetLastCompletedCheckpoint returns the ID of the last successfully completed checkpoint
func (cc *CheckpointCoordinator) GetLastCompletedCheckpoint() int64 {
	cc.mu.RLock()
	defer cc.mu.RUnlock()
	return cc.lastCompletedID
}

// GetCurrentCheckpointID returns the current checkpoint ID
func (cc *CheckpointCoordinator) GetCurrentCheckpointID() int64 {
	cc.mu.RLock()
	defer cc.mu.RUnlock()
	return cc.currentCheckpointID
}

// getTotalTaskCount returns the total number of tasks across all jobs
func (m *Master) getTotalTaskCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	count := 0
	for _, job := range m.jobs {
		// Count tasks in Tasks slice
		count += len(job.Tasks)
	}
	return count
}
