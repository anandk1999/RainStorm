package rainstorm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"mp3-g02/utils"
	"net/http"
	"sync"
	"time"
)

type Master struct {
	mu          sync.RWMutex
	workers     map[string]*WorkerState // Map of NodeID -> WorkerState
	jobs        map[string]*Job         // Map of JobID -> Job
	membership  *utils.MembershipList
	controlPort int // Port for worker communication
}

func NewMaster(membership *utils.MembershipList) *Master {
	return &Master{
		workers:     make(map[string]*WorkerState),
		jobs:        make(map[string]*Job),
		membership:  membership,
		controlPort: 18080, // Default control port
	}
}

// Start starts the master background tasks
func (m *Master) Start() {
	log.Println("RainStorm Master started")
	// TODO: Start monitoring loop
}

// SubmitJob accepts a new job and schedules it
func (m *Master) SubmitJob(job *Job) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	log.Printf("Received job submission: %s", job.ID)
	m.jobs[job.ID] = job

	// Build topology map
	topology := m.buildTopology(job)
	log.Printf("Built job topology: %v", topology)

	// Schedule tasks
	if err := m.scheduleJob(job, topology); err != nil {
		return fmt.Errorf("failed to schedule job: %v", err)
	}

	return nil
}

// buildTopology creates a map of OperatorID -> downstream OperatorIDs
func (m *Master) buildTopology(job *Job) map[string][]string {
	topology := make(map[string][]string)

	// For each task, find downstream tasks based on InputStreams
	for _, task := range job.Tasks {
		// Find tasks that depend on this task's operator
		for _, otherTask := range job.Tasks {
			for _, inputStream := range otherTask.InputStreams {
				if inputStream == task.OperatorID {
					topology[task.OperatorID] = append(topology[task.OperatorID], otherTask.OperatorID)
				}
			}
		}
	}

	return topology
}

func (m *Master) scheduleJob(job *Job, topology map[string][]string) error {
	// For single-node demo, assign all tasks to self
	// Get local node address
	workerAddress := fmt.Sprintf("localhost:%d", m.controlPort)

	log.Printf("Scheduling all tasks to local worker at %s", workerAddress)

	// Send topology to worker first
	topologyJSON, _ := json.Marshal(topology)
	topologyReq, _ := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://%s/set_topology", workerAddress),
		bytes.NewReader(topologyJSON))
	topologyReq.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	resp, err := client.Do(topologyReq)
	if err != nil {
		log.Printf("Warning: failed to send topology: %v", err)
	} else {
		resp.Body.Close()
	}

	// Assign each task
	for _, task := range job.Tasks {
		log.Printf("Assigning task %s (%s) to worker %s", task.ID, task.OperatorID, workerAddress)

		// Send task to worker via HTTP
		taskJSON, _ := json.Marshal(task)
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://%s/assign_task", workerAddress),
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

	// Give tasks a moment to initialize before they start processing
	// This prevents race conditions where sink tasks aren't ready when source starts emitting
	time.Sleep(500 * time.Millisecond)

	return nil
}

func (m *Master) getAliveWorkers() []string {
	// TODO: Filter based on membership list status
	var alive []string
	members := m.membership.GetAllMembers()
	for _, member := range members {
		if member.Status == utils.Alive {
			alive = append(alive, member.ID.String())
		}
	}
	return alive
}

// HandleWorkerFailure is called when a node failure is detected
func (m *Master) HandleWorkerFailure(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	log.Printf("Master handling failure of worker: %s", nodeID)
	// TODO: Reschedule tasks assigned to this worker
}
