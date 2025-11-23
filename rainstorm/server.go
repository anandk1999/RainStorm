package rainstorm

import (
	"encoding/json"
	"fmt"
	"mp4-g02/hydfs"
	"mp4-g02/utils"
	"net/http"
)

type Server struct {
	Master *Master
	Worker *Worker
	NodeID utils.NodeID
	HyDFS  *hydfs.Server
}

func NewServer(nodeID utils.NodeID, membership *utils.MembershipList, hyDFS *hydfs.Server) *Server {
	// All nodes in the cluster use the same control port (typically 18080)
	// This is set via -control-port flag when starting the cluster
	controlPort := 18080 // Default control port
	workerAddr := fmt.Sprintf("%s:%d", nodeID.IP, controlPort)
	return &Server{
		Master: NewMaster(membership),
		Worker: NewWorker(workerAddr, hyDFS),
		NodeID: nodeID,
		HyDFS:  hyDFS,
	}
}

// HandleSubmitJob handles job submission requests (Master only)
func (s *Server) HandleSubmitJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var job Job
	if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if err := s.Master.SubmitJob(&job); err != nil {
		http.Error(w, fmt.Sprintf("Failed to submit job: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Job %s submitted successfully\n", job.ID)
}

// HandleAssignTask handles task assignment requests (Worker only)
func (s *Server) HandleAssignTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var task Task
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if err := s.Worker.StartTask(&task); err != nil {
		http.Error(w, fmt.Sprintf("Failed to start task: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Task %s started successfully\n", task.ID)
}

// HandleTuple handles incoming tuples (Worker only)
func (s *Server) HandleTuple(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "Missing task_id parameter", http.StatusBadRequest)
		return
	}

	var tuple Tuple
	if err := json.NewDecoder(r.Body).Decode(&tuple); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Worker.ProcessTuple(taskID, &tuple)
	w.WriteHeader(http.StatusOK)
}

// HandleSetTopology sets the job topology for tuple routing (Worker only)
func (s *Server) HandleSetTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var topology map[string][]string
	if err := json.NewDecoder(r.Body).Decode(&topology); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Worker.SetJobTopology(topology)
	w.WriteHeader(http.StatusOK)
}

// HandleSetRouting sets the task routing for remote tuple delivery (Worker only)
func (s *Server) HandleSetRouting(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var taskRouting map[string]map[string]string
	if err := json.NewDecoder(r.Body).Decode(&taskRouting); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Worker.SetTaskRouting(taskRouting)
	w.WriteHeader(http.StatusOK)
}

// HandleAck handles incoming acks (Worker only)
func (s *Server) HandleAck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var ack AckMessage
	if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Worker.ReceiveAck(&ack)
	w.WriteHeader(http.StatusOK)
}

// HandleReportMetrics handles metric reports from workers (Master only)
func (s *Server) HandleReportMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var metrics TaskMetrics
	if err := json.NewDecoder(r.Body).Decode(&metrics); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Master.UpdateTaskMetrics(&metrics)
	w.WriteHeader(http.StatusOK)
}
