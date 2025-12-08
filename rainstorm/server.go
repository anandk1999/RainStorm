package rainstorm

import (
	"encoding/json"
	"fmt"
	"mp4-g02/hydfs"
	"mp4-g02/utils"
	"net/http"
	"strconv"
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

	// Explicitly use the struct type
	var topology JobTopology
	if err := json.NewDecoder(r.Body).Decode(&topology); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Worker.SetJobTopology(&topology)
	w.WriteHeader(http.StatusOK)
}

// HandleSetRouting sets the task routing for remote tuple delivery (Worker only)
func (s *Server) HandleSetRouting(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// log.Printf("[Server] Received SetRouting request")

	var taskRouting map[string]map[string]string
	if err := json.NewDecoder(r.Body).Decode(&taskRouting); err != nil {
		fmt.Printf("[Server] Error decoding routing body: %v\n", err)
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

// HandleEnableAutoscale configures autoscaling parameters
func (s *Server) HandleEnableAutoscale(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var params struct {
		InputRate float64 `json:"input_rate"`
		LW        float64 `json:"lw"`
		HW        float64 `json:"hw"`
	}

	if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Master.EnableAutoscaling(params.InputRate, params.LW, params.HW)

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Autoscaling enabled: InputRate=%.2f, LW=%.2f, HW=%.2f\n",
		params.InputRate, params.LW, params.HW)
}

// HandleListTasks returns information about all active tasks
func (s *Server) HandleListTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	taskList := s.Master.GetTaskList()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(taskList)
}

// HandleKillTask kills a task by VM and PID
func (s *Server) HandleKillTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	vm := r.URL.Query().Get("vm")
	pidStr := r.URL.Query().Get("pid")

	if vm == "" || pidStr == "" {
		http.Error(w, "Missing vm or pid parameter", http.StatusBadRequest)
		return
	}

	s.Worker.KillTask(vm, pidStr)

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Kill signal sent to task on %s (PID: %s)\n", vm, pidStr)
}

// HandleStopTask gracefully stops a task by task_id
func (s *Server) HandleStopTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "Missing task_id parameter", http.StatusBadRequest)
		return
	}

	if err := s.Worker.StopTask(taskID); err != nil {
		http.Error(w, fmt.Sprintf("Failed to stop task: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Stop signal sent to task %s\n", taskID)
}

// HandleUpdateTaskStatus updates the status of a task (VM, PID, LogFile)
func (s *Server) HandleUpdateTaskStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	taskID := r.URL.Query().Get("task_id")
	vm := r.URL.Query().Get("vm")
	pidStr := r.URL.Query().Get("pid")
	logFile := r.URL.Query().Get("log_file")

	if taskID == "" || vm == "" || pidStr == "" {
		http.Error(w, "Missing parameters", http.StatusBadRequest)
		return
	}

	pid, err := strconv.Atoi(pidStr)
	if err != nil {
		http.Error(w, "Invalid PID", http.StatusBadRequest)
		return
	}

	s.Master.UpdateTaskStatus(taskID, vm, pid, logFile)
	w.WriteHeader(http.StatusOK)
}

// HandleCheckpointTrigger manually triggers a checkpoint
func (s *Server) HandleCheckpointTrigger(w http.ResponseWriter, r *http.Request) {
	totalTasks := s.Master.getTotalTaskCount()
	checkpointID := s.Master.coordinator.TriggerCheckpoint(totalTasks)

	json.NewEncoder(w).Encode(map[string]int64{"checkpoint_id": checkpointID})
}

// HandleCheckpointAck receives checkpoint completion ACKs from tasks
func (s *Server) HandleCheckpointAck(w http.ResponseWriter, r *http.Request) {
	var ack struct {
		CheckpointID int64  `json:"checkpoint_id"`
		TaskID       string `json:"task_id"`
	}
	json.NewDecoder(r.Body).Decode(&ack)

	complete := s.Master.coordinator.TaskCheckpointed(ack.CheckpointID, ack.TaskID)

	json.NewEncoder(w).Encode(map[string]bool{"complete": complete})
}

// HandleCheckpointStatus returns the status of checkpoints
func (s *Server) HandleCheckpointStatus(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"current_checkpoint_id": s.Master.coordinator.GetCurrentCheckpointID(),
		"last_completed_id":     s.Master.coordinator.GetLastCompletedCheckpoint(),
	}
	json.NewEncoder(w).Encode(status)
}

// HandleTaskFailed handles task failure notifications (Master only)
func (s *Server) HandleTaskFailed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "Missing task_id parameter", http.StatusBadRequest)
		return
	}

	s.Master.HandleTaskFailure(taskID)
	w.WriteHeader(http.StatusOK)
}

// HandleSourceComplete handles source completion reports (Master only)
func (s *Server) HandleSourceComplete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var report SourceCompleteReport
	if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	s.Master.HandleSourceComplete(&report)
	w.WriteHeader(http.StatusOK)
}
