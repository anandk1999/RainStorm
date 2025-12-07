package rainstorm

import (
	"sync"
	"time"
)

// Tuple represents a single unit of data in the stream
type Tuple struct {
	ID             string                 `json:"id"`
	Key            string                 `json:"key"`
	Value          string                 `json:"value"`
	Metadata       map[string]interface{} `json:"metadata,omitempty"`
	Timestamp      time.Time              `json:"timestamp"`
	SourceID       string                 `json:"source_id,omitempty"`        // Operator ID of source
	TaskID         string                 `json:"task_id,omitempty"`          // Task ID
	SourceTaskAddr string                 `json:"source_task_addr,omitempty"` // Address of task that sent this tuple (for ACKs)
	SourceTaskID   string                 `json:"source_task_id,omitempty"`   // Stable ID across restarts

	// Barrier-based checkpointing fields
	IsBarrier     bool   `json:"is_barrier,omitempty"`     // True if this is a checkpoint barrier
	CheckpointID  int64  `json:"checkpoint_id,omitempty"`  // Checkpoint ID for barriers
	BarrierSource string `json:"barrier_source,omitempty"` // Task that originated this barrier
}

// AckMessage represents an acknowledgement for a processed tuple
type AckMessage struct {
	TupleID string
	TaskID  string // The task that processed the tuple
}

// OperatorType defines the type of operation
type OperatorType string

const (
	OpSource    OperatorType = "source"
	OpTransform OperatorType = "transform"
	OpSink      OperatorType = "sink"
)

// Task represents a unit of work assigned to a worker
type Task struct {
	ID           string       // Unique Task ID
	OperatorID   string       // ID of the operator this task belongs to
	Type         OperatorType // Type of operator
	Executable   string       // Name of the executable/function to run
	InputStreams []string     // List of upstream operator IDs
	Config       map[string]string
	Port         int // Port where task_runner is listening

	// Runtime fields (not serialized in JSON)
	InputChannel chan *Tuple   `json:"-"` // Channel for receiving tuples
	StopChannel  chan struct{} `json:"-"` // Channel to signal task termination

	// Exactly-once tracking
	PendingAcks         map[string]*Tuple `json:"-"` // OutputID -> InputTuple (to ack upstream)
	PendingOutputCounts map[string]int    `json:"-"` // InputID -> Count of pending outputs
	UnackedTuples       map[string]*Tuple `json:"-"` // OutputID -> OutputTuple (for retransmission)
	ProcessedIDs        map[string]bool   `json:"-"` // IDs of processed tuples
	AckChannel          chan AckMessage   `json:"-"` // Channel to receive acks

	// Load monitoring
	Metrics *TaskMetrics `json:"-"`

	// Demo fields for tracking
	PID           int         `json:"pid"`
	VM            string      `json:"vm"`
	LogFile       string      `json:"log_file"`
	StartTime     time.Time   `json:"start_time"`
	RestartedFrom string      `json:"restarted_from"` // Previous task ID if restarted
	Logger        *TaskLogger `json:"-"`              // Per-task logger

	// Logging
	LogBuffer   []string     `json:"-"`
	LogBufferMu sync.Mutex   `json:"-"`
	LogTicker   *time.Ticker `json:"-"`
}

// Job represents a complete stream processing topology
type Job struct {
	ID        string
	Name      string
	Tasks     []*Task
	StartTime time.Time
	Status    string

	// Performance metrics
	Metrics *JobMetrics

	// Logging
	LogBuffer   []string
	LogBufferMu sync.Mutex
	LogTicker   *time.Ticker
}

// WorkerState represents the state of a worker node
type WorkerState struct {
	NodeID        string
	ActiveTasks   []string // List of Task IDs running on this worker
	Load          float64  // Current load metric
	LastHeartbeat time.Time
}

// TaskMetrics represents the performance metrics of a task
type TaskMetrics struct {
	TaskID         string
	TuplesReceived int64
	TuplesEmitted  int64
	LastUpdate     time.Time
	InputRate      float64 // Tuples per second
}

// JobMetrics tracks performance metrics for the entire job (for comparing with Spark)
type JobMetrics struct {
	JobID                  string    `json:"job_id"`
	StartTime              time.Time `json:"start_time"`
	EndTime                time.Time `json:"end_time"`
	TotalProcessingTimeMs  int64     `json:"total_processing_time_ms"`
	TotalTuplesEmitted     int64     `json:"total_tuples_emitted"`
	TotalTuplesProcessed   int64     `json:"total_tuples_processed"`
	ThroughputTuplesPerSec float64   `json:"throughput_tuples_per_sec"`
	InputRate              float64   `json:"input_rate"`
	NumTasks               int       `json:"num_tasks"`
	NumStages              int       `json:"num_stages"`
}

// JobTopology defines the structure of the job
type JobTopology struct {
	Tasks map[string]string   // Stage -> OpID
	Edges map[string][]string // Stage -> []NextStage
}

// StageMetrics represents the aggregated metrics for a stage
type StageMetrics struct {
	OperatorID     string
	TotalInputRate float64
	TaskCount      int
	AvgInputRate   float64            // Average input rate per task
	TaskRates      map[string]float64 // Map of TaskID -> InputRate
}

// TaskInfo contains information about a task for list_tasks command
type TaskInfo struct {
	TaskID    string `json:"task_id"`
	VM        string `json:"vm"`
	PID       int    `json:"pid"`
	OpExe     string `json:"op_exe"`
	LogFile   string `json:"log_file"`
	StartTime string `json:"start_time"`
	Status    string `json:"status"`
}
