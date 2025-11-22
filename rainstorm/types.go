package rainstorm

import (
	"time"
)

// Tuple represents a single unit of data in the stream
type Tuple struct {
	ID        string            // Unique ID for tracking
	Key       string            // Key for partitioning
	Value     string            // Value (payload)
	Metadata  map[string]string // Additional metadata
	Timestamp time.Time         // Creation time
	SourceID  string            // ID of the operator that produced this tuple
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

	// Runtime fields (not serialized in JSON)
	InputChannel chan *Tuple   `json:"-"` // Channel for receiving tuples
	StopChannel  chan struct{} `json:"-"` // Channel to signal task termination
}

// Job represents a complete stream processing topology
type Job struct {
	ID        string
	Name      string
	Tasks     []Task
	StartTime time.Time
	Status    string
}

// WorkerState represents the state of a worker node
type WorkerState struct {
	NodeID        string
	ActiveTasks   []string // List of Task IDs running on this worker
	Load          float64  // Current load metric
	LastHeartbeat time.Time
}
