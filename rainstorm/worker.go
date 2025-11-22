package rainstorm

import (
	"fmt"
	"log"
	"sync"
	"time"
)

type Worker struct {
	mu          sync.RWMutex
	activeTasks map[string]*Task    // Map of TaskID -> Task
	nodeAddress string              // Worker's address (for routing)
	jobTopology map[string][]string // OperatorID -> downstream OperatorIDs
}

func NewWorker(nodeAddress string) *Worker {
	return &Worker{
		activeTasks: make(map[string]*Task),
		nodeAddress: nodeAddress,
		jobTopology: make(map[string][]string),
	}
}

// SetJobTopology stores the job topology for tuple routing
func (w *Worker) SetJobTopology(topology map[string][]string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.jobTopology = topology
	log.Printf("[Worker] Updated job topology: %v", topology)
}

// StartTask receives a task assignment and starts execution
func (w *Worker) StartTask(task *Task) error {
	w.mu.Lock()

	// Initialize runtime channels
	task.InputChannel = make(chan *Tuple, 100)
	task.StopChannel = make(chan struct{})

	w.activeTasks[task.ID] = task
	w.mu.Unlock()

	log.Printf("[Worker] Starting task: %s (Op: %s, Type: %s)", task.ID, task.OperatorID, task.Type)

	// Launch goroutine to execute task logic
	go w.runTask(task)

	return nil
}

func (w *Worker) runTask(task *Task) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[Worker] Task %s panicked: %v", task.ID, r)
		}
	}()

	// Get the operator function
	operatorFunc, exists := GetOperator(task.Executable)
	if !exists {
		log.Printf("[Worker] Unknown operator: %s", task.Executable)
		return
	}

	// Create emit function for this task
	emit := func(tuple *Tuple) {
		tuple.SourceID = task.OperatorID
		tuple.Timestamp = time.Now()
		w.emitTuple(task, tuple)
	}

	if task.Type == OpSource {
		// Source task: run operator once to generate tuples
		log.Printf("[Worker] Running source operator: %s", task.Executable)
		operatorFunc(nil, emit, task.Config)
		log.Printf("[Worker] Source operator %s completed", task.Executable)

		// Flush output if this is write_output
		if task.Executable == "write_output" {
			if outputFile, ok := task.Config["output_file"]; ok {
				FlushWordCounts(outputFile)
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
				log.Printf("[Worker] Task %s processing tuple: %s", task.ID, tuple.ID)
				operatorFunc(tuple, emit, task.Config)

			case <-task.StopChannel:
				log.Printf("[Worker] Task %s received stop signal", task.ID)

				// Flush output if this is write_output
				if task.Executable == "write_output" {
					if outputFile, ok := task.Config["output_file"]; ok {
						FlushWordCounts(outputFile)
					}
				}
				return
			}
		}
	}
}

// emitTuple sends a tuple to downstream operators
func (w *Worker) emitTuple(task *Task, tuple *Tuple) {
	w.mu.RLock()
	downstreamOps := w.jobTopology[task.OperatorID]
	w.mu.RUnlock()

	if len(downstreamOps) == 0 {
		log.Printf("[Worker] No downstream operators for %s, tuple dropped", task.OperatorID)
		return
	}

	for _, downstreamOp := range downstreamOps {
		// Find the task for this operator on this worker
		w.mu.RLock()
		var targetTask *Task
		for _, t := range w.activeTasks {
			if t.OperatorID == downstreamOp {
				targetTask = t
				break
			}
		}
		w.mu.RUnlock()

		if targetTask != nil {
			// Local delivery
			log.Printf("[Worker] Local delivery: %s -> %s", task.OperatorID, downstreamOp)
			select {
			case targetTask.InputChannel <- tuple:
				// Success
			default:
				log.Printf("[Worker] Warning: input channel full for task %s", targetTask.ID)
			}
		} else {
			// Remote delivery would go here (not implemented for single-node demo)
			log.Printf("[Worker] Remote delivery not implemented: %s -> %s", task.OperatorID, downstreamOp)
		}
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

	log.Printf("[Worker] Delivering tuple %s to task %s", tuple.ID, task.ID)

	select {
	case task.InputChannel <- tuple:
		// Delivered
	default:
		log.Printf("[Worker] Warning: input channel full for task %s", task.ID)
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
