package rainstorm

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// TaskLogger handles per-task logging with timestamped entries
type TaskLogger struct {
	taskID   string
	logFile  *os.File
	logger   *log.Logger
	mu       sync.Mutex
	filePath string
}

// NewTaskLogger creates a new logger for a task
func NewTaskLogger(taskID string) (*TaskLogger, error) {
	// Create logs directory if it doesn't exist
	logDir := "rainstorm_logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create log directory: %w", err)
	}

	// Create log file with timestamp
	timestamp := time.Now().Format("20060102-150405")
	fileName := fmt.Sprintf("%s_%s.log", taskID, timestamp)
	filePath := filepath.Join(logDir, fileName)

	logFile, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to create log file: %w", err)
	}

	logger := log.New(logFile, "", log.Ldate|log.Ltime|log.Lmicroseconds)

	return &TaskLogger{
		taskID:   taskID,
		logFile:  logFile,
		logger:   logger,
		filePath: filePath,
	}, nil
}

// Info logs an informational message
func (tl *TaskLogger) Info(format string, args ...interface{}) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[INFO] "+format, args...)
}

// Warn logs a warning message
func (tl *TaskLogger) Warn(format string, args ...interface{}) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[WARN] "+format, args...)
}

// Error logs an error message
func (tl *TaskLogger) Error(format string, args ...interface{}) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[ERROR] "+format, args...)
}

// LogTupleOutput logs when a tuple is emitted
func (tl *TaskLogger) LogTupleOutput(tupleID string, data string) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[OUTPUT] Tuple %s: %s", tupleID, data)
}

// LogDuplicateRejection logs when a duplicate tuple is rejected
func (tl *TaskLogger) LogDuplicateRejection(tupleID string) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[DUPLICATE_REJECTED] Tuple %s already processed", tupleID)
}

// LogStart logs task start
func (tl *TaskLogger) LogStart(operatorName string) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[START] Task %s started with operator %s", tl.taskID, operatorName)
}

// LogRestart logs task restart
func (tl *TaskLogger) LogRestart(reason string) {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.logger.Printf("[RESTART] Task %s restarting: %s", tl.taskID, reason)
}

// Close closes the log file
func (tl *TaskLogger) Close() error {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if tl.logFile != nil {
		return tl.logFile.Close()
	}
	return nil
}

// GetFilePath returns the path to the log file
func (tl *TaskLogger) GetFilePath() string {
	return tl.filePath
}

// LeaderLogger handles leader-level logging
type LeaderLogger struct {
	logFile  *os.File
	logger   *log.Logger
	mu       sync.Mutex
	filePath string
}

// NewLeaderLogger creates a new logger for the leader
func NewLeaderLogger(jobID string) (*LeaderLogger, error) {
	// Create logs directory if it doesn't exist
	logDir := "rainstorm_logs"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create log directory: %w", err)
	}

	// Create leader log file with timestamp
	timestamp := time.Now().Format("20060102-150405")
	fileName := fmt.Sprintf("leader_%s_%s.log", jobID, timestamp)
	filePath := filepath.Join(logDir, fileName)

	logFile, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to create leader log file: %w", err)
	}

	logger := log.New(logFile, "", log.Ldate|log.Ltime|log.Lmicroseconds)

	return &LeaderLogger{
		logFile:  logFile,
		logger:   logger,
		filePath: filePath,
	}, nil
}

// LogJobStart logs job start
func (ll *LeaderLogger) LogJobStart(jobID string, nTasks int) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[JOB_START] Job %s started with %d tasks", jobID, nTasks)
}

// LogJobEnd logs job end
func (ll *LeaderLogger) LogJobEnd(jobID string) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[JOB_END] Job %s completed", jobID)
}

// LogJobMetrics logs final job performance metrics
func (ll *LeaderLogger) LogJobMetrics(metrics *JobMetrics) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[JOB_METRICS] JobID=%s ProcessingTimeMs=%d Throughput=%.2f tuples/sec TotalTuples=%d InputRate=%.2f",
		metrics.JobID,
		metrics.TotalProcessingTimeMs,
		metrics.ThroughputTuplesPerSec,
		metrics.TotalTuplesProcessed,
		metrics.InputRate)
}

// LogTaskStart logs task start
func (ll *LeaderLogger) LogTaskStart(taskID, vm, operator string, pid int, logFile string) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[TASK_START] Task %s on VM %s (PID %d) with operator %s, log: %s", taskID, vm, pid, operator, logFile)
}

// LogTaskEnd logs task end
func (ll *LeaderLogger) LogTaskEnd(taskID, vm string) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[TASK_END] Task %s on VM %s completed", taskID, vm)
}

// LogTaskRestart logs task restart
func (ll *LeaderLogger) LogTaskRestart(taskID, oldVM, newVM string, reason string) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[TASK_RESTART] Task %s moving from VM %s to VM %s: %s", taskID, oldVM, newVM, reason)
}

// LogAutoscale logs autoscaling action
func (ll *LeaderLogger) LogAutoscale(action string, taskID string, reason string) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[AUTOSCALE] %s task %s: %s", action, taskID, reason)
}

// LogMetrics logs processing rate metrics
func (ll *LeaderLogger) LogMetrics(taskID string, tuplesPerSec float64, tuplesReceived, tuplesEmitted int64) {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	ll.logger.Printf("[METRICS] Task %s: %.2f tuples/sec (Received: %d, Emitted: %d)",
		taskID, tuplesPerSec, tuplesReceived, tuplesEmitted)
}

// Close closes the log file
func (ll *LeaderLogger) Close() error {
	ll.mu.Lock()
	defer ll.mu.Unlock()
	if ll.logFile != nil {
		return ll.logFile.Close()
	}
	return nil
}

// GetFilePath returns the path to the log file
func (ll *LeaderLogger) GetFilePath() string {
	return ll.filePath
}
