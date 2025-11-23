package rainstorm

import (
	"fmt"
	"strconv"
	"strings"
)

// RainStormCLI represents parsed command-line arguments
type RainStormCLI struct {
	Nstages           int
	NtasksPerStage    int
	Operators         []OperatorConfig
	HyDFSSrcDirectory string
	HyDFSDestFilename string
	ExactlyOnce       bool
	AutoscaleEnabled  bool
	InputRate         float64
	LowWatermark      float64
	HighWatermark     float64
}

// OperatorConfig represents an operator with its executable and arguments
type OperatorConfig struct {
	Executable string
	Args       map[string]string
}

// ParseRainStormCLI parses the RainStorm command-line format:
// RainStorm <Nstages> <Ntasks_per_stage> <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args>
//
//	<hydfs_src_directory> <hydfs_dest_filename> <exactly_once> <autoscale_enabled>
//	<INPUT_RATE> <LW> <HW>
func ParseRainStormCLI(args []string) (*RainStormCLI, error) {
	if len(args) < 7 {
		return nil, fmt.Errorf("insufficient arguments for RainStorm command")
	}

	cli := &RainStormCLI{}

	// Parse Nstages
	nstages, err := strconv.Atoi(args[0])
	if err != nil {
		return nil, fmt.Errorf("invalid Nstages: %v", err)
	}
	cli.Nstages = nstages

	// Parse Ntasks_per_stage
	ntasks, err := strconv.Atoi(args[1])
	if err != nil {
		return nil, fmt.Errorf("invalid Ntasks_per_stage: %v", err)
	}
	cli.NtasksPerStage = ntasks

	// Parse operators
	// Each operator has: <op_exe> <op_args>
	// op_args is a comma-separated list of key=value pairs
	idx := 2
	for i := 0; i < nstages; i++ {
		if idx >= len(args) {
			return nil, fmt.Errorf("missing operator %d", i+1)
		}

		opConfig := OperatorConfig{
			Executable: args[idx],
			Args:       make(map[string]string),
		}
		idx++

		// Parse optional arguments (next arg if it doesn't look like a control arg)
		// Control args are: src file, dest file, 1/0 flags, and numbers
		// We need to consume operator args until we hit something that looks like a filepath or number
		if idx < len(args) {
			arg := args[idx]
			// Check if this looks like one of the fixed args that come after operators
			// The fixed args are: src, dest, exactly_once(0/1), autoscale(0/1), rate(number), lw(number), hw(number)
			// If it's a number (0-9 start) or looks like a filename with extension, skip it
			isFixedArg := false
			if len(arg) > 0 {
				// Check if starts with digit (could be rate, watermark, or flag)
				if arg[0] >= '0' && arg[0] <= '9' {
					isFixedArg = true
				}
				// Check if has file extension (src/dest files)
				if strings.Contains(arg, ".") {
					isFixedArg = true
				}
			}

			if !isFixedArg {
				argStr := arg

				// Check if it's in key=value format
				if strings.Contains(argStr, "=") {
					// Parse key=value pairs separated by commas
					argPairs := strings.Split(argStr, ",")
					for _, pair := range argPairs {
						if pair == "" {
							continue
						}
						parts := strings.SplitN(pair, "=", 2)
						if len(parts) == 2 {
							opConfig.Args[parts[0]] = parts[1]
						}
					}
				} else {
					// Handle positional arguments based on operator type
					switch opConfig.Executable {
					case "filter":
						opConfig.Args["pattern"] = argStr
					case "aggregate_by_key":
						opConfig.Args["column"] = argStr
					default:
						// For unknown operators, treat as a generic "arg" parameter
						opConfig.Args["arg"] = argStr
					}
				}
				idx++
			}
		}

		cli.Operators = append(cli.Operators, opConfig)
	}

	// Parse remaining required arguments
	if idx+6 > len(args) {
		return nil, fmt.Errorf("missing required arguments (need: src, dest, exactly_once, autoscale, input_rate, lw, hw)")
	}

	cli.HyDFSSrcDirectory = args[idx]
	idx++

	cli.HyDFSDestFilename = args[idx]
	idx++

	// Parse exactly_once (true/false or 1/0)
	exactlyOnceStr := strings.ToLower(args[idx])
	cli.ExactlyOnce = exactlyOnceStr == "true" || exactlyOnceStr == "1"
	idx++

	// Parse autoscale_enabled (true/false or 1/0)
	autoscaleStr := strings.ToLower(args[idx])
	cli.AutoscaleEnabled = autoscaleStr == "true" || autoscaleStr == "1"
	idx++

	// Parse INPUT_RATE
	inputRate, err := strconv.ParseFloat(args[idx], 64)
	if err != nil {
		return nil, fmt.Errorf("invalid INPUT_RATE: %v", err)
	}
	cli.InputRate = inputRate
	idx++

	// Parse LW (low watermark)
	lw, err := strconv.ParseFloat(args[idx], 64)
	if err != nil {
		return nil, fmt.Errorf("invalid LW: %v", err)
	}
	cli.LowWatermark = lw
	idx++

	// Parse HW (high watermark)
	hw, err := strconv.ParseFloat(args[idx], 64)
	if err != nil {
		return nil, fmt.Errorf("invalid HW: %v", err)
	}
	cli.HighWatermark = hw

	return cli, nil
}

// isControlArg checks if an argument is a control argument (not an operator arg)
func isControlArg(arg string) bool {
	// Check if it looks like a file path or boolean
	return !strings.Contains(arg, "=")
}

// GenerateJob creates a Job from the parsed CLI
func (cli *RainStormCLI) GenerateJob(jobID string) (*Job, error) {
	job := &Job{
		ID:    jobID,
		Name:  "RainStorm CLI Job",
		Tasks: []Task{},
	}

	// Create source task (csv_source is always the source, operators are the stages)
	sourceConfig := map[string]string{
		"input_file":  cli.HyDFSSrcDirectory,
		"input_rate":  fmt.Sprintf("%.2f", cli.InputRate),
		"skip_header": "false",
	}

	sourceTask := Task{
		ID:           "task-source",
		OperatorID:   "op-source",
		Type:         OpSource,
		Executable:   "csv_source",
		InputStreams: []string{},
		Config:       sourceConfig,
	}
	job.Tasks = append(job.Tasks, sourceTask)

	// Create stage tasks for each operator
	for stageIdx := 0; stageIdx < cli.Nstages; stageIdx++ {
		opConfig := cli.Operators[stageIdx]
		opID := fmt.Sprintf("op-stage%d", stageIdx+1)

		// Determine input stream (previous stage)
		var inputStream string
		if stageIdx == 0 {
			inputStream = "op-source"
		} else {
			inputStream = fmt.Sprintf("op-stage%d", stageIdx)
		}

		// Create multiple tasks for this stage
		for taskIdx := 0; taskIdx < cli.NtasksPerStage; taskIdx++ {
			taskConfig := make(map[string]string)

			// Copy operator args
			for k, v := range opConfig.Args {
				taskConfig[k] = v
			}

			task := Task{
				ID:           fmt.Sprintf("task-stage%d-%d", stageIdx+1, taskIdx+1),
				OperatorID:   opID,
				Type:         OpTransform,
				Executable:   opConfig.Executable,
				InputStreams: []string{inputStream},
				Config:       taskConfig,
			}
			job.Tasks = append(job.Tasks, task)
		}
	}

	// Create sink tasks (simple_sink for direct output)
	sinkInputStream := fmt.Sprintf("op-stage%d", cli.Nstages)

	// Create multiple sink tasks to parallelize writes
	for taskIdx := 0; taskIdx < cli.NtasksPerStage; taskIdx++ {
		sinkTask := Task{
			ID:           fmt.Sprintf("task-sink-%d", taskIdx+1),
			OperatorID:   "op-sink",
			Type:         OpSink,
			Executable:   "simple_sink",
			InputStreams: []string{sinkInputStream},
			Config: map[string]string{
				"output_file": cli.HyDFSDestFilename,
				"task_id":     fmt.Sprintf("task-sink-%d", taskIdx+1),
			},
		}
		job.Tasks = append(job.Tasks, sinkTask)
	}

	return job, nil
}
