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
	// op_args can be in key=value format OR a single positional argument
	// The tricky part: we need to know when we've consumed all operator specs
	// and reached the fixed trailing args (src, dest, flags, numbers)
	//
	// Strategy: After we parse the operator executable, check the NEXT arg.
	// - If it contains "=", it's definitely an operator arg in key=value format
	// - If it looks like one of the NEXT operator names (for multi-stage), skip it
	// - If we've processed all Nstages operators, it's a fixed arg
	// - Otherwise, treat it as a positional operator arg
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

		// Check if next arg is an operator argument (not the next operator or fixed arg)
		if idx < len(args) {
			nextArg := args[idx]

			// Definitely an operator arg if it contains "="
			if strings.Contains(nextArg, "=") {
				// Parse key=value pairs
				argPairs := strings.Split(nextArg, ",")
				for _, pair := range argPairs {
					if pair == "" {
						continue
					}
					parts := strings.SplitN(pair, "=", 2)
					if len(parts) == 2 {
						opConfig.Args[parts[0]] = parts[1]
					}
				}
				idx++
			} else if i < nstages-1 {
				// Not the last operator - consume as positional arg
				// (next operator name will come after this)
				switch opConfig.Executable {
				case "filter":
					opConfig.Args["pattern"] = nextArg
				case "aggregate_by_key":
					opConfig.Args["column"] = nextArg
				case "transform_fields":
					opConfig.Args["fields"] = nextArg
				default:
					opConfig.Args["arg"] = nextArg
				}
				idx++
			} else {
				// Last operator - check if this could be an arg or if it's the src file
				// If it has a "." it's likely a filename (src file)
				// Otherwise it's likely an operator arg
				if !strings.Contains(nextArg, ".") {
					// Treat as operator arg
					switch opConfig.Executable {
					case "filter":
						opConfig.Args["pattern"] = nextArg
					case "aggregate_by_key":
						opConfig.Args["column"] = nextArg
					case "transform_fields":
						opConfig.Args["fields"] = nextArg
					default:
						opConfig.Args["arg"] = nextArg
					}
					idx++
				}
				// else: leave it for the fixed args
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
func (cli *RainStormCLI) GenerateJob(jobID string, masterAddr string) (*Job, error) {
	job := &Job{
		ID:    jobID,
		Name:  "RainStorm CLI Job",
		Tasks: []*Task{},
	}

	// Create source task (csv_source is always the source, operators are the stages)
	sourceConfig := map[string]string{
		"input_file":  cli.HyDFSSrcDirectory,
		"input_rate":  fmt.Sprintf("%.2f", cli.InputRate),
		"skip_header": "false",
		"job_id":      jobID,
		"num_stages":  fmt.Sprintf("%d", cli.Nstages),
		"master_addr": masterAddr,
	}

	sourceTask := &Task{
		ID:           fmt.Sprintf("task-%s-source", jobID),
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

			// For the last stage, add output_file and control_port so operators like
			// aggregate_by_key can write their results directly to HyDFS
			if stageIdx == cli.Nstages-1 {
				taskConfig["output_file"] = cli.HyDFSDestFilename
				taskConfig["control_port"] = "18080"
			}

			task := &Task{
				ID:           fmt.Sprintf("task-%s-stage%d-%d", jobID, stageIdx+1, taskIdx+1),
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
		sinkTask := &Task{
			ID:           fmt.Sprintf("task-%s-sink-%d", jobID, taskIdx+1),
			OperatorID:   "op-sink",
			Type:         OpSink,
			Executable:   "simple_sink",
			InputStreams: []string{sinkInputStream},
			Config: map[string]string{
				"output_file": cli.HyDFSDestFilename,
				"task_id":     fmt.Sprintf("task-%s-sink-%d", jobID, taskIdx+1),
			},
		}
		job.Tasks = append(job.Tasks, sinkTask)
	}

	return job, nil
}
