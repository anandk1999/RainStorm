package main

import (
	"log"
	"mp4-g02/rainstorm"
	"sync"
	"time"
)

var sourceStarted bool
var sourceMu sync.Mutex

func startSourceOperator() {
	sourceMu.Lock()
	if sourceStarted {
		sourceMu.Unlock()
		return
	}
	sourceStarted = true
	sourceMu.Unlock()

	log.Printf("Starting source operator execution...")

	// Get operator from registry
	opFunc, exists := rainstorm.GetOperator(*opExe)
	if !exists {
		log.Fatalf("Operator %s not found", *opExe)
	}

	// Create input tuple (dummy for source)
	input := &rainstorm.Tuple{
		ID:        "source-trigger",
		Timestamp: time.Now(),
	}

	// Run operator
	// Source operator will emit tuples using the emit function
	opFunc(input, emitTuple, config)

	log.Printf("Source operator finished execution")
}
