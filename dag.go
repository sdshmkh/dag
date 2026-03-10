package dag

import (
	"context"
	"log"
)

// ---------------------------------------------------------
// Interfaces
// ---------------------------------------------------------

// Runnable defines the minimum contract the DAG needs to execute a node.
// Our generic Node[I, O] interface implicitly satisfies this.
type Runnable interface {
	Listen(ctx context.Context)
	WorkerCount() int
}

// Orchestrator defines the contract for managing the pipeline's lifecycle.
type Orchestrator interface {
	Register(node Runnable)
	Start(ctx context.Context)
	Stop()
}

// ---------------------------------------------------------
// Concrete Implementation
// ---------------------------------------------------------

// dag is the concrete implementation of the Orchestrator.
type dag struct {
	nodes  []Runnable
	cancel context.CancelFunc
}

// NewOrchestrator creates a new, ready-to-use DAG orchestrator.
func NewOrchestrator() Orchestrator {
	return &dag{
		nodes: make([]Runnable, 0),
	}
}

// Register adds a node to the DAG's lifecycle management.
// You call this after wiring your parent/child node relationships together.
func (d *dag) Register(node Runnable) {
	d.nodes = append(d.nodes, node)
}

// Start initializes the pipeline, spinning up a goroutine for each registered node.
func (d *dag) Start(ctx context.Context) {
	// 1. Create a derived context so the DAG can cancel it locally
	ctx, cancel := context.WithCancel(ctx)
	d.cancel = cancel

	// 2. Start every node in its own managed goroutine
	for _, n := range d.nodes {
		for i := 0; i < n.WorkerCount(); i++ {
			// Pass the node instance into the closure to avoid loop variable capture bugs
			go func(runner Runnable) {
				log.Printf("Starting node...")
				// 3. Run the blocking Listen loop
				runner.Listen(ctx)
			}(n)
		}

	}
}

// Stop triggers a graceful shutdown of all nodes and waits for them to finish.
func (d *dag) Stop() {
	if d.cancel != nil {
		// 1. The Signal: Fire the ctx.Done() channel to all nodes simultaneously
		d.cancel()
	}
}
