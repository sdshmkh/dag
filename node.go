package dag

import (
	"context"
)

// Receiver defines a target that can accept data of type T.
// This interface allows a parent node to hold a slice of children
// without needing to know the children's exact output types.
type Receiver[T Message] interface {
	Input(T) error
}

// Node represents the contract for a single processing unit in the graph.
type Node[I Message, O Message] interface {
	Receiver[I]
	Listen(ctx context.Context)
	Publish(ctx context.Context, output O)
	AddChild(child Receiver[O])
	WorkerCount() int
	Shutdown() error
}

// node is the concrete implementation of the Node interface.
// Notice it has NO sync.WaitGroup or goroutine logic.
type node[I Message, O Message] struct {
	inChan      chan I
	task        Task[I, O]
	children    []Receiver[O]
	workerCount int
}

// NewNode initializes a new node with a specific task and buffer size.
func NewNode[I Message, O Message](task Task[I, O], bufferSize int, workerCount int) Node[I, O] {
	return &node[I, O]{
		inChan:      make(chan I, bufferSize),
		task:        task,
		children:    make([]Receiver[O], 0),
		workerCount: workerCount,
	}
}

// InputChan exposes the node's channel as send-only for upstream publishers.
func (n *node[I, O]) Input(message I) error {
	n.inChan <- message
	return nil
}

// AddChild links a downstream receiver to this node.
func (n *node[I, O]) AddChild(child Receiver[O]) {
	n.children = append(n.children, child)
}

// Listen is a blocking loop that processes incoming messages.
// The DAG orchestrator is responsible for running this inside a goroutine.
func (n *node[I, O]) Listen(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			// The DAG signaled a shutdown. Stop pulling new work.
			return

		case input, ok := <-n.inChan:
			if !ok {
				// The upstream node closed the channel. No more work will ever arrive.
				return
			}

			// Execute the business logic
			outputs := n.task(input)
			// Pass the context down so Publish can also be interrupted
			for _, output := range outputs {
				n.Publish(ctx, output)
			}
			// (Optional: handle or log the error here if err != nil)
		}
	}
}

// Publish broadcasts the output to all connected children safely.
func (n *node[I, O]) Publish(ctx context.Context, output O) {
	for _, child := range n.children {
		select {
		case <-ctx.Done():
			// The DAG signaled a shutdown while we were waiting to send.
			// Abandon the send to prevent a deadlock.
			n.Shutdown()
			return
		default:
			child.Input(output)
		}
	}
}

// WorkerCount returns the number of workers to spin up for each Node
func (n *node[I, O]) WorkerCount() int {
	if n.workerCount == 0 {
		return 1
	}
	return n.workerCount
}

// Shutdown closes all the channels open
func (n *node[I, O]) Shutdown() error {
	close(n.inChan)
	return nil
}
