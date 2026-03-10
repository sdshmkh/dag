package dag

import (
	"context"
	"time"
)

// Task defines the unit of work for a node.
type Task[I Message, O Message] func(input I) []O

// TaskWithDeadline defines the unit of work for a node with a provided context.Context.
// It runs the given task in its own goroutine.
func TaskWithDeadline(duration time.Duration, task Task[Message, Message]) Task[Message, Message] {
	return func(input Message) []Message {
		ctx, _ := context.WithTimeout(context.Background(), duration)

		retChan := make(chan []Message, 1)

		go func() {
			retChan <- task(input.Clone())
		}()

		select {
		case <-ctx.Done():
			input.SetError("context timed out")
			return []Message{input}
		case output := <-retChan:
			return output
		}
	}
}
