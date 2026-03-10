package dag

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"log"
	"testing"
	"time"
)

func TestDag(t *testing.T) {
	req := require.New(t)

	var container []testMessage
	collectorTestTask := func(in Message) []Message {
		inTestMessage, ok := in.(*testMessage)
		if !ok {
			inTestMessage.err = fmt.Errorf("invalid input")
			return []Message{inTestMessage}
		}
		container = append(container, *inTestMessage)
		return nil
	}

	var sequencerId int
	var sequencerMap map[int]Message
	sequencerTestTask := func(in Message) []Message {
		tMsg := in.(*testMessage)
		outputs := make([]Message, 0)
		if tMsg.msgId == sequencerId {
			outputs = append(outputs, tMsg)
			for {
				sequencerId += 1
				if nextTMsg, ok := sequencerMap[sequencerId]; !ok {
					break
				} else {
					outputs = append(outputs, nextTMsg)
				}
			}
		} else if tMsg.msgId > sequencerId {
			sequencerMap[tMsg.msgId] = tMsg
			return nil
		}
		return outputs
	}

	t.Run("Hello World Dag", func(t *testing.T) {
		container = make([]testMessage, 0)

		rootNode := NewNode(typeTestTask, 0, 1)
		req.NotNil(rootNode)
		childNode := NewNode(typeTestTask, 0, 1)
		req.NotNil(childNode)

		finalNode := NewNode(collectorTestTask, 0, 1)
		req.NotNil(finalNode)

		childNode.AddChild(finalNode)
		rootNode.AddChild(childNode)

		graph := NewOrchestrator()
		req.NotNil(graph)

		graph.Register(rootNode)
		graph.Register(childNode)
		graph.Register(finalNode)

		ctx, cancel := context.WithCancel(context.Background())
		graph.Start(ctx)
		for i := 0; i < 5; i += 1 {
			in := testMessage{
				level: 0,
				msgId: i,
			}
			out := typeTestTask(&in)
			rootNode.Publish(ctx, out[0])
		}
		time.Sleep(500 * time.Millisecond)
		cancel()

		req.Len(container, 5)
		for idx, msg := range container {
			req.True(msg.msgId == idx)
			req.True(msg.level == 2)
		}
	})

	t.Run("Sequencer Dag", func(t *testing.T) {
		container = make([]testMessage, 0)

		sequencerId = 0
		sequencerMap = make(map[int]Message)

		rootNode := NewNode(typeTestTask, 0, 1)
		req.NotNil(rootNode)
		childNode := NewNode(typeTestTaskWithRandomSleep, 2, 3)
		req.NotNil(childNode)

		sequencerNode := NewNode(sequencerTestTask, 0, 1)
		req.NotNil(sequencerNode)

		finalNode := NewNode(collectorTestTask, 0, 1)
		req.NotNil(finalNode)

		sequencerNode.AddChild(finalNode)
		childNode.AddChild(sequencerNode)
		rootNode.AddChild(childNode)

		graph := NewOrchestrator()
		req.NotNil(graph)

		graph.Register(rootNode)
		graph.Register(childNode)
		graph.Register(sequencerNode)
		graph.Register(finalNode)

		ctx, cancel := context.WithCancel(context.Background())
		graph.Start(ctx)
		for i := 0; i < 10; i += 1 {
			in := testMessage{
				level: 0,
				msgId: i,
			}
			out := typeTestTask(&in)
			rootNode.Publish(ctx, out[0])
		}
		time.Sleep(5 * time.Second)
		cancel()
		req.Len(container, 10)
		for idx, msg := range container {
			req.True(msg.msgId == idx)
			req.True(msg.level == 2)
		}
	})

	t.Run("Deadline Sequencer Dag", func(t *testing.T) {
		container = make([]testMessage, 0)

		sequencerId = 0
		sequencerMap = make(map[int]Message)

		deadlineTask := TaskWithDeadline((2 * time.Second), typeTestTaskDeadline(6))

		rootNode := NewNode(typeTestTask, 0, 1)
		req.NotNil(rootNode)

		deadlineDagNode := NewNode(deadlineTask, 1, 3)
		req.NotNil(deadlineDagNode)

		randomSleepNode := NewNode(typeTestTaskWithRandomSleep, 1, 3)
		req.NotNil(randomSleepNode)

		sequencerNode := NewNode(sequencerTestTask, 0, 1)
		req.NotNil(sequencerNode)

		finalNode := NewNode(collectorTestTask, 0, 1)
		req.NotNil(finalNode)

		sequencerNode.AddChild(finalNode)
		randomSleepNode.AddChild(sequencerNode)
		deadlineDagNode.AddChild(randomSleepNode)
		rootNode.AddChild(deadlineDagNode)

		graph := NewOrchestrator()
		req.NotNil(graph)

		graph.Register(rootNode)
		graph.Register(deadlineDagNode)
		graph.Register(randomSleepNode)
		graph.Register(sequencerNode)
		graph.Register(finalNode)

		ctx, _ := context.WithCancel(context.Background())
		graph.Start(ctx)
		for i := 0; i < 10; i += 1 {
			in := testMessage{
				level: 0,
				msgId: i,
			}
			out := typeTestTask(&in)
			rootNode.Publish(ctx, out[0])
		}
		time.Sleep(20 * time.Second)
		graph.Stop()
		req.Len(container, 10)
		for idx, msg := range container {
			log.Printf("Message: %+v", msg)
			req.True(idx == msg.msgId)
			if msg.msgId == 6 {
				req.True(msg.level == 2)
				req.NotNil(msg.Error())
			} else {
				req.True(msg.level == 3)
				req.Nil(msg.Error())
			}
		}
	})
}
