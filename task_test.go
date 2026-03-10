package dag

import (
	"fmt"
	"log"
	"math/rand"
	"time"
)

func typeTestTask(input Message) []Message {
	tm, ok := input.(*testMessage)
	if !ok {
		tm.err = fmt.Errorf("invalid input")
		return []Message{tm}
	}
	tm.level += 1
	return []Message{tm}
}

func typeTestTaskWithRandomSleep(input Message) []Message {
	tm, ok := input.(*testMessage)
	if !ok {
		tm.err = fmt.Errorf("invalid input")
		return []Message{tm}
	}
	tm.level += 1
	randomSleep := 1 + int(2*rand.Float32())
	log.Printf("Sleeping node %d: %v", tm.msgId, randomSleep)
	time.Sleep(time.Duration(randomSleep) * time.Second)
	return []Message{tm}
}

func typeTestTaskDeadline(msgId int) func(message Message) []Message {
	return func(input Message) []Message {
		tm, ok := input.(*testMessage)
		if !ok {
			tm.SetError("invalid input")
			return []Message{tm}
		}
		if tm.msgId == msgId {
			log.Printf("Sleeping msg id : %d", tm.msgId)
			time.Sleep(2200 * time.Millisecond)
		}
		tm.level += 1
		return []Message{tm}
	}
}
