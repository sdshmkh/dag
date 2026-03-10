package dag

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

type testMessage struct {
	level int
	msgId int
	err   error
}

func (tm *testMessage) Error() error {
	return tm.err
}

func (tm *testMessage) SetError(errString string) {
	tm.err = fmt.Errorf(errString)
}

func (tm *testMessage) Clone() Message {
	return &testMessage{
		level: tm.level,
		msgId: tm.msgId,
		err:   nil,
	}
}

func TestMessage(t *testing.T) {
	req := require.New(t)

	msg := &testMessage{}

	req.Nil(msg.err)

	clonedMsg := msg.Clone()
	req.Equal(msg, clonedMsg)

	msg.SetError("dummy error")
	req.NotNil(msg.Error())
	req.Nil(clonedMsg.Error())

}
