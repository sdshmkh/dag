package dag

type Message interface {
	Error() error
	SetError(string)
	Clone() Message
}
