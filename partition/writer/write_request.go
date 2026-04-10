package writer

// OpKind defines the type of operation
type OpKind int

const (
	OpKindUndefined OpKind = iota
	OpKindEvent
	OpKindCheckpoint
)

// WriteRequest represents a single event to be batched.
type WriteRequest struct {
	Kind OpKind
	Data any // evs.EventRecord or int64
	// ResultCh is where the producer will send the individual result for this event.
	ResultCh chan WriteResult
}

// WriteResult carries the final status of a specific event in a batch.
type WriteResult struct {
	Offset int64
	Error  error
}
