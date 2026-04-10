package savevent

import evs "github.com/kapbit/kapbit-go/event/store"

// FiveWorkflows contains 5 workflow events .
// 14 events:
// - w1 r
// - w2 o o r
// - w3 j
// - w4 o d
// - w5 o r
//
// First event is ActiveWorkerEvent. Each event is saved in its own txn, so
// it takes 2 offsets.
var FiveWorkflows = []evs.EventRecord{
	// Workflow 1: Simple Success (Created -> Result)
	// first w, offset=2
	{
		Key: "wfl-1",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowCreated.Value(),
		},
		Payload: []byte("Started"),
	},
	{
		Key: "wfl-1",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowResult.Value(),
		},
		Payload: []byte("Finished"),
	},

	// Workflow 2: Long execution (Created -> Step -> Step -> Result)
	// second w offset=6
	{
		Key: "wfl-2",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowCreated.Value(),
		},
		Payload: []byte("Started"),
	},
	{
		Key: "wfl-2",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeStepOutcome.Value(),
		},
		Payload: []byte("Step 1 done"),
	},
	{
		Key: "wfl-2",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeStepOutcome.Value(),
		},
		Payload: []byte("Step 2 done"),
	},
	{
		Key: "wfl-2",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowResult.Value(),
		},
		Payload: []byte("Finished"),
	},

	// Workflow 3: Immediate Rejection (Created -> Rejection)
	// third w offset=14
	{
		Key: "wfl-3",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowCreated.Value(),
		},
		Payload: []byte("Started"),
	},
	{
		Key: "wfl-3",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeRejection.Value(),
		},
		Payload: []byte("Invalid parameters"),
	},

	// Workflow 4: Failure/DeadLetter after step (Created -> Step -> DeadLetter)
	// forth w offset=18
	{
		Key: "wfl-4",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowCreated.Value(),
		},
		Payload: []byte("Started"),
	},
	{
		Key: "wfl-4",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeStepOutcome.Value(),
		},
		Payload: []byte("Step 1 error"),
	},
	{
		Key: "wfl-4",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeDeadLetter.Value(),
		},
		Payload: []byte("Moved to DLQ"),
	},

	// Workflow 5: Compensation path (Created -> Step -> Step/Compensation -> Result)
	// fifth w offset=24
	{
		Key: "wfl-5",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowCreated.Value(),
		},
		Payload: []byte("Started"),
	},
	{
		Key: "wfl-5",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeStepOutcome.Value(),
		},
		Payload: []byte("Compensating step"),
	},
	{
		Key: "wfl-5",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeWorkflowResult.Value(),
		},
		Payload: []byte("Recovered and Finished"),
	},
}
