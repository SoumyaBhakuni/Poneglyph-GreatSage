package jobs

const (
	StatusQueued       = "queued"
	StatusProcessing   = "processing"
	StatusSucceeded    = "succeeded"
	StatusFailed       = "failed"
	StatusDeadLettered = "dead_lettered"
	StatusCancelled    = "cancelled"

	AttemptPending    = "pending"
	AttemptProcessing = "processing"
	AttemptSucceeded  = "succeeded"
	AttemptFailed     = "failed"

	MaximumRetries  = 3
	MaximumAttempts = 1 + MaximumRetries
)
