package messaging

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"poneglyph-api/internal/models"
)

func TestRoutingForEvent(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	rabbit := &RabbitMQ{
		RoutingKey:           "processing.job_requested",
		RetryDelayRoutingKey: RetryDelayRoutingKey,
		RetryReadyRoutingKey: RetryReadyRoutingKey,
	}

	publisher := &OutboxPublisher{
		rabbit: rabbit,
	}

	tests := []struct {
		name           string
		event          models.OutboxEvent
		expectedKey    string
		expectedExpiry string
		wantError      bool
	}{
		{
			name: "initial processing event",
			event: models.OutboxEvent{
				ID:        bson.NewObjectID(),
				EventType: "processing.job_requested",
			},
			expectedKey: "processing.job_requested",
		},
		{
			name: "manual retry event",
			event: models.OutboxEvent{
				ID:        bson.NewObjectID(),
				EventType: "processing.job_manual_retry_requested",
			},
			expectedKey: "processing.job_manual_retry_requested",
		},
		{
			name: "future automatic retry",
			event: models.OutboxEvent{
				ID:          bson.NewObjectID(),
				EventType:   "processing.job_retry_requested",
				ScheduledAt: timePointer(now.Add(1500 * time.Millisecond)),
			},
			expectedKey:    RetryDelayRoutingKey,
			expectedExpiry: "1500",
		},
		{
			name: "already due automatic retry",
			event: models.OutboxEvent{
				ID:          bson.NewObjectID(),
				EventType:   "processing.job_retry_requested",
				ScheduledAt: timePointer(now),
			},
			expectedKey: RetryReadyRoutingKey,
		},
		{
			name: "overdue automatic retry",
			event: models.OutboxEvent{
				ID:          bson.NewObjectID(),
				EventType:   "processing.job_retry_requested",
				ScheduledAt: timePointer(now.Add(-time.Second)),
			},
			expectedKey: RetryReadyRoutingKey,
		},
		{
			name: "automatic retry missing schedule",
			event: models.OutboxEvent{
				ID:        bson.NewObjectID(),
				EventType: "processing.job_retry_requested",
			},
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, expiration, err := publisher.routingForEvent(&tt.event, now)

			if tt.wantError {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if key != tt.expectedKey {
				t.Errorf(
					"routing key = %q, want %q",
					key,
					tt.expectedKey,
				)
			}

			if expiration != tt.expectedExpiry {
				t.Errorf(
					"expiration = %q, want %q",
					expiration,
					tt.expectedExpiry,
				)
			}
		})
	}
}

func timePointer(value time.Time) *time.Time {
	return &value
}
