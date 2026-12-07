package backoff

import (
	"testing"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
)

func TestDetermineNextActionTime(t *testing.T) {
	lastAttemptTime := time.Date(2026, time.September, 15, 12, 0, 0, 0, time.UTC)
	baseDelay := time.Second
	maxDelay := 5 * time.Second

	tests := []struct {
		name        string
		attempts    int
		exponential bool
		expected    time.Time
	}{
		{
			name:     "linear backoff uses the base delay",
			attempts: 3,
			expected: lastAttemptTime.Add(baseDelay),
		},
		{
			name:        "first recorded attempt uses the base delay",
			attempts:    1,
			exponential: true,
			expected:    lastAttemptTime.Add(baseDelay),
		},
		{
			name:        "second recorded attempt doubles the base delay",
			attempts:    2,
			exponential: true,
			expected:    lastAttemptTime.Add(2 * baseDelay),
		},
		{
			name:        "third recorded attempt quadruples the base delay",
			attempts:    3,
			exponential: true,
			expected:    lastAttemptTime.Add(4 * baseDelay),
		},
		{
			name:        "exponential backoff does not exceed the maximum delay",
			attempts:    4,
			exponential: true,
			expected:    lastAttemptTime.Add(maxDelay),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := determineNextActionTime(lastAttemptTime, baseDelay, maxDelay, test.attempts, test.exponential); !got.Equal(test.expected) {
				t.Fatalf("determineNextActionTime() = %v, want %v", got, test.expected)
			}
		})
	}
}

func TestRecordAttemptKeepsConnectorAndTaskHistoryIndependent(t *testing.T) {
	firstAttempt := time.Date(2026, time.September, 20, 12, 0, 0, 0, time.UTC)
	secondAttempt := firstAttempt.Add(time.Minute)
	var history History
	connector := ConnectorTarget("ConnectorName-sink-connector_TaskID-0")
	task := TaskTarget("sink-connector", 0)
	history.RecordAttempt(connector, firstAttempt)
	history.RecordAttempt(task, firstAttempt)

	if got, want := history.RecordAttempt(connector, secondAttempt), (Status{
		LastAttemptTime: secondAttempt,
		Attempts:        2,
	}); got != want {
		t.Fatalf("connector backoff status = %#v, want %#v", got, want)
	}

	if got, want := history.attempts[task], (Status{
		LastAttemptTime: firstAttempt,
		Attempts:        1,
	}); got != want {
		t.Fatalf("task backoff status = %#v, want %#v", got, want)
	}
}

func TestRetainAttempts(t *testing.T) {
	var history History
	connector := ConnectorTarget("source")
	task := TaskTarget("source", 0)
	history.RecordAttempt(connector, time.Now())
	attempt := history.RecordAttempt(task, time.Now())
	history.RetainAttempts(map[Target]struct{}{task: {}})
	if len(history.attempts) != 1 || history.attempts[task] != attempt {
		t.Fatalf("attempts = %#v, want only %#v for task", history.attempts, attempt)
	}
	history.RetainAttempts(nil)
	if len(history.attempts) != 0 {
		t.Fatalf("attempts = %#v, want none", history.attempts)
	}
}

func TestIsInBackoffWindow(t *testing.T) {
	backoffConfig := config.BackoffConfiguration{
		BaseDelay: config.Duration(time.Hour),
		MaxDelay:  config.Duration(time.Hour),
	}

	tests := []struct {
		name     string
		isTask   bool
		status   Status
		expected bool
	}{
		{
			name:     "no prior restart permits an action",
			expected: false,
		},
		{
			name:     "recent connector restart remains in the backoff window",
			status:   Status{LastAttemptTime: time.Now().Add(-30 * time.Minute)},
			expected: true,
		},
		{
			name:     "expired connector backoff window permits an action",
			status:   Status{LastAttemptTime: time.Now().Add(-2 * time.Hour)},
			expected: false,
		},
		{
			name:     "recent task restart remains in the backoff window",
			isTask:   true,
			status:   Status{LastAttemptTime: time.Now().Add(-30 * time.Minute)},
			expected: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			target := ConnectorTarget("connector")
			if test.isTask {
				target = TaskTarget("connector", 1)
			}

			history := History{
				Config:   backoffConfig,
				attempts: map[Target]Status{target: test.status},
			}
			if got := history.IsInBackoffWindow(target); got != test.expected {
				t.Fatalf("IsInBackoffWindow() = %t, want %t", got, test.expected)
			}
		})
	}
}
