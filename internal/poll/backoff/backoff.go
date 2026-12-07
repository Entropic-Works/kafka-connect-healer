package backoff

import (
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
)

// Target identifies either a connector restart or a restart of one of its tasks.
type Target struct {
	connector string
	taskID    int
	isTask    bool
}

func ConnectorTarget(name string) Target {
	return Target{connector: name}
}

func TaskTarget(name string, taskID int) Target {
	return Target{connector: name, taskID: taskID, isTask: true}
}

type Status struct {
	LastAttemptTime time.Time
	Attempts        int
}

// History stores restart attempts for one Connect cluster.
type History struct {
	Config   config.BackoffConfiguration
	attempts map[Target]Status
}

func (history *History) RecordAttempt(target Target, attemptTime time.Time) Status {
	if history.attempts == nil {
		history.attempts = make(map[Target]Status)
	}
	status := history.attempts[target]
	status.LastAttemptTime = attemptTime
	status.Attempts++
	history.attempts[target] = status
	return status
}

// RetainAttempts forgets all attempts outside the supplied set of targets.
func (history *History) RetainAttempts(targets map[Target]struct{}) {
	for target := range history.attempts {
		if _, retain := targets[target]; !retain {
			delete(history.attempts, target)
		}
	}
}

func (history *History) IsInBackoffWindow(target Target) bool {
	return time.Now().Before(history.NextAttemptTime(target))
}

func (history *History) NextAttemptTime(target Target) time.Time {
	backoffStatus := history.attempts[target]
	if backoffStatus.LastAttemptTime.IsZero() {
		return time.Time{}
	}
	return determineNextActionTime(
		backoffStatus.LastAttemptTime,
		history.Config.BaseDelay.Duration(),
		history.Config.MaxDelay.Duration(),
		backoffStatus.Attempts,
		history.Config.Exponential,
	)
}

func determineNextActionTime(
	lastAttemptTime time.Time,
	baseDelay time.Duration,
	maxDelay time.Duration,
	attempts int,
	exponential bool,
) time.Time {
	delay := baseDelay

	if maxDelay > 0 && delay > maxDelay {
		delay = maxDelay
	}

	if exponential {
		for attempt := 1; attempt < attempts && delay < maxDelay; attempt++ {
			if delay > maxDelay/2 {
				delay = maxDelay
				break
			}
			delay *= 2
		}
	}

	return lastAttemptTime.Add(delay)
}
