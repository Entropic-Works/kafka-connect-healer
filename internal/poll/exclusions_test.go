package poll

import (
	"bytes"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/actions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/exclusions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

func TestRestartExclusionsMatchAnyRuleAndWarnWhenUnmatched(t *testing.T) {
	configuration := connectcluster.ExclusionsConfiguration{
		Names: []string{"by-name", "missing", "missing"}, Classes: []string{"ExcludedClass", "HealthyClass"},
	}
	statuses := map[string]status.ConnectorStatus{
		"by-name": {Name: "by-name", Connector: status.WorkerStatus{State: "FAILED"}, ConnectorClass: "OtherClass"},
		"by-class": {
			Name: "by-class", Connector: status.WorkerStatus{State: "RUNNING"}, ConnectorClass: "ExcludedClass",
			Tasks: []status.TaskStatus{{ID: 3, State: "FAILED"}},
		},
		"healthy": {Name: "healthy", Connector: status.WorkerStatus{State: "RUNNING"}, ConnectorClass: "HealthyClass"},
		"unknown": {Name: "unknown", Connector: status.WorkerStatus{State: "FAILED"}},
		"allowed": {Name: "allowed", Connector: status.WorkerStatus{State: "FAILED"}, ConnectorClass: "excludedclass"},
	}
	want := []actions.RemediationAction{{ConnectorName: "allowed", Kind: actions.RestartConnector}}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var filter exclusions.Filter
	var poller ConnectClusterPoller
	for range 2 {
		excluded := filter.FindExcluded(configuration, statuses, logger)
		if got := poller.planRestarts(statuses, excluded, true, true, logger); !slices.Equal(got, want) {
			t.Fatalf("eligible actions = %+v, want %+v", got, want)
		}
	}
	if strings.Count(logs.String(), "level=WARN") != 1 || !strings.Contains(logs.String(), "exclusion_field=name exclusion_value=missing") {
		t.Fatalf("expected one warning for the unmatched name: %s", &logs)
	}
	for _, field := range []string{"connector=by-name matched_by=name", "connector=by-class task_id=3 matched_by=class exclusion_value=ExcludedClass", "connector class is unavailable"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing %q in logs: %s", field, &logs)
		}
	}

	statuses["missing"] = status.ConnectorStatus{ConnectorClass: "OtherClass"}
	filter.FindExcluded(configuration, statuses, logger)
	delete(statuses, "missing")
	delete(statuses, "healthy")
	logs.Reset()
	filter.FindExcluded(configuration, statuses, logger)
	if strings.Count(logs.String(), "level=WARN") != 2 || !strings.Contains(logs.String(), "exclusion_field=class exclusion_value=HealthyClass") {
		t.Fatalf("expected warnings when the name and class lose their matches: %s", &logs)
	}
}
