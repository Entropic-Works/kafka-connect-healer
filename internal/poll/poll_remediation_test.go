package poll

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/actions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/backoff"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/exclusions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

func TestFilterByBackoff(t *testing.T) {
	const source = "source-connector"
	const sink = "sink-connector"
	sourceRestart := actions.RemediationAction{ConnectorName: source, Kind: actions.RestartConnector}
	taskRestart := actions.RemediationAction{ConnectorName: sink, Kind: actions.RestartTask, TaskID: 1}
	otherTaskRestart := actions.RemediationAction{ConnectorName: sink, Kind: actions.RestartTask, TaskID: 2}
	tests := []struct {
		name       string
		attempts   []backoff.Target
		candidates []actions.RemediationAction
		expected   []actions.RemediationAction
	}{
		{
			name:       "actions without a prior attempt are retained",
			candidates: []actions.RemediationAction{sourceRestart, taskRestart},
			expected:   []actions.RemediationAction{sourceRestart, taskRestart},
		},
		{
			name:       "connector restart in the window is omitted",
			attempts:   []backoff.Target{backoff.ConnectorTarget(source)},
			candidates: []actions.RemediationAction{sourceRestart},
		},
		{
			name:       "task restart in the window is omitted",
			attempts:   []backoff.Target{backoff.TaskTarget(sink, 1)},
			candidates: []actions.RemediationAction{taskRestart, otherTaskRestart},
			expected:   []actions.RemediationAction{otherTaskRestart},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			history := backoff.History{Config: config.BackoffConfiguration{BaseDelay: config.Duration(time.Hour)}}
			for _, target := range test.attempts {
				history.RecordAttempt(target, time.Now().Add(-30*time.Minute))
			}
			if got := filterByBackoff(&history, test.candidates, slog.Default()); !slices.Equal(got, test.expected) {
				t.Fatalf("eligible actions = %#v, want %#v", got, test.expected)
			}
		})
	}
}

func TestPlanRestartsLogsExcludedAndUnavailableTargets(t *testing.T) {
	statuses := map[string]status.ConnectorStatus{
		"by-name": {Name: "by-name", Connector: status.WorkerStatus{State: "FAILED"}, ConnectorClass: "OtherClass"},
		"by-class": {
			Name: "by-class", Connector: status.WorkerStatus{State: "RUNNING"}, ConnectorClass: "ExcludedClass",
			Tasks: []status.TaskStatus{{ID: 3, State: "FAILED"}},
		},
		"unknown": {Name: "unknown", Connector: status.WorkerStatus{State: "FAILED"}},
		"allowed": {Name: "allowed", Connector: status.WorkerStatus{State: "FAILED"}, ConnectorClass: "OtherClass"},
	}
	excluded := map[string]exclusions.Match{
		"by-name":  {Field: "name", Value: "by-name"},
		"by-class": {Field: "class", Value: "ExcludedClass"},
	}
	want := []actions.RemediationAction{{ConnectorName: "allowed", Kind: actions.RestartConnector}}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var poller ConnectClusterPoller
	if got := poller.planRestarts(statuses, excluded, true, true, logger); !slices.Equal(got, want) {
		t.Fatalf("eligible actions = %+v, want %+v", got, want)
	}
	for _, field := range []string{"connector=by-name matched_by=name", "connector=by-class task_id=3 matched_by=class exclusion_value=ExcludedClass", "connector class is unavailable"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing %q in logs: %s", field, &logs)
		}
	}
}

func TestPlanRestartsRetainsAttemptsForPresentUnrecoveredTargets(t *testing.T) {
	connector := backoff.ConnectorTarget("connector-a")
	task := backoff.TaskTarget("connector-a", 0)
	tests := []struct {
		name       string
		status     status.ConnectorStatus
		excluded   map[string]exclusions.Match
		checkClass bool
		retain     []backoff.Target
	}{
		{
			name: "failed targets retain their history",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "FAILED"},
				Tasks: []status.TaskStatus{{ID: 0, State: "FAILED"}},
			},
			retain: []backoff.Target{connector, task},
		},
		{
			name: "missing connector and task lose their history",
		},
		{
			name: "excluded connector and task lose their history",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "FAILED"}, ConnectorClass: "ExcludedClass",
				Tasks: []status.TaskStatus{{ID: 0, State: "FAILED"}},
			},
			excluded:   map[string]exclusions.Match{"connector-a": {Field: "class", Value: "ExcludedClass"}},
			checkClass: true,
		},
		{
			name: "missing task loses its history",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "FAILED"},
				Tasks: []status.TaskStatus{{ID: 1, State: "FAILED"}},
			},
			retain: []backoff.Target{connector},
		},
		{
			name: "recovered connector loses its history while its failed task keeps it",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "RUNNING"},
				Tasks: []status.TaskStatus{{ID: 0, State: "FAILED"}},
			},
			retain: []backoff.Target{task},
		},
		{
			name: "recovered task loses its history while its failed connector keeps it",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "FAILED"},
				Tasks: []status.TaskStatus{{ID: 0, State: "RUNNING"}},
			},
			retain: []backoff.Target{connector},
		},
		{
			name: "paused targets retain their history",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "PAUSED"},
				Tasks: []status.TaskStatus{{ID: 0, State: "PAUSED"}},
			},
			retain: []backoff.Target{connector, task},
		},
		{
			name: "unavailable class retains history pending an exclusion check",
			status: status.ConnectorStatus{
				Name: "connector-a", Connector: status.WorkerStatus{State: "FAILED"},
				Tasks: []status.TaskStatus{{ID: 0, State: "FAILED"}},
			},
			checkClass: true,
			retain:     []backoff.Target{connector, task},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			poller := &ConnectClusterPoller{}
			targets := []backoff.Target{connector, task}
			for _, target := range targets {
				poller.backoffHistory.RecordAttempt(target, time.Now())
			}
			statuses := make(map[string]status.ConnectorStatus)
			if test.status.Name != "" {
				statuses[test.status.Name] = test.status
			}
			poller.planRestarts(statuses, test.excluded, test.checkClass, true, slog.Default())
			for _, target := range targets {
				want := slices.Contains(test.retain, target)
				if got := !poller.backoffHistory.NextAttemptTime(target).IsZero(); got != want {
					t.Errorf("retained history for %+v = %t, want %t", target, got, want)
				}
			}
		})
	}
}

func TestPollRemediationAndBackoffLifecycle(t *testing.T) {
	const failedStatuses = `{
		"connector-a": {"status": {"name": "connector-a", "connector": {"state": "FAILED"}, "tasks": [], "type": "source"}},
		"connector-b": {"status": {"name": "connector-b", "connector": {"state": "RUNNING"}, "tasks": [{"id": 2, "state": "FAILED"}], "type": "sink"}}
	}`
	const healthyStatuses = `{
		"connector-a": {"status": {"name": "connector-a", "connector": {"state": "RUNNING"}, "tasks": [], "type": "source"}},
		"connector-b": {"status": {"name": "connector-b", "connector": {"state": "RUNNING"}, "tasks": [{"id": 2, "state": "RUNNING"}], "type": "sink"}}
	}`

	type statusResponse struct {
		code int
		body string
	}
	requests := make(chan string, 16)
	responses := make(chan statusResponse)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.RequestURI() == "/connectors?expand=status":
			requests <- "GET"
			select {
			case response := <-responses:
				w.WriteHeader(response.code)
				_, _ = w.Write([]byte(response.body))
			case <-r.Context().Done():
			}
		case r.Method == http.MethodPost:
			requests <- r.URL.RequestURI()
			if r.URL.Path == "/connectors/connector-a/restart" {
				w.WriteHeader(http.StatusInternalServerError)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	t.Cleanup(server.Close)

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}

	clusterConfiguration := connectcluster.Configuration{
		Host: serverURL.Hostname(), Port: serverURL.Port(), TLS: connectcluster.TLSConfiguration{HTTPS: serverURL.Scheme == "https"},
		DryRun: true,
	}
	pollConfig := config.ApplicationConfiguration{
		CommunicationConfig: config.CommunicationConfiguration{RequestTimeout: config.Duration(time.Second)},
		PollingBehavior: config.PollingBehavior{
			Interval:           config.Duration(10 * time.Millisecond),
			RestartFailedTasks: true,
			Backoff: config.BackoffConfiguration{
				Enabled:   true,
				BaseDelay: config.Duration(time.Hour),
				MaxDelay:  config.Duration(time.Hour),
			},
		},
	}
	manager, err := NewClusterManager(t.Context(), config.NewManager(pollConfig), map[string]connectcluster.Configuration{"test": clusterConfiguration})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	setDryRun := func(enabled bool) {
		t.Helper()
		if err := manager.PatchClusterConfig("test", connectcluster.ConfigurationPatch{DryRun: &enabled}); err != nil {
			t.Fatal(err)
		}
	}

	readRequest := func() string {
		t.Helper()
		select {
		case request := <-requests:
			return request
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a Connect API request")
			return ""
		}
	}
	if request := readRequest(); request != "GET" {
		t.Fatalf("first request = %q, want GET", request)
	}

	checkCycle := func(name string, response statusResponse, expected []string) {
		t.Helper()
		select {
		case responses <- response:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out sending status response", name)
		}

		var got []string
		for {
			request := readRequest()
			if request == "GET" {
				break // The next status request means this poll cycle has finished.
			}
			got = append(got, request)
		}
		slices.Sort(got)
		slices.Sort(expected)
		if !slices.Equal(got, expected) {
			t.Fatalf("%s: restart requests = %v, want %v", name, got, expected)
		}
	}

	restarts := []string{
		"/connectors/connector-a/restart?includeTasks=true&onlyFailed=true",
		"/connectors/connector-b/tasks/2/restart",
	}
	checkCycle("dry run on startup", statusResponse{http.StatusOK, failedStatuses}, nil)
	setDryRun(false)
	checkCycle("in-progress dry run keeps its settings", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("initial failure", statusResponse{http.StatusOK, failedStatuses}, restarts)
	setDryRun(true)
	checkCycle("in-progress active cycle is in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("dry run respects existing backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	setDryRun(false)
	checkCycle("in-progress dry run is in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("failed statuses remain in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("healthy statuses clear backoff", statusResponse{http.StatusOK, healthyStatuses}, nil)
	checkCycle("new failures are restarted", statusResponse{http.StatusOK, failedStatuses}, restarts)
	checkCycle("status retrieval error does not reset backoff", statusResponse{http.StatusInternalServerError, ""}, nil)
	checkCycle("failures after retrieval error remain in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("malformed status response does not reset backoff", statusResponse{http.StatusOK, "{"}, nil)
	checkCycle("failures after decoding error remain in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("null status response does not reset backoff", statusResponse{http.StatusOK, "null"}, nil)
	checkCycle("failures after null response remain in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("missing status does not reset backoff", statusResponse{http.StatusOK, `{"connector":{}}`}, nil)
	checkCycle("failures after missing status remain in backoff", statusResponse{http.StatusOK, failedStatuses}, nil)
	checkCycle("deleted task clears task backoff", statusResponse{http.StatusOK, `{
		"connector-a": {"status": {"name": "connector-a", "connector": {"state": "FAILED"}, "tasks": []}},
		"connector-b": {"status": {"name": "connector-b", "connector": {"state": "RUNNING"}, "tasks": []}}
	}`}, nil)
	checkCycle("reappearing task is restarted", statusResponse{http.StatusOK, failedStatuses}, []string{restarts[1]})
	checkCycle("deleted connector clears connector backoff", statusResponse{http.StatusOK, `{
		"connector-b": {"status": {"name": "connector-b", "connector": {"state": "RUNNING"}, "tasks": [{"id": 2, "state": "FAILED"}]}}
	}`}, nil)
	checkCycle("reappearing connector is restarted", statusResponse{http.StatusOK, failedStatuses}, []string{restarts[0]})
	checkCycle("empty successful response clears all backoff", statusResponse{http.StatusOK, "{}"}, nil)
	checkCycle("failures after empty snapshot are restarted", statusResponse{http.StatusOK, failedStatuses}, restarts)
}

func TestRecoveryLogsFollowObservedFailures(t *testing.T) {
	snapshot := func(connectorState, taskState string) map[string]status.ConnectorStatus {
		return map[string]status.ConnectorStatus{"shared": {
			Name: "shared", Connector: status.WorkerStatus{State: connectorState},
			Tasks: []status.TaskStatus{{ID: 7, State: taskState}},
		}}
	}
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil)).With("connect_cluster", "test", "endpoint", "https://connect:8443")
	failures := make(map[actions.RemediationAction]struct{})
	for _, step := range []struct {
		statuses map[string]status.ConnectorStatus
		failures int
		logs     int
	}{
		{snapshot("RUNNING", "RUNNING"), 0, 0},
		{snapshot("FAILED", "FAILED"), 2, 0},
		{snapshot("PAUSED", "UNASSIGNED"), 2, 0},
		{snapshot("running", "running"), 0, 2},
		{snapshot("RUNNING", "RUNNING"), 0, 0},
		{snapshot("RUNNING", "FAILED"), 1, 0},
		{snapshot("RUNNING", "RUNNING"), 0, 1},
		{snapshot("FAILED", "FAILED"), 2, 0},
		{map[string]status.ConnectorStatus{}, 0, 0},
		{snapshot("RUNNING", "RUNNING"), 0, 0},
	} {
		output.Reset()
		failures = logRecoveries(failures, step.statuses, logger)
		if len(failures) != step.failures {
			t.Fatalf("tracked failures = %v, want %d", failures, step.failures)
		}
		lines := strings.FieldsFunc(output.String(), func(character rune) bool { return character == '\n' })
		if len(lines) != step.logs {
			t.Fatalf("recovery logs = %s, want %d events", output.String(), step.logs)
		}
		for _, line := range lines {
			var event map[string]any
			if err := json.Unmarshal([]byte(line), &event); err != nil {
				t.Fatal(err)
			}
			if event["level"] != "INFO" || event["connect_cluster"] != "test" || event["endpoint"] != "https://connect:8443" || event["connector"] != "shared" {
				t.Fatalf("recovery lost target context: %v", event)
			}
			if event["msg"] == "task recovered" {
				if event["task_id"] != float64(7) || event["action"] != "restart_task" {
					t.Fatalf("task recovery = %v", event)
				}
			} else if event["msg"] != "connector recovered" || event["action"] != "restart_connector" || event["task_id"] != nil {
				t.Fatalf("connector recovery = %v", event)
			}
		}
	}
}

func TestPollLogsOneRestartOutcome(t *testing.T) {
	for _, test := range []struct {
		code           int
		level, message string
	}{
		{204, "INFO", "task restart request accepted"},
		{401, "ERROR", "remediation request failed"},
		{409, "WARN", "remediation request conflicted"},
		{500, "ERROR", "remediation request failed"},
	} {
		t.Run(http.StatusText(test.code), func(t *testing.T) {
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })
			gets := make(chan struct{}, 32)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method == http.MethodPost {
					w.WriteHeader(test.code)
					return
				}
				io.WriteString(w, `{"shared":{"status":{"name":"shared","connector":{"state":"RUNNING"},"tasks":[{"id":7,"state":"FAILED"}]}}}`)
				gets <- struct{}{}
			}))
			defer server.Close()
			address, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			configuration := config.DefaultConfiguration()
			configuration.PollingBehavior.Interval = config.Duration(5 * time.Millisecond)
			configuration.PollingBehavior.RestartFailedTasks = true
			configuration.PollingBehavior.Backoff.BaseDelay = config.Duration(time.Hour)
			configuration.PollingBehavior.Backoff.MaxDelay = config.Duration(time.Hour)
			ctx, cancel := context.WithCancel(t.Context())
			finished := make(chan struct{})
			go func() {
				NewConnectClusterPoller("test", connectcluster.Configuration{Host: address.Hostname(), Port: address.Port()}).Poll(ctx, config.NewManager(configuration))
				close(finished)
			}()
			t.Cleanup(func() { cancel(); <-finished })
			for range 2 {
				select {
				case <-gets:
				case <-time.After(5 * time.Second):
					t.Fatal("poll cycle did not complete")
				}
			}
			cancel()
			<-finished
			starts, outcomes := 0, 0
			for line := range strings.SplitSeq(strings.TrimSpace(output.String()), "\n") {
				var event map[string]any
				if err := json.Unmarshal([]byte(line), &event); err != nil {
					t.Fatal(err)
				}
				if event["msg"] == "requesting task restart" {
					starts++
					continue
				}
				if event["msg"] == "restart attempt recorded" {
					t.Fatal("duplicate bookkeeping log")
				}
				if event["msg"] != test.message {
					continue
				}
				outcomes++
				if event["level"] != test.level || event["connect_cluster"] != "test" || event["endpoint"] != server.URL || event["connector"] != "shared" || event["action"] != "restart_task" || event["task_id"] != float64(7) || event["status_code"] != float64(test.code) || event["attempt_count"] != float64(1) || event["attempted_at"] == nil || event["request_attempted"] != true || event["duration"].(float64) <= 0 {
					t.Fatalf("outcome = %v", event)
				}
			}
			if starts != 1 || outcomes != 1 {
				t.Fatalf("starts = %d, outcomes = %d; logs: %s", starts, outcomes, output.String())
			}
		})
	}
}
