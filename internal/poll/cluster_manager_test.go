package poll

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
)

func newLifecycleTestManager(t *testing.T) *ClusterManager {
	t.Helper()
	configuration := config.DefaultConfiguration()
	configuration.PollingBehavior.Interval = config.Duration(time.Hour)
	manager, err := NewClusterManager(t.Context(), config.NewManager(configuration), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	return manager
}

func waitForWorker(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cluster worker")
	}
}

func testWorker(manager *ClusterManager, name string) *clusterWorker {
	manager.clustersMutex.RLock()
	defer manager.clustersMutex.RUnlock()
	return manager.clusterWorkers[name]
}

func TestClusterManagerCreateNoOpAndInvalidReplacement(t *testing.T) {
	manager := newLifecycleTestManager(t)
	original := connectcluster.DefaultConfiguration()
	created, err := manager.PutCluster("production", original)
	if err != nil || !created {
		t.Fatalf("create = %t, %v", created, err)
	}
	worker := testWorker(manager, "production")
	created, err = manager.PutCluster("production", original)
	if err != nil || created || testWorker(manager, "production") != worker {
		t.Fatal("identical PUT replaced a worker")
	}
	invalid := original
	invalid.Port = "0"
	if _, err := manager.PutCluster("production", invalid); err == nil {
		t.Fatal("invalid replacement was accepted")
	}
	if _, err := manager.PutCluster(" ", original); err == nil {
		t.Fatal("blank cluster name was accepted")
	}
	if testWorker(manager, "production") != worker || !reflect.DeepEqual(manager.GetClusters()["production"], original) {
		t.Fatal("invalid PUT changed the current worker")
	}
	select {
	case <-worker.done:
		t.Fatal("no-op or invalid PUT stopped the current worker")
	default:
	}
}

func TestClusterManagerPollsAndRestartsOverAuthenticatedHTTP(t *testing.T) {
	requests := make(chan string, 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "connect-user" || password != "connect-password" {
			t.Error("HTTP request did not include the configured Basic Auth credentials")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		requests <- r.Method + " " + r.URL.RequestURI()
		if r.Method == http.MethodGet {
			io.WriteString(w, `{"source":{"status":{"name":"source","connector":{"state":"FAILED"}}}}`)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	configuration := config.DefaultConfiguration()
	configuration.PollingBehavior.Interval = config.Duration(10 * time.Millisecond)
	manager, err := NewClusterManager(t.Context(), config.NewManager(configuration), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	cluster := connectcluster.Configuration{
		Host: address.Hostname(), Port: address.Port(),
		AuthConfig: connectcluster.AuthConfiguration{Enabled: true, Username: "connect-user", Password: "connect-password"},
	}
	if _, err := manager.PutCluster("production", cluster); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"GET /connectors?expand=status", "POST /connectors/source/restart?includeTasks=true&onlyFailed=true", "GET /connectors?expand=status"} {
		select {
		case got := <-requests:
			if got != want {
				t.Fatalf("request = %q, want %q", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s", want)
		}
	}
	if !reflect.DeepEqual(manager.GetClusters()["production"], cluster) {
		t.Fatal("HTTP cluster authentication changed during polling")
	}
}

func TestClusterManagerWarnsAboutInsecureConnectionsWhenApplied(t *testing.T) {
	for _, test := range []struct {
		name       string
		https      bool
		auth       bool
		skipVerify bool
		warnings   int
	}{
		{name: "authenticated HTTP", auth: true, warnings: 2},
		{name: "authenticated HTTPS", https: true, auth: true},
		{name: "unauthenticated HTTP"},
		{name: "unauthenticated HTTPS", https: true},
		{name: "unverified authenticated HTTPS", https: true, auth: true, skipVerify: true, warnings: 2},
		{name: "unverified unauthenticated HTTPS", https: true, skipVerify: true, warnings: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelWarn})))
			t.Cleanup(func() { slog.SetDefault(previous) })
			cluster := connectcluster.DefaultConfiguration()
			cluster.TLS = connectcluster.TLSConfiguration{HTTPS: test.https, InsecureSkipVerify: test.skipVerify}
			cluster.AuthConfig = connectcluster.AuthConfiguration{Enabled: test.auth, Username: "private-user", Password: "private-password"}
			configuration := config.DefaultConfiguration()
			configuration.PollingBehavior.Interval = config.Duration(time.Hour)
			manager, err := NewClusterManager(t.Context(), config.NewManager(configuration), map[string]connectcluster.Configuration{"production": cluster})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(manager.Close)
			if _, err := manager.PutCluster("production", cluster); err != nil {
				t.Fatal(err)
			}
			invalid := cluster
			invalid.Port = "0"
			if _, err := manager.PutCluster("production", invalid); err == nil {
				t.Fatal("invalid replacement was accepted")
			}
			other := connectcluster.DefaultConfiguration()
			other.Host = "staging.local"
			if _, err := manager.PutCluster("staging", other); err != nil {
				t.Fatal(err)
			}
			cluster.Host = "replacement.local"
			if _, err := manager.PutCluster("production", cluster); err != nil {
				t.Fatal(err)
			}
			manager.Close()
			if strings.Contains(output.String(), "private-user") || strings.Contains(output.String(), "private-password") {
				t.Fatal("warning exposed credentials")
			}
			lines := strings.FieldsFunc(output.String(), func(character rune) bool { return character == '\n' })
			if len(lines) != test.warnings {
				t.Fatalf("warning count = %d, want %d; logs: %s", len(lines), test.warnings, output.String())
			}
			for i, line := range lines {
				var event map[string]any
				if err := json.Unmarshal([]byte(line), &event); err != nil {
					t.Fatal(err)
				}
				host := "localhost"
				if i == 1 {
					host = cluster.Host
				}
				scheme := "http"
				message := "Connect Basic Auth is enabled over HTTP; credentials are sent without transport encryption"
				if test.skipVerify {
					scheme = "https"
					message = "Connect TLS certificate verification is disabled; server certificate chain and hostname are not verified"
				}
				if event["level"] != "WARN" || event["connect_cluster"] != "production" ||
					event["endpoint"] != scheme+"://"+net.JoinHostPort(host, cluster.Port) ||
					event["msg"] != message {
					t.Fatalf("unexpected warning: %v", event)
				}
			}
		})
	}
}

func TestClusterManagerClearsBackoffOnlyForExcludedConnectors(t *testing.T) {
	requests := make(chan string, 32)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case requests <- r.Method + " " + r.URL.RequestURI():
		case <-r.Context().Done():
			return
		}
		if r.Method == http.MethodGet {
			io.WriteString(w, `{
				"blocked":{"status":{"name":"blocked","connector":{"state":"RUNNING"},"tasks":[{"id":0,"state":"FAILED"}]},"info":{"config":{"connector.class":"BlockedClass"}}},
				"allowed":{"status":{"name":"allowed","connector":{"state":"FAILED"}},"info":{"config":{"connector.class":"AllowedClass"}}}
			}`)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	configuration := config.DefaultConfiguration()
	configuration.PollingBehavior.Interval = config.Duration(10 * time.Millisecond)
	cluster := connectcluster.Configuration{
		Host: address.Hostname(), Port: address.Port(),
		TLS: connectcluster.TLSConfiguration{HTTPS: true, InsecureSkipVerify: true},
	}
	manager, err := NewClusterManager(t.Context(), config.NewManager(configuration), map[string]connectcluster.Configuration{"production": cluster})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	timeout := time.After(5 * time.Second)
	nextRequest := func() string {
		select {
		case request := <-requests:
			return request
		case <-timeout:
			t.Fatal("timed out waiting for a poll or restart")
			return ""
		}
	}
	const expanded = "GET /connectors?expand=status&expand=info"
	const statusOnly = "GET /connectors?expand=status"
	const taskRestart = "POST /connectors/blocked/tasks/0/restart"
	waitForPoll := func(want, previous string) {
		for got := nextRequest(); got != want; got = nextRequest() {
			if got != previous {
				t.Fatalf("request = %q, want %q or %q", got, want, previous)
			}
		}
	}
	if got := nextRequest(); got != statusOnly {
		t.Fatalf("first request = %q, want %q", got, statusOnly)
	}
	initialRestarts := []string{nextRequest(), nextRequest()}
	slices.Sort(initialRestarts)
	if want := []string{"POST /connectors/allowed/restart?includeTasks=true&onlyFailed=true", taskRestart}; !slices.Equal(initialRestarts, want) {
		t.Fatalf("initial restarts = %q, want %q", initialRestarts, want)
	}
	worker := testWorker(manager, "production")
	if err := manager.PatchClusterConfig("production", connectcluster.ConfigurationPatch{
		Exclusions: connectcluster.ExclusionsConfiguration{Classes: []string{"BlockedClass"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitForPoll(expanded, statusOnly)
	if got := nextRequest(); got != expanded {
		t.Fatalf("unexpected request while the task was excluded: %s", got)
	}
	if err := manager.PatchClusterConfig("production", connectcluster.ConfigurationPatch{
		Exclusions: connectcluster.ExclusionsConfiguration{Classes: []string{}},
	}); err != nil {
		t.Fatal(err)
	}
	if testWorker(manager, "production") != worker {
		t.Fatal("patch replaced the poller")
	}
	// A poll already in progress may still be using the previous exclusions.
	waitForPoll(statusOnly, expanded)
	for _, want := range []string{taskRestart, statusOnly} {
		if got := nextRequest(); got != want {
			t.Fatalf("request after patch = %q, want %q", got, want)
		}
	}
}

func TestClusterManagerGetClustersReturnsIndependentCopy(t *testing.T) {
	manager := newLifecycleTestManager(t)
	original := connectcluster.DefaultConfiguration()
	original.AuthConfig.Password = "secret"
	original.Exclusions.Names = []string{"source"}
	if _, err := manager.PutCluster("production", original); err != nil {
		t.Fatal(err)
	}
	snapshot := manager.GetClusters()
	changed := snapshot["production"]
	changed.AuthConfig.Password = ""
	changed.Exclusions.Names[0] = "other"
	snapshot["production"] = changed
	delete(snapshot, "production")
	snapshot["other"] = changed
	current := manager.GetClusters()
	if len(current) != 1 || !reflect.DeepEqual(current["production"], original) {
		t.Fatal("changing a snapshot modified the manager")
	}
	original.Exclusions.Names[0] = "other"
	if got := manager.GetClusters()["production"].Exclusions.Names[0]; got != "source" {
		t.Fatalf("changing the input modified the manager: exclusion = %q", got)
	}
}

func TestClusterManagerStartStopAndUpdateStoppedCluster(t *testing.T) {
	manager := newLifecycleTestManager(t)
	original := connectcluster.DefaultConfiguration()
	for _, name := range []string{"production", "staging"} {
		if _, err := manager.PutCluster(name, original); err != nil {
			t.Fatal(err)
		}
	}
	worker := testWorker(manager, "production")
	otherWorker := testWorker(manager, "staging")
	if err := manager.StartCluster("production"); err != nil || testWorker(manager, "production") != worker {
		t.Fatalf("start replaced an already running poller: %v", err)
	}
	for range 2 {
		if err := manager.StopCluster("production"); err != nil {
			t.Fatal(err)
		}
		waitForWorker(t, worker.done)
	}
	if !worker.stopped || !reflect.DeepEqual(manager.GetClusters()["production"], original) || !manager.Ready() {
		t.Fatal("stop did not retain the definition and readiness")
	}
	if _, err := manager.PutCluster("production", original); err != nil || !worker.stopped {
		t.Fatalf("identical PUT resumed polling: %v", err)
	}
	replacement := original
	replacement.Host = "replacement.local"
	if created, err := manager.PutCluster("production", replacement); err != nil || created {
		t.Fatalf("replace stopped cluster = %t, %v", created, err)
	}
	if !testWorker(manager, "production").stopped || !reflect.DeepEqual(manager.GetClusters()["production"], replacement) {
		t.Fatal("replacing a stopped cluster did not preserve its stopped state")
	}
	for range 2 {
		if err := manager.StartCluster("production"); err != nil {
			t.Fatal(err)
		}
		current := testWorker(manager, "production")
		if current == worker || current.stopped || !reflect.DeepEqual(current.settings.snapshot(), replacement) {
			t.Fatal("start did not create a poller with the latest definition")
		}
		select {
		case <-current.done:
			t.Fatal("started poller exited")
		default:
		}
		worker = current
		// The second start must leave this worker unchanged.
		if err := manager.StartCluster("production"); err != nil || testWorker(manager, "production") != worker {
			t.Fatalf("repeated start replaced the poller: %v", err)
		}
		if err := manager.StopCluster("production"); err != nil {
			t.Fatal(err)
		}
	}
	if testWorker(manager, "staging") != otherWorker {
		t.Fatal("start/stop changed another cluster's poller")
	}
	select {
	case <-otherWorker.done:
		t.Fatal("start/stop stopped another cluster's poller")
	default:
	}
	if err := manager.DeleteCluster("production"); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []func(string) error{manager.StartCluster, manager.StopCluster} {
		if err := operation("production"); !errors.Is(err, ErrClusterNotFound) {
			t.Fatalf("operation on deleted cluster = %v", err)
		}
	}
	manager.Close()
	for _, operation := range []func(string) error{manager.StartCluster, manager.StopCluster} {
		if err := operation("staging"); !errors.Is(err, ErrClusterManagerClosed) {
			t.Fatalf("operation on closed manager = %v", err)
		}
	}
}

// Keep worker completion under test control to verify lifecycle ordering without
// sleeps or relying on how quickly an HTTP request reacts to cancellation.
func installStoppingWorker(t *testing.T, manager *ClusterManager) (*clusterWorker, <-chan struct{}, func()) {
	t.Helper()
	stopRequested := make(chan struct{})
	done := make(chan struct{})
	var stopOnce, finishOnce sync.Once
	worker := &clusterWorker{
		settings: newClusterSettings(connectcluster.DefaultConfiguration()),
		cancel:   func() { stopOnce.Do(func() { close(stopRequested) }) },
		done:     done,
	}
	manager.clustersMutex.Lock()
	manager.clusterWorkers["production"] = worker
	manager.clustersMutex.Unlock()
	finish := func() { finishOnce.Do(func() { close(done) }) }
	t.Cleanup(finish)
	return worker, stopRequested, finish
}

func TestPutClusterWaitsForPreviousWorkerAndLeavesOtherClustersAlone(t *testing.T) {
	manager := newLifecycleTestManager(t)
	otherConfiguration := connectcluster.DefaultConfiguration()
	otherConfiguration.Host = "staging.local"
	if _, err := manager.PutCluster("staging", otherConfiguration); err != nil {
		t.Fatal(err)
	}
	otherWorker := testWorker(manager, "staging")
	previousWorker, stopRequested, finishPreviousWorker := installStoppingWorker(t, manager)
	replacement := connectcluster.DefaultConfiguration()
	replacement.Host = "replacement.local"
	type putResult struct {
		created bool
		err     error
	}
	result := make(chan putResult, 1)
	go func() {
		created, err := manager.PutCluster("production", replacement)
		result <- putResult{created: created, err: err}
	}()
	waitForWorker(t, stopRequested)
	if testWorker(manager, "production") != previousWorker {
		t.Fatal("replacement started before the previous worker exited")
	}
	select {
	case <-result:
		t.Fatal("PUT returned before the previous worker exited")
	default:
	}
	finishPreviousWorker()
	select {
	case completed := <-result:
		if completed.err != nil || completed.created {
			t.Fatalf("replace = %t, %v", completed.created, completed.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PUT did not finish after the previous worker exited")
	}
	if testWorker(manager, "production") == previousWorker || !reflect.DeepEqual(manager.GetClusters()["production"], replacement) ||
		testWorker(manager, "staging") != otherWorker {
		t.Fatal("replacement did not replace exactly the requested cluster")
	}
}

func TestDeleteClusterWaitsForWorkerExit(t *testing.T) {
	manager := newLifecycleTestManager(t)
	_, stopRequested, finishWorker := installStoppingWorker(t, manager)
	result := make(chan error, 1)
	go func() { result <- manager.DeleteCluster("production") }()
	waitForWorker(t, stopRequested)
	if len(manager.GetClusters()) != 1 {
		t.Fatal("DELETE removed the definition before the worker exited")
	}
	select {
	case <-result:
		t.Fatal("DELETE returned before the worker exited")
	default:
	}
	finishWorker()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DELETE did not finish after the worker exited")
	}
	if len(manager.GetClusters()) != 0 || !errors.Is(manager.DeleteCluster("production"), ErrClusterNotFound) {
		t.Fatal("DELETE did not remove the cluster")
	}
}

func TestStopClusterWaitsForWorkerExit(t *testing.T) {
	manager := newLifecycleTestManager(t)
	worker, stopRequested, finishWorker := installStoppingWorker(t, manager)
	result := make(chan error, 1)
	go func() { result <- manager.StopCluster("production") }()
	waitForWorker(t, stopRequested)
	select {
	case <-result:
		t.Fatal("stop returned before the worker exited")
	default:
	}
	if !reflect.DeepEqual(manager.GetClusters()["production"], worker.settings.snapshot()) || !manager.Ready() {
		t.Fatal("stop changed the definition or readiness while waiting")
	}
	finishWorker()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop did not finish after the worker exited")
	}
	if !worker.stopped || testWorker(manager, "production") != worker {
		t.Fatal("stop did not retain the stopped worker")
	}
}

func TestClusterManagerCancelsInFlightStatusRequest(t *testing.T) {
	for _, operation := range []string{"stop", "delete"} {
		t.Run(operation, func(t *testing.T) {
			requestStarted := make(chan struct{})
			requestCanceled := make(chan struct{})
			var startedOnce, canceledOnce sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				startedOnce.Do(func() { close(requestStarted) })
				<-r.Context().Done()
				canceledOnce.Do(func() { close(requestCanceled) })
			}))
			t.Cleanup(server.Close)
			serverURL, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			configuration := config.DefaultConfiguration()
			configuration.PollingBehavior.Interval = config.Duration(5 * time.Millisecond)
			configuration.CommunicationConfig.RequestTimeout = config.Duration(time.Hour)
			manager, err := NewClusterManager(t.Context(), config.NewManager(configuration), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(manager.Close)
			if _, err := manager.PutCluster("production", connectcluster.Configuration{
				Host: serverURL.Hostname(), Port: serverURL.Port(),
			}); err != nil {
				t.Fatal(err)
			}
			waitForWorker(t, requestStarted)
			worker := testWorker(manager, "production")
			stop := manager.StopCluster
			if operation == "delete" {
				stop = manager.DeleteCluster
			}
			if err := stop("production"); err != nil {
				t.Fatal(err)
			}
			waitForWorker(t, requestCanceled)
			waitForWorker(t, worker.done)
			if operation == "delete" {
				return
			}
			if len(manager.GetClusters()) != 1 {
				t.Fatal("stop removed the cluster definition")
			}
			resumedRequest := make(chan struct{}, 1)
			resumedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case resumedRequest <- struct{}{}:
				default:
				}
				io.WriteString(w, `{}`)
			}))
			t.Cleanup(resumedServer.Close)
			resumedURL, err := url.Parse(resumedServer.URL)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := manager.PutCluster("production", connectcluster.Configuration{
				Host: resumedURL.Hostname(), Port: resumedURL.Port(),
			}); err != nil {
				t.Fatal(err)
			}
			if err := manager.StartCluster("production"); err != nil {
				t.Fatal(err)
			}
			waitForWorker(t, resumedRequest)
		})
	}
}

func TestClusterManagerCloseStopsWorkersAndRejectsChanges(t *testing.T) {
	manager := newLifecycleTestManager(t)
	for _, name := range []string{"production", "staging"} {
		configuration := connectcluster.DefaultConfiguration()
		configuration.Host = name + ".local"
		if _, err := manager.PutCluster(name, configuration); err != nil {
			t.Fatal(err)
		}
	}
	workers := []*clusterWorker{testWorker(manager, "production"), testWorker(manager, "staging")}
	manager.Close()
	manager.Close()
	for _, worker := range workers {
		waitForWorker(t, worker.done)
	}
	if len(manager.GetClusters()) != 0 {
		t.Fatal("closed manager retained cluster definitions")
	}
	if _, err := manager.PutCluster("production", connectcluster.DefaultConfiguration()); !errors.Is(err, ErrClusterManagerClosed) {
		t.Fatalf("PUT after Close = %v", err)
	}
	if err := manager.DeleteCluster("production"); !errors.Is(err, ErrClusterManagerClosed) {
		t.Fatalf("DELETE after Close = %v", err)
	}
}

func TestClusterManagerNotReadyWhileCloseWaitsForWorkers(t *testing.T) {
	manager := newLifecycleTestManager(t)
	_, stopRequested, finishWorker := installStoppingWorker(t, manager)
	if !manager.Ready() {
		t.Fatal("running manager is not ready")
	}
	closed := make(chan struct{})
	go func() {
		manager.Close()
		close(closed)
	}()
	waitForWorker(t, stopRequested)
	ready := make(chan bool, 1)
	go func() { ready <- manager.Ready() }()
	select {
	case got := <-ready:
		if got {
			t.Fatal("manager is ready while closing")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("readiness blocked waiting for worker shutdown")
	}
	finishWorker()
	waitForWorker(t, closed)
}

func TestNewClusterManagerRejectsInvalidInitialDefinitionsAndCanceledContext(t *testing.T) {
	configurationManager := config.NewManager(config.DefaultConfiguration())
	for _, definitions := range []map[string]connectcluster.Configuration{
		{" ": connectcluster.DefaultConfiguration()},
		{"valid": connectcluster.DefaultConfiguration(), "invalid": {Host: "localhost", Port: "0"}},
	} {
		manager, err := NewClusterManager(t.Context(), configurationManager, definitions)
		if err == nil || manager != nil {
			if manager != nil {
				manager.Close()
			}
			t.Fatal("invalid initial definitions started a manager")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if manager, err := NewClusterManager(ctx, configurationManager, nil); manager != nil || !errors.Is(err, ErrClusterManagerClosed) {
		t.Fatalf("canceled constructor = %v, %v", manager, err)
	}
}

func TestClusterManagerConcurrentLifecycleOperations(t *testing.T) {
	manager := newLifecycleTestManager(t)
	start := make(chan struct{})
	operationErrors := make(chan error, 50)
	var operations sync.WaitGroup
	for operation := range 5 {
		operations.Go(func() {
			<-start
			for iteration := range 10 {
				name := fmt.Sprintf("cluster-%d", iteration%3)
				switch operation {
				case 0:
					configuration := connectcluster.DefaultConfiguration()
					configuration.Host = name + ".local"
					_, err := manager.PutCluster(name, configuration)
					operationErrors <- err
				case 1:
					operationErrors <- manager.DeleteCluster(name)
				case 2:
					snapshot := manager.GetClusters()
					delete(snapshot, name)
				case 3:
					operationErrors <- manager.StartCluster(name)
				case 4:
					operationErrors <- manager.StopCluster(name)
				}
			}
		})
	}
	close(start)
	operations.Wait()
	close(operationErrors)
	for err := range operationErrors {
		if err != nil && !errors.Is(err, ErrClusterNotFound) {
			t.Fatal(err)
		}
	}
	manager.Close()
}
