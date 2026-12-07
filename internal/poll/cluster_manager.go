package poll

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
)

var (
	ErrClusterNotFound      = errors.New("Connect cluster not found")
	ErrClusterManagerClosed = errors.New("Connect cluster manager is shutting down")
)

type clusterWorker struct {
	settings *clusterSettings
	cancel   context.CancelFunc
	done     chan struct{}
	stopped  bool // Accessed only while holding lifecycleMutex.
}

// ClusterManager owns cluster definitions and their polling goroutines.
type ClusterManager struct {
	lifecycleMutex       sync.Mutex // Serialize lifecycle changes, including waiting for stops.
	clustersMutex        sync.RWMutex
	applicationContext   context.Context // Application lifetime, never an API request context.
	configurationManager *config.Manager
	clusterWorkers       map[string]*clusterWorker
	closed               bool // Writes hold both mutexes; reads hold either one.
}

func NewClusterManager(applicationContext context.Context, configurationManager *config.Manager, clusters map[string]connectcluster.Configuration) (*ClusterManager, error) {
	if applicationContext.Err() != nil {
		return nil, ErrClusterManagerClosed
	}
	// Validate every initial definition before starting any goroutine.
	for name, configuration := range clusters {
		if err := validateCluster(name, configuration); err != nil {
			return nil, fmt.Errorf("cluster %q: %w", name, err)
		}
	}
	manager := &ClusterManager{
		applicationContext: applicationContext, configurationManager: configurationManager,
		clusterWorkers: make(map[string]*clusterWorker, len(clusters)),
	}
	for name, configuration := range clusters {
		manager.clusterWorkers[name] = manager.startCluster(name, configuration)
	}
	manager.logClusters("Connect clusters initialized")
	return manager, nil
}

func (manager *ClusterManager) GetClusters() map[string]connectcluster.Configuration {
	manager.clustersMutex.RLock()
	defer manager.clustersMutex.RUnlock()
	clusters := make(map[string]connectcluster.Configuration, len(manager.clusterWorkers))
	for name, worker := range manager.clusterWorkers {
		clusters[name] = cloneClusterConfiguration(worker.settings.snapshot())
	}
	return clusters
}

// Ready reports whether the manager can accept work. Connect availability and
// successful polling are not required, including when no clusters are configured.
func (manager *ClusterManager) Ready() bool {
	manager.clustersMutex.RLock()
	defer manager.clustersMutex.RUnlock()
	return !manager.closed && manager.applicationContext.Err() == nil
}

// PutCluster replaces one complete definition, preserving whether polling is
// stopped. Identical definitions are a no-op.
func (manager *ClusterManager) PutCluster(name string, configuration connectcluster.Configuration) (bool, error) {
	if err := validateCluster(name, configuration); err != nil {
		return false, err
	}
	manager.lifecycleMutex.Lock()
	defer manager.lifecycleMutex.Unlock()
	if manager.closed || manager.applicationContext.Err() != nil {
		return false, ErrClusterManagerClosed
	}
	manager.clustersMutex.RLock()
	previous, exists := manager.clusterWorkers[name]
	manager.clustersMutex.RUnlock()
	if exists {
		if equalClusterConfigurations(previous.settings.snapshot(), configuration) {
			return false, nil
		}
		previous.cancel()
		<-previous.done
	}
	if manager.applicationContext.Err() != nil {
		return false, ErrClusterManagerClosed
	}
	manager.clustersMutex.Lock()
	if exists && previous.stopped {
		previous.settings = newClusterSettings(configuration)
	} else {
		manager.clusterWorkers[name] = manager.startCluster(name, configuration)
	}
	manager.clustersMutex.Unlock()
	connectcluster.WarnDuplicateEndpoints(manager.GetClusters())
	manager.logClusters("Connect cluster configured", slog.String("connect_cluster", name), slog.Bool("created", !exists))
	return !exists, nil
}

// PatchClusterExclusions replaces the supplied lists without replacing the poller.
// A nil slice means the list was omitted and an empty slice clears it.
func (manager *ClusterManager) PatchClusterExclusions(name string, patch connectcluster.ExclusionsConfiguration) error {
	manager.lifecycleMutex.Lock()
	defer manager.lifecycleMutex.Unlock()
	if manager.closed || manager.applicationContext.Err() != nil {
		return ErrClusterManagerClosed
	}
	manager.clustersMutex.RLock()
	worker, exists := manager.clusterWorkers[name]
	manager.clustersMutex.RUnlock()
	if !exists {
		return ErrClusterNotFound
	}
	changed, err := worker.settings.patchExclusions(patch)
	if err != nil {
		return err
	}
	if changed {
		manager.logClusters("Connect cluster exclusions updated", slog.String("connect_cluster", name))
	}
	return nil
}

// StartCluster starts polling a configured cluster. Already running clusters
// are unchanged; stopped clusters start with a fresh client and backoff history.
func (manager *ClusterManager) StartCluster(name string) error {
	return manager.setClusterPolling(name, true)
}

// StopCluster cancels polling and waits for it to exit, retaining the definition.
// Stopping an already stopped cluster is a no-op.
func (manager *ClusterManager) StopCluster(name string) error {
	return manager.setClusterPolling(name, false)
}

func (manager *ClusterManager) setClusterPolling(name string, pollingEnabled bool) error {
	manager.lifecycleMutex.Lock()
	defer manager.lifecycleMutex.Unlock()
	if manager.closed || manager.applicationContext.Err() != nil {
		return ErrClusterManagerClosed
	}
	manager.clustersMutex.RLock()
	worker, exists := manager.clusterWorkers[name]
	manager.clustersMutex.RUnlock()
	if !exists {
		return ErrClusterNotFound
	}
	if pollingEnabled == !worker.stopped {
		return nil
	}
	if pollingEnabled {
		manager.clustersMutex.Lock()
		manager.clusterWorkers[name] = manager.startCluster(name, worker.settings.snapshot())
		manager.clustersMutex.Unlock()
	} else {
		worker.cancel()
		<-worker.done
		worker.stopped = true
	}
	return nil
}

func (manager *ClusterManager) DeleteCluster(name string) error {
	manager.lifecycleMutex.Lock()
	defer manager.lifecycleMutex.Unlock()
	if manager.closed || manager.applicationContext.Err() != nil {
		return ErrClusterManagerClosed
	}
	manager.clustersMutex.RLock()
	worker, exists := manager.clusterWorkers[name]
	manager.clustersMutex.RUnlock()
	if !exists {
		return ErrClusterNotFound
	}
	worker.cancel()
	<-worker.done
	manager.clustersMutex.Lock()
	delete(manager.clusterWorkers, name)
	manager.clustersMutex.Unlock()
	manager.logClusters("Connect cluster removed", slog.String("connect_cluster", name))
	return nil
}

// Close rejects new changes, cancels all pollers, and waits for them to exit.
func (manager *ClusterManager) Close() {
	manager.lifecycleMutex.Lock()
	defer manager.lifecycleMutex.Unlock()
	if manager.closed {
		return
	}
	manager.clustersMutex.Lock()
	manager.closed = true
	clusters := manager.clusterWorkers
	manager.clusterWorkers = make(map[string]*clusterWorker)
	manager.clustersMutex.Unlock()
	for _, worker := range clusters {
		worker.cancel()
	}
	for _, worker := range clusters {
		<-worker.done
	}
}

func (manager *ClusterManager) startCluster(name string, configuration connectcluster.Configuration) *clusterWorker {
	if configuration.AuthConfig.Enabled && !configuration.TLS.HTTPS {
		slog.Warn("Connect Basic Auth is enabled over HTTP; credentials are sent without transport encryption",
			"connect_cluster", name, "endpoint", "http://"+net.JoinHostPort(configuration.Host, configuration.Port))
	}
	if configuration.TLS.HTTPS && configuration.TLS.InsecureSkipVerify {
		slog.Warn("Connect TLS certificate verification is disabled; server certificate chain and hostname are not verified",
			"connect_cluster", name, "endpoint", "https://"+net.JoinHostPort(configuration.Host, configuration.Port))
	}
	ctx, cancel := context.WithCancel(manager.applicationContext)
	poller := NewConnectClusterPoller(name, configuration)
	worker := &clusterWorker{settings: poller.settings, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(worker.done)
		defer cancel()
		poller.Poll(ctx, manager.configurationManager)
	}()
	return worker
}

func validateCluster(name string, configuration connectcluster.Configuration) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("cluster name must not be empty")
	}
	return connectcluster.ValidateConfiguration(configuration)
}

// logClusters is called while lifecycle changes are serialized. GetClusters
// returns a copy, so formatting never holds the cluster definitions lock.
func (manager *ClusterManager) logClusters(message string, attributes ...slog.Attr) {
	clusters := manager.GetClusters()
	definitions := make([]slog.Attr, 0, len(clusters))
	for _, name := range slices.Sorted(maps.Keys(clusters)) {
		definitions = append(definitions, slog.Any(name, clusters[name]))
	}
	attributes = append(attributes, slog.Group("Connect clusters",
		slog.Int("Count", len(clusters)),
		slog.GroupAttrs("Definitions", definitions...),
	))
	slog.LogAttrs(manager.applicationContext, slog.LevelInfo, message, attributes...)
}
