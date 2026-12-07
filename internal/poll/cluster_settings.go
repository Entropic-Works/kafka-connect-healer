package poll

import (
	"slices"
	"sync"

	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
)

// clusterSettings shares the current definition between the manager and poller.
type clusterSettings struct {
	mutex         sync.RWMutex
	configuration connectcluster.Configuration
}

func newClusterSettings(configuration connectcluster.Configuration) *clusterSettings {
	return &clusterSettings{configuration: cloneClusterConfiguration(configuration)}
}

// snapshot shares read-only slices. Patches replace lists instead of editing them in place.
func (settings *clusterSettings) snapshot() connectcluster.Configuration {
	settings.mutex.RLock()
	defer settings.mutex.RUnlock()
	return settings.configuration
}

func (settings *clusterSettings) applyPatch(patch connectcluster.ConfigurationPatch) (bool, error) {
	settings.mutex.Lock()
	defer settings.mutex.Unlock()
	updated, err := patch.Apply(settings.configuration)
	if err != nil {
		return false, err
	}
	if equalClusterConfigurations(settings.configuration, updated) {
		return false, nil
	}
	settings.configuration = cloneClusterConfiguration(updated)
	return true, nil
}

func cloneClusterConfiguration(configuration connectcluster.Configuration) connectcluster.Configuration {
	configuration.Exclusions.Names = slices.Clone(configuration.Exclusions.Names)
	configuration.Exclusions.Classes = slices.Clone(configuration.Exclusions.Classes)
	return configuration
}

func equalClusterConfigurations(a, b connectcluster.Configuration) bool {
	return a.Host == b.Host && a.Port == b.Port && a.DryRun == b.DryRun && a.TLS == b.TLS && a.AuthConfig == b.AuthConfig &&
		slices.Equal(a.Exclusions.Names, b.Exclusions.Names) && slices.Equal(a.Exclusions.Classes, b.Exclusions.Classes)
}
