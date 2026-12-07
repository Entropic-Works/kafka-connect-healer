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

func (settings *clusterSettings) patchExclusions(patch connectcluster.ExclusionsConfiguration) (bool, error) {
	settings.mutex.Lock()
	defer settings.mutex.Unlock()
	updated := settings.configuration
	if patch.Names != nil {
		updated.Exclusions.Names = patch.Names
	}
	if patch.Classes != nil {
		updated.Exclusions.Classes = patch.Classes
	}
	if err := connectcluster.ValidateConfiguration(updated); err != nil {
		return false, err
	}
	if equalExclusions(settings.configuration.Exclusions, updated.Exclusions) {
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
	return a.Host == b.Host && a.Port == b.Port && a.TLS == b.TLS && a.AuthConfig == b.AuthConfig &&
		equalExclusions(a.Exclusions, b.Exclusions)
}

func equalExclusions(a, b connectcluster.ExclusionsConfiguration) bool {
	return slices.Equal(a.Names, b.Names) && slices.Equal(a.Classes, b.Classes)
}
