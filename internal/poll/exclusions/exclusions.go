// Package exclusions matches configured restart exclusions against connector snapshots.
package exclusions

import (
	"log/slog"
	"slices"

	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

// Match identifies the configured field and value that matched a connector.
type Match struct {
	Field string
	Value string
}

// Filter tracks unmatched rules across successful polls to avoid repeating warnings.
type Filter struct {
	unmatched map[Match]struct{}
}

// FindExcluded returns the matching rule for each excluded connector in a complete snapshot.
func (filter *Filter) FindExcluded(
	configuration connectcluster.ExclusionsConfiguration,
	statuses map[string]status.ConnectorStatus,
	logger *slog.Logger,
) map[string]Match {
	if len(configuration.Names) == 0 && len(configuration.Classes) == 0 {
		filter.unmatched = nil
		return nil
	}

	unmatched := make(map[Match]struct{}, len(configuration.Names)+len(configuration.Classes))
	for _, name := range configuration.Names {
		unmatched[Match{Field: "name", Value: name}] = struct{}{}
	}
	for _, class := range configuration.Classes {
		unmatched[Match{Field: "class", Value: class}] = struct{}{}
	}
	excluded := make(map[string]Match)
	for name, connector := range statuses {
		nameItem := Match{Field: "name", Value: name}
		classItem := Match{Field: "class", Value: connector.ConnectorClass}
		delete(unmatched, nameItem)
		delete(unmatched, classItem)
		switch {
		case slices.Contains(configuration.Names, name):
			excluded[name] = nameItem
		case slices.Contains(configuration.Classes, connector.ConnectorClass):
			excluded[name] = classItem
		}
	}
	for item := range unmatched {
		if _, alreadyWarned := filter.unmatched[item]; !alreadyWarned {
			logger.Warn("no connector found matching restart exclusion", "exclusion_field", item.Field, "exclusion_value", item.Value)
		}
	}
	filter.unmatched = unmatched
	return excluded
}
