package poll

import (
	"log/slog"
	"slices"

	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

type exclusionItem struct {
	field string
	value string
}

// Keep track of unmatched items across successful polls to avoid repeating warnings.
type exclusionFilter struct {
	unmatched map[exclusionItem]struct{}
}

func (filter *exclusionFilter) findExcluded(
	exclusions connectcluster.ExclusionsConfiguration,
	statuses map[string]status.ConnectorStatus,
	logger *slog.Logger,
) map[string]exclusionItem {
	if len(exclusions.Names) == 0 && len(exclusions.Classes) == 0 {
		filter.unmatched = nil
		return nil
	}

	unmatched := make(map[exclusionItem]struct{}, len(exclusions.Names)+len(exclusions.Classes))
	for _, name := range exclusions.Names {
		unmatched[exclusionItem{field: "name", value: name}] = struct{}{}
	}
	for _, class := range exclusions.Classes {
		unmatched[exclusionItem{field: "class", value: class}] = struct{}{}
	}
	excluded := make(map[string]exclusionItem)
	for name, connector := range statuses {
		nameItem := exclusionItem{field: "name", value: name}
		classItem := exclusionItem{field: "class", value: connector.ConnectorClass}
		delete(unmatched, nameItem)
		delete(unmatched, classItem)
		switch {
		case slices.Contains(exclusions.Names, name):
			excluded[name] = nameItem
		case slices.Contains(exclusions.Classes, connector.ConnectorClass):
			excluded[name] = classItem
		}
	}
	for item := range unmatched {
		if _, alreadyWarned := filter.unmatched[item]; !alreadyWarned {
			logger.Warn("no connector found matching restart exclusion", "exclusion_field", item.field, "exclusion_value", item.value)
		}
	}
	filter.unmatched = unmatched
	return excluded
}
