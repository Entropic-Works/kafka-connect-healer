package exclusions_test

import (
	"bytes"
	"log/slog"
	"maps"
	"strings"
	"testing"

	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/exclusions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

func TestFindExcludedMatchesAnyRuleAndWarnsWhenUnmatched(t *testing.T) {
	configuration := connectcluster.ExclusionsConfiguration{
		Names: []string{"by-name", "missing", "missing"}, Classes: []string{"ExcludedClass", "HealthyClass"},
	}
	statuses := map[string]status.ConnectorStatus{
		"by-name":  {ConnectorClass: "OtherClass"},
		"by-class": {ConnectorClass: "ExcludedClass"},
		"healthy":  {ConnectorClass: "HealthyClass"},
		"unknown":  {},
		"allowed":  {ConnectorClass: "excludedclass"},
	}
	want := map[string]exclusions.Match{
		"by-name":  {Field: "name", Value: "by-name"},
		"by-class": {Field: "class", Value: "ExcludedClass"},
		"healthy":  {Field: "class", Value: "HealthyClass"},
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var filter exclusions.Filter
	for range 2 {
		if got := filter.FindExcluded(configuration, statuses, logger); !maps.Equal(got, want) {
			t.Fatalf("exclusion matches = %+v, want %+v", got, want)
		}
	}
	if strings.Count(logs.String(), "level=WARN") != 1 || !strings.Contains(logs.String(), "exclusion_field=name exclusion_value=missing") {
		t.Fatalf("expected one warning for the unmatched name: %s", &logs)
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
