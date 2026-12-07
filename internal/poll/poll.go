package poll

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/actions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/backoff"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/exclusions"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/requests"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
	"github.com/Entropic-Works/kafka-connect-healer/internal/telemetry"
)

// ConnectClusterPoller owns the client and backoff state for one cluster.
// Its mutable state is used only by its polling goroutine.
type ConnectClusterPoller struct {
	name           string
	settings       *clusterSettings
	connectClient  requests.ConnectAPI
	backoffHistory backoff.History
}

func NewConnectClusterPoller(name string, configuration connectcluster.Configuration) *ConnectClusterPoller {
	return &ConnectClusterPoller{name: name, settings: newClusterSettings(configuration)}
}

func (poller *ConnectClusterPoller) Poll(ctx context.Context, configurationManager *config.Manager) {
	configuration, configurationUpdateChannel := configurationManager.ConfigurationSnapshot()
	poller.connectClient = requests.NewConnectAPI(poller.settings.snapshot(), configuration.CommunicationConfig.RequestTimeout.Duration())
	defer poller.connectClient.HTTPClient.CloseIdleConnections()
	poller.backoffHistory = backoff.History{Config: configuration.PollingBehavior.Backoff}
	logger := slog.Default()
	var metrics *telemetry.PollMetrics
	if configuration.TelemetryConfig.Enabled {
		var err error
		metrics, err = telemetry.NewPollMetrics(poller.name)
		if err != nil {
			logger.Error("polling metrics initialization failed; polling will continue", "connect_cluster", poller.name, "error", err)
		}
	}
	logger = logger.With("connect_cluster", poller.name, "endpoint", poller.connectClient.BaseURL)
	logger.Info("polling started")
	defer logger.Info("polling stopped")

	ticker := time.NewTicker(configuration.PollingBehavior.Interval.Duration())
	defer ticker.Stop()
	failedTargets := make(map[actions.RemediationAction]struct{})
	var exclusionFilter exclusions.Filter

	for {
		select {
		case <-ctx.Done():
			return
		case <-configurationUpdateChannel:
			var newConfiguration config.ApplicationConfiguration
			newConfiguration, configurationUpdateChannel = configurationManager.ConfigurationSnapshot()
			if newConfiguration.CommunicationConfig != configuration.CommunicationConfig {
				// Requests run synchronously in this goroutine; update only between cycles.
				poller.connectClient.HTTPClient.Timeout = newConfiguration.CommunicationConfig.RequestTimeout.Duration()
			}
			if newConfiguration.PollingBehavior.Backoff != configuration.PollingBehavior.Backoff {
				poller.backoffHistory.Config = newConfiguration.PollingBehavior.Backoff
			}
			if newConfiguration.PollingBehavior.Interval != configuration.PollingBehavior.Interval {
				ticker.Reset(newConfiguration.PollingBehavior.Interval.Duration())
			}

			if newConfiguration.PollingBehavior != configuration.PollingBehavior ||
				newConfiguration.CommunicationConfig != configuration.CommunicationConfig {
				logPollingSettings(logger, "polling settings updated", newConfiguration)
			}
			configuration = newConfiguration

		case <-ticker.C:
			cycleStarted := time.Now()
			cluster := poller.settings.snapshot()
			logger := logger.With("dry_run", cluster.DryRun)
			checkClass := len(cluster.Exclusions.Classes) > 0
			connectorStatuses, err := status.FindConnectorStatuses(ctx, poller.connectClient, checkClass)
			if err != nil {
				if ctx.Err() != nil {
					metrics.RecordCycle(ctx, cycleStarted, "canceled")
					return
				}
				metrics.RecordCycle(ctx, cycleStarted, "error")
				logger.Error("poll cycle failed while retrieving connector statuses", "error", err, "duration", time.Since(cycleStarted))
				continue
			}

			cycleOutcome := "success"
			logger.Debug("connector statuses retrieved", "count", len(connectorStatuses))
			failedTargets = logRecoveries(failedTargets, connectorStatuses, logger)
			excluded := exclusionFilter.FindExcluded(cluster.Exclusions, connectorStatuses, logger)
			connectorRemediationActions := poller.planRestarts(connectorStatuses, excluded, checkClass, configuration.PollingBehavior.RestartFailedTasks, logger)
			logger.Debug("remediation actions determined", "action_count", len(connectorRemediationActions))
			if poller.backoffHistory.Config.Enabled {
				connectorRemediationActions = filterByBackoff(&poller.backoffHistory, connectorRemediationActions, logger)
			}
			restartAttempts := 0
			for _, remediationAction := range connectorRemediationActions {
				if ctx.Err() != nil {
					metrics.RecordCycle(ctx, cycleStarted, "canceled")
					return
				}
				if cluster.DryRun {
					remediationAction.Logger(logger).Debug("dry run would restart", "decision", "restart", "reason", "failed")
					continue
				}
				actionStarted := time.Now()
				result, err := actions.TakeAction(ctx, remediationAction, poller.connectClient, logger)
				requestDuration := time.Since(actionStarted)
				requestOutcome := "accepted"
				if err != nil {
					requestOutcome, cycleOutcome = "error", "error"
					if ctx.Err() != nil {
						requestOutcome, cycleOutcome = "canceled", "canceled"
					}
				}
				outcomeLogger := remediationAction.Logger(logger).With("request_attempted", result.RequestAttempted,
					"status_code", result.StatusCode, "duration", requestDuration)
				if result.RequestAttempted {
					metrics.RecordRestart(ctx, remediationAction, requestOutcome)
					restartAttempts++
					if target, ok := backoffTarget(remediationAction); ok {
						attempt := poller.backoffHistory.RecordAttempt(target, result.AttemptedAt)
						outcomeLogger = outcomeLogger.With("attempt_count", attempt.Attempts, "attempted_at", result.AttemptedAt)
					} else {
						remediationAction.Logger(logger).Error("unsupported remediation action")
					}
				}
				switch {
				case ctx.Err() != nil && err != nil:
					outcomeLogger.Debug("restart request canceled", "error", err)
				case err != nil && result.StatusCode == http.StatusConflict:
					outcomeLogger.Warn("remediation request conflicted", "error", err)
				case err != nil:
					outcomeLogger.Error("remediation request failed", "error", err)
				case remediationAction.Kind == actions.RestartTask:
					outcomeLogger.Info("task restart request accepted")
				default:
					outcomeLogger.Info("connector restart request accepted")
				}
			}
			recordNextAttemptTimes(ctx, metrics, &poller.backoffHistory, connectorStatuses, configuration.PollingBehavior.RestartFailedTasks)
			metrics.RecordCycle(ctx, cycleStarted, cycleOutcome)
			logger.Debug("poll cycle completed", "outcome", cycleOutcome, "connector_count", len(connectorStatuses), "restart_attempts", restartAttempts, "duration", time.Since(cycleStarted))
		}
	}
}

func recordNextAttemptTimes(ctx context.Context, metrics *telemetry.PollMetrics, history *backoff.History, statuses map[string]status.ConnectorStatus, restartFailedTasks bool) {
	if metrics == nil {
		return
	}
	for _, connector := range statuses {
		nextAttempt := time.Time{}
		if history.Config.Enabled {
			nextAttempt = history.NextAttemptTime(backoff.ConnectorTarget(connector.Name))
		}
		metrics.RecordNextAttemptTime(ctx, actions.RemediationAction{ConnectorName: connector.Name, Kind: actions.RestartConnector}, nextAttempt)
		for _, task := range connector.Tasks {
			nextAttempt := time.Time{}
			if history.Config.Enabled && restartFailedTasks {
				nextAttempt = history.NextAttemptTime(backoff.TaskTarget(connector.Name, task.ID))
			}
			metrics.RecordNextAttemptTime(ctx, actions.RemediationAction{ConnectorName: connector.Name, Kind: actions.RestartTask, TaskID: task.ID}, nextAttempt)
		}
	}
}

// Track observed failures independently of restart attempts. Missing targets are
// forgotten; fetch errors never call this function or change recovery history.
func logRecoveries(previousFailures map[actions.RemediationAction]struct{}, statuses map[string]status.ConnectorStatus, logger *slog.Logger) map[actions.RemediationAction]struct{} {
	nextFailures := make(map[actions.RemediationAction]struct{}, len(previousFailures))
	observe := func(action actions.RemediationAction, state string) {
		_, wasFailed := previousFailures[action]
		if strings.EqualFold(state, "RUNNING") {
			if wasFailed {
				message := "connector recovered"
				if action.Kind == actions.RestartTask {
					message = "task recovered"
				}
				action.Logger(logger).Info(message)
			}
		} else if wasFailed || strings.EqualFold(state, "FAILED") {
			nextFailures[action] = struct{}{}
		}
	}
	for _, connector := range statuses {
		observe(actions.RemediationAction{ConnectorName: connector.Name, Kind: actions.RestartConnector}, connector.Connector.State)
		for _, task := range connector.Tasks {
			observe(actions.RemediationAction{ConnectorName: connector.Name, Kind: actions.RestartTask, TaskID: task.ID}, task.State)
		}
	}
	return nextFailures
}

func logPollingSettings(logger *slog.Logger, message string, configuration config.ApplicationConfiguration) {
	logger.Info(message,
		"poll_interval", configuration.PollingBehavior.Interval.String(),
		"request_timeout", configuration.CommunicationConfig.RequestTimeout.String(),
		"restart_failed_tasks", configuration.PollingBehavior.RestartFailedTasks,
		"backoff_enabled", configuration.PollingBehavior.Backoff.Enabled,
		"backoff_base_delay", configuration.PollingBehavior.Backoff.BaseDelay.String(),
		"backoff_max_delay", configuration.PollingBehavior.Backoff.MaxDelay.String(),
		"backoff_exponential", configuration.PollingBehavior.Backoff.Exponential,
	)
}

// planRestarts uses a complete status snapshot to decide which attempts to keep
// and which connectors can produce restart actions.
func (poller *ConnectClusterPoller) planRestarts(
	statuses map[string]status.ConnectorStatus,
	excluded map[string]exclusions.Match,
	checkClass, restartTasks bool,
	logger *slog.Logger,
) []actions.RemediationAction {
	retained := make(map[backoff.Target]struct{})
	var candidates []actions.RemediationAction
	for name, connector := range statuses {
		match, matched := excluded[name]
		if !matched {
			if !strings.EqualFold(connector.Connector.State, "RUNNING") {
				retained[backoff.ConnectorTarget(name)] = struct{}{}
			}
			for _, task := range connector.Tasks {
				if !strings.EqualFold(task.State, "RUNNING") {
					retained[backoff.TaskTarget(name, task.ID)] = struct{}{}
				}
			}
		}
		for _, action := range actions.DetermineActionsForConnector(connector, restartTasks, logger) {
			switch {
			case matched:
				action.Logger(logger).Debug("connector excluded from automatic restarts", "matched_by", match.Field, "exclusion_value", match.Value,
					"decision", "skip", "reason", "excluded")
			case checkClass && strings.TrimSpace(connector.ConnectorClass) == "":
				action.Logger(logger).Debug("automatic restarts skipped because connector class is unavailable", "decision", "skip", "reason", "class_unavailable")
			default:
				candidates = append(candidates, action)
			}
		}
	}
	poller.backoffHistory.RetainAttempts(retained)
	return candidates
}

func backoffTarget(action actions.RemediationAction) (backoff.Target, bool) {
	switch action.Kind {
	case actions.RestartConnector:
		return backoff.ConnectorTarget(action.ConnectorName), true
	case actions.RestartTask:
		return backoff.TaskTarget(action.ConnectorName, action.TaskID), true
	default:
		return backoff.Target{}, false
	}
}

func filterByBackoff(history *backoff.History, candidates []actions.RemediationAction, logger *slog.Logger) []actions.RemediationAction {
	var eligible []actions.RemediationAction
	for _, action := range candidates {
		target, ok := backoffTarget(action)
		if !ok {
			action.Logger(logger).Error("cannot filter unsupported remediation action")
			continue
		}
		if !history.IsInBackoffWindow(target) {
			eligible = append(eligible, action)
			continue
		}
		message := "connector restart skipped because it is in the backoff window"
		if action.Kind == actions.RestartTask {
			message = "task restart skipped because it is in the backoff window"
		}
		action.Logger(logger).Debug(message, "decision", "skip", "reason", "backoff")
	}
	return eligible
}
