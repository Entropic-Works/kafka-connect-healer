package actions

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/requests"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/status"
)

type RemediationAction struct {
	ConnectorName string
	Kind          ActionKind
	TaskID        int
}

func (action RemediationAction) Logger(parent *slog.Logger) *slog.Logger {
	logger := parent.With("action", action.Kind, "connector", action.ConnectorName)
	if action.Kind == RestartTask {
		logger = logger.With("task_id", action.TaskID)
	}
	return logger
}

type RemediationActionResult struct {
	RequestAttempted bool
	AttemptedAt      time.Time
	StatusCode       int
}

type ActionKind string

const (
	RestartConnector ActionKind = "restart_connector"
	RestartTask      ActionKind = "restart_task"
)

const (
	defaultTaskRestartPath      = "/connectors/%s/tasks/%d/restart"
	defaultConnectorRestartPath = "/connectors/%s/restart?includeTasks=true&onlyFailed=true"
)

func DetermineActionsForConnector(
	connectorStatus status.ConnectorStatus,
	restartTasks bool,
	logger *slog.Logger,
) []RemediationAction {
	state := connectorStatus.Connector.State
	if strings.EqualFold(state, "FAILED") {
		action := RemediationAction{ConnectorName: connectorStatus.Name, Kind: RestartConnector}
		action.Logger(logger).Debug("remediation action determined")
		return []RemediationAction{action}
	}
	running := strings.EqualFold(state, "RUNNING")
	if !running {
		logger.Debug("connector is not eligible for remediation", "connector", connectorStatus.Name, "state", state)
	}
	var actions []RemediationAction
	for _, task := range connectorStatus.Tasks {
		if !strings.EqualFold(task.State, "FAILED") {
			continue
		}
		action := RemediationAction{ConnectorName: connectorStatus.Name, Kind: RestartTask, TaskID: task.ID}
		switch {
		case !running:
			action.Logger(logger).Debug("task restart skipped because the connector is not running", "state", state,
				"decision", "skip", "reason", "connector_not_running")
		case !restartTasks:
			action.Logger(logger).Debug("task restart skipped because failed task restarts are disabled",
				"decision", "skip", "reason", "task_restarts_disabled")
		default:
			action.Logger(logger).Debug("remediation action determined")
			actions = append(actions, action)
		}
	}
	return actions
}

func generateRemediationActionURL(connect requests.ConnectAPI, action RemediationAction) (string, error) {
	switch action.Kind {
	case RestartConnector:
		return connect.BaseURL + fmt.Sprintf(defaultConnectorRestartPath, url.PathEscape(action.ConnectorName)), nil
	case RestartTask:
		return connect.BaseURL + fmt.Sprintf(defaultTaskRestartPath, url.PathEscape(action.ConnectorName), action.TaskID), nil
	default:
		return "", fmt.Errorf("unsupported remediation action %q for connector %q and task %d",
			action.Kind, action.ConnectorName, action.TaskID)
	}
}

func TakeAction(ctx context.Context, remediationAction RemediationAction, connect requests.ConnectAPI, logger *slog.Logger) (RemediationActionResult, error) {
	requestURL, err := generateRemediationActionURL(connect, remediationAction)
	if err != nil {
		return RemediationActionResult{
			RequestAttempted: false,
		}, err
	}

	logger = remediationAction.Logger(logger)
	requestMessage := "requesting connector restart"
	if remediationAction.Kind == RestartTask {
		requestMessage = "requesting task restart"
	}
	logger.Info(requestMessage)
	return makeActionRequest(ctx, connect, requestURL)
}

func makeActionRequest(ctx context.Context, connect requests.ConnectAPI, requestURL string) (RemediationActionResult, error) {
	result := RemediationActionResult{}

	request, err := connect.NewRequest(
		ctx,
		http.MethodPost,
		requestURL,
	)

	if err != nil {
		result.RequestAttempted = false
		return result, fmt.Errorf("create remediation request for %q: %w", requestURL, err)
	}

	result.RequestAttempted = true
	result.AttemptedAt = time.Now()
	response, err := connect.HTTPClient.Do(request)

	if err != nil {
		return result, fmt.Errorf("send remediation request to %q: %w", requestURL, err)
	}

	defer response.Body.Close()

	result.StatusCode = response.StatusCode

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return result, fmt.Errorf("remediation request to %q returned unexpected HTTP status: %s", requestURL, response.Status)
	}

	return result, nil
}
