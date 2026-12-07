package status

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/Entropic-Works/kafka-connect-healer/internal/poll/requests"
)

const defaultConnectorStatusPath = "/connectors?expand=status"

type TaskStatus struct {
	ID       int    `json:"id"`
	State    string `json:"state"`
	WorkerID string `json:"worker_id"`
}

type ConnectorStatus struct {
	Name           string       `json:"name"`
	Connector      WorkerStatus `json:"connector"`
	Tasks          []TaskStatus `json:"tasks"`
	Type           string       `json:"type"`
	ConnectorClass string       `json:"-"`
}

type WorkerStatus struct {
	State    string `json:"state"`
	WorkerID string `json:"worker_id"`
}

func FindConnectorStatuses(
	ctx context.Context,
	connect requests.ConnectAPI,
	includeClass bool,
) (map[string]ConnectorStatus, error) {
	requestURL := connect.BaseURL + defaultConnectorStatusPath
	if includeClass {
		requestURL += "&expand=info"
	}

	request, err := connect.NewRequest(
		ctx,
		http.MethodGet,
		requestURL,
	)

	if err != nil {
		return nil, fmt.Errorf("create connector status request: %w", err)
	}

	response, err := connect.HTTPClient.Do(request)

	if err != nil {
		return nil, fmt.Errorf("retrieve connector statuses: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("retrieve connector statuses: unexpected HTTP status: %s", response.Status)
	}

	return mapConnectorStatusResponse(response)
}

func mapConnectorStatusResponse(response *http.Response) (map[string]ConnectorStatus, error) {
	var responseStatuses map[string]struct {
		Status ConnectorStatus `json:"status"`
		Info   struct {
			Config struct {
				Class string `json:"connector.class"`
			} `json:"config"`
		} `json:"info"`
	}
	if err := json.UnmarshalRead(response.Body, &responseStatuses); err != nil {
		return nil, connectorStatusResponseError(err)
	}
	if responseStatuses == nil {
		return nil, fmt.Errorf("decode connector statuses: expected an object, got null")
	}

	connectorStatuses := make(map[string]ConnectorStatus, len(responseStatuses))
	for name, responseStatus := range responseStatuses {
		if responseStatus.Status.Name != name || responseStatus.Status.Connector.State == "" {
			return nil, fmt.Errorf("decode connector statuses: missing or inconsistent status for connector %q", name)
		}
		for _, task := range responseStatus.Status.Tasks {
			if task.ID < 0 || task.State == "" {
				return nil, fmt.Errorf("decode connector statuses: invalid task status for connector %q", name)
			}
		}
		responseStatus.Status.ConnectorClass = responseStatus.Info.Config.Class
		connectorStatuses[name] = responseStatus.Status
	}

	return connectorStatuses, nil
}

// Expanded connector info can contain credentials. Report the error category
// without including decoder messages that may contain response values.
func connectorStatusResponseError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("read connector statuses: %w", context.Canceled)
	case errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("read connector statuses: %w", io.ErrUnexpectedEOF)
	case errors.Is(err, io.EOF):
		return errors.New("decode connector statuses: empty response")
	}
	if networkError, ok := errors.AsType[net.Error](err); ok && networkError.Timeout() {
		return fmt.Errorf("read connector statuses: %w", context.DeadlineExceeded)
	}
	if _, syntax := errors.AsType[*jsontext.SyntacticError](err); syntax {
		return errors.New("decode connector statuses: invalid response JSON")
	}
	if _, value := errors.AsType[*json.SemanticError](err); value {
		return errors.New("decode connector statuses: invalid response value")
	}
	return errors.New("read connector statuses: response body read failed")
}
