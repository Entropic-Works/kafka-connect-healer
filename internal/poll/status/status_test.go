package status

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestMapConnectorStatusResponse(t *testing.T) {
	response := &http.Response{
		Body: io.NopCloser(strings.NewReader(`{
			"FileStreamSinkConnectorConnector_0": {
				"info": {"name": "FileStreamSinkConnectorConnector_0", "config": {"connector.class": "FileStreamSinkConnector"}},
				"status": {
					"name": "FileStreamSinkConnectorConnector_0",
					"connector": {"state": "RUNNING", "worker_id": "10.0.0.162:8083"},
					"tasks": [{"id": 0, "state": "RUNNING", "worker_id": "10.0.0.162:8083"}],
					"type": "sink"
				}
			}
		}`)),
	}

	connectorStatuses, err := mapConnectorStatusResponse(response)
	if err != nil {
		t.Fatalf("mapConnectorStatusResponse() error = %v", err)
	}

	status, ok := connectorStatuses["FileStreamSinkConnectorConnector_0"]
	if !ok {
		t.Fatal("connector status was not mapped")
	}
	if status.ConnectorClass != "FileStreamSinkConnector" {
		t.Fatalf("connector class = %q, want FileStreamSinkConnector", status.ConnectorClass)
	}

	if status.Connector.State != "RUNNING" || status.Connector.WorkerID != "10.0.0.162:8083" {
		t.Fatalf("connector status = %#v, want a running connector on 10.0.0.162:8083", status.Connector)
	}

	if len(status.Tasks) != 1 || status.Tasks[0].ID != 0 || status.Tasks[0].WorkerID != "10.0.0.162:8083" {
		t.Fatalf("task statuses = %#v, want one running task", status.Tasks)
	}
}

func TestMapConnectorStatusResponseRejectsInvalidResponses(t *testing.T) {
	for _, body := range []string{
		`null`,
		`{"connector":{}}`,
		`{"connector":{"status":null}}`,
		`{"connector":{"status":{"name":"other","connector":{"state":"RUNNING"}}}}`,
		`{"connector":{"status":{"name":"connector"}}}`,
		`{"connector":{"status":{"name":"connector","connector":{"state":"RUNNING"},"tasks":[{}]}}}`,
		`{"connector":{"status":{"name":"connector","connector":{"state":"RUNNING"},"tasks":[{"id":-1,"state":"FAILED"}]}}}`,
		`{} {}`,
		`{"connector":{},"connector":{}}`,
		`{"connector":{"status":{"name":"first","name":"second"}}}`,
		`{"connector":{"status":{"name":"\ud800"}}}`,
		"{\"connector\":{\"status\":{\"name\":\"\xff\"}}}",
	} {
		t.Run(body, func(t *testing.T) {
			response := &http.Response{Body: io.NopCloser(strings.NewReader(body))}
			statuses, err := mapConnectorStatusResponse(response)
			if err == nil {
				t.Fatal("invalid status response was accepted")
			}
			if statuses != nil {
				t.Fatal("invalid status response returned partial statuses")
			}
		})
	}
}

func TestMapConnectorStatusResponseReportsSafeErrors(t *testing.T) {
	const privateValue = "private-config-value"
	for _, test := range []struct {
		name  string
		body  io.Reader
		want  string
		cause error
	}{
		{
			name:  "timeout",
			body:  iotest.ErrReader(fmt.Errorf("%s: %w", privateValue, context.DeadlineExceeded)),
			want:  "read connector statuses: context deadline exceeded",
			cause: context.DeadlineExceeded,
		},
		{
			name:  "truncated response",
			body:  io.MultiReader(strings.NewReader(`{"connector":`), iotest.ErrReader(io.ErrUnexpectedEOF)),
			want:  "read connector statuses: unexpected EOF",
			cause: io.ErrUnexpectedEOF,
		},
		{
			name: "other response read failure",
			body: iotest.ErrReader(errors.New(privateValue)),
			want: "read connector statuses: response body read failed",
		},
		{
			name: "invalid expanded JSON",
			body: strings.NewReader(`{"connector":{"info":{"config":{"` + privateValue + `":0,"` + privateValue + `":1}}}}`),
			want: "decode connector statuses: invalid response JSON",
		},
		{
			name: "invalid expanded value",
			body: strings.NewReader(`{"connector":{"info":{"config":{"connector.class":["` + privateValue + `"]}}}}`),
			want: "decode connector statuses: invalid response value",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := mapConnectorStatusResponse(&http.Response{Body: io.NopCloser(test.body)})
			if err == nil || err.Error() != test.want {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Fatalf("error = %v, want cause %v", err, test.cause)
			}
		})
	}
}

func TestMapConnectorStatusResponseAcceptsEmptyObject(t *testing.T) {
	response := &http.Response{Body: io.NopCloser(strings.NewReader(`{}`))}
	statuses, err := mapConnectorStatusResponse(response)
	if err != nil || statuses == nil || len(statuses) != 0 {
		t.Fatalf("empty snapshot = %v, %v; want an empty map without error", statuses, err)
	}
}
