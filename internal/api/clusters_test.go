package api

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
	"github.com/Entropic-Works/kafka-connect-healer/internal/connectcluster"
	"github.com/Entropic-Works/kafka-connect-healer/internal/poll"
)

func TestClusterRoutesOverHTTP(t *testing.T) {
	configuration := config.DefaultConfiguration()
	configuration.PollingBehavior.Interval = config.Duration(time.Hour)
	server := newTestServer(t, config.NewManager(configuration))
	baseURL := startTestServer(t, server)
	client := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	clusterPath := "/clusters/" + url.PathEscape("production/eu west")
	for _, test := range []struct {
		method     string
		path       string
		body       string
		status     int
		location   string
		exclusions *connectcluster.ExclusionsConfiguration
		dryRun     bool
	}{
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK},
		{method: http.MethodPut, path: clusterPath, body: `{"host":"localhost","port":"8083","exclusions":{"classes":["SinkConnector"]}}`, status: http.StatusBadRequest},
		{method: http.MethodPut, path: clusterPath, body: `{"host":"localhost","port":"8083","tls":{"https":true}}`, status: http.StatusCreated, location: clusterPath},
		{method: http.MethodPut, path: clusterPath, body: `{"host":"localhost","port":"8083","tls":{"https":true}}`, status: http.StatusNoContent},
		{method: http.MethodPut, path: clusterPath + "/start", status: http.StatusNoContent},
		{method: http.MethodPut, path: clusterPath + "/stop", status: http.StatusNoContent},
		{method: http.MethodPut, path: clusterPath + "/stop", status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":true,"exclusions":{"names":["source"],"classes":["SinkConnector"]}}`, status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"exclusions":{"names":["other"]}}`, status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{}`, status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":null}`, status: http.StatusBadRequest},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":"false"}`, status: http.StatusBadRequest},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"exclusions":{"names":null}}`, status: http.StatusBadRequest},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"host":"replacement.local"}`, status: http.StatusBadRequest},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":false,"exclusions":{"names":["source"],"classes":[" "]}}`, status: http.StatusBadRequest},
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK, dryRun: true, exclusions: &connectcluster.ExclusionsConfiguration{Names: []string{"other"}, Classes: []string{"SinkConnector"}}},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":false}`, status: http.StatusNoContent},
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK, exclusions: &connectcluster.ExclusionsConfiguration{Names: []string{"other"}, Classes: []string{"SinkConnector"}}},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"exclusions":{"names":[]}}`, status: http.StatusNoContent},
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK, exclusions: &connectcluster.ExclusionsConfiguration{Classes: []string{"SinkConnector"}}},
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK},
		{method: http.MethodPut, path: clusterPath, body: `{"host":"replacement.local","port":"8084"}`, status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"exclusions":{"names":["keep-out"]}}`, status: http.StatusNoContent},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":true,"exclusions":{"names":["other"],"classes":["SinkConnector"]}}`, status: http.StatusBadRequest},
		{method: http.MethodGet, path: "/clusters", status: http.StatusOK, exclusions: &connectcluster.ExclusionsConfiguration{Names: []string{"keep-out"}}},
		{method: http.MethodPut, path: clusterPath + "/start", status: http.StatusNoContent},
		{method: http.MethodPut, path: clusterPath + "/start", status: http.StatusNoContent},
		{method: http.MethodPut, path: clusterPath + "/stop", status: http.StatusNoContent},
		{method: http.MethodDelete, path: clusterPath, status: http.StatusNoContent},
		{method: http.MethodDelete, path: clusterPath, status: http.StatusNotFound},
		{method: http.MethodPatch, path: clusterPath + "/config", body: `{"dryRun":true}`, status: http.StatusNotFound},
		{method: http.MethodPut, path: clusterPath + "/start", status: http.StatusNotFound},
		{method: http.MethodPut, path: clusterPath + "/stop", status: http.StatusNotFound},
		{method: http.MethodPost, path: clusterPath + "/start", status: http.StatusMethodNotAllowed},
		{method: http.MethodGet, path: clusterPath + "/stop", status: http.StatusMethodNotAllowed},
		{method: http.MethodPut, path: clusterPath + "/pause", status: http.StatusNotFound},
		{method: http.MethodPost, path: "/clusters", status: http.StatusMethodNotAllowed},
		{method: http.MethodGet, path: clusterPath, status: http.StatusMethodNotAllowed},
	} {
		request, err := http.NewRequest(test.method, baseURL+test.path, strings.NewReader(test.body))
		if err != nil {
			t.Fatal(err)
		}
		if test.body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		body, readError := io.ReadAll(response.Body)
		response.Body.Close()
		if readError != nil {
			t.Fatal(readError)
		}
		if response.StatusCode != test.status || response.Header.Get("Location") != test.location {
			t.Fatalf("%s %s = %d, Location %q, body %s", test.method, test.path, response.StatusCode, response.Header.Get("Location"), body)
		}
		if test.method == http.MethodGet && test.status == http.StatusOK {
			var definitions map[string]connectcluster.Configuration
			if err := json.Unmarshal(body, &definitions); err != nil {
				t.Fatal(err)
			}
			if response.Header.Get("Cache-Control") != "no-store" {
				t.Fatal("cluster definitions can be cached")
			}
			definition := definitions["production/eu west"]
			if definition.DryRun != test.dryRun {
				t.Fatalf("expected dryRun=%t in %s", test.dryRun, body)
			}
			got := definition.Exclusions
			if test.exclusions != nil && (!slices.Equal(got.Names, test.exclusions.Names) || !slices.Equal(got.Classes, test.exclusions.Classes)) {
				t.Fatalf("expected exclusions %+v in %s", *test.exclusions, body)
			}
		}
	}
}

func TestClusterRouteAuthenticationPreventsChanges(t *testing.T) {
	for _, operation := range []struct{ method, path string }{
		{http.MethodGet, "/clusters"},
		{http.MethodPut, "/clusters/production"},
		{http.MethodPatch, "/clusters/production/config"},
		{http.MethodDelete, "/clusters/production"},
		{http.MethodPut, "/clusters/production/start"},
		{http.MethodPut, "/clusters/production/stop"},
	} {
		t.Run(operation.method+" "+operation.path, func(t *testing.T) {
			configuration := config.DefaultConfiguration()
			configuration.PollingBehavior.Interval = config.Duration(time.Hour)
			configuration.APIConfig.AuthConfig = config.AuthConfiguration{Enabled: true, Username: "user", Password: "secret"}
			configurationManager := config.NewManager(configuration)
			clusterManager, err := poll.NewClusterManager(t.Context(), configurationManager,
				map[string]connectcluster.Configuration{"production": connectcluster.DefaultConfiguration()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(clusterManager.Close)
			server := NewServer(Components{ConfigurationManager: configurationManager, ClusterManager: clusterManager})
			for _, authenticated := range []bool{false, true} {
				body := `{"host":"replacement.local","port":"8084"}`
				if operation.method == http.MethodPatch {
					body = `{"dryRun":true}`
				}
				request := httptest.NewRequest(operation.method, operation.path, strings.NewReader(body))
				request.Header.Set("Content-Type", "application/json")
				if authenticated {
					request.SetBasicAuth("user", "secret")
				}
				response := httptest.NewRecorder()
				server.Handler.ServeHTTP(response, request)
				if !authenticated {
					if response.Code != http.StatusUnauthorized || !reflect.DeepEqual(clusterManager.GetClusters()["production"], connectcluster.DefaultConfiguration()) {
						t.Fatal("unauthenticated cluster request was allowed or changed configuration")
					}
				} else if response.Code != http.StatusOK && response.Code != http.StatusNoContent {
					t.Fatalf("authenticated %s = %d: %s", operation.method, response.Code, response.Body.String())
				}
			}
		})
	}
}
