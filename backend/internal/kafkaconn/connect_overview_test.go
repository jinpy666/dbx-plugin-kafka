package kafkaconn

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"io.dbx.kafka.plugin/internal/lifecycle"
)

func TestConnectOverviewAggregatesClustersAndIsolatesFailures(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/":
			fmt.Fprint(w, `{"version":"4.3.1","commit":"abc","kafka_cluster_id":"kc-1"}`)
		case "/connectors":
			fmt.Fprint(w, `["sink-a","source-b"]`)
		case "/connectors/sink-a/status":
			fmt.Fprint(w, `{"type":"sink","connector":{"state":"RUNNING","worker_id":"w1"},"tasks":[{"id":0,"state":"RUNNING"},{"id":1,"state":"FAILED","trace":"java.lang.IllegalStateException: hidden-pass"}]}`)
		case "/connectors/source-b/status":
			fmt.Fprint(w, `{"type":"source","connector":{"state":"FAILED","worker_id":"w2"},"tasks":[]}`)
		case "/connectors/sink-a/config":
			fmt.Fprint(w, `{"connector.class":"org.example.SinkA","topics":"orders","password":"hidden-pass"}`)
		case "/connectors/source-b/config":
			fmt.Fprint(w, `{"connector.class":"org.example.SourceB","topic":"audit"}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer healthy.Close()
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) }))
	defer denied.Close()

	s := NewService()
	t.Cleanup(s.CloseAll)
	clusters, _ := json.Marshal([]ConnectCluster{{Name: "main", URL: healthy.URL, Auth: "none"}, {Name: "dr", URL: denied.URL, Auth: "none"}})
	if err := s.Connect(&lifecycle.Params{Connection: lifecycle.Connection{ID: "test", ExternalConfig: map[string]any{
		"bootstrap_servers": "localhost:9092", "connect_clusters": string(clusters), "read_only": true,
	}}}); err != nil {
		t.Fatal(err)
	}
	// Read-only profiles must still see the overview: it never writes.
	result, err := s.ConnectCall(context.Background(), "kafka/connect/overview", ConnectRequest{ConnectionID: "test"})
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(result)
	if strings.Contains(string(data), "hidden-pass") {
		t.Fatal("overview leaked a connector secret")
	}
	payload := result.(map[string]any)
	overviews := payload["clusters"].([]ConnectClusterOverview)
	if len(overviews) != 2 {
		t.Fatalf("clusters=%+v", overviews)
	}
	main, dr := overviews[0], overviews[1]
	if main.Name != "main" || main.Version != "4.3.1" || main.KafkaClusterID != "kc-1" || main.Error != "" {
		t.Fatalf("main=%+v", main)
	}
	if main.ConnectorsCount != 2 || main.FailedConnectorsCount != 1 || main.TasksCount != 2 || main.FailedTasksCount != 1 {
		t.Fatalf("main counts=%+v", main)
	}
	if dr.Name != "dr" || !strings.Contains(dr.Error, "401") || dr.ConnectorsCount != 0 {
		t.Fatalf("dr=%+v", dr)
	}
	rows := payload["connectors"].([]ConnectOverviewConnector)
	if len(rows) != 2 || rows[0].Name != "sink-a" || rows[0].Cluster != "main" || rows[0].ConnectorClass != "org.example.SinkA" {
		t.Fatalf("rows=%+v", rows)
	}
	if rows[0].TasksCount != 2 || rows[0].FailedTasksCount != 1 || rows[1].Topics[0] != "audit" {
		t.Fatalf("row counts=%+v", rows)
	}
}

func TestConnectOverviewWithoutClusters(t *testing.T) {
	s := NewService()
	t.Cleanup(s.CloseAll)
	if err := s.Connect(&lifecycle.Params{Connection: lifecycle.Connection{ID: "test", ExternalConfig: map[string]any{"bootstrap_servers": "localhost:9092"}}}); err != nil {
		t.Fatal(err)
	}
	result, err := s.ConnectCall(context.Background(), "kafka/connect/overview", ConnectRequest{ConnectionID: "test"})
	if err != nil {
		t.Fatal(err)
	}
	payload := result.(map[string]any)
	if len(payload["clusters"].([]ConnectClusterOverview)) != 0 || len(payload["connectors"].([]ConnectOverviewConnector)) != 0 {
		t.Fatalf("payload=%+v", payload)
	}
}
