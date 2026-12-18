package kafkaconn

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"sync"
)

// connectListLimit caps how many connectors one Connect cluster may report
// before listing is refused (each connector costs status/config/topics calls).
const connectListLimit = 2000

// ConnectClusterOverview mirrors kafbat's Connect model with withStats=true:
// worker version plus connector/task counts and failure counts.
type ConnectClusterOverview struct {
	Name                  string `json:"name"`
	URL                   string `json:"url"`
	Version               string `json:"version,omitempty"`
	Commit                string `json:"commit,omitempty"`
	KafkaClusterID        string `json:"kafkaClusterId,omitempty"`
	ConnectorsCount       int    `json:"connectorsCount"`
	FailedConnectorsCount int    `json:"failedConnectorsCount"`
	TasksCount            int    `json:"tasksCount"`
	FailedTasksCount      int    `json:"failedTasksCount"`
	Error                 string `json:"error,omitempty"`
}

// ConnectOverviewConnector is one row of the all-clusters connector list
// (kafbat FullConnectorInfo): the connector plus its cluster and task counts.
type ConnectOverviewConnector struct {
	ConnectConnector
	Cluster          string `json:"cluster"`
	TasksCount       int    `json:"tasksCount"`
	FailedTasksCount int    `json:"failedTasksCount"`
}

// connectClientFor builds a REST client for one configured cluster, routed
// through the connection's proxy when the host supplied one.
func (e *connEntry) connectClientFor(cluster ConnectCluster) (*connectClient, error) {
	client, err := newConnectClient(cluster, e.secrets.ConnectCredentials[cluster.Name])
	if err != nil {
		return nil, err
	}
	if e.target.Proxy != nil {
		dialer, dialErr := e.runtimeProxyDialer(nil)
		if dialErr != nil {
			client.http.CloseIdleConnections()
			return nil, errors.New("Kafka Connect proxy route is invalid")
		}
		client.http.Transport.(*http.Transport).DialContext = dialer
	}
	return client, nil
}

// listConnectors fetches every connector with status, config-derived fields
// and topics, eight at a time, sorted by name.
func (c *connectClient) listConnectors(ctx context.Context) ([]ConnectConnector, error) {
	names := []string{}
	if err := c.request(ctx, "GET", "/connectors", nil, &names); err != nil {
		return nil, err
	}
	if len(names) > connectListLimit {
		return nil, errors.New("Kafka Connect has more than 2000 connectors; narrow the configured cluster")
	}
	rows := make([]ConnectConnector, len(names))
	var wg sync.WaitGroup
	jobs := make(chan int)
	for i := 0; i < min(8, len(names)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				rows[index] = c.connector(ctx, names[index])
			}
		}()
	}
	for i := range names {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	return rows, nil
}

// summarizeConnectors fills the cluster counters and returns overview rows.
// A connector counts as failed when its own state is FAILED or it could not
// be read; a task counts as failed when its state is FAILED.
func summarizeConnectors(overview *ConnectClusterOverview, connectors []ConnectConnector) []ConnectOverviewConnector {
	rows := make([]ConnectOverviewConnector, 0, len(connectors))
	for _, connector := range connectors {
		row := ConnectOverviewConnector{ConnectConnector: connector, Cluster: overview.Name, TasksCount: len(connector.Tasks)}
		for _, task := range connector.Tasks {
			if task.State == "FAILED" {
				row.FailedTasksCount++
			}
		}
		overview.ConnectorsCount++
		if connector.State == "FAILED" || connector.Error != "" {
			overview.FailedConnectorsCount++
		}
		overview.TasksCount += row.TasksCount
		overview.FailedTasksCount += row.FailedTasksCount
		rows = append(rows, row)
	}
	return rows
}

// connectOverview implements kafka/connect/overview: every configured Connect
// cluster with stats and the connectors of all clusters in one list. A cluster
// that cannot be reached reports its error and does not fail the others.
func connectOverview(ctx context.Context, entry *connEntry) (map[string]any, error) {
	clusters := entry.profile.ConnectClusters
	overviews := make([]ConnectClusterOverview, len(clusters))
	perCluster := make([][]ConnectOverviewConnector, len(clusters))
	var wg sync.WaitGroup
	for i, cluster := range clusters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			overview := ConnectClusterOverview{Name: cluster.Name, URL: cluster.URL}
			defer func() { overviews[i] = overview }()
			client, err := entry.connectClientFor(cluster)
			if err != nil {
				overview.Error = err.Error()
				return
			}
			defer client.http.CloseIdleConnections()
			cctx, cancel := context.WithTimeout(ctx, adminTimeout)
			defer cancel()
			var version struct {
				Version        string `json:"version"`
				Commit         string `json:"commit"`
				KafkaClusterID string `json:"kafka_cluster_id"`
			}
			if err := client.request(cctx, "GET", "/", nil, &version); err != nil {
				overview.Error = err.Error()
				return
			}
			overview.Version, overview.Commit, overview.KafkaClusterID = version.Version, version.Commit, version.KafkaClusterID
			connectors, err := client.listConnectors(cctx)
			if err != nil {
				overview.Error = err.Error()
				return
			}
			perCluster[i] = summarizeConnectors(&overview, connectors)
		}()
	}
	wg.Wait()
	connectors := []ConnectOverviewConnector{}
	for _, rows := range perCluster {
		connectors = append(connectors, rows...)
	}
	sort.SliceStable(connectors, func(i, j int) bool {
		if connectors[i].Cluster != connectors[j].Cluster {
			return connectors[i].Cluster < connectors[j].Cluster
		}
		return connectors[i].Name < connectors[j].Name
	})
	return map[string]any{"clusters": overviews, "connectors": connectors}, nil
}
