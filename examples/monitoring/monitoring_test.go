package monitoring_test

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	task "example.com/inference-orchestrator"
	"example.com/inference-orchestrator/adapters/grafana"
	"example.com/inference-orchestrator/adapters/prometheus"
)

// Each callback corrupts a single observation to exercise the DAG acceptance gates.
type backend struct {
	changeNVMe      func(*prometheus.ScrapeEvidence)
	changeSource    func(*grafana.DataSourceEvidence)
	changeDashboard func(*grafana.DashboardEvidence)
}

func (b backend) EnsureScrape(_ context.Context, r prometheus.ScrapeRequest) (prometheus.ScrapeEvidence, error) {
	now := time.Now().Add(-time.Second)
	e := prometheus.ScrapeEvidence{Observed: r.Target, Healthy: true, LastScrapeAt: now, Samples: map[string]prometheus.Sample{}}
	for _, metric := range r.Metrics {
		labels := maps.Clone(r.MatchLabels)
		if labels == nil {
			labels = make(map[string]string)
		}
		labels["__name__"], labels["job"], labels["instance"] = metric, r.Target.Job, r.Target.Instance
		var value float64 // Zero is a valid observation.
		e.Samples[metric] = prometheus.Sample{Labels: labels, Timestamp: now, Value: &value}
	}
	if r.Target.Exporter == "nvme" && b.changeNVMe != nil {
		b.changeNVMe(&e)
	}
	return e, nil
}

func (b backend) EnsureDataSource(_ context.Context, r grafana.DataSourceRequest) (grafana.DataSourceEvidence, error) {
	e := grafana.DataSourceEvidence{Observed: r, Type: "prometheus", QueryOK: true}
	if b.changeSource != nil {
		b.changeSource(&e)
	}
	return e, nil
}

func (b backend) EnsureDashboard(_ context.Context, r grafana.DashboardRequest) (grafana.DashboardEvidence, error) {
	e := grafana.DashboardEvidence{Observed: r.Target, Panels: map[int]grafana.PanelEvidence{}}
	for _, id := range r.PanelIDs {
		e.Panels[id] = grafana.PanelEvidence{DataSourceUID: r.Target.DataSourceUID, SampleCount: 2}
	}
	if b.changeDashboard != nil {
		b.changeDashboard(&e)
	}
	return e, nil
}

func loadJSON(t *testing.T, file string, result any) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, result); err != nil {
		t.Fatal(err)
	}
}

func TestMonitoringGraph(t *testing.T) {
	var graph task.Graph
	loadJSON(t, "monitoring.graph.json", &graph)
	for _, tc := range []struct {
		name, failed string
		backend      backend
	}{
		{name: "ready"},
		{"unhealthy exporter", "scrape-nvme", backend{changeNVMe: func(e *prometheus.ScrapeEvidence) { e.Healthy = false }}},
		{"missing metric", "scrape-nvme", backend{changeNVMe: func(e *prometheus.ScrapeEvidence) { clear(e.Samples) }}},
		{"old sample despite new scrape", "scrape-nvme", backend{changeNVMe: func(e *prometheus.ScrapeEvidence) {
			s := e.Samples["nvme_temperature"]
			s.Timestamp = time.Now().Add(-time.Hour)
			e.Samples["nvme_temperature"] = s
		}}},
		{"other node", "scrape-nvme", backend{changeNVMe: func(e *prometheus.ScrapeEvidence) {
			e.Samples["nvme_temperature"].Labels["node"] = "worker-b"
		}}},
		{"wrong Prometheus", "bind-datasource", backend{changeSource: func(e *grafana.DataSourceEvidence) {
			e.Observed.PrometheusRef = "another-prom"
		}}},
		{"data source unreachable", "bind-datasource", backend{changeSource: func(e *grafana.DataSourceEvidence) { e.QueryOK = false }}},
		{"missing panel", "attach-dashboard", backend{changeDashboard: func(e *grafana.DashboardEvidence) { delete(e.Panels, 2) }}},
		{"wrong panel source", "attach-dashboard", backend{changeDashboard: func(e *grafana.DashboardEvidence) {
			e.Panels[2] = grafana.PanelEvidence{DataSourceUID: "another-source", SampleCount: 1}
		}}},
		{"empty panel", "attach-dashboard", backend{changeDashboard: func(e *grafana.DashboardEvidence) {
			e.Panels[2] = grafana.PanelEvidence{DataSourceUID: e.Observed.DataSourceUID}
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r task.Registry
			if err := prometheus.RegisterScrape(&r, tc.backend); err != nil {
				t.Fatal(err)
			}
			if err := grafana.RegisterDataSource(&r, tc.backend); err != nil {
				t.Fatal(err)
			}
			if err := grafana.RegisterDashboard(&r, tc.backend); err != nil {
				t.Fatal(err)
			}
			exec, err := task.NewExecutor(&r, 4)
			if err != nil {
				t.Fatal(err)
			}
			report, err := exec.Run(context.Background(), graph)
			if (err == nil) != (tc.failed == "") {
				t.Fatalf("unexpected run error: %v", err)
			}
			for _, id := range []string{"scrape-dcgm", "scrape-nvme", "scrape-node", "bind-datasource", "attach-dashboard"} {
				want := task.Succeeded
				if id == tc.failed {
					want = task.Failed
				} else if tc.failed != "" && id == "attach-dashboard" {
					want = task.Blocked
				}
				if result := report[id]; result.Status != want || (want == task.Succeeded && !json.Valid(result.Output)) {
					t.Errorf("%s: got %+v, want %s", id, result, want)
				}
			}
		})
	}
}

func TestDashboardTemplateMatchesGraph(t *testing.T) {
	var graph task.Graph
	loadJSON(t, "monitoring.graph.json", &graph)
	exporters := make(map[string]prometheus.ScrapeRequest)
	var dashboard grafana.DashboardRequest
	var ds grafana.DataSourceRequest
	for _, node := range graph.Nodes {
		switch node.Task {
		case prometheus.ScrapeTask:
			var r prometheus.ScrapeRequest
			if err := json.Unmarshal(node.Input, &r); err != nil {
				t.Fatal(err)
			}
			exporters[r.Target.Exporter] = r
		case grafana.DashboardTask:
			if err := json.Unmarshal(node.Input, &dashboard); err != nil {
				t.Fatal(err)
			}
			needs := slices.Clone(node.Needs)
			slices.Sort(needs)
			if !slices.Equal(needs, []string{"bind-datasource", "scrape-dcgm", "scrape-node", "scrape-nvme"}) {
				t.Fatalf("unexpected dashboard dependencies: %v", needs)
			}
		case grafana.DataSourceTask:
			if err := json.Unmarshal(node.Input, &ds); err != nil {
				t.Fatal(err)
			}
		}
	}
	var template struct {
		UID    string
		Panels []struct {
			ID      int
			Targets []struct {
				Expr       string
				Datasource struct{ UID string }
			}
		}
	}
	loadJSON(t, dashboard.Target.TemplateRef+".json", &template)
	if template.UID != dashboard.Target.DashboardUID || dashboard.Target.DataSourceUID != ds.DataSourceUID ||
		dashboard.Target.GrafanaRef != ds.GrafanaRef || len(template.Panels) != 3 {
		t.Fatal("dashboard template and graph disagree")
	}
	roles := map[int]string{1: "dcgm", 2: "nvme", 3: "node"}
	for _, p := range template.Panels {
		r := exporters[roles[p.ID]]
		if !slices.Contains(dashboard.PanelIDs, p.ID) || len(p.Targets) != 1 || len(r.Metrics) != 1 ||
			p.Targets[0].Datasource.UID != ds.DataSourceUID || !strings.HasPrefix(p.Targets[0].Expr, r.Metrics[0]+"{") ||
			r.Target.PrometheusRef != ds.PrometheusRef || r.MatchLabels["node"] != dashboard.Target.NodeName ||
			r.MatchLabels["cluster"] != dashboard.Target.ClusterRef {
			t.Fatalf("panel %d does not match its data source and exporter", p.ID)
		}
	}
}
