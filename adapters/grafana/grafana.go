// Package grafana registers Grafana data source and dashboard attachment tasks.
package grafana

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"example.com/inference-orchestrator/adapters/internal/taskjson"
	"example.com/inference-orchestrator/contract"
)

const (
	DataSourceTask = "grafana.datasource.ensure"
	DashboardTask  = "grafana.dashboard.ensure"
)

// GrafanaRef resolves to one Grafana instance and organization at the deployment.
type DataSourceRequest struct {
	GrafanaRef    string `json:"grafanaRef"`
	DataSourceUID string `json:"dataSourceUID"`
	PrometheusRef string `json:"prometheusRef"`
}

type DataSourceEvidence struct {
	Observed DataSourceRequest `json:"observed"`
	Type     string            `json:"type"`
	QueryOK  bool              `json:"queryOK"` // A query through this Grafana data source succeeded.
}

type DataSourceBinder interface {
	EnsureDataSource(context.Context, DataSourceRequest) (DataSourceEvidence, error)
}

func RegisterDataSource(r contract.Registrar, b DataSourceBinder) error {
	if r == nil || b == nil {
		return errors.New("注册数据源任务需要 Registrar 和 DataSourceBinder")
	}
	return r.Register(DataSourceTask, taskjson.Handler(func(ctx context.Context, req DataSourceRequest) (DataSourceEvidence, error) {
		if blank(req.GrafanaRef, req.DataSourceUID, req.PrometheusRef) {
			return DataSourceEvidence{}, errors.New("缺少 Grafana、数据源 UID 或 Prometheus 引用")
		}
		e, err := b.EnsureDataSource(ctx, req)
		if err == nil && (e.Observed != req || e.Type != "prometheus" || !e.QueryOK) {
			err = errors.New("数据源绑定与声明不一致或 Grafana 查询未通过")
		}
		return e, err
	}))
}

type DashboardTarget struct {
	GrafanaRef    string `json:"grafanaRef"`
	DashboardUID  string `json:"dashboardUID"`
	TemplateRef   string `json:"templateRef"` // Versioned dashboard template resolved by the binder.
	DataSourceUID string `json:"dataSourceUID"`
	ClusterRef    string `json:"clusterRef"` // Cluster and node used to probe the panel queries.
	NodeName      string `json:"nodeName"`
}

type DashboardRequest struct {
	Target   DashboardTarget `json:"target"`
	PanelIDs []int           `json:"panelIDs"`
}

type PanelEvidence struct {
	DataSourceUID string `json:"dataSourceUID"`
	SampleCount   int    `json:"sampleCount"`
}

type DashboardEvidence struct {
	Observed DashboardTarget       `json:"observed"`
	Panels   map[int]PanelEvidence `json:"panels"` // Keyed by panel ID from the saved dashboard.
}

type DashboardBinder interface {
	EnsureDashboard(context.Context, DashboardRequest) (DashboardEvidence, error)
}

func RegisterDashboard(r contract.Registrar, b DashboardBinder) error {
	if r == nil || b == nil {
		return errors.New("注册仪表盘任务需要 Registrar 和 DashboardBinder")
	}
	return r.Register(DashboardTask, taskjson.Handler(func(ctx context.Context, req DashboardRequest) (DashboardEvidence, error) {
		t := req.Target
		if blank(t.GrafanaRef, t.DashboardUID, t.TemplateRef, t.DataSourceUID, t.ClusterRef, t.NodeName) || len(req.PanelIDs) == 0 {
			return DashboardEvidence{}, errors.New("需要完整的仪表盘目标和至少一个面板 ID")
		}
		seen := make(map[int]bool, len(req.PanelIDs))
		for _, id := range req.PanelIDs {
			if id < 1 || seen[id] {
				return DashboardEvidence{}, fmt.Errorf("无效或重复的面板 ID %d", id)
			}
			seen[id] = true
		}
		call := req
		call.PanelIDs = slices.Clone(req.PanelIDs)
		e, err := b.EnsureDashboard(ctx, call)
		if err != nil {
			return DashboardEvidence{}, err
		}
		if e.Observed != t {
			return DashboardEvidence{}, errors.New("实际仪表盘、模板、数据源或验收节点与声明不符")
		}
		for _, id := range req.PanelIDs {
			panel := e.Panels[id]
			if panel.DataSourceUID != t.DataSourceUID || panel.SampleCount < 1 {
				return DashboardEvidence{}, fmt.Errorf("面板 %d 数据源不符或查不到样本", id)
			}
		}
		return e, nil
	}))
}

func blank(fields ...string) bool {
	for _, field := range fields {
		if strings.TrimSpace(field) == "" {
			return true
		}
	}
	return false
}
