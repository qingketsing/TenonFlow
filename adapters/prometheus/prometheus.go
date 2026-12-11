// Package prometheus registers scrape target attachment and metric acceptance.
package prometheus

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"example.com/inference-orchestrator/adapters/internal/taskjson"
	"example.com/inference-orchestrator/contract"
)

const ScrapeTask = "prometheus.scrape.ensure"

// Target identifies the exporter in the deployment and its final Prometheus target labels.
type Target struct {
	PrometheusRef string `json:"prometheusRef"`
	ClusterRef    string `json:"clusterRef"`
	NodeName      string `json:"nodeName"`
	Exporter      string `json:"exporter"` // dcgm, nvme or node
	Job           string `json:"job"`
	Instance      string `json:"instance"`
}

type ScrapeRequest struct {
	Target        Target            `json:"target"`
	MatchLabels   map[string]string `json:"matchLabels,omitempty"` // Extra series labels, e.g. cluster and node.
	Metrics       []string          `json:"metrics"`
	MaxAgeSeconds int               `json:"maxAgeSeconds"`
}

// Timestamp is the source sample timestamp, not the evaluation time of an instant query.
type Sample struct {
	Labels    map[string]string `json:"labels"`
	Timestamp time.Time         `json:"timestamp"`
	Value     *float64          `json:"value"`
}

type ScrapeEvidence struct {
	Observed     Target            `json:"observed"`
	Healthy      bool              `json:"healthy"`
	LastScrapeAt time.Time         `json:"lastScrapeAt"`
	Samples      map[string]Sample `json:"samples"` // One observed series per requested metric.
}

// Scraper attaches or reuses the target. It returns evidence read back from Prometheus.
type Scraper interface {
	EnsureScrape(context.Context, ScrapeRequest) (ScrapeEvidence, error)
}

func RegisterScrape(r contract.Registrar, s Scraper) error {
	if r == nil || s == nil {
		return errors.New("注册抓取任务需要 Registrar 和 Scraper")
	}
	return r.Register(ScrapeTask, taskjson.Handler(func(ctx context.Context, req ScrapeRequest) (ScrapeEvidence, error) {
		if err := req.validate(); err != nil {
			return ScrapeEvidence{}, err
		}
		call := req
		call.Metrics = slices.Clone(req.Metrics)
		call.MatchLabels = maps.Clone(req.MatchLabels)
		result, err := s.EnsureScrape(ctx, call)
		if err == nil {
			err = result.verify(req, time.Now())
		}
		return result, err
	}))
}

func (r ScrapeRequest) validate() error {
	t := r.Target
	for _, field := range []string{t.PrometheusRef, t.ClusterRef, t.NodeName, t.Job, t.Instance} {
		if strings.TrimSpace(field) == "" {
			return errors.New("缺少 Prometheus、集群、节点、job 或 instance")
		}
	}
	switch t.Exporter {
	case "dcgm", "nvme", "node":
	default:
		return fmt.Errorf("未知 exporter %q", t.Exporter)
	}
	if r.MaxAgeSeconds <= 0 || len(r.Metrics) == 0 {
		return errors.New("需要正数 maxAgeSeconds 和至少一个业务指标")
	}
	for key, value := range r.MatchLabels {
		if key == "job" || key == "instance" || key == "__name__" || strings.TrimSpace(key) == "" || value == "" {
			return fmt.Errorf("无效的补充标签 %q", key)
		}
	}
	seen := make(map[string]bool, len(r.Metrics))
	for _, metric := range r.Metrics {
		if strings.TrimSpace(metric) == "" || metric == "up" || seen[metric] {
			return fmt.Errorf("无效或重复的验收指标 %q", metric)
		}
		seen[metric] = true
	}
	return nil
}

func (e ScrapeEvidence) verify(r ScrapeRequest, now time.Time) error {
	if e.Observed != r.Target || !e.Healthy {
		return errors.New("目标不匹配或抓取不健康")
	}
	fresh := func(t time.Time) bool {
		return !t.IsZero() && !t.After(now) && now.Sub(t).Seconds() <= float64(r.MaxAgeSeconds)
	}
	if !fresh(e.LastScrapeAt) {
		return errors.New("最近抓取时间不在验收窗口内")
	}
	for _, metric := range r.Metrics {
		s, ok := e.Samples[metric]
		if !ok || !fresh(s.Timestamp) || s.Value == nil || math.IsNaN(*s.Value) || math.IsInf(*s.Value, 0) {
			return fmt.Errorf("指标 %q 缺少有效的新样本", metric)
		}
		if s.Labels["__name__"] != metric || s.Labels["job"] != r.Target.Job || s.Labels["instance"] != r.Target.Instance {
			return fmt.Errorf("指标 %q 的序列标签与目标不符", metric)
		}
		for key, value := range r.MatchLabels {
			if s.Labels[key] != value {
				return fmt.Errorf("指标 %q 的 %q 标签与声明不符", metric, key)
			}
		}
	}
	return nil
}
