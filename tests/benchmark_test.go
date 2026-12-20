package integration_test

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	task "example.com/inference-orchestrator"
)

// 固定 JuiceFS 示例的依赖和各节点输入字节数，避免适配器配置变化影响跨版本对照。
func juiceFSBenchmarkGraph() task.Graph {
	node := func(id, kind string, size int, needs ...string) task.Node {
		input := json.RawMessage(`"` + strings.Repeat("x", size-2) + `"`)
		return task.Node{ID: id, Task: "juicefs.enterprise." + kind, Input: input, Needs: needs}
	}
	return task.Graph{Nodes: []task.Node{
		node("mount", "mount.ensure", 367),
		node("connect", "network.connectivity", 260),
		node("bandwidth", "network.bandwidth", 286, "connect"),
		node("publish", "groups-copy.publish", 173, "bandwidth"),
		node("small-published", "readback.small-files", 764, "mount", "publish"),
		node("large-published", "readback.large-file", 830, "mount", "publish"),
		node("warmup", "cache.warmup", 246, "small-published", "large-published"),
		node("small-warm", "readback.small-files", 804, "warmup"),
		node("large-warm", "readback.large-file", 870, "warmup"),
	}}
}

// BenchmarkExecutor 只测 Run，保留图编译、调度和报告，所有 Handler 都立即返回。
func BenchmarkExecutor(b *testing.B) {
	var independent task.Graph
	for i := 0; i < 128; i++ {
		independent.Nodes = append(independent.Nodes, task.Node{ID: strconv.Itoa(i), Task: "noop"})
	}
	juice := juiceFSBenchmarkGraph()
	var registry task.Registry
	seen := make(map[string]bool)
	for _, graph := range []task.Graph{independent, juice} {
		for _, n := range graph.Nodes {
			if seen[n.Task] {
				continue
			}
			seen[n.Task] = true
			if err := registry.Register(n.Task, func(context.Context, json.RawMessage) (json.RawMessage, error) {
				return nil, nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name             string
		graph            task.Graph
		limit            int
		policy, parallel bool
	}{
		{"Independent128/Limit1", independent, 1, false, false},
		{"Independent128/Limit16", independent, 16, false, false},
		{"Independent128/Policy16", independent, 16, true, false},
		{"Independent128/SharedPolicy16", independent, 16, true, true},
		{"JuiceFS/Limit4", juice, 4, false, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var e *task.Executor
			var err error
			if tc.policy {
				budget := &userBudget{free: map[string]int{"noop": tc.limit}, changed: make(chan struct{})}
				e, err = task.NewExecutorWithPolicy(&registry, budget)
			} else {
				e, err = task.NewExecutor(&registry, tc.limit)
			}
			if err != nil {
				b.Fatal(err)
			}
			run := func() {
				report, err := e.Run(context.Background(), tc.graph)
				if err != nil || len(report) != len(tc.graph.Nodes) {
					b.Errorf("results=%d err=%v", len(report), err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			if tc.parallel {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						run()
					}
				})
			} else {
				for i := 0; i < b.N; i++ {
					run()
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(len(tc.graph.Nodes)), "ns/node")
		})
	}
}
