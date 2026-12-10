package enterprise_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	task "example.com/inference-orchestrator"
	"example.com/inference-orchestrator/adapters/juicefs/enterprise"
)

type mounterFunc func(context.Context, enterprise.MountRequest) (enterprise.MountEvidence, error)

func (f mounterFunc) EnsureMounted(ctx context.Context, req enterprise.MountRequest) (enterprise.MountEvidence, error) {
	return f(ctx, req)
}

func TestMountNodeTemplate(t *testing.T) {
	data, err := os.ReadFile("mount.graph.json")
	if err != nil {
		t.Fatal(err)
	}
	var graph task.Graph
	if err := json.Unmarshal(data, &graph); err != nil {
		t.Fatal(err)
	}
	if len(graph.Nodes) != 1 || graph.Nodes[0].Task != enterprise.MountTask {
		t.Fatal("expected one mount node")
	}
	nodeID := graph.Nodes[0].ID
	graph.Nodes = append(graph.Nodes, task.Node{ID: "consumer", Task: "consume", Needs: []string{nodeID}})

	for _, tc := range []struct {
		name      string
		change    func(*enterprise.MountEvidence)
		wantMount task.Status
		wantNext  task.Status
	}{
		{"readable mount", nil, task.Succeeded, task.Succeeded},
		{"wrong node", func(e *enterprise.MountEvidence) { e.Observed.Target.NodeName += "-other" }, task.Failed, task.Blocked},
		{"wrong filesystem", func(e *enterprise.MountEvidence) { e.Observed.Filesystem += "-other" }, task.Failed, task.Blocked},
		{"missing pod identity", func(e *enterprise.MountEvidence) { e.PodUID = "" }, task.Failed, task.Blocked},
		{"unreadable", func(e *enterprise.MountEvidence) { e.Readable = false }, task.Failed, task.Blocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var registry task.Registry
			err := enterprise.RegisterMount(&registry, mounterFunc(func(_ context.Context, req enterprise.MountRequest) (enterprise.MountEvidence, error) {
				e := enterprise.MountEvidence{Observed: req, PodUID: "demo-pod-uid", Readable: true}
				if tc.change != nil {
					tc.change(&e)
				}
				return e, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			if err := registry.Register("consume", func(context.Context, json.RawMessage) (json.RawMessage, error) {
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}
			executor, err := task.NewExecutor(&registry, 1)
			if err != nil {
				t.Fatal(err)
			}
			report, err := executor.Run(context.Background(), graph)
			if report[nodeID].Status != tc.wantMount || report["consumer"].Status != tc.wantNext {
				t.Fatalf("mount=%s consumer=%s err=%v", report[nodeID].Status, report["consumer"].Status, err)
			}
		})
	}
}
