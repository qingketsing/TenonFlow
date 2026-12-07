package task_test

import (
	"context"
	"encoding/json"
	"fmt"

	task "example.com/inference-orchestrator"
)

// 同一种能力可以用于图里的多个节点，每次调用使用该节点自己的输入。
func ExampleExecutor_Run() {
	var registry task.Registry
	err := registry.Register("echo", func(_ context.Context, input json.RawMessage) (json.RawMessage, error) {
		return input, nil
	})
	if err != nil {
		panic(err)
	}
	executor, err := task.NewExecutor(&registry, 2)
	if err != nil {
		panic(err)
	}
	graph := task.Graph{Nodes: []task.Node{
		{ID: "A", Task: "echo", Input: json.RawMessage(`"alpha"`)},
		{ID: "B", Task: "echo", Input: json.RawMessage(`"beta"`)},
		{ID: "C", Task: "echo", Input: json.RawMessage(`"gamma"`), Needs: []string{"A"}},
		{ID: "D", Task: "echo", Input: json.RawMessage(`"delta"`), Needs: []string{"B", "C"}},
	}}
	report, err := executor.Run(context.Background(), graph)
	if err != nil {
		panic(err)
	}
	for _, node := range graph.Nodes {
		result := report[node.ID]
		fmt.Println(node.ID, result.Status, string(result.Output))
	}
	// Output:
	// A succeeded "alpha"
	// B succeeded "beta"
	// C succeeded "gamma"
	// D succeeded "delta"
}
