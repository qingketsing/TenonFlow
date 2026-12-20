package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	task "example.com/inference-orchestrator"
)

func testExecutor(t *testing.T, limit int, handler task.Handler) *task.Executor {
	t.Helper()
	var registry task.Registry
	if err := registry.Register("test", handler); err != nil {
		t.Fatal(err)
	}
	e, err := task.NewExecutor(&registry, limit)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func testNode(id string, parents ...string) task.Node {
	return task.Node{ID: id, Task: "test", Input: json.RawMessage(fmt.Sprintf("%q", id)), Needs: parents}
}

func checkTiming(t *testing.T, result task.NodeResult, ran bool) {
	t.Helper()
	m := result.Timing
	if !ran {
		if m != (task.NodeTiming{}) {
			t.Fatalf("未调用 Handler 却有计时记录: %+v", result)
		}
		return
	}
	if !m.Ran || m.StartOffset < 0 || m.EndOffset < m.StartOffset {
		t.Fatalf("Handler 计时无效: %+v", result)
	}
}

func TestReadyBranchRunsWhileSiblingWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bStarted := make(chan struct{})
	releaseB := make(chan struct{})
	bFinished := make(chan struct{})
	e := testExecutor(t, 2, func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		var id string
		if err := json.Unmarshal(input, &id); err != nil {
			return nil, err
		}
		switch id {
		case "A":
			select {
			case <-bStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case "B":
			close(bStarted)
			select {
			case <-releaseB:
				close(bFinished)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case "observer":
			// observer 依赖 C。仅当调度器确认 C 已完成后，B 才获准结束。
			close(releaseB)
		case "D":
			select {
			case <-bFinished:
			default:
				return nil, errors.New("B 尚未完成却启动了 D")
			}
		}
		return input, nil
	})
	graph := task.Graph{Nodes: []task.Node{
		testNode("A"), testNode("B"), testNode("C", "A"),
		testNode("D", "B", "C"), testNode("observer", "C"),
	}}
	report, err := e.Run(ctx, graph)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range graph.Nodes {
		if result := report[n.ID]; result.Status != task.Succeeded || string(result.Output) != string(n.Input) {
			t.Fatalf("%s: %+v", n.ID, result)
		}
		checkTiming(t, report[n.ID], true)
		for _, parent := range n.Needs {
			if report[n.ID].Timing.StartOffset < report[parent].Timing.EndOffset {
				t.Fatalf("%s started before %s finished", n.ID, parent)
			}
		}
	}
}

func TestInvalidGraphNeverDispatches(t *testing.T) {
	var calls atomic.Int32
	e := testExecutor(t, 2, func(context.Context, json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		return nil, nil
	})
	cases := map[string][]task.Node{
		"empty ID":           {testNode("")},
		"unknown capability": {{ID: "B", Task: "missing"}},
		"duplicate ID":       {testNode("B"), testNode("B")},
		"unknown parent":     {testNode("B", "missing")},
		"self dependency":    {testNode("B", "B")},
		"duplicate parent":   {testNode("B", "root", "root")},
		"disconnected cycle": {testNode("B", "C"), testNode("C", "B")},
	}
	for name, nodes := range cases {
		t.Run(name, func(t *testing.T) {
			graph := task.Graph{Nodes: append([]task.Node{testNode("root")}, nodes...)}
			if _, err := e.Run(context.Background(), graph); err == nil || calls.Load() != 0 {
				t.Fatalf("err=%v, calls=%d", err, calls.Load())
			}
		})
	}
}

func TestCycleDiagnosticExcludesBlockedDescendant(t *testing.T) {
	e := testExecutor(t, 1, func(context.Context, json.RawMessage) (json.RawMessage, error) {
		t.Error("校验失败的图不应派发任务")
		return nil, nil
	})
	// tail 被环阻塞，但它本身不在环上。
	graph := task.Graph{Nodes: []task.Node{
		testNode("root"), testNode("A", "C", "root"), testNode("B", "A"),
		testNode("C", "B"), testNode("tail", "B"),
	}}
	report, err := e.Run(context.Background(), graph)
	if err == nil || report != nil {
		t.Fatalf("report=%v, err=%v", report, err)
	}
	_, path, _ := strings.Cut(err.Error(), "：")
	path = strings.ReplaceAll(path, " -> ", " → ")
	switch path {
	case "A → B → C → A", "B → C → A → B", "C → A → B → C":
	default:
		t.Fatalf("期望一条沿依赖方向闭合的环路，得到 %q", err)
	}
}

func TestNodesOwnTheirInputsAcrossRuns(t *testing.T) {
	shared := json.RawMessage(`"x"`)
	graph := task.Graph{Nodes: []task.Node{
		{ID: "first", Task: "test", Input: shared},
		{ID: "second", Task: "test", Input: shared, Needs: []string{"first"}},
	}}
	e := testExecutor(t, 2, func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		if string(in) != `"x"` {
			return nil, fmt.Errorf("输入被其他调用修改：%s", in)
		}
		in[1] = 'y'
		return in, nil
	})
	for _, name := range []string{"first run", "second run"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			report, err := e.Run(context.Background(), graph)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			for _, n := range graph.Nodes {
				checkTiming(t, report[n.ID], true)
				if report[n.ID].Timing.EndOffset > elapsed {
					t.Fatalf("timing outside this run: %+v > %v", report[n.ID].Timing, elapsed)
				}
				if string(report[n.ID].Output) != `"y"` || string(n.Input) != `"x"` {
					t.Fatalf("%s 输入=%s 输出=%s", n.ID, n.Input, report[n.ID].Output)
				}
			}
		})
	}
}

func TestFailureBlocksOnlyDescendants(t *testing.T) {
	failure := errors.New("B failed")
	e := testExecutor(t, 2, func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		switch string(in) {
		case `"B"`:
			return in, failure
		case `"P"`:
			panic("P failed")
		case `"X"`:
			runtime.Goexit()
		}
		return in, nil
	})
	graph := task.Graph{Nodes: []task.Node{
		testNode("A"), testNode("B"), testNode("P"), testNode("X"), testNode("C", "A"),
		testNode("D", "B", "C"), testNode("E", "D"),
	}}
	report, err := e.Run(context.Background(), graph)
	if !errors.Is(err, failure) || report["A"].Status != task.Succeeded || report["C"].Status != task.Succeeded ||
		report["B"].Status != task.Failed || report["B"].Output != nil || report["P"].Status != task.Failed || report["X"].Status != task.Failed ||
		report["D"].Status != task.Blocked || report["D"].BlockedBy != "B" ||
		report["E"].Status != task.Blocked || report["E"].BlockedBy != "D" {
		t.Fatalf("err=%v, report=%+v", err, report)
	}
	for _, n := range graph.Nodes {
		checkTiming(t, report[n.ID], n.ID != "D" && n.ID != "E")
	}
}

func TestCancelAndLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var calls atomic.Int32
	e := testExecutor(t, 2, func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		if string(in) == `"C"` {
			return nil, errors.New("第三个就绪节点被提前启动")
		}
		if calls.Add(1) == 2 {
			cancel()
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	graph := task.Graph{Nodes: []task.Node{testNode("A"), testNode("B"), testNode("C"), testNode("D", "A")}}
	report, err := e.Run(ctx, graph)
	if !errors.Is(err, context.Canceled) || calls.Load() != 2 {
		t.Fatalf("err=%v, calls=%d", err, calls.Load())
	}
	for _, n := range graph.Nodes {
		if r := report[n.ID]; r.Status != task.Canceled || !errors.Is(r.Err, context.Canceled) {
			t.Fatalf("%s: %+v", n.ID, r)
		}
		checkTiming(t, report[n.ID], n.ID == "A" || n.ID == "B")
	}
}

func TestCancelPreservesTerminalResults(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	failure := errors.New("failed")
	e := testExecutor(t, 1, func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		switch string(in) {
		case `"fail"`:
			return nil, failure
		case `"cancel"`:
			cancel()
			return nil, ctx.Err()
		}
		return in, nil
	})
	graph := task.Graph{Nodes: []task.Node{
		testNode("ok"), testNode("fail"), testNode("cancel"), testNode("queued"),
		testNode("blocked", "fail"), testNode("pending", "queued"),
	}}
	report, err := e.Run(ctx, graph)
	if !errors.Is(err, failure) || !errors.Is(err, context.Canceled) || len(report) != len(graph.Nodes) ||
		report["ok"].Status != task.Succeeded || string(report["ok"].Output) != `"ok"` ||
		report["fail"].Status != task.Failed || !errors.Is(report["fail"].Err, failure) ||
		report["blocked"].Status != task.Blocked || report["blocked"].BlockedBy != "fail" {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	for _, id := range []string{"cancel", "queued", "pending"} {
		if r := report[id]; r.Status != task.Canceled || !errors.Is(r.Err, context.Canceled) {
			t.Fatalf("%s: %+v", id, r)
		}
	}
	for _, n := range graph.Nodes {
		checkTiming(t, report[n.ID], n.ID == "ok" || n.ID == "fail" || n.ID == "cancel")
	}
}
