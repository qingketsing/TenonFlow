package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	task "example.com/inference-orchestrator"
)

// 示例用户策略：应用为每种任务分配名额；共享此实例的图也共享名额。
type userBudget struct {
	mu      sync.Mutex
	free    map[string]int
	changed chan struct{}
}

func (b *userBudget) Changed() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.changed
}

func (b *userBudget) TryAcquire(node task.Node) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	kind := node.Task
	if b.free[kind] == 0 {
		return nil
	}
	b.free[kind]--
	return func() { b.addSlot(kind) }
}

func (b *userBudget) addSlot(kind string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.free[kind]++
	close(b.changed)
	b.changed = make(chan struct{})
}

func TestPolicyAllowsIndependentWorkAndExternalWake(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	b := &userBudget{free: map[string]int{"light": 1}, changed: make(chan struct{})}
	var registry task.Registry
	lightDone := make(chan struct{})
	if err := registry.Register("light", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		close(lightDone)
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register("heavy", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		select {
		case <-lightDone:
			return nil, nil
		default:
			return nil, errors.New("heavy ran before receiving a slot")
		}
	}); err != nil {
		t.Fatal(err)
	}
	e, err := task.NewExecutorWithPolicy(&registry, b)
	if err != nil {
		t.Fatal(err)
	}
	graph := task.Graph{Nodes: []task.Node{{ID: "A", Task: "heavy"}, {ID: "B", Task: "light"}, {ID: "C", Task: "heavy", Needs: []string{"A", "B"}}}}
	go func() {
		select {
		case <-lightDone:
			b.addSlot("heavy")
		case <-ctx.Done():
		}
	}()
	report, err := e.Run(ctx, graph)
	if err != nil || len(report) != 3 || report["C"].Status != task.Succeeded {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

// 让测试能确定另一个 Run 已经尝试过准入，避免依赖 sleep 猜测先后顺序。
type observingBudget struct {
	*userBudget
	onTry func(task.Node, func())
}

func (b *observingBudget) TryAcquire(node task.Node) func() {
	release := b.userBudget.TryAcquire(node)
	b.onTry(node, release)
	return release
}

func TestSharedPolicyAcrossRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	denied := make(chan struct{}, 1)
	b := &observingBudget{
		userBudget: &userBudget{free: map[string]int{"test": 1}, changed: make(chan struct{})},
		onTry: func(n task.Node, release func()) {
			if n.ID == "B" && release == nil {
				select {
				case denied <- struct{}{}:
				default:
				}
			}
		},
	}
	var registry task.Registry
	var active atomic.Int32
	err := registry.Register("test", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		n := active.Add(1)
		defer active.Add(-1)
		if n != 1 {
			return nil, errors.New("shared capacity exceeded")
		}
		if string(in) == `"A"` {
			close(started)
			select {
			case <-denied:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return in, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	e, err := task.NewExecutorWithPolicy(&registry, b)
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan error, 1)
	go func() {
		_, err := e.Run(ctx, task.Graph{Nodes: []task.Node{testNode("A")}})
		first <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err := e.Run(ctx, task.Graph{Nodes: []task.Node{testNode("B")}})
	if firstErr := <-first; firstErr != nil || err != nil || second["B"].Status != task.Succeeded {
		t.Fatalf("first=%v second=%v report=%v", firstErr, err, second)
	}
}

func TestPolicyReturnsSlotsOnAbnormalExit(t *testing.T) {
	stop := errors.New("failed")
	var registry task.Registry
	err := registry.Register("test", func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		switch string(in) {
		case `"panic"`:
			panic("boom")
		case `"exit"`:
			runtime.Goexit()
		}
		return nil, stop
	})
	if err != nil {
		t.Fatal(err)
	}
	b := &userBudget{free: map[string]int{"test": 1}, changed: make(chan struct{})}
	e, err := task.NewExecutorWithPolicy(&registry, b)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	graph := task.Graph{Nodes: []task.Node{testNode("panic"), testNode("exit"), testNode("error")}}
	report, err := e.Run(ctx, graph)
	if !errors.Is(err, stop) || ctx.Err() != nil || b.free["test"] != 1 {
		t.Fatalf("err=%v slots=%v report=%v", err, b.free, report)
	}
	for _, n := range graph.Nodes {
		if report[n.ID].Status != task.Failed {
			t.Fatalf("%s: %+v", n.ID, report[n.ID])
		}
	}
}

func TestPolicyCancelDuringAdmission(t *testing.T) {
	for _, slots := range []int{0, 1} {
		ctx, cancel := context.WithCancel(context.Background())
		b := &observingBudget{
			userBudget: &userBudget{free: map[string]int{"test": slots}, changed: make(chan struct{})},
			onTry:      func(task.Node, func()) { cancel() },
		}
		var registry task.Registry
		err := registry.Register("test", func(context.Context, json.RawMessage) (json.RawMessage, error) {
			t.Error("canceled handler started")
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		e, err := task.NewExecutorWithPolicy(&registry, b)
		if err != nil {
			t.Fatal(err)
		}
		report, err := e.Run(ctx, task.Graph{Nodes: []task.Node{testNode("A")}})
		cancel()
		if !errors.Is(err, context.Canceled) || report["A"].Status != task.Canceled || b.free["test"] != slots {
			t.Fatalf("slots=%v report=%v err=%v", b.free, report, err)
		}
	}
}
