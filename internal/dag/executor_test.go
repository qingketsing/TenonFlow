package dag

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"example.com/inference-orchestrator/contract"
)

func TestInvokeTimesOnlyHandler(t *testing.T) {
	// 用同一个基准在边界内外取样，避免依赖调度速度或睡眠时长。
	epoch := time.Now().Add(-time.Second)
	var entered, cleaned, releasing time.Duration
	task := boundTask{handler: func(context.Context, json.RawMessage) (json.RawMessage, error) {
		entered = time.Since(epoch)
		defer func() { cleaned = time.Since(epoch) }()
		return nil, nil
	}}
	done := make(chan completion)
	allowRelease := make(chan struct{})
	releaseStarted := make(chan struct{})
	go task.invoke(context.Background(), done, func() {
		releasing = time.Since(epoch)
		close(releaseStarted)
		<-allowRelease
	}, epoch)
	select {
	case <-releaseStarted:
	case event := <-done:
		t.Fatalf("名额归还前发送了完成事件: %+v", event)
	case <-time.After(3 * time.Second):
		t.Fatal("未归还名额")
	}
	close(allowRelease)
	event := <-done
	m := event.timing
	if event.err != nil || !m.Ran || m.StartOffset < time.Second || m.StartOffset > entered ||
		m.EndOffset < cleaned || m.EndOffset > releasing {
		t.Fatalf("timing=%+v, handler=[%v,%v], release=%v, err=%v", m, entered, cleaned, releasing, event.err)
	}
}

func TestInvokeCanceledBeforeHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	task := boundTask{handler: func(context.Context, json.RawMessage) (json.RawMessage, error) {
		t.Fatal("canceled handler ran")
		return nil, nil
	}}
	done := make(chan completion, 1)
	task.invoke(ctx, done, nil, time.Now())
	if event := <-done; event.err != context.Canceled || event.timing != (contract.NodeTiming{}) {
		t.Fatalf("unexpected completion: %+v", event)
	}
}

func TestReleaseChildrenKeepsReportTerminalOnly(t *testing.T) {
	s := runState{
		plan: &plan{
			children:  map[string][]string{"A": {"join"}, "B": {"join"}},
			remaining: map[string]int{"join": 2},
		},
		report: make(contract.Report),
	}
	s.finish(completion{id: "A"}, nil)
	if len(s.report) != 1 || len(s.ready) != 0 {
		t.Fatalf("等待前置时 report=%v ready=%v", s.report, s.ready)
	}
	s.finish(completion{id: "B"}, nil)
	if len(s.report) != 2 || len(s.ready) != 1 || s.ready[0] != "join" {
		t.Fatalf("前置都成功时 report=%v ready=%v", s.report, s.ready)
	}
	if _, ok := s.report["join"]; ok {
		t.Fatal("就绪节点被提前写入报告")
	}
}
