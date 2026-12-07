// Package dag 校验任务图，并在前置成功时派发就绪节点。
package dag

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"example.com/inference-orchestrator/contract"
)

type completion struct {
	id     string
	output json.RawMessage
	err    error
}

var errNoTaskReturn = errors.New("任务 goroutine 已退出，未返回结果")

func (t boundTask) invoke(ctx context.Context, done chan<- completion, release func()) {
	event := completion{id: t.node.ID, err: errNoTaskReturn}
	defer func() {
		if cause := recover(); cause != nil {
			event.err = fmt.Errorf("任务 panic: %v", cause)
		}
		done <- event
	}()
	if release != nil {
		defer release()
	}
	if err := ctx.Err(); err != nil {
		event.err = err
		return
	}
	event.output, event.err = t.handler(ctx, t.node.Input)
}

// Run 在派发前校验整张图。执行期间的错误随最终节点报告一起返回。
func Run(ctx context.Context, g contract.Graph, handlers map[string]contract.Handler, limit int, policy contract.ConcurrencyPolicy) (contract.Report, error) {
	if policy == nil && limit < 1 {
		return nil, errors.New("执行器需要正整数并发上限")
	}
	p, err := compileGraph(g, handlers)
	if err != nil {
		return nil, err
	}
	s := runState{plan: p, report: make(contract.Report, len(p.tasks))}
	for id := range p.tasks {
		s.report[id] = contract.NodeResult{Status: contract.Waiting}
	}
	for _, id := range p.ready {
		s.report[id] = contract.NodeResult{Status: contract.Ready}
	}

	// 策略模式使用无缓冲的事件通道，避免按整张图的宽度预分配空间。
	done := make(chan completion, min(limit, len(p.tasks)))
	cancelSignal := ctx.Done()
	running := 0
	var waiting []string // 已就绪、等待策略准入的节点
	var changed <-chan struct{}
	for {
		if policy != nil && len(waiting) == 0 && len(s.ready) > 0 && ctx.Err() == nil {
			changed = policy.Changed()
		}
		for len(s.ready) > 0 && (policy != nil || running < limit) && ctx.Err() == nil {
			id := s.ready[0]
			s.ready = s.ready[1:]
			task := s.tasks[id]
			var release func()
			if policy != nil {
				release = policy.TryAcquire(task.node)
				if release == nil {
					if changed == nil {
						s.finish(completion{id: id, err: errors.New("并发策略暂缓了节点但未提供唤醒通道")}, ctx.Err())
					} else {
						waiting = append(waiting, id)
					}
					continue
				}
			}
			s.report[id] = contract.NodeResult{Status: contract.Running}
			running++
			go task.invoke(ctx, done, release)
		}
		if len(waiting) == 0 || ctx.Err() != nil {
			changed = nil
		}
		if running == 0 && changed == nil {
			break
		}
		select {
		case event := <-done:
			running--
			s.finish(event, ctx.Err())
		case <-changed:
			// 策略通知后重新尝试。等待期间仍可派发其他分支中新就绪的节点。
			s.ready = append(waiting, s.ready...)
			waiting = nil
		case <-cancelSignal:
			cancelSignal = nil // 仍要收齐已启动任务的完成事件
		}
	}
	if err := ctx.Err(); err != nil {
		for id, result := range s.report {
			if result.Status == contract.Waiting || result.Status == contract.Ready {
				s.report[id] = contract.NodeResult{Status: contract.Canceled, Err: err}
			}
		}
		s.failures = append(s.failures, err)
	}
	return s.report, errors.Join(s.failures...)
}

// 只有 Run 的调度 goroutine 修改这些字段。
type runState struct {
	*plan
	report   contract.Report
	failures []error
}

func (s *runState) finish(event completion, cancelErr error) {
	if event.err != nil {
		if cancelErr != nil && errors.Is(event.err, cancelErr) {
			s.report[event.id] = contract.NodeResult{Status: contract.Canceled, Err: event.err}
			return
		}
		s.report[event.id] = contract.NodeResult{Status: contract.Failed, Err: event.err}
		s.failures = append(s.failures, fmt.Errorf("节点 %q: %w", event.id, event.err))
		if cancelErr == nil {
			s.blockDescendants(event.id)
		}
		return
	}
	s.report[event.id] = contract.NodeResult{Status: contract.Succeeded, Output: event.output}
	if cancelErr == nil {
		s.releaseChildren(event.id)
	}
}

func (s *runState) releaseChildren(id string) {
	for _, child := range s.children[id] {
		if s.report[child].Status != contract.Waiting {
			continue
		}
		s.remaining[child]--
		if s.remaining[child] == 0 {
			s.report[child] = contract.NodeResult{Status: contract.Ready}
			s.ready = append(s.ready, child)
		}
	}
}

func (s *runState) blockDescendants(id string) {
	queue := []string{id}
	for head := 0; head < len(queue); head++ {
		parent := queue[head]
		for _, child := range s.children[parent] {
			if s.report[child].Status == contract.Waiting {
				s.report[child] = contract.NodeResult{Status: contract.Blocked, BlockedBy: parent}
				queue = append(queue, child)
			}
		}
	}
}
