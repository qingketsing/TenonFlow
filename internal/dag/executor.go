// Package dag 校验任务图，并在前置成功时派发就绪节点。
package dag

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"example.com/inference-orchestrator/contract"
)

type completion struct {
	id     string
	output json.RawMessage
	err    error
	timing contract.NodeTiming
}

var errNoTaskReturn = errors.New("任务 goroutine 已退出，未返回结果")

func (t boundTask) invoke(ctx context.Context, done chan<- completion, release func(), epoch time.Time) {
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
	// 后注册的 defer 先执行，归还名额和发送完成事件的等待不会算入 Handler 耗时。
	defer func() {
		event.timing.EndOffset = time.Since(epoch)
	}()
	event.timing.Ran = true
	event.timing.StartOffset = time.Since(epoch)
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
	epoch := time.Now()
	s := runState{plan: p, report: make(contract.Report, len(p.tasks))}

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
			running++
			go task.invoke(ctx, done, release, epoch)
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
		// 已派发的任务都已收尾，剩下的是尚未派发且未被阻塞的节点。
		for id := range p.tasks {
			if _, finished := s.report[id]; !finished {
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
	report   contract.Report // 只写终态。已有记录的节点不会再次就绪或被覆盖。
	failures []error
}

func (s *runState) finish(event completion, cancelErr error) {
	if event.err != nil {
		if cancelErr != nil && errors.Is(event.err, cancelErr) {
			s.report[event.id] = contract.NodeResult{Status: contract.Canceled, Err: event.err, Timing: event.timing}
			return
		}
		s.report[event.id] = contract.NodeResult{Status: contract.Failed, Err: event.err, Timing: event.timing}
		s.failures = append(s.failures, fmt.Errorf("节点 %q: %w", event.id, event.err))
		if cancelErr == nil {
			s.blockDescendants(event.id)
		}
		return
	}
	s.report[event.id] = contract.NodeResult{Status: contract.Succeeded, Output: event.output, Timing: event.timing}
	if cancelErr == nil {
		s.releaseChildren(event.id)
	}
}

func (s *runState) releaseChildren(id string) {
	for _, child := range s.children[id] {
		if _, finished := s.report[child]; finished {
			continue
		}
		s.remaining[child]--
		if s.remaining[child] == 0 {
			s.ready = append(s.ready, child)
		}
	}
}

func (s *runState) blockDescendants(id string) {
	queue := []string{id}
	for head := 0; head < len(queue); head++ {
		parent := queue[head]
		for _, child := range s.children[parent] {
			if _, finished := s.report[child]; !finished {
				s.report[child] = contract.NodeResult{Status: contract.Blocked, BlockedBy: parent}
				queue = append(queue, child)
			}
		}
	}
}
