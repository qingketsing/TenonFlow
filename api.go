// Package task 提供能力注册和 DAG 执行入口。
package task

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"

	"example.com/inference-orchestrator/contract"
	"example.com/inference-orchestrator/internal/dag"
)

// 这些别名让调用方可以通过模块根包使用同一套契约。
type (
	Handler           = contract.Handler
	Registrar         = contract.Registrar
	Graph             = contract.Graph
	Node              = contract.Node
	Status            = contract.Status
	NodeTiming        = contract.NodeTiming
	NodeResult        = contract.NodeResult
	Report            = contract.Report
	ConcurrencyPolicy = contract.ConcurrencyPolicy
)

const (
	Waiting   = contract.Waiting
	Ready     = contract.Ready
	Running   = contract.Running
	Succeeded = contract.Succeeded
	Failed    = contract.Failed
	Blocked   = contract.Blocked
	Canceled  = contract.Canceled
)

// Registry 按能力名绑定 Handler，零值可用。
type Registry struct {
	mu       sync.Mutex
	handlers map[string]Handler
}

func (r *Registry) Register(kind string, handler Handler) error {
	if strings.TrimSpace(kind) == "" || handler == nil {
		return errors.New("注册能力需要非空名称和处理函数")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handlers[kind] != nil {
		return fmt.Errorf("能力 %q 已注册", kind)
	}
	if r.handlers == nil {
		r.handlers = make(map[string]Handler)
	}
	r.handlers[kind] = handler
	return nil
}

// Executor 使用已注册的能力运行 DAG。
type Executor struct {
	handlers map[string]Handler
	limit    int
	policy   ConcurrencyPolicy
}

// NewExecutor 保存注册表快照，limit 限制每次 Run 同时执行的节点数。
func NewExecutor(r *Registry, limit int) (*Executor, error) {
	if limit < 1 {
		return nil, errors.New("需要正整数并发上限")
	}
	return newExecutor(r, limit, nil)
}

// NewExecutorWithPolicy 使用调用方提供的准入策略。多次 Run 共享同一策略实例。
func NewExecutorWithPolicy(r *Registry, policy ConcurrencyPolicy) (*Executor, error) {
	if policy == nil {
		return nil, errors.New("需要并发策略")
	}
	return newExecutor(r, 0, policy)
}

func newExecutor(r *Registry, limit int, policy ConcurrencyPolicy) (*Executor, error) {
	if r == nil {
		return nil, errors.New("需要注册表")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return &Executor{handlers: maps.Clone(r.handlers), limit: limit, policy: policy}, nil
}

// Run 在派发前校验整张图。执行期间的错误随最终节点报告一起返回。
func (e *Executor) Run(ctx context.Context, g Graph) (Report, error) {
	return dag.Run(ctx, g, e.handlers, e.limit, e.policy)
}
