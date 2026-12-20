// Package contract 定义任务接入、DAG 声明和运行结果的公共契约。
package contract

import (
	"context"
	"encoding/json"
	"time"
)

// Handler 执行一次任务。调用方传入该任务约定的 JSON 参数。
// 返回 nil 错误表示本次工作已经完成，输出可供下游使用。
// 返回错误时，调用方应忽略输出。节点 ID 和依赖由组图方管理。
// 同一 Handler 可被并发调用。每次调用独占其输入，返回的输出交由调用方持有。
type Handler func(ctx context.Context, input json.RawMessage) (json.RawMessage, error)

// Registrar 是实现方接入一种能力的入口。kind 是图中引用的能力名。
// 空名称、空 handler 或重复注册同一个 kind 应返回错误。
type Registrar interface {
	Register(kind string, handler Handler) error
}

// Graph 描述一组节点。执行顺序由节点间的依赖确定。
type Graph struct {
	Nodes []Node `json:"nodes"`
}

// Node 表示在这张图里使用某项能力一次。
type Node struct {
	ID    string          `json:"id"`              // 图内唯一，用来连接节点。
	Task  string          `json:"task"`            // 对应接入方注册的能力名。
	Input json.RawMessage `json:"input"`           // 字段由这项能力自己的契约定义。
	Needs []string        `json:"needs,omitempty"` // 这些节点都成功后，本节点可开始。
}

// ConcurrencyPolicy 决定就绪节点何时可以占用名额。共享的策略须支持并发调用。
type ConcurrencyPolicy interface {
	// TryAcquire 立即返回。获准时返回归还名额的函数，执行器会调用一次。
	// 暂时没有名额时返回 nil。node 及其切片仅供本次调用读取。
	TryAcquire(node Node) (release func())
	// Changed 返回当前一代广播通道。可用名额增加时，策略关闭此通道并换上新通道。
	// 执行器先订阅再尝试获取名额，以免错过变化。可能拒绝准入的策略须提供非空通道。
	Changed() <-chan struct{}
}

type Status string

const (
	Waiting   Status = "waiting"
	Ready     Status = "ready"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Blocked   Status = "blocked"
	Canceled  Status = "canceled"
)

// NodeTiming 记录 Handler 相对本次 Run 完成图校验后的起止偏移。
// Ran 为 true 时，EndOffset - StartOffset 是调用耗时，包含 Handler 自己的清理。
// 未进入 Handler 的节点保留零值。
type NodeTiming struct {
	StartOffset time.Duration
	EndOffset   time.Duration
	Ran         bool
}

type NodeResult struct {
	Status    Status
	Output    json.RawMessage
	Err       error
	BlockedBy string // 直接阻塞该节点的前置 ID
	Timing    NodeTiming
}

// Report 按节点 ID 保存本次运行的终态。
type Report map[string]NodeResult
