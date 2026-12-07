package dag

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"

	"example.com/inference-orchestrator/contract"
)

type boundTask struct {
	node    contract.Node
	handler contract.Handler
}

// 每次 Run 单独建立计划，运行时可以直接使用 remaining 和 ready。
type plan struct {
	tasks     map[string]boundTask
	children  map[string][]string
	remaining map[string]int
	ready     []string
}

func compileGraph(g contract.Graph, handlers map[string]contract.Handler) (*plan, error) {
	p := &plan{
		tasks:     make(map[string]boundTask, len(g.Nodes)),
		children:  make(map[string][]string),
		remaining: make(map[string]int, len(g.Nodes)),
	}
	for _, node := range g.Nodes {
		if strings.TrimSpace(node.ID) == "" {
			return nil, fmt.Errorf("节点 ID 为空")
		}
		if _, exists := p.tasks[node.ID]; exists {
			return nil, fmt.Errorf("节点 ID %q 重复", node.ID)
		}
		handler := handlers[node.Task]
		if handler == nil {
			return nil, fmt.Errorf("节点 %q 引用了未注册的能力 %q", node.ID, node.Task)
		}
		node.Input = bytes.Clone(node.Input)
		node.Needs = slices.Clone(node.Needs)
		p.tasks[node.ID] = boundTask{node: node, handler: handler}
		p.remaining[node.ID] = len(node.Needs)
		if len(node.Needs) == 0 {
			p.ready = append(p.ready, node.ID)
		}
	}
	for _, node := range g.Nodes {
		seen := make(map[string]bool, len(node.Needs))
		for _, parent := range node.Needs {
			if _, exists := p.tasks[parent]; !exists {
				return nil, fmt.Errorf("节点 %q 的前置 %q 不存在", node.ID, parent)
			}
			if parent == node.ID {
				return nil, fmt.Errorf("节点 %q 依赖自身", node.ID)
			}
			if seen[parent] {
				return nil, fmt.Errorf("节点 %q 重复声明前置 %q", node.ID, parent)
			}
			seen[parent] = true
			p.children[parent] = append(p.children[parent], node.ID)
		}
	}
	if err := p.checkAcyclic(g.Nodes); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *plan) checkAcyclic(nodes []contract.Node) error {
	remaining := maps.Clone(p.remaining)
	queue := slices.Clone(p.ready)
	for head := 0; head < len(queue); head++ {
		for _, child := range p.children[queue[head]] {
			remaining[child]--
			if remaining[child] == 0 {
				queue = append(queue, child)
			}
		}
	}
	if len(queue) != len(p.tasks) {
		return fmt.Errorf("DAG 有环（前置 -> 后继）：%s", strings.Join(findCycle(nodes, remaining), " -> "))
	}
	return nil
}

// 拓扑检查结束后，每个残余节点至少有一个残余前置。
// 沿此前置回溯，两个相同 ID 之间的路径就是环，环外被阻塞的节点不会混入。
func findCycle(nodes []contract.Node, remaining map[string]int) []string {
	parent := make(map[string]string)
	var id string
	for _, n := range nodes {
		if remaining[n.ID] == 0 {
			continue
		}
		for _, predecessor := range n.Needs {
			if remaining[predecessor] > 0 {
				parent[n.ID] = predecessor
				id = n.ID
				break
			}
		}
	}

	var path []string
	position := make(map[string]int)
	for {
		if start, seen := position[id]; seen {
			cycle := append(path[start:], id)
			slices.Reverse(cycle)
			return cycle
		}
		position[id] = len(path)
		path = append(path, id)
		id = parent[id]
	}
}
