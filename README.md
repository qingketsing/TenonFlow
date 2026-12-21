<p align="center">
  <img src="assets/tenonflow.png" width="156" alt="TenonFlow 蓝绿榫卯图标">
</p>

<h1 align="center">TenonFlow</h1>

<p align="center">
  <strong>面向 AI 基础设施交付的轻量级 Go 工作流库</strong>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="#数据就绪示例">数据就绪示例</a> ·
  <a href="#接入任务">接入任务</a> ·
  <a href="#适配器">适配器</a> ·
  <a href="TODO.md">开发计划</a>
</p>

TenonFlow 用一张有向无环图（DAG）编排存储挂载、数据分发、缓存预热和监控接入等任务。你用 Go 注册任务，用 JSON 或 Go 声明依赖。执行器并发运行独立分支，每个节点在自己的前置任务全部成功后就可以启动。

主要解决的问题是：**当执行能力越来越廉价，如何保证执行结果的可靠性？**

**每个节点都可以定义自己的验收条件。** 例如，新算力节点准备模型时，可以要求推理容器读到指定版本的文件，并确认预热后的读取没有回源。运行结束后，报告会列出各节点的结果、耗时和阻塞原因。

TenonFlow 嵌入现有 Go 进程，只依赖标准库。挂载、复制和监控配置由接入方的平台执行。仓库提供任务契约、验收逻辑和可在本地运行的模拟示例。

## 快速开始

准备 Go 1.22 或更高版本。以下示例无需集群、GPU 或云账号。

```sh
git clone https://github.com/qingketsing/TenonFlow.git
cd TenonFlow
go test -v -run '^ExampleExecutor_Run$' .
```

[四节点示例](example_test.go) 用同一个 `echo` 函数运行四个节点。并发上限为 2，A 和 B 可以同时开始。A 成功后 C 就能运行，即使 B 还没结束。D 等 B 和 C 都成功后再运行。测试通过表示四个节点的状态和输出都符合预期。

再试两张带业务验收的图。测试用模拟回执覆盖成功和失败场景，不会向外部平台提交任务。

```sh
go test -v -run '^TestDataReadyGraph$' ./adapters/juicefs/enterprise
go test -v -run '^TestMonitoringGraph$' ./examples/monitoring
```

## 数据就绪示例

[JuiceFS 商业版九节点图](adapters/juicefs/enterprise/data-ready.graph.json) 从两条可以并行的路径开始。一条确认消费 Pod 能读取挂载目录，另一条探测传输链路、测量吞吐并等待 Groups Copy 正式发布。

```mermaid
flowchart LR
    connect[网络连通] --> bandwidth[测量吞吐]
    bandwidth --> publish[Groups Copy 发布]
    mount[Pod 挂载] --> small-published[小文件读回]
    mount --> large-published[大文件读回]
    publish --> small-published
    publish --> large-published
    small-published --> warmup[缓存预热]
    large-published --> warmup
    warmup --> small-warm[小文件热读]
    warmup --> large-warm[大文件热读]
    classDef check fill:#e2f8f3,stroke:#078978,color:#064c43
    class small-warm,large-warm check
```

- **正式发布**要求源、目标和冻结清单一致。数据仍在暂存区时，两项读回都会被阻塞。
- **发布后读回**检查同一个消费 Pod 能否读到正确的小文件集合和大文件内容。两项都通过才开始预热。
- **预热后读回**还要求指定缓存提供本次读取的全部数据，并能确认零回源。下游服务可以在 `needs` 中同时声明 `small-warm` 和 `large-warm`。

[查看完整验收条件与平台接口](adapters/juicefs/enterprise/README.md)

## 接入任务

每种任务注册一个 [Handler](examples/checkfile/check_file.go)。同一种能力可以在图中多次使用，每个节点都有独立的 ID 和输入。下面的函数接收调用方实现的 Handler，为单次运行设置 4 个并发名额。

```go
package workflow

import (
    "context"

    task "example.com/inference-orchestrator"
)

func Run(ctx context.Context, graph task.Graph, check task.Handler) (task.Report, error) {
    var registry task.Registry
    if err := registry.Register("data.check", check); err != nil {
        return nil, err
    }
    executor, err := task.NewExecutor(&registry, 4)
    if err != nil {
        return nil, err
    }
    return executor.Run(ctx, graph)
}
```

上例适用于仓库内的子包，导入路径以当前 [go.mod](go.mod) 为准。将下面的 JSON 解码到 `task.Graph`，即可让同一个检查函数分别验证两台机器。

```json
{
  "nodes": [
    {"id": "east", "task": "data.check", "input": {"node": "worker-a", "manifest": "v1"}},
    {"id": "west", "task": "data.check", "input": {"node": "worker-b", "manifest": "v1"}}
  ]
}
```

| 接入时要决定什么 | TenonFlow 的约定 |
| --- | --- |
| 何时算成功 | [Handler](contract/contract.go) 返回 `nil` 错误即表示任务目标已达成。异步平台接单后，Handler 需要等到验收完成或上下文结束。 |
| 如何传入参数 | `needs` 只控制执行顺序。节点读取自己的 `input`，不会自动收到上游输出。 |
| 谁决定并发量 | [NewExecutor](api.go) 接受固定上限。用 `NewExecutorWithPolicy` 可以按任务类型、目标机器或多张图[共享并发名额](tests/concurrency_test.go)。 |
| 失败时如何排查 | 执行器在派发前[校验整张图](internal/dag/plan.go)。执行中某个节点失败，只阻塞依赖它的分支，其他分支仍可继续。检查 `report[id].Err` 和 `BlockedBy`。 |
| 怎样读取耗时 | 当 `report[id].Timing.Ran` 为真时，`EndOffset - StartOffset` 是 Handler 的耗时，包含内部 I/O 等待。 |

## 适配器

| 适配器 | 仓库提供的契约和验收 | 示例 |
| --- | --- | --- |
| [JuiceFS 商业版](adapters/juicefs/enterprise/enterprise.go) | 开通文件系统、挂载、链路探测、Groups Copy、预热与读回 | [单节点挂载](adapters/juicefs/enterprise/mount.graph.json) · [数据就绪](adapters/juicefs/enterprise/data-ready.graph.json) |
| [Prometheus](adapters/prometheus/prometheus.go) | 核对 DCGM、NVMe 和 Node Exporter 的抓取目标、标签与样本时间 | [五节点监控图](examples/monitoring/monitoring.graph.json) |
| [Grafana](adapters/grafana/grafana.go) | 核对数据源、仪表盘模板和各面板查询结果 | [接入说明](examples/monitoring/README.md) · [仪表盘模板](examples/monitoring/worker-metrics-v1.json) |

## 开发与验证

当前适配器校验接入方返回的证据。**下一步**将用 Groups Copy 验证独立观测机制，让执行方失联时仍能从可信平台核对发布结果。通用 Runner、独立 HTTP Observer 和 Agent 接入仍在[开发计划](TODO.md)中。

```sh
go test -race ./...
go vet ./...
```

[公共 API](api.go) · [执行器](internal/dag/executor.go) · [集成测试](tests/dag_test.go) · [历史设计稿](archive/)
