# 推理编排原型

这个 Go 库把接入方注册的任务组织成有向无环图（DAG）。执行器先校验整张图，再并发调用前置条件已满足的节点。任务 A 成功后，只依赖 A 的节点即可进入就绪队列，其他分支可以继续运行。

## 目录

```text
.
├── api.go                  # 对外入口：注册能力、创建执行器、运行 DAG
├── example_test.go         # 根包的可执行 Go 示例
├── contract/               # Handler、Node、Graph 和运行结果
├── adapters/juicefs/enterprise/  # JuiceFS 商业版的接入接口、注册入口和任务
├── adapters/prometheus/    # Exporter 抓取目标挂接和样本验收
├── adapters/grafana/       # 数据源及仪表盘挂接和验收
├── internal/dag/           # 图校验、执行计划、并发调度
├── examples/checkfile/     # 接入方如何实现和测试一个 Handler
├── examples/monitoring/    # 三路指标接入 Grafana 的 DAG 与面板模板
├── tests/                  # 从公共接口验证整个执行流程
├── docs/                   # 任务契约和 DAG 设计
└── go.mod
```

## 从哪里开始

- **运行一张图**时，用根包注册能力，给每个节点指定任务名、输入和前置节点，运行后按节点 ID 读取结果。[四节点示例](example_test.go)
- **接入新能力**时，实现 `Handler` 签名，独立测试它的输入、输出和错误。[任务契约](docs/任务接入契约.md) · [公共类型](contract/contract.go)
- **接入 JuiceFS 商业版**时，按需注册开通、挂载、网络探测、Groups Copy 发布、预热和读回任务。[适配器说明](adapters/juicefs/enterprise/README.md) · [数据就绪 DAG](adapters/juicefs/enterprise/data-ready.graph.json) · [接入接口](adapters/juicefs/enterprise/enterprise.go)
- **接入监控**时，分别注册 Prometheus 抓取、Grafana 数据源和仪表盘能力，按节点验收 DCGM、NVMe 和主机指标。[监控节点与接入示例](examples/monitoring/README.md)
- **修改调度行为**时，按图校验、执行循环、集成测试的顺序阅读。集成测试覆盖依赖推进、失败隔离和取消。[图校验](internal/dag/plan.go) · [执行循环](internal/dag/executor.go) · [集成测试](tests/dag_test.go) · [DAG 设计](docs/DAG执行器落地方案.md)

## 并发名额

固定上限由调用方传给 `NewExecutor`。按任务或目标机器分配名额时，使用 `NewExecutorWithPolicy` 注入自己的策略。同一策略实例可以在多张图之间共享名额。[并发策略的接入方式](docs/任务接入契约.md#由用户决定并发名额)

## 运行验证

使用 Go 1.22 或更高版本，在项目根目录运行。

```sh
go test -run '^ExampleExecutor_Run$' -v .
go test -race ./...
go vet ./...
```
