# TenonFlow 开发清单

**当前目标**是在 [JuiceFS 九节点图](adapters/juicefs/enterprise/data-ready.graph.json) 的 `publish` 节点验证一件事。提交 Groups Copy 后，即使执行方失联，TenonFlow 也能独立核对数据是否正式发布，避免误放行或重复复制。

## 1. 先验证 Groups Copy 的执行与验收

第一步只用本地模拟环境。沿用 [RegisterGroupsCopy](adapters/juicefs/enterprise/enterprise.go) 和 [GroupsCopyRequest / GroupsCopyEvidence](adapters/juicefs/enterprise/publication.go)，保持 DAG、Handler、JSON 和 Report 不变。

- [ ] 写一个可控制成功、报错和超时的模拟执行方。另用独立的 HTTP 测试服务模拟平台查单，分开保存执行回执与实际发布状态。
- [ ] 在接入回调中先查单。限定租户与权限范围，用 `sourceRef`、`destinationRef` 和冻结的 `manifestRef` 找到已发布或进行中的任务，不依赖 Agent 返回的运行 ID。
- [ ] 仅在确认不存在且平台支持幂等创建时提交。提交后即使丢失回执，也只复查原任务。没有可靠证据时阻止下游运行。
- [ ] 将独立查询取得的候选证据交给现有 `verify`，核对作业 ID、发布阶段、源、目标和清单。执行方的自述只用于诊断。
- [ ] 将以下场景写成表驱动测试，断言提交次数、节点终态和两个下游读回节点是否启动。通过后再确定公共接口。

| 必测场景 | 通过条件 |
| --- | --- |
| 已有同版本正式发布 | 重新验收，提交 0 次 |
| 同版本正在复制 | 等待原单，提交 0 次 |
| 执行方声称成功，实际未发布、仅暂存或只复制了一部分 | 不放行读回，不盲目重发 |
| 执行方报错或失联，平台已确认正式发布 | 保留诊断信息，证据通过验收后放行 |
| 执行方超时，复制仍在继续 | 在总期限内复查，超期仍无法确认时返回错误 |
| 源、正式位置或冻结清单不符 | 拒绝验收，阻塞两个读回节点 |
| 平台查询超时、拒绝访问或返回不完整证据 | 状态未知，禁止按“不存在”提交 |
| 两张图同时提交同一份数据 | 验证平台用同一个幂等键仅创建一笔业务作业 |
| 用户取消整张图 | 停止本地等待和派发，明确远端作业可能仍在运行 |

## 2. 根据验证结果确定最小接口

- [ ] 确定 `Execute` 的请求、诊断回执和错误语义。提交、查询运行记录、Watch 和远端取消留给具体后端。
- [ ] 确定 `Observe` 如何按业务需求返回状态和可信证据。区分 `Unknown`、`Absent`、`Pending`、`Satisfied`、`Rejected`，这些状态仅供适配器决策。
- [ ] 复用各适配器的 `verify` 作为最终判断。执行方不能修改冻结清单、验收阈值或观测结果。
- [ ] 区分单次执行超时、整体等待期限和用户取消。支持通知时阻塞等待再查证，否则使用可取消的定时器和有上限的退避。
- [ ] 验证长时间等待时的查询频率、CPU、goroutine 数和并发名额占用。等待期间 Handler 仍占用名额。

## 3. 接入一条真实执行路径

- [ ] 确认目标平台支持无运行 ID 查单、原子幂等创建和独立只读查询。若能力不足，记录限制，禁止自动重发结果未知的任务。
- [ ] 在已有业务平台与本地 Agent CLI 中选一种执行方式，配合独立 HTTP Observer 验证发布。平台凭据、私有接口与部署逻辑保留在接入方。
- [ ] 在授权测试环境重跑第 1 阶段的故障场景，核对平台实际作业数、发布记录和 DAG 报告。
- [ ] 有远程调度或结构化交互需求时，再分别评估 Multica、ACP。保持 Go 库可独立使用。

## 4. 扩展到其他任务

- [ ] 挂载与预热按目标状态复核。解决实际消费 Pod UID 如何传给读回任务的问题，覆盖 Pod 被替换的情况。
- [ ] 连通性、吞吐和四项读回明确本次测量范围及证据有效期。缓存覆盖与读回零回源分别验收。
- [ ] 为 Prometheus、Grafana 验证独立回读路径，沿用现有样本和面板验收条件。
- [ ] 收到推理需求清单后，再定义镜像拉取、服务启动、就绪检查及报告契约。

## 文档计划

- [ ] 第一个 Groups Copy 示例通过后，在 `docs/` 补充执行与验收的时序图，说明执行方失联、超时和取消时的行为。
- [ ] 接口确定后，补充任务注册、接入外部平台、读取运行报告的指南。可参考[早期任务契约](archive/任务接入契约.md)和[执行器设计稿](archive/DAG执行器落地方案.md)。

## 暂缓

继续直接声明 DAG。出现具体需求后再评估 Delivery Plan、Graph Builder 和 Node Timing V4。取得真实交付数据后再规划 SLO 调度和跨区域选址。当前范围不含自研 Agent Harness、常驻控制器、分布式队列或独立验收服务。

## 已完成

- [x] [DAG 执行器](internal/dag/executor.go) 支持图校验、按依赖并发、用户并发策略、失败隔离和取消。
- [x] [JuiceFS 商业版](adapters/juicefs/enterprise/README.md) 已提供任务契约、九节点数据就绪图与模拟验收。
- [x] [Prometheus 与 Grafana](examples/monitoring/README.md) 已提供独立适配器、五节点监控图与仪表盘模板。

### Node Timing 与 Report 优化 · V3

每次真正进入 Handler，执行器只在入口和退出时各读一次时钟。任务等待复制或预热期间，计时逻辑不运行。

- [x] 在 [contract/contract.go](contract/contract.go) 定义 `NodeTiming` 和 `NodeResult.Timing`，从 [api.go](api.go) 导出类型别名。保留 `Handler`、`Executor.Run` 的签名和按 ID 读取 `Report` 的方式。
- [x] 在 [internal/dag/executor.go](internal/dag/executor.go) 复用任务 goroutine、`completion` 和 `done`，每个已派发的任务只发一次完成事件。
- [x] 每个节点只写一次终态。去掉 `Waiting`、`Ready`、`Running` 的中间写入，保留公开状态常量。
- [x] 验证依赖顺序、并发准入、重复运行、取消、异常退出和未执行节点的零值。
- [x] 通过全仓库竞态测试和静态检查，完成三版性能对照。

<details>
<summary>查看计时语义、性能对照与复验命令</summary>

### 如何取到一次任务的耗时

```go
if m := report[nodeID].Timing; m.Ran {
    elapsed := m.EndOffset - m.StartOffset
    fmt.Printf("%s 用时 %s\n", nodeID, elapsed)
}
```

`StartOffset` 和 `EndOffset` 都是 `time.Duration`，相对本次 `Run` 完成图编译后的同一个起点。只在同一张图的同一次运行内比较偏移量。即使耗时为零，`Ran` 也能区分是否执行过。

| 场景 | 报告如何记录 |
| --- | --- |
| 成功、返回错误、panic、`runtime.Goexit()` | `Ran=true`，记录至 Handler 退出，包括它自己的 defer。 |
| 运行中取消 | `Ran=true`，包含 Handler 响应取消和清理的时间。 |
| 被前置阻塞、排队取消、获准后在入口发现已取消、策略拒绝且未提供唤醒通道 | `Ran=false`，两个偏移量为零。统计耗时时跳过。 |
| Handler 一直没有退出 | 执行器继续等待原有完成事件。计时不负责超时或中断。 |

### 计时和报告的边界

1. `Run` 校验整张图后取一次 `epoch := time.Now()`，传给本次运行的所有 `boundTask.invoke`。
2. `invoke` 在准入和取消检查之后、调用 Handler 之前记录 `time.Since(epoch)`。Handler 返回或异常退出时，原 goroutine 的 defer 再读一次。归还并发名额、发送完成事件的等待都排除在外。没有新增 goroutine、轮询、定时器、锁或通道。
3. 调度协程通过剩余依赖数、就绪队列、待准入队列和运行计数推进任务。`finish` 写入已结束的任务，`blockDescendants` 只标记尚无终态的后继。取消后先收齐所有已派发事件，再对照计划补齐缺失的节点，保留已有结果和直接阻塞原因。

任务耗时包含 Handler 内部的 I/O 等待。要估算前置结束到本节点开始之间的间隔，用本节点的开始偏移减去所有直接前置中最大的结束偏移，无前置时减零。这个间隔还包含调度、事件传递和准入等待。若要统计整张图的耗时，在 `Run` 外测量，避免把并行分支的耗时重复相加。

### 性能对照

在 Apple M5 Pro、darwin/arm64、Go 1.26.4、`GOMAXPROCS=4` 下，用[同一组基准](tests/benchmark_test.go)分别测试原版执行器（`91e79e3`）、仅加入计时的中间版本和 V3。三版轮换顺序串行测试，每项每轮 250 ms，取 7 轮中位数。每次操作包含图编译、调度和生成报告，Handler 立即返回。下表按每图耗时除以节点数折算，单位为 ns/节点。多图共享一行按总吞吐量折算。

| 负载 | 原版 | 仅计时 | V3 | V3 相对原版 | V3 相对仅计时 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 个独立节点，固定并发 1 | 503.9 | 586.3 | 501.6 | −0.4% | −14.4% |
| 128 个独立节点，固定并发 16 | 591.8 | 617.1 | 578.3 | −2.3% | −6.3% |
| 128 个独立节点，外部策略 16 个名额 | 905.8 | 924.9 | 882.9 | −2.5% | −4.5% |
| 4 张图并行，每图 128 个节点，共享 16 个名额 | 921.4 | 928.3 | 922.4 | +0.1% | −0.6% |
| [JuiceFS 九节点图](tests/benchmark_test.go)，固定并发 4 | 1,018.0 | 1,024.0 | 966.4 | −5.1% | −5.7% |

JuiceFS 示例整图从 9.162 µs 降到 8.698 µs，只反映编排开销，未访问存储或执行预热。复验时，基准保留原图的节点、任务名和依赖，用等长的模拟输入代替具体配置。固定并发 1 和多图共享策略的结果与原版接近，波动范围重叠。

| 资源指标 | 原版 | 仅计时 | V3 |
| --- | ---: | ---: | ---: |
| 256 个 Handler 同时阻塞时新增 goroutine | 257 | 257 | 257 |
| 稳定后 1 秒内的进程 CPU 时间，3 次范围 | 92–165 µs | 123–173 µs | 98–142 µs |
| `NodeResult` 值大小 | 72 B | 96 B | 96 B |
| 128 节点、固定并发 16，每图累计分配字节 | 89,633 B | 102,305 B | 102,305 B |
| 同一负载，每图堆分配次数 | 157 | 157 | 157 |
| JuiceFS 示例每图累计分配字节 / 分配次数 | 12,336 B / 69 | 13,232 B / 69 | 13,232 B / 69 |

等待测试使用临时探针。256 个 Handler 全部进入通道等待后再等 50 ms，通过 `getrusage` 采集 1 秒内整个进程的用户态和内核态 CPU 时间，包含运行时噪声。257 个 goroutine 由 256 个任务和 1 个运行图的协程组成。没有观察到额外的计时协程。代价主要是计时字段占用的空间。固定并发 16 时每图累计分配增加 12,672 B，分配次数不变。外部策略下分配次数会随唤醒和重试变化。

### 复验

[执行边界测试](internal/dag/executor_test.go)、[DAG 测试](tests/dag_test.go)和[并发策略测试](tests/concurrency_test.go)覆盖计时和报告语义。最后一条命令测当前工作树，性能测试不启用竞态检测。

```sh
go test -race -count=1 -shuffle=on ./...
go test -race -count=50 -shuffle=on ./internal/dag ./tests
go vet ./...
GOMAXPROCS=4 go test ./tests -run '^$' -bench '^BenchmarkExecutor$' -benchmem -benchtime=250ms -count=7
```

</details>
