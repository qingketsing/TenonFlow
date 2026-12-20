# TenonFlow 开发清单

## 1. Node Timing 与 Report 优化 · V3 已完成

每次真正进入 Handler，执行器只在入口和退出时各读一次时钟。任务等待复制或预热期间，计时逻辑不运行。

- [x] 在 [contract/contract.go](contract/contract.go) 定义 `NodeTiming` 和 `NodeResult.Timing`，从 [api.go](api.go) 导出类型别名。保留 `Handler`、`Executor.Run` 的签名和按 ID 读取 `Report` 的方式。
- [x] 在 [internal/dag/executor.go](internal/dag/executor.go) 复用任务 goroutine、`completion` 和 `done`，每个已派发的任务只发一次完成事件。
- [x] 每个节点只写一次终态。去掉 `Waiting`、`Ready`、`Running` 的中间写入，保留公开状态常量。
- [x] 验证依赖顺序、并发准入、重复运行、取消、异常退出和未执行节点的零值。
- [x] 通过全仓库竞态测试和静态检查，完成三版性能对照。V4 留到第 2 阶段评估。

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

## 2. Delivery Plan 与 Graph Builder · 下一阶段

- [ ] 用 JuiceFS 九节点示例定义一份最小交付计划，集中声明目标、数据版本和缓存范围。
- [ ] 设计从声明生成 `contract.Graph` 的规则，覆盖可选复制、预热和依赖校验，明确运行时才产生的 Pod UID 的来源。
- [ ] 设计 Graph Builder 时再评估 V4，沿用本次基准作对照。
