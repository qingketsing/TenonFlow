# JuiceFS 商业版适配器

从 [enterprise.go](enterprise.go) 查看接入方要实现的接口和任务的注册入口。按图中用到的能力注册，执行工作由接入方已有的平台承担。

| 能力 | 注册入口和接入接口 | 任务契约 |
| --- | --- | --- |
| 开通文件系统，按需创建私有区域 | `RegisterFilesystem(registry, console)`，接入方实现 `Console` | [filesystem.go](filesystem.go) |
| 确认消费 Pod 的 CSI 挂载可读 | `RegisterMount(registry, mounter)`，接入方实现 `Mounter` | [mount.go](mount.go) |
| 按实际执行身份验证源、目的端访问 | `RegisterConnectivity(registry, platform.ProbeRoute)` | [network.go](network.go) |
| 测量单向带宽或对象传输吞吐 | `RegisterBandwidth(registry, platform.MeasureBandwidth)` | [network.go](network.go) |
| 等待并核对 Groups Copy 正式发布 | `RegisterGroupsCopy(registry, platform.EnsurePublished)` | [publication.go](publication.go) |
| 预热并检查指定缓存中的清单覆盖 | `RegisterWarmup(registry, platform.WarmManifest)` | [warmup.go](warmup.go) |
| 验收大量小文件 | `RegisterSmallFiles(registry, platform.ReadSmallFiles)` | [readback.go](readback.go) |
| 验收单个大文件 | `RegisterLargeFile(registry, platform.ReadLargeFile)` | [readback.go](readback.go) |

例如，文件系统已经开通时，只需注册挂载能力。交付流程可以等 `runtime` 容器的 `/models` 挂载就绪，再开始校验模型文件。

## 从导出清单填一份节点声明

[mount.graph.json](mount.graph.json) 是 TenonFlow 可以读取的单节点图。将其中的示例值替换为自己的资源引用。模板采用按 StorageClass 和 PVC 接入的方式，文件系统和 CSI 驱动由环境预先提供。

| 导出的资源 | 怎样用于挂载 |
| --- | --- |
| `Secret` | `input.filesystem` 填预期的文件系统名。导出中 `data.name` 保存其编码值；节点声明使用业务名称。Secret 中的 `token`、`envs` 由集群管理。 |
| `StorageClass` | `input.storageClassName` 对应 `metadata.name`。导出中的驱动为 `csi.juicefs.com`，三个用途的 Secret 引用都已在 `parameters` 中声明。 |
| `ConfigMap` | 导出中的 `config.yaml` 用 `mountPodPatch` 指定企业版挂载镜像和资源配额，由部署方配置 CSI 使用。 |
| `CacheGroup`、`WarmUp` | 对应缓存组和预热任务。需要验证缓存时，在图里另接一个节点。 |

这份导出没有 PVC 或消费 Pod。组图方补上 `target`，指明集群、节点、命名空间、Pod、容器、PVC 和容器内路径。目标 Pod 的声明应引用该 PVC 并配置相应的 `volumeMount`；它可以处于等待挂载的阶段。示例名均为占位值。

## 注册到现有项目

在接入侧实现 `Mounter`，在创建执行器前注册。

```go
import (
    task "example.com/inference-orchestrator"
    "example.com/inference-orchestrator/adapters/juicefs/enterprise"
)

func registerTasks(registry *task.Registry, mounter enterprise.Mounter) error {
    return enterprise.RegisterMount(registry, mounter)
}
```

能力名是 `juicefs.enterprise.mount.ensure`。已有文件系统时，示例节点可以独立放进图里。如果同一张图也负责开通文件系统，就在挂载节点的 `needs` 中写入开通节点的 ID，并在挂载输入中显式填写同一个文件系统名。业务节点可以用 `needs: ["mount-models-on-worker-a"]` 等待挂载完成。

## 接入方何时可以返回成功

1. 在目标集群确认消费 Pod 的 UID、实际节点、容器、PVC 和挂载路径。沿绑定的 PVC、PV 及 CSI 配置核对 StorageClass、驱动和文件系统身份。
2. 从指定容器的挂载视图确认该路径确为目标卷的挂载点，且能读取挂载目录。仅有 PVC Bound、Mount Pod Running 或同名本地目录还不足以放行下游。
3. 用本次观测填写 `MountEvidence.Observed`、`PodUID` 和 `Readable`。如果检查期间 Pod 被替换，应以新 UID 重新核验。模板会将观测值与声明逐项比对。检查模型内容和缓存热度属于后续任务。

已挂载时重新核验并复用；已有挂载与声明冲突时返回错误，保留原挂载。异步平台接单后，适配器继续等待可验证的结果，并响应 `ctx` 的取消或超时。部署方按自身策略授权集群、命名空间和资源范围，凭据由适配器或 CSI 管理。图和运行报告只承载资源标识与观测结果，适配器返回的错误也应脱敏。

## 新算力节点的数据就绪验收

[data-ready.graph.json](data-ready.graph.json) 给出一个源、一个目标地区、一个消费 Pod 的完整示例。可将上表中的 `platform` 替换为自己的接入方，逐项注册所需的方法。每个新增方法接收 `context.Context` 和该任务的 Request，返回对应的 Evidence 和 error。注册层先校验输入，再调用平台，最后核对证据。控制台、探针、传输队列和缓存均由原平台操作。

```mermaid
flowchart LR
    C[源和目标连通] --> B[测量吞吐]
    B --> P[Groups Copy 正式发布]
    M[业务 Pod 挂载] --> S[小文件发布读回]
    M --> L[大文件发布读回]
    P --> S
    P --> L
    S --> W[预热并核对缓存覆盖]
    L --> W
    W --> HS[小文件热读]
    W --> HL[大文件热读]
```

**探测走哪条路。** `runnerRef` 指向真正执行 I/O 的工作负载及其网络和凭据范围。探针应在该身份下读回源端的已知内容。选择 `destinationAccess: "write-read"` 时，在 `probeRef` 指定的专用前缀写入并核验读回；只读链路使用 `"read"`。源和目标的方向由引用明确，反向测量另声明节点。

**带宽如何计算。** 示例先传输 16 MiB 探针数据，再开始复制，避免两者争用同一条路由。平台返回实收负载字节、整个探测的墙钟耗时（微秒）和并发度；注册层计算 MiB/s。示例使用 `object-transfer`，报告的是对象之间的有效吞吐。`tcp` 适用于部署方提供受控对端的链路测试。默认只要求测量有效；只有设置 `minMiBPerSecond` 才会因速度过低失败。

**什么算发布。** 平台按源引用、正式目标引用及冻结的 `manifestRef` 查回或复用原单，请求结果未知时按同一组标识恢复。返回的 job ID、`published` 阶段、正式位置和清单核验必须相符。源扫描、传输完成、目标暂存均为中间状态。平台方法应等待正式结果，或随 context 结束并返回错误。

**从哪里读、读了什么。** 组图方填写同一冻结版本、消费端挂载和实际 Pod UID。平台须在该实例的业务容器内核对挂载、使用业务身份读取正式路径。Pod 更换后重新绑定和验收。先从冻结清单核对声明的目录、条目数、大小和摘要，任何差异都返回错误。小文件示例逐一核对 1,024 个 4 KiB 文件的路径、内容及一个软链接的指向和清单要求的元数据，按不同清单条目计数，返回 files/s 和单文件打开至读完的 P95。大文件示例顺序读完一个 64 MiB 的固定测试文件（取 SHAKE256 对 UTF-8 种子 `tenonflow-groups-probe-v1` 生成的前 64 MiB 字节），核对字节数和 SHA-256，返回首字节耗时和 MiB/s。示例引用是占位值，组图时换成已有测试清单及其真实大小和摘要。

**怎样验热。** `warmup` 要求从目标 `cacheRef` 检查清单范围内已覆盖的逻辑字节；已有缓存可以复用。随后两项 `warm` 读回再次校验内容，并要求该缓存提供本次读取的全部逻辑字节，且同一读取窗口内观测到零回源。无法归因时返回未通过。平台应区分本机页缓存、指定缓存组及对象桶的读流量。前一轮 `published` 读回本身可能填缓存，只证明发布内容可读；这个示例衡量最终缓存状态。若要比较冷、热性能，应使用隔离缓存或等价的独立基线样本。

两项热读都成功后，该 Pod 对这份清单才算就绪。下一个业务节点可以在 `needs` 中同时引用 `small-warm`、`large-warm`。当前执行器按依赖推进，清单、Pod UID 等输入须由组图方显式提供。相同目的地和版本的发布回执可供其他节点复用，每个消费 Pod 单独读回验收。
