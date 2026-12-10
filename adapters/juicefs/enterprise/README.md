# JuiceFS 商业版适配器

从 [enterprise.go](enterprise.go) 查看接入方要实现的接口和任务的注册入口。按图中用到的能力注册，执行工作由接入方已有的平台承担。

| 能力 | 注册入口和接入接口 | 任务契约 |
| --- | --- | --- |
| 开通文件系统，按需创建私有区域 | `RegisterFilesystem(registry, console)`，接入方实现 `Console` | [filesystem.go](filesystem.go) |
| 确认消费 Pod 的 CSI 挂载可读 | `RegisterMount(registry, mounter)`，接入方实现 `Mounter` | [mount.go](mount.go) |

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
