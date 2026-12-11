# 给算力节点挂接 Prometheus 和 Grafana

[单节点监控的 DAG](monitoring.graph.json) 包含五个任务。三个抓取任务分别把一台机器的 DCGM、NVMe 和 Node Exporter 接入指定 Prometheus。Grafana 数据源可以同时接入。四项都通过后，最后一个任务挂接仪表盘并查询三个面板。

## 注册能力

两个适配器可以独立使用。在创建 Executor 前，将自己的实现传给相应的注册函数。DAG 的每个节点都有完整输入，`needs` 负责执行顺序。

```go
func registerMonitoring(r *task.Registry, s prometheus.Scraper,
    ds grafana.DataSourceBinder, dashboards grafana.DashboardBinder) error {
    if err := prometheus.RegisterScrape(r, s); err != nil {
        return err
    }
    if err := grafana.RegisterDataSource(r, ds); err != nil {
        return err
    }
    return grafana.RegisterDashboard(r, dashboards)
}
```

这里的包分别来自模块根目录、[adapters/prometheus](../../adapters/prometheus/prometheus.go) 和 [adapters/grafana](../../adapters/grafana/grafana.go)。部署方解析服务引用并管理凭据，三个接口都接收调用方的 `context`。异步作业接单后应继续等待验收结果。重复执行时复用相符的资源；同一目标或 UID 已指向其他资源时返回错误，避免接管现有配置。

## 每个 Exporter 如何验收

| 示例节点 | 验收指标 | 能说明什么 |
| --- | --- | --- |
| `scrape-dcgm` | `DCGM_FI_DEV_GPU_UTIL` | 目标 GPU 有利用率样本，空闲时的 0 也有效。[NVIDIA 指标定义](https://github.com/NVIDIA/dcgm-exporter/blob/main/etc/default-counters.csv) |
| `scrape-nvme` | `nvme_temperature` | 指定 NVMe Exporter 上报了设备温度。示例采用 E4 的 Kelvin 单位；使用其他实现时同步替换指标名和面板单位。[E4 NVMe Exporter](https://github.com/E4-Computer-Engineering/nvme-exporter) |
| `scrape-node` | `node_memory_MemAvailable_bytes` | Linux 主机的可用内存指标可查。[Node Exporter](https://github.com/prometheus/node_exporter) |

1. `Scraper` 根据集群、节点和 exporter 类型解析部署方配置，将已有端点加入抓取或复用已登记的 target。示例的端口、job、instance 和拓扑标签均需与实际部署对齐。
2. 从 Prometheus 读回目标健康状态和最近抓取时间，按实际 target 标签锁定 job 和 instance。共享 Prometheus 中还需用部署方的拓扑标签唯一确定集群和节点，示例通过 `matchLabels` 指定 `cluster` 和 `node`。
3. 从 Prometheus 查询每个指定指标，提交一条匹配序列的标签、数值和**原始样本时间**。例如用原始范围向量取得样本，或结合 `timestamp(...)` 取得来源时间。瞬时查询返回的求值时间会掩盖旧样本。抓取时间和样本都须落在 `maxAgeSeconds` 内；示例为 120 秒，部署时按抓取间隔调整。报告证实每项指标至少有一条样本，逐卡或逐盘验收需要按设备标签分别声明节点。[Prometheus 查询和 target API](https://prometheus.io/docs/prometheus/latest/querying/api/)

## Grafana 如何验收

- **数据源**按部署方绑定的实例和组织解析 `grafanaRef`。用 `dataSourceUID` 创建或复用 Prometheus 数据源，回读类型、实际后端与 UID，并通过这个 UID 发起一次成功查询。[Grafana Prometheus 数据源](https://grafana.com/docs/grafana/latest/datasources/prometheus/configure/)
- **仪表盘**按 `templateRef` 解析版本化模板。示例的 `worker-metrics-v1` 对应[三面板仪表盘 JSON](worker-metrics-v1.json)。按 `dashboardUID` 挂接并回读模板内容，解析已保存面板的实际数据源。从 Grafana 用目标集群和节点变量执行面板自己的查询，在仪表盘时间范围内统计有效数值样本。每个声明的面板都须命中预期数据源且至少有一个样本。空面板和指向其他数据源的面板都会导致节点失败。[Grafana 配置数据源和仪表盘](https://grafana.com/docs/grafana/latest/administration/provisioning/)

示例的面板 1、2、3 分别对应 GPU、NVMe 和主机。对接自己的模板时，把图里的面板 ID、模板引用、数据源 UID 和模板里的查询一并对齐。只需要采集时，可单独注册抓取能力并只使用三个抓取节点。
