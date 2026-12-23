# NodeHealth 部署指南

本文档面向集群管理员与 AI 基础设施运维人员，提供从 **5 分钟安全演练（Dry-Run）** 到 **大规模 GPU/RDMA 生产上线** 的分步部署手册。所有 Helm 全量参数详见 [charts/nodehealth/README.md](../charts/nodehealth/README.md)，日常运维与机制说明详见 [配置与运维指南](configuration.md)。

---

## 1. 部署概览与组件矩阵

NodeHealth 采用**单核心控制器 + 按需插拔扩展**设计。建议先部署核心控制器并观察节点池纳管情况，再按业务需求逐项开启高级能力：

| 模块 | 是否必选 | 作用 | 开启方式 |
| --- | --- | --- | --- |
| **核心控制器（`nodehealth`）** | 必选 | L1 条件快路、L2 事件桥接与交叉聚合、L3 独占压测 `Job`、`QuarantineBudget` 爆炸半径熔断 | 安装 Helm Chart |
| **`NodeHealthPolicy`（CRD）** | 推荐 | 按节点池划分独立熔断预算、分层 L1 规则、容量守卫、域级熔断与多套诊断 Profile | `kubectl apply` |
| **L1 信号源（NPD / DCGM）** | 推荐 | 将 GPU Xid、RDMA 断链/降级、DCGM、存储挂载异常转为标准 `NodeCondition` | 独立部署官方 NPD Chart + [规则示例](integrations/npd-rules-example.yaml) |
| **多维诊断镜像（`nodehealth-diag`）** | 推荐 | 在 L3 压测中执行 DCGM / `nvbandwidth` / GEMM+SDC / `nccl-tests` / RDMA `perftest` / `STREAM` / `fio` | 在 `NodeHealthPolicy` 中引用 `ghcr.io/scclabs/nodehealth-diag` |
| **慢节点检测器（`nodehealth-straggler`）** | 可选 | 基于 Prometheus/VictoriaMetrics 检测运行期同侪离群慢节点与单机卡间频率偏斜 | Helm `stragglerDetector.enabled=true` |
| **备机定向补位（Standby Failover）** | 可选 | 节点确诊故障时自动将同机型/同拓扑热备节点定向预留给受影响工作负载 | Helm `controller.failover.enabled=true` + Webhook |
| **安全驱逐（Safe Drain）与分级自愈** | 可选 | 仅对确诊 `node-unhealthy` 节点执行尊重 PDB 的安全排空（支持 Pre-Drain Checkpoint）与外部自愈编排 | Helm `controller.drain.enabled=true` / `remediation.enabled=true` |
| **空闲巡检 / 周期复检 CronJob** | 可选 | 定期对空闲健康节点发起无污点 `Patrol` 体检，或对已隔离节点定期 `Verify` 复检 | `kubectl apply` [CronJob 示例](integrations/idle-patrol-cronjob-example.yaml) |
| **可观测性与告警** | 推荐 | Prometheus `ServiceMonitor`、16 条内置 `PrometheusRule`、Grafana Dashboard 与外部 Webhook | Helm `metrics.*` 与 `controller.webhook.*` |

---

## 2. 前置条件与环境自检

### 基础要求

- **Kubernetes**：`1.28+`（需支持 CRD CEL 校验规则与 `policy/v1` Eviction）
- **Helm**：`3.12+`（支持 OCI Registry 直接拉取 Chart）
- **集群权限**：安装 Helm Chart 需具备创建 CRD 与 `ClusterRole` 的集群管理员权限
- **GPU/RDMA 驱动与设备插件**：目标算力节点已就绪 GPU Device Plugin（如 NVIDIA GPU Operator）及可选 RDMA Device Plugin

### 部署前 3 项环境自检

在安装前执行以下命令，确认节点池标签、GPU 运行时和设备资源名称（避免安装后 `poolNodes=0` 或诊断 Pod 无法调用 GPU）：

```bash
# 1. 查看 GPU 节点标签，确定用于 poolSelector / nodeSelector 的键名
#    常见标签：node-role.kubernetes.io/gpu=true、nvidia.com/gpu.present=true、nvidia.com/gpu.product=<机型>
kubectl get nodes --show-labels

# 2. 查看节点上报的扩展设备资源名与数量（如 nvidia.com/gpu、rdma/hca）
kubectl get nodes -o custom-columns='NAME:.metadata.name,GPU:.status.allocatable.nvidia\.com/gpu,RDMA:.status.allocatable.rdma/hca'

# 3. 检查集群是否配置了独立 GPU RuntimeClass（若输出包含 nvidia，L3 压测通常需设置 diagnosticRuntimeClassName=nvidia）
kubectl get runtimeclass
```

---

## 3. 阶段一：5 分钟快速上线（Dry-Run 安全演练）

首次部署强烈建议开启 **Dry-Run 演练模式（`controller.dryRun=true`）**。该模式下控制器完整执行规则匹配、L2 聚合与 `QuarantineBudget` 校验并输出日志、Event 与指标，**绝不修改节点污点、不创建诊断 Job、不驱逐业务 Pod**。

### 方式 A：单条命令直接安装（推荐初次体验）

将 `controller.poolSelector` 替换为第 2 节查到的实际 GPU 节点标签：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  --set controller.dryRun=true \
  --set controller.poolSelector="node-role.kubernetes.io/gpu=true" \
  --set controller.conditionHoldDuration="30s"
```

### 方式 B：使用预置 Dry-Run Values 文件安装（推荐 GitOps 管理）

仓库已提供可直接编辑的演练配置模板 [docs/integrations/values-quickstart-dryrun-example.yaml](integrations/values-quickstart-dryrun-example.yaml)：

```bash
# 先按实际集群标签修改文件中的 controller.poolSelector 与 controller.clusterName
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  -f docs/integrations/values-quickstart-dryrun-example.yaml
```

> **本地源码部署**：若已克隆本仓库或处于内网环境，可将上方 `oci://ghcr.io/scclabs/charts/nodehealth` 替换为本地路径 `./charts/nodehealth`（内网环境同时设置 `image.repository` 指向内部镜像仓库）。

### 立即验证控制器健康状态

```bash
# 1. 确认控制器 Pod 进入 Running 且 Ready (1/1)
kubectl -n nodehealth-system rollout status deployment/nodehealth-nodehealth

# 2. 确认 CRD 已安装
kubectl get crd nodereports.nodehealth.scclabs.dev nodehealthpolicies.nodehealth.scclabs.dev

# 3. 查看启动日志，确认无配置报错且 Informer 同步完成
kubectl -n nodehealth-system logs deployment/nodehealth-nodehealth --tail=50
```

观察 1–2 天控制器日志与 Event，确认未出现误判且目标节点池匹配正确后，即可进入阶段二。

---

## 4. 阶段二：生产部署（高可用 + 节点池策略 + L3 主动诊断）

### 4.1 升级为生产 Helm 配置

仓库提供了与全功能 GPU/RDMA 策略对齐的生产配置模板 [docs/integrations/values-gpu-production-example.yaml](integrations/values-gpu-production-example.yaml)，默认包含：

- **高可用与选主**：`replicaCount: 2`、`leaderElection: true`、`podDisruptionBudget.enabled: true`
- **分层爆炸半径保护**：总隔离预算 `10%`（保底 `1` 台），L2 疑似子上限 `5%`（为 L1 确定性硬故障预留至少一半配额）
- **防抖、防刷与可信来源**：`conditionHoldDuration: 30s`、`requireDistinctNamespaces: true`、`trustedReportSources: "nodehealth-l1-condition,nodehealth-straggler"`
- **L3 多维压测资源天花板与能力护栏**：已放宽至支持 8×GPU + RDMA 压测

> [!IMPORTANT]
> **常见避坑：先调高 Helm 护栏上限，再下发 `NodeHealthPolicy`！**
> 控制器默认诊断容器上限为 `diagnosticMaxCPULimit: "16"`、`diagnosticMaxMemoryLimit: "32Gi"`，且默认关闭 `diagnosticAllowIPCLock` 与 `diagnosticHostNetwork`。如果直接应用 8 卡 RDMA 诊断策略而未通过 Helm 放宽这些全局上限，控制器会出于安全红线拒绝编译该策略，并在 `NodeHealthPolicy.status.conditions` 中报告 `SecurityPolicyError`。使用 `values-gpu-production-example.yaml` 已为你预先对齐全部上限。

按需修改 `values-gpu-production-example.yaml` 中的 `controller.clusterName`、`controller.poolSelector`、`controller.diagnosticRuntimeClassName`（若节点默认运行时已直接支持 GPU 可设为 `""`）与 `controller.allowedDiagnosticImagePrefixes`（内网私有仓库替换为内部前缀），然后升级：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system --create-namespace \
  -f docs/integrations/values-gpu-production-example.yaml
```

### 4.2 创建 `NodeHealthPolicy`

你可以按集群复杂度选择「精简入门策略」或「全功能 8×GPU+RDMA 生产策略」：

#### 选项 1：精简入门策略（快速验证 L1 + L2 + L3 闭环）

先将 `spec.dryRun` 设为 `true` 验证策略编译和节点纳管数，确认无误后再改为 `false`：

```yaml
apiVersion: nodehealth.scclabs.dev/v1alpha1
kind: NodeHealthPolicy
metadata:
  name: gpu-default-pool
spec:
  priority: 100
  dryRun: true # 验证 poolNodes 与基线无误后改为 false
  nodeSelector:
    matchLabels:
      node-role.kubernetes.io/gpu: "true"
  unhealthyConditions:
    - GPUXidError=True
    - RDMALinkDown=True
    - GPUHealthy=False
  conditionHoldDuration: 30s
  budget:
    maxUnhealthyPercent: 5
    minAllowed: 1
  aggregation:
    minDistinctTasks: 2
    window: 30m
  cooldown:
    diagnosticCooldown: 30m
    flappingWindow: 24h
    maxDiagnosticsPerWindow: 3
  diagnostics:
    defaultProfile: gpu-deep-verify
    profiles:
      - name: gpu-deep-verify
        image: ghcr.io/scclabs/nodehealth-diag:0.6.0
        command: ["/opt/diag/bin/diag-runner.sh"]
        args: ["--suite", "gpu-deep-verify"]
        gpuCount: 8 # 按单机实际卡数修改（如 4 或 8）
        cpuLimit: "16"
        memoryLimit: "32Gi"
        shmSize: "8Gi"
        tmpSizeLimit: "1Gi"
        timeoutSeconds: 600
        metricRules:
          - name: dcgm_diag_pass
            operator: eq
            threshold: "1"
          - name: gemm_sdc_errors
            operator: eq
            threshold: "0"
```

#### 选项 2：全功能 8×GPU + RDMA 生产策略

直接基于 [docs/integrations/policy-gpu-rdma-example.yaml](integrations/policy-gpu-rdma-example.yaml) 修改 `nodeSelector.matchLabels`（如 `nvidia.com/gpu.product`）、卡数/网卡数与镜像地址后应用：

```bash
kubectl apply -f docs/integrations/policy-gpu-rdma-example.yaml

# 检查策略是否编译成功（READY 必须为 True，且 POOL NODES 与实际节点数一致）
kubectl get nodehealthpolicies
kubectl describe nodehealthpolicy gpu-h100-rdma-pool
```

### 4.3 Shadow Mode 阈值标定（避免误杀健康节点）

不同代际 GPU（H100 / A100 / L40S 等）与网卡（400Gb / 200Gb）的带宽和算力差异显著。在把 `NodeHealthPolicy` 的性能阈值投入生产封锁前，建议按以下步骤标定 `metricRules`：

1. 先在 `NodeHealthPolicy` 中设置较宽松的初始阈值，选取 **10–30 台已确认健康的同机型空闲节点** 手动发起一次 `action: Patrol`（不打污点）或 `Verify` 采集实测数据：
   ```bash
   kubectl nodehealth patrol <healthy-gpu-node-01> --reason IdlePatrol --watch
   ```
2. 导出所有已完成报告的实测指标分布：
   ```bash
   kubectl get nodereports -o json | jq -r '
     .items[] | select(.status.metrics != null)
     | .spec.nodeName as $n
     | .status.metrics[] | [$n, .name, .value, .unit] | @tsv'
   ```
3. 按机型分别计算推荐阈值并回填到 `metricRules`：
   - **带宽 / 算力类（`gte`）**：$\min(\text{P05} \times 0.92,\ \text{P01} \times 0.95)$
   - **延迟类（`lte`）**：$\max(\text{P95} \times 1.25,\ \text{P99} \times 1.15)$
   - **温度类（`lte`）**：硬件降频温度减 `3~5℃`
   - **确定性错误类（`eq`）**：`dcgm_diag_pass == 1`、`gemm_sdc_errors == 0`、`gpu_thermal_throttle_count == 0`、`rdma_err_delta == 0`
4. 确认健康样本回放误报率为 `0%` 后，将 `NodeHealthPolicy.spec.dryRun` 置为 `false` 正式启用。

---

## 5. 阶段三：按需启用高级模块

以下模块彼此完全解耦，可按集群实际需求任意组合开启。

### 5.1 接入 L1 内核与硬件信号（`node-problem-detector`）

NodeHealth 不内嵌 NPD，请独立部署上游官方 [node-problem-detector](https://github.com/kubernetes/node-problem-detector) Chart，并挂载本仓库提供的规则与脚本：

1. 下发 NPD 监控规则 `ConfigMap`（含 Xid 三级拆分、RDMA 断链/降级、DCGM、僵尸显存进程与存储探测）：
   ```bash
   kubectl apply -f docs/integrations/npd-rules-example.yaml
   ```
2. 将 [docs/integrations/npd-plugins/](integrations/npd-plugins/) 下的 5 个插件脚本打包为 `ConfigMap`（或打入自定义 NPD 镜像）并挂载至 `/opt/nodehealth-plugins/`（赋可执行权限 `0755`）：
   ```bash
   kubectl -n kube-system create configmap nodehealth-npd-plugins \
     --from-file=docs/integrations/npd-plugins/check_dcgm_health.sh \
     --from-file=docs/integrations/npd-plugins/check_gpu_throttled.sh \
     --from-file=docs/integrations/npd-plugins/check_gpu_zombie.sh \
     --from-file=docs/integrations/npd-plugins/check_rdma_degraded.sh \
     --from-file=docs/integrations/npd-plugins/check_storage_mount.sh \
     --dry-run=client -o yaml | kubectl apply -f -
   ```
3. 在官方 NPD Helm Values 中配置以下 4 项启动参数与卷挂载：
   - 启动参数追加：
     - `--config.system-log-monitor=/config/gpu-rdma-monitor.json`
     - `--config.custom-plugin-monitor=/config/dcgm-health-custom-monitor.json`
     - `--config.custom-plugin-monitor=/config/gpu-throttled-custom-monitor.json`
     - `--config.custom-plugin-monitor=/config/rdma-storage-custom-monitor.json`
   - 挂载 `nodehealth-npd-gpu-rdma-rules` 至 `/config/`，挂载 `nodehealth-npd-plugins`（`defaultMode: 0755`）至 `/opt/nodehealth-plugins/`；
   - 挂载可写 `emptyDir` 至 `/var/run/nodehealth-npd`（用于 RDMA / NVLink 错包滑动差分状态文件）；
   - 若启用 `GPUZombieProcess` 规则，NPD Pod 需设置 `hostPID: true`（或挂载宿主机 `/proc` 并传入 `--proc-root /host/proc`）。

> [!WARNING]
> **严禁将 NPD `permanent` 规则绑定到 `GPUHealthy` 条件名！**
> NPD `permanent` 规则健康时置 `Status=False`、异常时置 `Status=True`；而 NodeHealth 默认规则 `GPUHealthy=False` 面向的是 NVIDIA GPU Operator / DCGM Health Monitor（健康时为 `True`）。使用 NPD 自定义插件时请务必使用正极性条件名 `DCGMHealthError`（`DCGMHealthError=True` 表示异常），`docs/integrations/npd-rules-example.yaml` 与 `docs/integrations/policy-gpu-rdma-example.yaml` 已按此安全约定配置。

### 5.2 开启运行期慢节点侦测（`nodehealth-straggler`）

`nodehealth-straggler` 以独立轻量 `Deployment` 运行（最小只读 RBAC，无 `nodes: patch` 权限），通过查询 Prometheus / VictoriaMetrics 识别同作业横向离群慢节点及单机卡间 SM 频率偏斜。

1. 在 Helm Values 中启用（**强烈建议先保持 `dryRun: true` 演练 1–2 周校准阈值**）：
   ```yaml
   controller:
     # 允许 nodehealth-straggler 单条报告直接进入 L2 疑似封锁 + L3 压测复核
     trustedReportSources: "nodehealth-l1-condition,nodehealth-straggler"

   stragglerDetector:
     enabled: true
     dryRun: true # 演练期仅打日志与指标，确认零误报后改为 false
     prometheusURL: "http://prometheus-operated.monitoring.svc:9090" # 或 VictoriaMetrics 地址
     # 若监控后端启用 TLS/鉴权，可通过 Secret 自动只读挂载：
     # prometheusCASecretName: "prom-ca"
     # prometheusBearerTokenSecretName: "prom-token"
     # 按实际 DCGM / Node Exporter 标签调整（默认 Hostname / instance）
     promNodeLabel: "Hostname"
     promRDMANodeLabel: "instance"
     # 开启 networkPolicy.enabled 时同步指定监控后端所在命名空间与端口
     prometheusNamespace: "monitoring"
     prometheusPorts: [8428, 9090]
   ```
2. 确保对应 `NodeHealthPolicy` 已配置 `aggregation.trustedSources: [nodehealth-l1-condition, nodehealth-straggler]` 及匹配 `SlowNode` 的 `slow-node-verify` Profile（见 [policy-gpu-rdma-example.yaml](integrations/policy-gpu-rdma-example.yaml)）。
3. 观察指标 `nodehealth_straggler_evaluations_total` 与 `nodehealth_straggler_detections_total`，确认查询无报错且检出合理后再将 `stragglerDetector.dryRun` 置为 `false`。

### 5.3 开启备机定向补位（Standby Failover）与跨节点 RDMA 压测

启用 Standby Failover 后，节点确诊 `node-unhealthy` 时，控制器会自动按同机型 + 同拓扑挑选一台热备节点切换为 `scclabs.dev/reserved-for=<id>:NoSchedule`，并通过内置 Pod/Job/JobSet Mutating Webhook 自动向受影响工作负载注入容忍。

1. **开启控制器与准入 Webhook**（生产集群推荐配合 `cert-manager` 管理 TLS 证书）：
   ```yaml
   controller:
     failover:
       enabled: true
       matchNodeLabels: "nvidia.com/gpu.product"
       topologyLabels: "topology.kubernetes.io/zone"
       standbyTargetPerTopology: 1 # 维修 Verify 通过后自动回填目标热备数
       # 可选：低于此优先级的实验任务不抢占稀缺热备机
       # minWorkloadPriority: 500
       webhook:
         enabled: true
         certManager:
           enabled: true
           issuerRef:
             name: "selfsigned-cluster-issuer"
             kind: "ClusterIssuer"
   ```
   > 若集群未安装 `cert-manager`，可将 `certManager.enabled` 设为 `false`，Chart 会自动生成并复用自签证书（升级时通过 Helm `lookup` 复用已有 Secret 避免证书抖动）。
2. **标记热备节点**：在每个机型 + 拓扑域挑选预留的热备节点打上待命污点：
   ```bash
   kubectl taint nodes <standby-gpu-node-01> scclabs.dev/standby=true:NoSchedule
   ```
3. **可选：按需退出补位**：对不需要热备补位的测试任务，在 Pod / Job / JobSet 上添加标签 `scclabs.dev/failover-eligible: "false"`。
4. **可选：跨节点 RDMA 压测**：
   - 若已启用 Standby Failover，在 `DiagnosticProfile` 中配置 `peerMode: GoldenPeer` 即可自动借用健康空闲热备节点作为 RDMA 压测对端（无可用热备时默认回退本地 `loopback`）；
   - 如需专用常驻跨机架锚点，可部署 [docs/integrations/rdma-responder-example.yaml](integrations/rdma-responder-example.yaml) 并给锚点节点打标签 `nodehealth.scclabs.dev/rdma-responder=true`。

### 5.4 开启安全驱逐（Safe Drain）与分级自愈编排

- **安全驱逐（Safe Drain）**：仅作用于确诊 `scclabs.dev/node-unhealthy` 节点（绝不驱逐 `node-suspected` 节点），严格遵守 PodDisruptionBudget 且超时绝不强杀 Pod：
  ```yaml
  controller:
    drain:
      enabled: true
      maxConcurrentDrains: 2
      timeout: "30m"
      # 可选：驱逐前预留 2 分钟发出 NodeDrainPending 通知训练任务做紧急 Checkpoint
      preDrainGracePeriod: "2m"
      skipNamespaces: "kube-system,nodehealth-system"
  ```
- **解耦式分级自愈编排（Remediation）**：若集群部署了外部节点修复 Agent（监听 `nodehealth.scclabs.dev/remediation-action` 注解执行 `GPUReset` / `RestartRuntime` / `NodeReboot`），先在 Helm 开启全局开关 `controller.remediation.enabled=true`，再在 `NodeHealthPolicy.spec.remediation` 中配置自愈阶梯（注解协议详见 [配置与运维指南](configuration.md#解耦式分级自愈编排tiered-remediation)）。

### 5.5 部署空闲巡检与周期复检 CronJob

```bash
# 1. 空闲 GPU 节点主动体检（含低优先级 PriorityClass，节点被业务占用自动让出 Cleared(NodeBusy)）
#    应用前请确认 CronJob 环境变量中的 POOL_SELECTOR、GPU_RESOURCE 与容器镜像地址
kubectl apply -f docs/integrations/idle-patrol-cronjob-example.yaml

# 2. 对标记 nodehealth.scclabs.dev/recheck=true 的隔离节点每日自动发起 Verify 复检
kubectl apply -f docs/integrations/scheduled-verify-cronjob-example.yaml
```

### 5.6 开启监控告警、Webhook 通知与网络隔离

1. **创建告警 Webhook 签名/鉴权 Secret**（不通过明文命令行传递密钥，支持自动热轮换）：
   ```bash
   kubectl -n nodehealth-system create secret generic nodehealth-webhook-hmac \
     --from-literal=secret='<your-hmac-signing-secret>'

   # 如目标 Webhook 需要 Authorization 请求头（可选）
   kubectl -n nodehealth-system create secret generic nodehealth-webhook-auth \
     --from-literal=authorization='Bearer <your-token>'
   ```
2. **在 Helm Values 中开启监控、Webhook 与 NetworkPolicy**：
   ```yaml
   controller:
     webhook:
       url: "https://alerts.example.com/nodehealth"
       secretName: "nodehealth-webhook-hmac"
       authHeaderSecretName: "nodehealth-webhook-auth"

   metrics:
     enabled: true
     secure: true
     # 生产建议通过 cert-manager 签发证书填入 tls.secretName，并在 serviceMonitor.tlsConfig 校验 caFile/serverName
     serviceMonitor:
       enabled: true
       additionalLabels:
         release: kube-prometheus-stack
     prometheusRule:
       enabled: true
       additionalLabels:
         release: kube-prometheus-stack
     grafanaDashboard:
       enabled: true

   networkPolicy:
     enabled: true
     diagnosticPodIsolation:
       enabled: true
       # 若使用非 hostNetwork 的跨节点 RDMA Responder 或远程 DCGM，在此追加精准 egress 放行规则
   ```

完整指标清单与 16 条内置告警规则说明见 [监控指标与可观测性](observability.md)。

---

## 6. 安装运维 CLI（`kubectl-nodehealth`）与部署验收

### 安装 `kubectl-nodehealth`

**方式 A：从 GitHub Releases 下载预编译二进制（推荐）**

从本仓库 GitHub Releases 页面下载对应平台二进制（`kubectl-nodehealth-{linux,darwin}-{amd64,arm64}`）与 `kubectl-nodehealth-SHA256SUMS.txt`，校验后放入 `PATH`：

```bash
chmod +x kubectl-nodehealth-<os>-<arch>
sudo mv kubectl-nodehealth-<os>-<arch> /usr/local/bin/kubectl-nodehealth
kubectl nodehealth --help
```

**方式 B：从源码构建**

```bash
make build-cli
sudo install -m 0755 bin/kubectl-nodehealth /usr/local/bin/kubectl-nodehealth
```

### 部署后 5 步快速验收清单

```bash
# 1. 控制器与可选组件全部 Ready
kubectl -n nodehealth-system get pods

# 2. 确认每个 NodeHealthPolicy 均为 Ready=True 且 poolNodes > 0
kubectl get nodehealthpolicies -o wide

# 3. 通过 CLI 查看集群节点健康、隔离与热备池总览
kubectl nodehealth status

# 4. 选取 1 台健康空闲 GPU 节点执行无污点 Patrol 冒烟验证（不打污点、不中断在途任务）
kubectl nodehealth patrol <healthy-gpu-node-01> --reason IdlePatrol --watch

# 5. 查看诊断报告状态与解析出的多维硬件指标
kubectl get nodereports
kubectl describe nodereport <patrol-report-name>
```

---

## 7. 升级、回滚与安全卸载

### 平滑升级与回滚

```bash
# 升级至最新 Chart 版本（自动保留已有 values 与非 cert-manager Webhook TLS Secret）
helm upgrade nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system \
  -f values-prod.yaml

# 如需回滚至上一版本
helm history nodehealth --namespace nodehealth-system
helm rollback nodehealth <REVISION> --namespace nodehealth-system
```

### 安全卸载

默认 `crds.keep=true`，执行 `helm uninstall` 会保留 CRD 及已有 `NodeHealthPolicy` / `NodeReport` 历史数据，避免误删：

```bash
helm uninstall nodehealth --namespace nodehealth-system
```

若确认**彻底停用并清理集群**：

```bash
# 1. （可选）解除节点上残留的 NodeHealth 污点，避免集群失去控制器后污点滞留
kubectl taint nodes --all scclabs.dev/node-suspected- scclabs.dev/node-unhealthy- scclabs.dev/standby- scclabs.dev/reserved-for- 2>/dev/null || true

# 2. （可选）删除 CRD（将同时清空所有 NodeReport 与 NodeHealthPolicy）
kubectl delete crd nodereports.nodehealth.scclabs.dev nodehealthpolicies.nodehealth.scclabs.dev
```

---

## 8. 常见部署问题排查（Troubleshooting）

| 常见现象 | 排查命令 | 常见根因与修复方式 |
| --- | --- | --- |
| **`NodeHealthPolicy` 显示 `Ready=False`（`SecurityPolicyError`）** | `kubectl describe nhp <policy-name>` | 策略请求了超过控制器全局天花板的资源或能力（如 `cpuLimit`/`memoryLimit` 超过 `diagnosticMax*Limit`、镜像未匹配 `allowedDiagnosticImagePrefixes`、或未在 Helm 开启 `diagnosticAllowIPCLock`/`diagnosticHostNetwork`/`drain.enabled`/`remediation.enabled`）。按报错信息调大对应 Helm 参数并 `helm upgrade` 即可自动恢复。 |
| **`NodeHealthPolicy.status.poolNodes` 为 `0`** | `kubectl get nodes -l <selector>` | ① `nodeSelector` 与节点实际标签不匹配；② 目标节点带有 `node-role.kubernetes.io/control-plane` / `master` 标签（默认受控制面保护跳过）；③ 同节点被更高 `priority` 的其他 `NodeHealthPolicy` 优先接管。 |
| **L3 诊断报告收口为 `Inconclusive`（节点保持 `node-suspected`）** | `kubectl describe nr <report-name>` 与 `kubectl -n nodehealth-system get events` | 压测容器未能正常运行（按设计绝不误判确诊）：① 私有镜像缺 `diagnosticImagePullSecrets` 导致 `ImagePullBackOff`；② 节点 GPU 运行时非默认运行时且未配置 `diagnosticRuntimeClassName: "nvidia"`；③ 节点被长跑任务占卡超出 `diagnosticStartTimeoutSeconds`；④ 诊断内存上限过小导致 `OOMKilled`。修复配置后执行 `kubectl nodehealth retry <node> --watch` 重试。 |
| **接入 NPD 后全部健康 GPU 节点被立即隔离** | `kubectl describe node <node> \| grep -A5 Conditions` | NPD `permanent` 规则被错误绑定到了 `GPUHealthy`（极性反转）。改用正极性 `DCGMHealthError=True`（见 [npd-rules-example.yaml](integrations/npd-rules-example.yaml)），切勿把 NPD `permanent` 规则绑定到 `GPUHealthy`。 |
| **Failover Webhook 创建 Pod/Job 时提示 TLS 或超时错误** | `kubectl -n nodehealth-system logs deployment/nodehealth-nodehealth` 与 `kubectl get mutatingwebhookconfigurations` | Webhook 默认 `failurePolicy: Ignore` 不会阻塞业务调度。检查：① 启用 `certManager.enabled=true` 时 `issuerRef` 是否存在且 Certificate 就绪；② 开启 `networkPolicy.enabled=true` 时是否通过 `networkPolicy.webhookIngressFrom` 放行了 API Server 到 9443 端口的入站流量。 |
| **`nodehealth-straggler` 无检出或报 PromQL 查询失败** | `kubectl -n nodehealth-system logs deployment/nodehealth-nodehealth-straggler` | ① `prometheusURL` 不可达或被 `networkPolicy` 拦截（检查 `stragglerDetector.prometheusNamespace` 与 `prometheusPorts`）；② DCGM/Node Exporter 标签名与 `promNodeLabel`（默认 `Hostname`）/ `promRDMANodeLabel`（默认 `instance`）不一致；③ 同作业同角色节点数 `< minPeerNodes`（默认 `4`）或中位 GPU 利用率 `< 30%`（Checkpoint/空闲期自动跳过）。 |
| **故障节点未被自动隔离，报告停留在 `BlockedByBudget`** | `kubectl get nhp` 与 `kubectl describe node <node>` | 触发了 `QuarantineBudget`（总预算或 `maxSuspectedPercent` 子上限）或 `domainCorrelation` 同域关联熔断（疑似交换机/机柜级公共故障）。优先排查集群级公共设施异常或存量故障节点，切勿盲目调大熔断上限。 |

---

## 相关文档

- [Helm Chart 部署与参数参考](../charts/nodehealth/README.md)
- [CRD 接口参考](crd-reference.md)
- [配置与运维指南](configuration.md)
- [安全与隔离架构](security.md)
- [监控指标与可观测性](observability.md)
- [`nodehealth-diag` 多维诊断镜像说明](../images/nodehealth-diag/README.md)
