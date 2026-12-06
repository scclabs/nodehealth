# nodehealth — Agent 研发红线

集群级 GPU/RDMA 节点健康隔离与主动诊断算子（API Group：`nodehealth.scclabs.dev/v1alpha1`）。

## 核心规则

- **严禁手工修改自动生成文件**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`charts/nodehealth/templates/crd.yaml`、`charts/nodehealth/templates/rbac.yaml`、`charts/nodehealth/templates/metrics-auth-rbac.yaml`、`**/zz_generated.*.go`。修改 `*_types.go` 或 RBAC 标记后执行 `make manifests generate`。
- **双污点严格分层**：`scclabs.dev/node-suspected` 仅拦截新调度（保护节点存量任务运行完毕后由 `NodeAffinity` 诊断 Job 接手压测）；`scclabs.dev/node-unhealthy` 表示确诊硬件故障。
- **爆炸半径熔断**：所有自动打污点操作必须经过 `QuarantineBudget`（默认池内 ≤5%，保底 1 台）校验，严禁绕过熔断器直接封锁节点。
- **日志规范**：首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。

## 提交前校验

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
make test-contract
```
