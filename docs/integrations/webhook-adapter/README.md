# nodehealth 外部告警 Adapter（企业微信 / 飞书）

本目录提供一个零外部依赖（仅 Go 标准库）的轻量转发服务，用于把 nodehealth 的标准 Webhook 事件转换为**企业微信群机器人**或**飞书自定义机器人**消息。nodehealth 控制器本身不耦合任何 IM 厂商协议（见 [配置与运维指南](../../configuration.md#外部告警-webhook-通知)）。

```
nodehealth controller --(HTTPS/HTTP + HMAC)--> webhook-adapter --(HTTPS)--> 企业微信群机器人
                                                              \--> 飞书自定义机器人
```

同一份配置可同时启用企业微信与飞书；留空（或 Secret 中对应键为空字符串）的渠道自动禁用。

## 文件说明

| 文件 | 说明 |
| --- | --- |
| `main.go` | 配置加载、HTTP 入口 `/events` `/healthz` `/readyz`、HMAC 校验、去重与投递 |
| `format.go` | nodehealth `EventPayload` 结构、企业微信 Markdown / 飞书卡片报文组装与加签 |
| `main_test.go` `handlers_test.go` | 单元测试（报文格式、加签向量、错误码、重试、去重、鉴权） |
| `Dockerfile` | 以本目录为构建上下文的多架构镜像 |
| `deployment.yaml` | `Deployment` + `Service` + `NetworkPolicy`（命名空间 `nodehealth-system`） |

## 快速开始

### 1. 构建并推送镜像

```bash
docker build -t <your-registry>/nodehealth-webhook-adapter:0.1.0 \
  docs/integrations/webhook-adapter
docker push <your-registry>/nodehealth-webhook-adapter:0.1.0
```

将 `deployment.yaml` 中的 `image` 替换为上述镜像地址。

> 若镜像仓库为私有（如当前 `ghcr.io/scclabs/nodehealth-webhook-adapter`），需在同命名空间创建拉取凭据并配置 `imagePullSecrets`（`deployment.yaml` 已引用 `ghcr-pull`）：
>
> ```bash
> kubectl -n nodehealth-system create secret docker-registry ghcr-pull \
>   --docker-server=ghcr.io \
>   --docker-username=<github-user> \
>   --docker-password=<github-token-with-read-packages>
> ```
>
> 使用 `:dev` 等可变标签时建议保留 `imagePullPolicy: Always`，避免节点缓存旧镜像。

### 2. 创建 Secret

> 凭据只写入 Kubernetes Secret，不要提交到仓库。若只使用其中一个渠道，把未使用渠道的值写成空字符串（保留键名）。

```bash
# 1) 与 nodehealth 共享的 HMAC 签名密钥（同时写入控制器和 Adapter）
kubectl -n nodehealth-system create secret generic nodehealth-webhook-hmac \
  --from-literal=secret="$(openssl rand -hex 32)"

# 2) IM 机器人地址与飞书加签密钥
kubectl -n nodehealth-system create secret generic nodehealth-im-webhook \
  --from-literal=wecom-webhook-url='https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=<WECOM_KEY>' \
  --from-literal=feishu-webhook-url='https://open.feishu.cn/open-apis/bot/v2/hook/<FEISHU_TOKEN>' \
  --from-literal=feishu-sign-secret='<FEISHU_SIGN_SECRET>'
```

- 企业微信群机器人：群设置 → 群机器人 → 添加机器人 → 复制 Webhook 地址。
- 飞书群自定义机器人：群设置 → 群机器人 → 添加自定义机器人 → 复制 Webhook 地址；如开启「签名校验」，把签名密钥填入 `feishu-sign-secret`，未开启则填空即可。
- 飞书签名算法：`sign = base64(HMAC-SHA256(key = timestamp + "\n" + secret, data = ""))`，报文顶层附带 `timestamp` 与 `sign`。

### 3. 部署 Adapter

```bash
# 先把 deployment.yaml 中的镜像地址改成你的镜像
kubectl apply -f docs/integrations/webhook-adapter/deployment.yaml
kubectl -n nodehealth-system rollout status deployment/nodehealth-webhook-adapter
```

部署清单包含：
- `Service`：`nodehealth-webhook-adapter.nodehealth-system.svc.cluster.local:80`
- `NetworkPolicy`：仅允许同命名空间 `app.kubernetes.io/name=nodehealth` 的 Pod 访问 `8080`，出站仅放行 DNS 与 `443`

### 4. 配置 nodehealth 指向 Adapter

在 Helm values 中增加：

```yaml
controller:
  webhook:
    url: "http://nodehealth-webhook-adapter.nodehealth-system.svc.cluster.local/events"
    allowHTTP: true
    allowPrivateIPs: true
    secretName: nodehealth-webhook-hmac
    # events 留空即使用默认事件集合；可按需过滤，例如：
    # events: "NodeQuarantined,QuarantineBlockedByBudget,DomainFaultDetected,NodeRepairRequired"
```

然后升级 Release：

```bash
helm upgrade --install nodehealth oci://ghcr.io/scclabs/charts/nodehealth \
  --namespace nodehealth-system -f <your-values.yaml>
```

也可直接对已有 Release 设置参数。

> **安全权衡**：Adapter 使用集群内 `http://` + `ClusterIP`（私网地址），因此必须同时开启 `controller.webhook.allowHTTP=true` 与 `controller.webhook.allowPrivateIPs=true`，这会放行控制器访问私网地址。建议：
> - 保持 Adapter 清单中的 `NetworkPolicy` 启用，限制 Adapter 的入站来源与出站端口；
> - 若开启了 Chart 的 `networkPolicy.enabled=true`，把 `networkPolicy.webhookPorts` 设为包含 `80`（默认仅 `443`），否则控制器出站会被拦截；
> - 如不希望放宽 SSRF 保护，可把 Adapter 放到集群外或挂 HTTPS Ingress（使用公网可信证书），并把 `url` 改为 `https://...`，同时保持 `allowHTTP`、`allowPrivateIPs` 为 `false`。

### 5. 验证

先在本机验证 Adapter 到 IM 的链路：

```bash
kubectl -n nodehealth-system port-forward svc/nodehealth-webhook-adapter 8080:80
```

另一个终端执行（`HMAC_SECRET` 与 `nodehealth-webhook-hmac` 中的 `secret` 一致）：

```bash
BODY='{"version":"1","event":"NodeQuarantined","timestamp":"2026-12-29T10:00:00Z","cluster":"prod","node":"gn001","layer":"L1","reason":"manual-test","message":"webhook adapter smoke test"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$HMAC_SECRET" -binary | xxd -p -c 256)
curl -sS -X POST http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  -H "X-NodeHealth-Signature: sha256=$SIG" \
  -d "$BODY"
```

返回 `{"status":"delivered",...}` 且 IM 群收到消息即表示链路正常。控制器侧可在日志中搜索 `Failed to deliver webhook event`，或观察指标 `nodehealth_webhook_events_total` / `nodehealth_webhook_circuit_open`（见 [监控指标与可观测性](../../observability.md)）。

## 行为说明

| 项目 | 行为 |
| --- | --- |
| 接收端点 | `POST /events`，请求体为 nodehealth `notify.EventPayload` JSON |
| 签名校验 | 配置 `-verify-secret-file` 后校验 `X-NodeHealth-Signature: sha256=<hex>`（对原始请求体 HMAC-SHA256，常量时间比较）；缺失或不匹配返回 `401` |
| 业务错误码 | 企业微信返回 `errcode != 0`、飞书返回 `code != 0` 或 `StatusCode != 0`（或缺少字段）时，Adapter 返回 `502`，由 nodehealth 按自身策略重试（默认 3 次指数退避）并驱动熔断 |
| 重试去重 | 以原始请求体 SHA-256 为键，按渠道记录最近 `5m` 的成功投递；nodehealth 重试同一事件时跳过已成功渠道，避免重复刷屏；`-dedupe-ttl=0` 可关闭 |
| 部分失败重试 | 同时配置两个渠道时，一个失败另一个成功：返回 `502`，重试时只重发失败渠道 |
| 消息截断 | 企业微信 Markdown 按 4096 字节截断，飞书卡片正文按 8000 字节截断，均保证 UTF-8 边界 |
| 脱敏日志 | 日志只记录渠道名、事件名、节点名与错误原因，不输出包含 key/token 的 Webhook URL |
| 健康检查 | `GET /healthz`、`GET /readyz` 返回 `200 ok` |

### 事件严重级别映射

| 级别 | 事件 | 企业微信标题 | 飞书卡片色 |
| --- | --- | --- | --- |
| 严重 | `NodeQuarantined`、`QuarantineBlockedByBudget`、`DomainFaultDetected`、`DiagnosticFailed`、`NodeDrainTimeout`、`StandbyUnavailable`、`NodeRepairRequired` 及未知事件 | `【严重】` | `red` |
| 警告 | `NodeSuspected`、`DiagnosticInconclusive`、`NodeDrainPending`、`NodeFlappingDetected` | `【警告】` | `orange` |
| 处理中 | `NodeDrained`、`NodeRemediationRequested` | `【处理中】` | `blue` |
| 通知 | `NodeRecovered` | `【通知】` | `green` |

消息正文包含：集群、节点、策略、层级、原因、报告、指标（`metrics` 优先，否则使用 `metric`）、消息、UTC 时间，空字段省略。

## 参数参考

所有参数均可通过命令行标志或环境变量提供；文件类参数优先于内联参数（便于挂载 Kubernetes Secret）。

| 标志 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `-listen` | `LISTEN_ADDR` | `:8080` | HTTP 监听地址 |
| `-wecom-webhook-url` | `WECOM_WEBHOOK_URL` | 空 | 企业微信群机器人 Webhook URL |
| `-wecom-webhook-file` | `WECOM_WEBHOOK_FILE` | 空 | 存放企业微信 Webhook URL 的文件（优先于内联） |
| `-feishu-webhook-url` | `FEISHU_WEBHOOK_URL` | 空 | 飞书自定义机器人 Webhook URL |
| `-feishu-webhook-file` | `FEISHU_WEBHOOK_FILE` | 空 | 存放飞书 Webhook URL 的文件（优先于内联） |
| `-feishu-sign-secret` | `FEISHU_SIGN_SECRET` | 空 | 飞书加签密钥（未开启签名校验时留空） |
| `-feishu-sign-secret-file` | `FEISHU_SIGN_SECRET_FILE` | 空 | 存放飞书加签密钥的文件（优先于内联） |
| `-verify-secret` | `NODEHEALTH_WEBHOOK_SECRET` | 空 | 校验 nodehealth Webhook 签名的 HMAC 密钥 |
| `-verify-secret-file` | `NODEHEALTH_WEBHOOK_SECRET_FILE` | 空 | 存放 HMAC 校验密钥的文件（优先于内联） |
| `-timeout` | — | `5s` | 单次 IM Webhook 请求超时 |
| `-dedupe-ttl` | — | `5m` | 按渠道记忆成功投递的时长，`0` 关闭去重 |

> 文件不存在时启动报错；文件存在但内容为空时视为该配置未设置（用于 Secret 中未启用的渠道）。至少需要配置企业微信或飞书其中一个目标地址。

## 运维注意事项

- **限流**：企业微信与飞书机器人都存在每分钟发送频率上限。短时间大量事件可能被平台限流并返回非 0 业务码，Adapter 会以 `502` 告知 nodehealth 重试；若噪声过多，建议在 `controller.webhook.events` 中筛选需要推送的事件（例如只保留严重与警告类事件）。
- **去重缓存为单副本内存态**：`deployment.yaml` 默认 `replicas: 1`。若扩容到多副本，重试可能因落到不同 Pod 而重复推送同一事件；需要多副本时建议保留 `replicas: 1` 或接受偶发重复。
- **Secret 轮换**：Adapter 在启动时读取 Secret 挂载文件；更新 Secret 后执行 `kubectl -n nodehealth-system rollout restart deployment/nodehealth-webhook-adapter` 使配置生效。nodehealth 控制器侧对签名密钥与 `Authorization` 请求头支持热加载。
- **内容安全**：nodehealth 载荷中的 `message`/`reason` 原样进入 IM 消息；Adapter 仅做长度截断，不做二次过滤。

## 本地测试

```bash
cd docs/integrations/webhook-adapter
go test ./... -race -count=1
go vet ./...
```
