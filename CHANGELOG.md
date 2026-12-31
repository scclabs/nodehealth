# Changelog

All notable changes to `nodehealth` are documented in this file.
This project adheres to [Semantic Versioning](https://semver.org/).

## [v0.7.3] - 2026-12-31

### Features
- **Webhook Alerting Hardening**: Added configurable retry, circuit-breaker, and queue flags (`--webhook-max-attempts`, `--webhook-initial-backoff`, `--webhook-max-backoff`, `--webhook-circuit-failure-threshold`, `--webhook-circuit-cooldown`, `--webhook-queue-size`), exposed through Helm values, schema, and templates. Raised the default initial backoff from 200ms to 1s, added a 30s `MaxBackoff` cap, and honored server `Retry-After` (seconds or HTTP-date) on 429/503, capped by `MaxBackoff`.
- **Standalone Webhook Adapter**: Added the `docs/integrations/webhook-adapter` service forwarding nodehealth event webhooks to WeCom or Feishu group robots with HMAC-SHA256 verification, per-target deduplication, severity-based formatting, and deployment manifests.

### Bug Fixes
- **Webhook Event Validation**: Unknown `--webhook-events` / `WebhookConfig.Events` names now fail fast at startup instead of being silently ignored.
- **Graceful Shutdown Delivery**: An in-flight webhook payload interrupted by shutdown cancellation during backoff is now drained instead of dropped (at-least-once delivery).
- **EventBridge Default Allowlist (#40)**: Defaulted `--eventbridge-allowed-controllers` and the Helm value to `training,training-enhancer` so events from arbitrary controllers cannot forge `NodeReport`s.
- **Webhook Adapter Severity Parity**: Aligned standalone `webhook-adapter` severity mapping and colors with the built-in controller adapters (critical / warning / progress / recovery).

### Documentation & Maintenance
- Documented the straggler PrometheusRule dependency on `stragglerDetector.enabled=true` and the WeCom signature caveat (official bot auth uses the URL `key`).
- Fixed E2E harness `reservePort` to avoid duplicate ephemeral ports between health-probe and metrics listeners.

## [v0.7.2] - 2026-12-25

### Features
- **Built-in IM Webhook Adapters (`--webhook-format` / `controller.webhook.format`)**: Added zero-dependency payload adapters for `generic` (default native `EventPayload` JSON), `feishu` (interactive color-coded cards with `timestamp`+`sign` HMAC-SHA256 signing), `dingtalk` (Markdown with query-string signing), `wecom` (Markdown with UTF-8-safe 4096-byte truncation), and `slack` (color-coded attachments). Feishu/DingTalk/WeCom adapters validate response business codes to catch HTTP 200 false-success responses and mark rate-limit codes as retryable.
- **Webhook URL Secret Mounting (`--webhook-url-file` / `controller.webhook.urlSecretName`)**: Webhook endpoint URLs (including IM bot tokens) can be mounted from a read-only Kubernetes Secret with hot reload, validated against HTTPS/SSRF rules on rotation with automatic fallback to the previous endpoint, and redacted in logs for known IM bot path tokens.

### Documentation & Maintenance
- Updated configuration, security, and Helm chart documentation for the new webhook format and URL secret options.

## [v0.7.1] - 2026-12-24

### Bug Fixes
- **Failover Victim Annotation Guard** (#33): Skip writing `nodehealth.scclabs.dev/failover-victim` annotations during L3 escalation when `--enable-failover=false`.

### Documentation & Maintenance
- **CRD Security Flag Docs** (#35): Clarify controller security flags for `allowIPCLock` and `hostNetwork` in CRD reference and configuration docs.
- **Tests & Image Labels** (#34): Avoid hardcoded date in golden peer lease test and add OCI source/description labels to `nodehealth-diag` Dockerfile.

## [v0.7.0] - 2026-12-23

### Highlights
- **Tiered Slow-Node Detection & Peer Straggler Detector (`nodehealth-straggler`)** (#28, #29):
  - Added structured `spec.conditionRules` on `NodeHealthPolicy` supporting `Hard` (immediate L1 unhealthy quarantine) and `Soft` (suspected + automatic L2/L3 active diagnostic verification) actions with per-rule `holdDuration`, `diagnosticProfile`, and `reportReason`.
  - Added `spec.aggregation.trustedSources` allowing trusted system detectors (such as `straggler-detector`) to trigger immediate L2/L3 verification without requiring multiple independent reporters.
  - Shipped standalone `nodehealth-straggler` sidecar/deployment (with Helm templates, RBAC, ServiceMonitor, NetworkPolicy, PrometheusRules, and Grafana panels) comparing intra-job GPU/RDMA peers via Prometheus (`AggMin`/`AggMax` SM clock, intra-node SM clock skew for 1–3 node jobs, DCGM tensor active hang detection, and RoCEv2 RDMA error counters) to file `NodeReport`s automatically.
  - Added NPD slow-node plugins (`check_gpu_throttled.sh`, upgraded `check_rdma_degraded.sh`, `check_storage_mount.sh`) and `nodehealth-diag` slow-node checks.
- **P0/P1 AI GPU Cluster Fault-Handling Enhancements** (#29):
  - **3-Tier Xid Classification & Richer Probes**: Separated fatal/resettable/application Xids (removing application-level Xid 31 from fatal L1), upgraded NPD/diag checks (`remapped_rows.pending`, Fabric Manager/IMEX, `nvidia_peermem`, PCIe ACS, zombie GPU memory holders), and preserved abnormal `NodeCondition` messages in cache transforms.
  - **Topology-Domain Correlated Failure Circuit Breaker (`spec.budget.domainCorrelation`)**: `DomainCorrelationTracker` suppresses cascading quarantines during ToR/Leaf/Rack/CDU correlated bursts with deduplicated `DomainFaultDetected` webhooks/events and `nodehealth_domain_correlation_blocks_total` metrics.
  - **ExpectedAllocatable Capacity Drift Guard (`spec.expectedAllocatable`)**: Automatically quarantines nodes whose allocatable GPU/RDMA resources drift below pool expectations while preserving zero-bloat extended resource retention in `TransformNodeForCache`.
  - **Zero-Privilege Decoupled Tiered Auto-Remediation (`spec.remediation`)**: Added `NodeRemediationReconciler` (opt-in via `--enable-remediation`) orchestrating `GPUReset` → `RestartRuntime` → `NodeReboot` ladders with automatic post-remediation `Verify` and `repair-required=true` / `NodeRepairRequired` RMA escalation.
  - **Golden-Peer 2-Node Joint RDMA Diagnostics (`peerMode: GoldenPeer`)**: Borrows idle standby nodes via `FailoverNodeIndex` to run paired RDMA responder Jobs with automatic responder Job and lease cleanup plus `peerFallbackMode` handling.
  - **Pre-Drain Grace Window & Priority-Aware Standby Failover**: Added `DrainSpec.preDrainGracePeriod` (`NodeDrainPending` webhook/event, `skip-pre-drain` annotation) and `FailoverSpec.minWorkloadPriority` gating standby reservations to high-priority training workloads.
- **Deep Code Audit Hardening & Diagnostic Lifecycle Fixes** (#30, #32):
  - Resolved 39 verified security, concurrency, and reliability findings across controllers, straggler detector, webhook notifier, Helm chart, and scripts: immediate `PolicyStore` reindex & `DeletePolicy` publish ordering, `AutoClearHealthy` guards for L2/L3/RMA/onboarding taints, non-self-extending `DomainCorrelation` cooldown & bucket caps, Straggler `NodeReport` uncached client eliminating RBAC watch 403s, Webhook IPv6 zone/mapped/proxy SSRF hardening, ref-counted `PoolTracker` reservations, GoldenPeer sibling sharing & watch routing, `DiagnosticLogsUnavailable` inconclusive settlement, and Drain/Remediation restart slot hydration.
  - Fixed same-second `NodeReport` attachment collision onto previously settled diagnostic Jobs.
  - Added `NodeAbortPredicate` watch and serialized `cleanupAbortingActiveReport` with `lockNodeDiag` plus UID-guarded `activeNodeJobs`/Job-name fallback so mid-diagnosis Node exemption, Node deletion, sibling aborts, or `Status().Update` 409 conflicts never leak orphan diagnostic or GoldenPeer Jobs.
- **Full-Stack Automated E2E Test Suite & Documentation Overhaul** (#31, #32):
  - Added hermetic `//go:build e2e` suite (`make test-e2e` and GitHub Actions `e2e` job) executing real `-race` binaries (`nodehealth`, `nodehealth-straggler`, `kubectl-nodehealth`) against `envtest` with a fault-injecting HTTPS proxy, real TLS `MutatingWebhookConfiguration`, and mock Webhook/Prometheus servers covering positive lifecycle flows, invalid inputs, concurrency races, dependency outages, SIGKILL recovery, HA leader failover, and zero-orphan cleanup.
  - Cleaned up historical design plans and expanded deployment documentation (`docs/deployment.md`).

### Breaking / Tightened Behaviors
- No CRD schema breaking changes (all new `NodeHealthPolicy` fields are optional and backward-compatible).
- `AutoClearHealthy` strictly preserves L2/L3, `repair-required=true`, and onboarding taints instead of clearing them when L1 conditions recover.
- `EventBridgeReconciler` enforces stricter namespace binding and recent-entry compaction.

## [v0.6.0] - 2026-12-22

### Highlights
- **Workload-Level Standby Node Failover & Admission Webhook** (#25, #27):
  - Dedicated `StandbyFailoverReconciler` reserving healthy topology-matched standby nodes (`scclabs.dev/standby=true` → `scclabs.dev/reserved-for=<victim-id>`) exclusively for the displaced primary GPU/RDMA workload, with automatic claim detection, TTL expiration return-to-standby, and atomic post-`Verify` standby pool refill.
  - Zero-dependency Mutating Admission Webhook (`/mutate-v1-pod`, `/mutate-failover-template`) injecting deterministic `scclabs.dev/reserved-for=<id>` tolerations onto GPU Pods, `batch/v1 Job`, and `jobset.x-k8s.io/v1alpha2 JobSet` templates, honoring top-level `scclabs.dev/failover-eligible: "false"` opt-out.
  - Added `StandbyUnavailable` webhook notification event and Grafana Failover/EventBridge observability panels.
- **100k-Node Scale & Hot-Path Performance Overhaul** (#27):
  - Upgraded `FailoverNodeIndex` to an O(1)/O(S) standby & reservation index with lock-free heartbeat pruning (`5.32 ns/op, 0 allocs`), cutting 100k-node standby candidate selection from `6.65 ms` to `4.82 µs` (**1,380× faster**) and Verify refill evaluation from `2.95 ms` to `3.07 µs` (**960× faster**).
  - Registered `spec.nodeName` Field Indexer and zero-allocation `PodPredicate` (`15.07 ns/op`) for `StandbyFailoverReconciler`, plus shard-aware `NewShardAwareFailoverPodTransform`, RLock fast-path, `NodeDeleteHandler`, and bounded pruning in `NodeVictimTracker`.
  - Replaced multi-roundtrip JSON diffing in `FailoverTemplateHandler` with compact direct RFC 6902 patch construction (`67.3 µs/op` for 10-ReplicatedJob JobSets).
  - Reduced `PolicyStore.OwnedNodeNames` to O(|pool|) direct slice return (`19.4 µs/op`) and added O(K) label-equality short-circuiting to `NodeDrainReconciler.EventPredicate` (`56.78 ns/op, 0 allocs`).
- **Idle-Pool Patrol, Multi-Benchmark Diagnostics & Suspected Sub-Budget** (#20, #21, #22, #23, #24, #26):
  - Added `action: Patrol` for proactive idle-node GPU/RDMA health sweeps and cross-namespace anti-Sybil L2 aggregation (`--require-distinct-namespaces`).
  - Added suspected sub-budget ceiling (`maxSuspectedPercent` / `maxSuspectedMin`) reserving blast-radius headroom for confirmed L1 hardware faults.
  - Introduced `Inconclusive` phase and `manual-intervention` hold when diagnostics fail to execute (image pull, OOM, pending timeout), paired with `kubectl-nodehealth retry` (now guarding healthy nodes unless `--force` is specified) and `NodeRecovered` webhook emission on suspected-node recovery.
  - Expanded `nodehealth-diag` multi-benchmark suite (DCGM, nvbandwidth, FP8/BF16 GEMM SDC, NCCL AllReduce/AlltoAll, RDMA perftest + responder, host STREAM, allowlisted fio storage) with multi-metric threshold rules and NPD custom plugins.
- **Zero-Trust Security, Concurrency & Reliability Hardening** (#27):
  - **EventBridge anti-spoofing & burst cap protection**: Rejects cross-namespace forged Events (`regarding.namespace != event.namespace`), enforces `AllowedNamespaces` strictly on RBAC-controlled `event.namespace`, prioritizes standard `nodehealth.scclabs.dev/evidence-source`, and enforces a sharded in-flight create barrier eliminating Informer cache-lag bypass of `MaxActiveReportsPerNode`.
  - **Webhook SSRF & supply chain**: Added 6to4 (`2002::/16`) and Teredo (`2001::/32`) IPv6 tunnel blocks, startup rejection of universally blocked literal IPs, `stream.c` SHA-256 verification, and bumped indirect `github.com/google/cel-go` to `v0.30.0` (`govulncheck ./...` reports **0 vulnerabilities**).
  - **Failover & L3 race fixes**: 5-attempt Conflict retry on `markBadNodeAllocated` (safe concurrent Drain + Failover), atomic `TryReserveRefill` preventing concurrent Verify refill overshoots, exclusion of deleting/`exempt`/`manual-intervention` spares, Node escalation persisted prior to Job deletion on timeout/Inconclusive, Finalizer retained until diagnostic Job deletion succeeds (zero orphan GPU Jobs), and strict `QuarantineBudget` enforcement across all L3 failure escalation paths.
  - **Helm & CLI hardening**: Preserves self-signed webhook TLS Secret across Helm upgrades via `lookup`, adds `networkPolicy.webhookIngressFrom`, validates taint keys (`IsQualifiedName`) and resource ceiling cross-checks at startup, adds standby/reserved reporting to `kubectl-nodehealth status`, and fixes NPD example `DCGMHealthError=True` condition polarity.

### Breaking / Tightened Behaviors
- No CRD schema breaking changes.
- `EventBridgeReconciler` now rejects `SuspectedNodeFault` Events whose `regarding.namespace` differs from `event.namespace`.
- `kubectl-nodehealth retry` now rejects healthy nodes unless `--force` is explicitly provided.
- Manager startup validation now rejects malformed taint keys or default diagnostic limits exceeding configured max ceilings.

## [v0.5.0] - 2026-12-22
- Added `SuspectedNodeFault` Kubernetes `events.k8s.io/v1` Event bridge (`EventBridgeReconciler`) with server-side FieldSelector and per-node active report caps (#18).
- Fixed `Verify` `last-cleared-at` persistence, sibling pending report refresh, and policy auto-clear node requeue (#12, #13, #14, #19).

## [v0.4.0] - 2026-12-16
- Added `NodeHealthPolicy` multi-pool CRD, `SafeDrain`, `kubectl-nodehealth` CLI plugin, hash sharding, and 100k-node scale optimizations.

## [v0.3.0] - 2026-12-10
- Added L2/L3 active diagnostic verification pipeline, flapping cooldown, and SSRF-hardened HMAC Webhook notifications.

## [v0.2.1] - 2026-12-07
- Initial L1 condition quarantine controller with `QuarantineBudget` blast-radius circuit breaker and Helm chart.
