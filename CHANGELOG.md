# Changelog

All notable changes to `nodehealth` are documented in this file.
This project adheres to [Semantic Versioning](https://semver.org/).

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
