/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
)

type managerConfig struct {
	showVersion                       bool
	metricsAddr                       string
	secureMetrics                     bool
	metricsCertDir                    string
	metricsCertName                   string
	metricsCertKey                    string
	enableHTTP2                       bool
	probeAddr                         string
	enableLeaderElection              bool
	leaderElectionID                  string
	shardSelectorStr                  string
	shardID                           int
	shardCount                        int
	unhealthyConditions               string
	unhealthyTaintKey                 string
	suspectedTaintKey                 string
	poolSelectorStr                   string
	maxUnhealthyPercent               int
	maxUnhealthyMin                   int
	maxSuspectedPercent               int
	maxSuspectedMin                   int
	autoClearHealthy                  bool
	enableAutoVerify                  bool
	allowControlPlane                 bool
	dryRun                            bool
	reportTTL                         time.Duration
	conditionHoldDuration             time.Duration
	diagnosticCooldown                time.Duration
	flappingWindow                    time.Duration
	maxDiagnosticsPerWindow           int
	minDistinctTasks                  int
	aggregationWindow                 time.Duration
	requireDistinctNamespaces         bool
	trustedReportSources              string
	diagnosticNamespace               string
	diagnosticImage                   string
	diagnosticCommand                 string
	diagnosticGPUCount                int
	diagnosticAcceleratorResource     string
	diagnosticRuntimeClassName        string
	allowedDiagnosticImagePrefixes    string
	allowedDiagnosticHostPathPrefixes string
	diagnosticStartTimeoutSeconds     int64
	diagnosticImagePullGraceSeconds   int64
	diagnosticTimeoutSeconds          int64
	diagnosticCPULimit                string
	diagnosticMemoryLimit             string
	diagnosticMaxCPULimit             string
	diagnosticMaxMemoryLimit          string
	diagnosticMaxTmpSizeLimit         string
	diagnosticMaxShmSize              string
	diagnosticShmSize                 string
	diagnosticExtraResources          string
	diagnosticAllowIPCLock            bool
	diagnosticHostNetwork             bool
	diagnosticRunAsNonRoot            bool
	diagnosticRunAsUser               int64
	diagnosticImagePullSecrets        string
	diagnosticMetricOperator          string
	extraTolerationKeys               string
	minMetricValue                    float64
	clusterName                       string
	enableDrain                       bool
	maxConcurrentDrains               int
	drainTimeout                      time.Duration
	drainPreGracePeriod               time.Duration
	drainSkipNamespaces               string
	enableRemediation                 bool
	enableEventBridge                 bool
	eventBridgeAllowedControllers     string
	eventBridgeAllowedKinds           string
	eventBridgeAllowedNamespaces      string
	eventBridgeMaxAge                 time.Duration
	enableFailover                    bool
	standbyTaintKey                   string
	reservedTaintKey                  string
	failoverReservationTTL            time.Duration
	failoverVictimRetention           time.Duration
	failoverTargetResources           string
	failoverStableOwnerLabels         string
	failoverMatchNodeLabels           string
	failoverTopologyLabels            string
	failoverAllowCrossTopology        bool
	failoverStandbyTargetPerTopo      int
	failoverMinWorkloadPriority       string
	enableFailoverWebhook             bool
	failoverWebhookPort               int
	failoverWebhookCertDir            string
	failoverWebhookCertName           string
	failoverWebhookKeyName            string
	webhookURL                        string
	webhookURLFile                    string
	webhookFormat                     string
	webhookAllowHTTP                  bool
	webhookAllowPrivateIPs            bool
	webhookAllowProxy                 bool
	webhookSecretFile                 string
	webhookAuthHeaderFile             string
	webhookEvents                     string
	webhookTimeout                    time.Duration
	webhookMaxAttempts                int
	webhookInitialBackoff             time.Duration
	webhookMaxBackoff                 time.Duration
	webhookCircuitFailureThreshold    int
	webhookCircuitCooldown            time.Duration
	webhookQueueSize                  int
	maxConcurrentReconciles           int
	kubeAPIQPS                        float64
	kubeAPIBurst                      int
}

type parsedConfig struct {
	condRules                   []nodehealth.ConditionRule
	poolSel                     labels.Selector
	shardSel                    labels.Selector
	shard                       nodehealth.ShardConfig
	extraRes                    corev1.ResourceList
	diagCmd                     []string
	allowedImagePrefixes        []string
	allowedHostPathPrefixes     []string
	failoverMinWorkloadPriority *int32
	webhookFormat               notify.Format
}

func registerFlags(fs *flag.FlagSet, cfg *managerConfig) {
	fs.BoolVar(&cfg.showVersion, "version", false, "Print version information and exit.")
	fs.StringVar(&cfg.metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to (:8443 for HTTPS, :8080 for HTTP, or 0 to disable).")
	fs.BoolVar(&cfg.secureMetrics, "metrics-secure", true,
		"Serve the metrics endpoint securely via HTTPS with authentication/authorization.")
	fs.StringVar(&cfg.metricsCertDir, "metrics-cert-dir", "",
		"Optional directory containing TLS certificate and key files for the HTTPS metrics server.")
	fs.StringVar(&cfg.metricsCertName, "metrics-cert-name", "tls.crt",
		"TLS certificate filename inside --metrics-cert-dir.")
	fs.StringVar(&cfg.metricsCertKey, "metrics-cert-key", "tls.key",
		"TLS private key filename inside --metrics-cert-dir.")
	fs.BoolVar(&cfg.enableHTTP2, "enable-http2", false, "Enable HTTP/2 on the metrics server.")
	fs.StringVar(&cfg.probeAddr, "health-probe-bind-address", ":8081", "Health probe bind address.")
	fs.BoolVar(&cfg.enableLeaderElection, "leader-elect", false, "Enable leader election.")
	fs.StringVar(&cfg.leaderElectionID, "leader-election-id", "nodehealth.scclabs.dev",
		"Leader election lock identifier.")
	fs.StringVar(&cfg.shardSelectorStr, "shard-selector", "",
		"Optional Node label selector restricting the Informer cache to one horizontal shard "+
			"(e.g. 'topology.kubernetes.io/zone=az-a').")
	fs.IntVar(&cfg.shardID, "shard-id", 0,
		"Zero-based deterministic hash shard index (0 <= shard-id < shard-count).")
	fs.IntVar(&cfg.shardCount, "shard-count", 1,
		"Total number of deterministic hash shards (1 disables hash sharding; >1 enables active-active sharding).")
	fs.StringVar(&cfg.unhealthyConditions, "unhealthy-conditions", "GPUXidError=True,RDMALinkDown=True,GPUHealthy=False",
		"Comma-separated deterministic NodeConditions that trigger permanent quarantine.")
	fs.StringVar(&cfg.unhealthyTaintKey, "unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey,
		"NoSchedule taint key applied to confirmed unhealthy nodes.")
	fs.StringVar(&cfg.suspectedTaintKey, "suspected-taint-key", nodehealth.DefaultSuspectedTaintKey,
		"NoSchedule taint key applied while a suspected node undergoes diagnostic verification.")
	fs.StringVar(&cfg.poolSelectorStr, "pool-selector", "",
		"Optional label selector restricting the node pool (e.g. 'node-role.kubernetes.io/gpu=true').")
	fs.IntVar(&cfg.maxUnhealthyPercent, "max-unhealthy-percent", 5,
		"Maximum percentage of pool nodes that may be automatically quarantined at once (0-100).")
	fs.IntVar(&cfg.maxUnhealthyMin, "max-unhealthy-min", 1,
		"Minimum number of quarantined nodes allowed even in small pools.")
	fs.IntVar(&cfg.maxSuspectedPercent, "max-suspected-percent", -1,
		"Optional maximum percentage of pool nodes that may hold the suspected taint at once "+
			"(0-100; -1 disables the separate suspected sub-cap so suspected shares the full pool budget).")
	fs.IntVar(&cfg.maxSuspectedMin, "max-suspected-min", 0,
		"Minimum number of suspected nodes allowed when --max-suspected-percent >= 0 "+
			"(or exact fixed suspected cap when --max-suspected-percent=0; clamped to total budget limit).")
	fs.BoolVar(&cfg.autoClearHealthy, "auto-clear-healthy", false,
		"Automatically remove unhealthy-taint-key when deterministic unhealthy conditions clear.")
	fs.BoolVar(&cfg.enableAutoVerify, "enable-auto-verify", false,
		"Automatically create action=Verify NodeReports for unhealthy nodes with "+
			"nodehealth.scclabs.dev/auto-verify=true.")
	fs.BoolVar(&cfg.allowControlPlane, "allow-control-plane", false,
		"Allow quarantining control-plane/master nodes (disabled by default for cluster safety).")
	fs.BoolVar(&cfg.dryRun, "dry-run", false,
		"Evaluate rules and budgets without mutating Node taints or launching diagnostic Jobs.")
	fs.DurationVar(&cfg.reportTTL, "report-ttl", 72*time.Hour,
		"TTL for automatically deleting terminal NodeReports (0 disables automatic GC).")
	fs.DurationVar(&cfg.conditionHoldDuration, "condition-hold-duration", 0,
		"Minimum duration a deterministic NodeCondition must remain unhealthy before quarantine.")
	fs.DurationVar(&cfg.diagnosticCooldown, "diagnostic-cooldown", 0,
		"Cooldown period after a node clears diagnostics before re-diagnosing suspected reports.")
	fs.DurationVar(&cfg.flappingWindow, "flapping-window", 24*time.Hour,
		"Time window for counting repeated diagnostic clearances to detect flapping nodes.")
	fs.IntVar(&cfg.maxDiagnosticsPerWindow, "max-diagnostics-per-window", 0,
		"Maximum diagnostic runs per node within flapping-window before halting auto-diagnostics (0 disables).")
	fs.IntVar(&cfg.minDistinctTasks, "min-distinct-tasks", 2,
		"Distinct task reports required within aggregation-window before quarantining a suspected node.")
	fs.DurationVar(&cfg.aggregationWindow, "aggregation-window", 30*time.Minute,
		"Time window for aggregating suspected NodeReports.")
	fs.BoolVar(&cfg.requireDistinctNamespaces, "require-distinct-namespaces", false,
		"Require distinct TaskRef namespaces for tenant-pod and event-bridged Suspected NodeReports during L2 aggregation.")
	fs.StringVar(&cfg.trustedReportSources, "trusted-report-sources", "",
		"Optional comma-separated trusted infrastructure NodeReport spec.source values that bypass min-distinct-tasks "+
			"(never applies to tenant-pod or event-bridged reports).")
	fs.StringVar(&cfg.diagnosticNamespace, "diagnostic-namespace", "nodehealth-system",
		"Namespace where diagnostic benchmark Jobs run.")
	fs.StringVar(&cfg.diagnosticImage, "diagnostic-image", "",
		"Container image for active diagnostic benchmark Jobs.")
	fs.StringVar(&cfg.diagnosticCommand, "diagnostic-command", "",
		"Shell command executed by diagnostic benchmark Jobs (defaults to all_reduce_perf).")
	fs.IntVar(&cfg.diagnosticGPUCount, "diagnostic-gpu-count", 0,
		"GPUs requested per diagnostic benchmark Job (0 for CPU/mock diagnostics).")
	fs.StringVar(&cfg.diagnosticAcceleratorResource, "diagnostic-accelerator-resource",
		nodehealth.DefaultAcceleratorResource,
		"Accelerator device-plugin resource name requested by diagnostic Jobs (e.g. 'nvidia.com/gpu').")
	fs.StringVar(&cfg.diagnosticRuntimeClassName, "diagnostic-runtime-class-name", "",
		"Optional Kubernetes RuntimeClass name for diagnostic Jobs (e.g. 'nvidia').")
	fs.StringVar(&cfg.allowedDiagnosticImagePrefixes, "allowed-diagnostic-image-prefixes", "",
		"Optional comma-separated allowed container image prefixes for diagnostic Jobs.")
	fs.StringVar(&cfg.allowedDiagnosticHostPathPrefixes, "allowed-diagnostic-hostpath-prefixes", "",
		"Optional comma-separated allowed absolute hostPath prefixes for diagnostic storageTestPath mounts "+
			"(empty disables).")
	fs.Int64Var(&cfg.diagnosticStartTimeoutSeconds, "diagnostic-start-timeout-seconds", 1800,
		"Maximum seconds a diagnostic Job may wait to start running before ending Inconclusive (0 disables).")
	fs.Int64Var(&cfg.diagnosticImagePullGraceSeconds, "diagnostic-image-pull-grace-seconds", 60,
		"Grace seconds for retryable image pull failures before ending Inconclusive (0 fails immediately).")
	fs.Int64Var(&cfg.diagnosticTimeoutSeconds, "diagnostic-timeout-seconds", 300,
		"Execution timeout in seconds for diagnostic benchmark Jobs after container start.")
	fs.StringVar(&cfg.diagnosticCPULimit, "diagnostic-cpu-limit", "2",
		"Default CPU limit for diagnostic benchmark Jobs ('0' or empty disables).")
	fs.StringVar(&cfg.diagnosticMemoryLimit, "diagnostic-memory-limit", "2Gi",
		"Default memory limit for diagnostic benchmark Jobs ('0' or empty disables).")
	fs.StringVar(&cfg.diagnosticMaxCPULimit, "diagnostic-max-cpu-limit", "16",
		"Hard upper ceiling on diagnostic Job CPU limit across NodeHealthPolicies ('0' disables ceiling).")
	fs.StringVar(&cfg.diagnosticMaxMemoryLimit, "diagnostic-max-memory-limit", "32Gi",
		"Hard upper ceiling on diagnostic Job memory limit across NodeHealthPolicies ('0' disables ceiling).")
	fs.StringVar(&cfg.diagnosticMaxTmpSizeLimit, "diagnostic-max-tmp-size-limit", "2Gi",
		"Hard upper ceiling on diagnostic Job /tmp EmptyDir size across NodeHealthPolicies ('0' disables ceiling).")
	fs.StringVar(&cfg.diagnosticMaxShmSize, "diagnostic-max-shm-size", "16Gi",
		"Hard upper ceiling on diagnostic Job /dev/shm size across NodeHealthPolicies ('0' disables ceiling).")
	fs.StringVar(&cfg.diagnosticShmSize, "diagnostic-shm-size", "",
		"Optional /dev/shm memory EmptyDir size limit for diagnostic Jobs (e.g. '2Gi').")
	fs.StringVar(&cfg.diagnosticExtraResources, "diagnostic-extra-resources", "",
		"Comma-separated extra k=v resources for diagnostic Jobs (e.g. 'rdma/rdma_shared_device_a=1').")
	fs.BoolVar(&cfg.diagnosticAllowIPCLock, "diagnostic-allow-ipc-lock", false,
		"Grant IPC_LOCK capability to diagnostic Jobs for RDMA/InfiniBand benchmarks.")
	fs.BoolVar(&cfg.diagnosticHostNetwork, "diagnostic-host-network", false,
		"Run diagnostic Jobs with hostNetwork=true for RDMA/InfiniBand benchmarks.")
	fs.BoolVar(&cfg.diagnosticRunAsNonRoot, "diagnostic-run-as-non-root", false,
		"Require diagnostic Jobs to run as non-root (also enforced as a ceiling on NodeHealthPolicies).")
	fs.Int64Var(&cfg.diagnosticRunAsUser, "diagnostic-run-as-user", 0,
		"Optional non-zero numeric UID applied to diagnostic Jobs when --diagnostic-run-as-non-root is enabled.")
	fs.StringVar(&cfg.diagnosticImagePullSecrets, "diagnostic-image-pull-secrets", "",
		"Comma-separated ImagePullSecret names for diagnostic Jobs.")
	fs.StringVar(&cfg.diagnosticMetricOperator, "diagnostic-metric-operator", nodehealth.MetricOperatorGTE,
		"Comparison operator for min-metric-value threshold: gte or lte.")
	fs.StringVar(&cfg.extraTolerationKeys, "extra-toleration-keys", "nvidia.com/gpu",
		"Comma-separated extra taint keys tolerated by diagnostic Jobs.")
	fs.Float64Var(&cfg.minMetricValue, "min-metric-value", 0,
		"Benchmark metric threshold required to clear a suspected node (0 skips threshold check).")
	fs.StringVar(&cfg.clusterName, "cluster-name", "",
		"Optional cluster identifier included in outbound webhook payloads.")
	fs.BoolVar(&cfg.enableDrain, "enable-drain", false,
		"Enable optional safe drain controller for confirmed unhealthy nodes only.")
	fs.IntVar(&cfg.maxConcurrentDrains, "max-concurrent-drains", 2,
		"Maximum number of unhealthy nodes drained concurrently when --enable-drain is true.")
	fs.DurationVar(&cfg.drainTimeout, "drain-timeout", 30*time.Minute,
		"Timeout per node for safe drain before marking DrainTimeout without force-deleting pods.")
	fs.DurationVar(&cfg.drainPreGracePeriod, "drain-pre-grace-period", 0,
		"Optional pre-drain grace period before evicting pods so training workloads can "+
			"flush emergency checkpoints (0s disables).")
	fs.StringVar(&cfg.drainSkipNamespaces, "drain-skip-namespaces", "kube-system,nodehealth-system",
		"Comma-separated namespaces skipped during safe drain.")
	fs.BoolVar(&cfg.enableRemediation, "enable-remediation", false,
		"Enable decoupled tiered auto-remediation state machine for confirmed unhealthy "+
			"nodes (security ceiling for policies).")
	fs.BoolVar(&cfg.enableEventBridge, "enable-event-bridge", true,
		"Enable the SuspectedNodeFault Kubernetes Event bridge that translates Warning Events into Suspected NodeReports.")
	fs.StringVar(&cfg.eventBridgeAllowedControllers, "event-bridge-allowed-controllers", "training,training-enhancer",
		"Comma-separated allowlist of Event reportingController values admitted by the event bridge "+
			"(default training,training-enhancer; empty allows any).")
	fs.StringVar(&cfg.eventBridgeAllowedKinds, "event-bridge-allowed-kinds", "",
		"Optional comma-separated allowlist of Event regarding.kind values admitted by the event bridge (empty allows any).")
	fs.StringVar(&cfg.eventBridgeAllowedNamespaces, "event-bridge-allowed-namespaces", "",
		"Optional comma-separated allowlist of Event namespaces admitted by the event bridge (empty allows any).")
	fs.DurationVar(&cfg.eventBridgeMaxAge, "event-bridge-max-age", nodehealth.DefaultEventBridgeMaxAge,
		"Maximum age of SuspectedNodeFault Events ingested by the event bridge (0 disables age filtering).")
	fs.BoolVar(&cfg.enableFailover, "enable-failover", false,
		"Enable workload-level standby node failover controller for confirmed unhealthy nodes.")
	fs.StringVar(&cfg.standbyTaintKey, "standby-taint-key", nodehealth.DefaultStandbyTaintKey,
		"NoSchedule taint key applied to idle hot-standby nodes.")
	fs.StringVar(&cfg.reservedTaintKey, "reserved-taint-key", nodehealth.DefaultReservedTaintKey,
		"NoSchedule taint key applied to standby nodes reserved exclusively for a recovering workload ID.")
	fs.DurationVar(&cfg.failoverReservationTTL, "failover-reservation-ttl", nodehealth.DefaultFailoverReservationTTL,
		"Timeout before an unclaimed standby node reservation is returned to the standby pool.")
	fs.DurationVar(&cfg.failoverVictimRetention, "failover-victim-retention", nodehealth.DefaultFailoverVictimRetention,
		"Sliding window retaining an abnormally departed primary workload ID on a node for standby failover.")
	fs.StringVar(&cfg.failoverTargetResources, "failover-target-resources",
		strings.Join(nodehealth.DefaultFailoverTargetResources(), ","),
		"Comma-separated Pod resource names eligible for standby failover tracking and webhook injection "+
			"('*' matches all non-system workload Pods).")
	fs.StringVar(&cfg.failoverStableOwnerLabels, "failover-stable-owner-labels",
		strings.Join(nodehealth.DefaultFailoverStableOwnerLabelKeys(), ","),
		"Comma-separated ordered Pod label keys checked before OwnerReferences to derive stable workload failover IDs.")
	fs.StringVar(&cfg.failoverMatchNodeLabels, "failover-match-node-labels",
		strings.Join(nodehealth.DefaultFailoverMatchNodeLabels(), ","),
		"Comma-separated Node label keys that must strictly match between an unhealthy node and replacement standby node.")
	fs.StringVar(&cfg.failoverTopologyLabels, "failover-topology-labels",
		strings.Join(nodehealth.DefaultFailoverTopologyLabels(), ","),
		"Comma-separated Node topology label keys matched when selecting replacement standby nodes.")
	fs.BoolVar(&cfg.failoverAllowCrossTopology, "failover-allow-cross-topology", false,
		"Allow selecting a standby node from another topology domain when no same-topology standby node is available.")
	fs.IntVar(&cfg.failoverStandbyTargetPerTopo, "failover-standby-target-per-topology", 0,
		"Default target count of standby (plus reserved) nodes per hardware/topology bucket "+
			"when Verify clears an unhealthy node (0 disables automatic refill).")
	fs.StringVar(&cfg.failoverMinWorkloadPriority, "failover-min-workload-priority", "",
		"Optional minimum Pod priority required to reserve a standby failover node (empty disables priority gating).")
	fs.BoolVar(&cfg.enableFailoverWebhook, "enable-failover-webhook", false,
		"Enable built-in Pod Mutating Webhook (/mutate-v1-pod) "+
			"to inject workload-scoped standby reservation tolerations.")
	fs.IntVar(&cfg.failoverWebhookPort, "failover-webhook-port", 9443,
		"Port served by the built-in Pod Mutating Webhook server.")
	fs.StringVar(&cfg.failoverWebhookCertDir, "failover-webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs",
		"Directory containing TLS certificate and key for the built-in Pod Mutating Webhook server.")
	fs.StringVar(&cfg.failoverWebhookCertName, "failover-webhook-cert-name", "tls.crt",
		"TLS certificate filename inside --failover-webhook-cert-dir.")
	fs.StringVar(&cfg.failoverWebhookKeyName, "failover-webhook-key-name", "tls.key",
		"TLS private key filename inside --failover-webhook-cert-dir.")
	fs.StringVar(&cfg.webhookURL, "webhook-url", "",
		"Optional webhook endpoint URL for asynchronous quarantine and drain notifications.")
	fs.StringVar(&cfg.webhookURLFile, "webhook-url-file", "",
		"Optional file path containing the webhook endpoint URL (mutually exclusive with --webhook-url).")
	fs.StringVar(&cfg.webhookFormat, "webhook-format", string(notify.FormatGeneric),
		"Outbound webhook payload format: generic, feishu, dingtalk, wecom, or slack.")
	fs.BoolVar(&cfg.webhookAllowHTTP, "webhook-allow-http", false,
		"Allow plain HTTP webhook URLs (HTTPS is required by default).")
	fs.BoolVar(&cfg.webhookAllowPrivateIPs, "webhook-allow-private-ips", false,
		"Allow webhook connections to loopback and private (RFC1918/ULA/CGNAT) IP addresses.")
	fs.BoolVar(&cfg.webhookAllowProxy, "webhook-allow-proxy", false,
		"Allow outbound webhook requests to honor HTTP_PROXY/HTTPS_PROXY environment variables.")
	fs.StringVar(&cfg.webhookSecretFile, "webhook-secret-file", "",
		"Optional file path containing the HMAC-SHA256 secret for webhook signing.")
	fs.StringVar(&cfg.webhookAuthHeaderFile, "webhook-auth-header-file", "",
		"Optional file path containing the Authorization HTTP header value for webhook requests.")
	fs.StringVar(&cfg.webhookEvents, "webhook-events", "",
		"Comma-separated event names to deliver via webhook "+
			"(defaults to quarantine/budget/diagnostic/drain/recovery/flapping events).")
	fs.DurationVar(&cfg.webhookTimeout, "webhook-timeout", notify.DefaultTimeout,
		"HTTP timeout for webhook delivery requests.")
	fs.IntVar(&cfg.webhookMaxAttempts, "webhook-max-attempts", notify.DefaultMaxAttempts,
		"Maximum delivery attempts per webhook event before it is dropped.")
	fs.DurationVar(&cfg.webhookInitialBackoff, "webhook-initial-backoff", notify.DefaultInitialBackoff,
		"Delay after the first failed webhook delivery attempt; subsequent retries double it.")
	fs.DurationVar(&cfg.webhookMaxBackoff, "webhook-max-backoff", notify.DefaultMaxBackoff,
		"Maximum delay between webhook delivery retries (also caps server Retry-After delays).")
	fs.IntVar(&cfg.webhookCircuitFailureThreshold, "webhook-circuit-failure-threshold",
		notify.DefaultCircuitFailureThreshold,
		"Consecutive failed webhook events that open the delivery circuit breaker.")
	fs.DurationVar(&cfg.webhookCircuitCooldown, "webhook-circuit-cooldown", notify.DefaultCircuitCooldown,
		"How long the webhook circuit breaker stays open before allowing a probe.")
	fs.IntVar(&cfg.webhookQueueSize, "webhook-queue-size", notify.DefaultQueueSize,
		"Capacity of the asynchronous webhook delivery queue.")
	fs.IntVar(&cfg.maxConcurrentReconciles, "max-concurrent-reconciles", 4,
		"Maximum concurrent reconciles per controller.")
	fs.Float64Var(&cfg.kubeAPIQPS, "kube-api-qps", 50,
		"Client-side QPS limit for requests to the Kubernetes API server.")
	fs.IntVar(&cfg.kubeAPIBurst, "kube-api-burst", 100,
		"Client-side burst limit for requests to the Kubernetes API server.")
}

func parseFlags() managerConfig {
	var cfg managerConfig
	registerFlags(flag.CommandLine, &cfg)

	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	return cfg
}

func validateAndParseConfig(cfg managerConfig) (parsedConfig, error) {
	if err := validateNumericAndDurationFlags(cfg); err != nil {
		return parsedConfig{}, err
	}
	if err := validateDiagnosticFlags(cfg); err != nil {
		return parsedConfig{}, err
	}

	condRules, err := nodehealth.ParseConditionRules(splitList(cfg.unhealthyConditions))
	if err != nil {
		return parsedConfig{}, fmt.Errorf("invalid flag unhealthy-conditions: %w", err)
	}

	var poolSel labels.Selector
	if strings.TrimSpace(cfg.poolSelectorStr) != "" {
		poolSel, err = labels.Parse(cfg.poolSelectorStr)
		if err != nil {
			return parsedConfig{}, fmt.Errorf("invalid flag pool-selector: %w", err)
		}
	}

	var shardSel labels.Selector
	if strings.TrimSpace(cfg.shardSelectorStr) != "" {
		shardSel, err = labels.Parse(cfg.shardSelectorStr)
		if err != nil {
			return parsedConfig{}, fmt.Errorf("invalid flag shard-selector: %w", err)
		}
	}

	shardCfg := nodehealth.ShardConfig{ID: cfg.shardID, Count: cfg.shardCount}
	if err := shardCfg.Validate(); err != nil {
		return parsedConfig{}, fmt.Errorf("invalid shard flags: %w", err)
	}

	extraRes, err := nodehealth.ParseResourceMap(splitList(cfg.diagnosticExtraResources))
	if err != nil {
		return parsedConfig{}, fmt.Errorf("invalid flag diagnostic-extra-resources: %w", err)
	}
	if cpuQty, ok := extraRes[corev1.ResourceCPU]; ok {
		if err := validateQuantityWithinCeiling(
			"diagnostic-extra-resources.cpu", cpuQty.String(), "diagnostic-max-cpu-limit", cfg.diagnosticMaxCPULimit,
		); err != nil {
			return parsedConfig{}, err
		}
	}
	if memQty, ok := extraRes[corev1.ResourceMemory]; ok {
		if err := validateQuantityWithinCeiling(
			"diagnostic-extra-resources.memory", memQty.String(), "diagnostic-max-memory-limit", cfg.diagnosticMaxMemoryLimit,
		); err != nil {
			return parsedConfig{}, err
		}
	}

	allowedPrefixes := splitList(cfg.allowedDiagnosticImagePrefixes)
	allowedHostPathPrefixes := splitList(cfg.allowedDiagnosticHostPathPrefixes)
	for _, p := range allowedHostPathPrefixes {
		if err := nodehealth.ValidateAllowedHostPathPrefix(p); err != nil {
			return parsedConfig{}, fmt.Errorf("invalid flag allowed-diagnostic-hostpath-prefixes entry %q: %w", p, err)
		}
	}
	diagImage := strings.TrimSpace(cfg.diagnosticImage)
	if diagImage != "" {
		if err := nodehealth.ValidateDiagnosticImage(cfg.diagnosticImage); err != nil {
			return parsedConfig{}, fmt.Errorf("invalid flag diagnostic-image: %w", err)
		}
		if len(allowedPrefixes) > 0 && !nodehealth.MatchesAllowedImagePrefix(diagImage, allowedPrefixes) {
			return parsedConfig{}, fmt.Errorf(
				"invalid flag diagnostic-image=%q: does not match any allowed-diagnostic-image-prefixes", diagImage)
		}
	}

	var diagCmd []string
	if strings.TrimSpace(cfg.diagnosticCommand) != "" {
		diagCmd = []string{cfg.diagnosticCommand}
	}

	var minWorkloadPrio *int32
	if raw := strings.TrimSpace(cfg.failoverMinWorkloadPriority); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return parsedConfig{}, fmt.Errorf("invalid flag failover-min-workload-priority=%q: must be a 32-bit integer", raw)
		}
		p := int32(v)
		minWorkloadPrio = &p
	}

	if strings.TrimSpace(cfg.webhookURL) != "" && strings.TrimSpace(cfg.webhookURLFile) != "" {
		return parsedConfig{}, fmt.Errorf("invalid flags: webhook-url and webhook-url-file are mutually exclusive")
	}
	whFormat, err := notify.ParseFormat(cfg.webhookFormat)
	if err != nil {
		return parsedConfig{}, fmt.Errorf("invalid flag webhook-format: %w", err)
	}
	if err := notify.ValidateEvents(splitList(cfg.webhookEvents)); err != nil {
		return parsedConfig{}, fmt.Errorf("invalid flag webhook-events: %w", err)
	}

	return parsedConfig{
		condRules:                   condRules,
		poolSel:                     poolSel,
		shardSel:                    shardSel,
		shard:                       shardCfg,
		extraRes:                    extraRes,
		diagCmd:                     diagCmd,
		allowedImagePrefixes:        allowedPrefixes,
		allowedHostPathPrefixes:     allowedHostPathPrefixes,
		failoverMinWorkloadPriority: minWorkloadPrio,
		webhookFormat:               whFormat,
	}, nil
}

func validateNumericAndDurationFlags(cfg managerConfig) error {
	if cfg.maxUnhealthyPercent < 0 || cfg.maxUnhealthyPercent > 100 {
		return fmt.Errorf(
			"invalid flag max-unhealthy-percent=%d: must be between 0 and 100", cfg.maxUnhealthyPercent)
	}
	if cfg.maxUnhealthyMin < 0 {
		return fmt.Errorf("invalid flag max-unhealthy-min=%d: must be >= 0", cfg.maxUnhealthyMin)
	}
	if cfg.maxSuspectedPercent < -1 || cfg.maxSuspectedPercent > 100 {
		return fmt.Errorf(
			"invalid flag max-suspected-percent=%d: must be -1 (disabled) or between 0 and 100", cfg.maxSuspectedPercent)
	}
	if cfg.maxSuspectedMin < 0 {
		return fmt.Errorf("invalid flag max-suspected-min=%d: must be >= 0", cfg.maxSuspectedMin)
	}
	if cfg.maxSuspectedMin > 0 && cfg.maxSuspectedPercent < 0 {
		return fmt.Errorf(
			"invalid flags: max-suspected-min=%d requires max-suspected-percent >= 0", cfg.maxSuspectedMin)
	}
	if cfg.maxSuspectedPercent >= 0 && cfg.maxUnhealthyPercent > 0 &&
		cfg.maxSuspectedPercent > cfg.maxUnhealthyPercent && cfg.maxSuspectedPercent != 100 {
		return fmt.Errorf(
			"invalid flag max-suspected-percent=%d: must be <= max-unhealthy-percent (%d) or 100",
			cfg.maxSuspectedPercent, cfg.maxUnhealthyPercent)
	}
	if err := validateFailoverAndTaintFlags(cfg); err != nil {
		return err
	}
	for _, d := range []struct {
		name string
		val  time.Duration
		pos  bool
	}{
		{"report-ttl", cfg.reportTTL, false},
		{"condition-hold-duration", cfg.conditionHoldDuration, false},
		{"diagnostic-cooldown", cfg.diagnosticCooldown, false},
		{"flapping-window", cfg.flappingWindow, false},
		{"event-bridge-max-age", cfg.eventBridgeMaxAge, false},
		{"aggregation-window", cfg.aggregationWindow, true},
		{"drain-timeout", cfg.drainTimeout, true},
		{"drain-pre-grace-period", cfg.drainPreGracePeriod, false},
		{"webhook-timeout", cfg.webhookTimeout, true},
		{"webhook-initial-backoff", cfg.webhookInitialBackoff, true},
		{"webhook-max-backoff", cfg.webhookMaxBackoff, true},
		{"webhook-circuit-cooldown", cfg.webhookCircuitCooldown, true},
		{"failover-reservation-ttl", cfg.failoverReservationTTL, true},
		{"failover-victim-retention", cfg.failoverVictimRetention, true},
	} {
		if d.pos && d.val <= 0 {
			return fmt.Errorf("invalid flag %s=%s: must be > 0", d.name, d.val)
		}
		if !d.pos && d.val < 0 {
			return fmt.Errorf("invalid flag %s=%s: must be >= 0", d.name, d.val)
		}
	}
	for _, n := range []struct {
		name string
		val  int
		min  int
	}{
		{"max-diagnostics-per-window", cfg.maxDiagnosticsPerWindow, 0},
		{"min-distinct-tasks", cfg.minDistinctTasks, 1},
		{"diagnostic-gpu-count", cfg.diagnosticGPUCount, 0},
		{"max-concurrent-reconciles", cfg.maxConcurrentReconciles, 1},
		{"max-concurrent-drains", cfg.maxConcurrentDrains, 1},
		{"webhook-max-attempts", cfg.webhookMaxAttempts, 1},
		{"webhook-circuit-failure-threshold", cfg.webhookCircuitFailureThreshold, 1},
		{"webhook-queue-size", cfg.webhookQueueSize, 1},
	} {
		if n.val < n.min {
			return fmt.Errorf("invalid flag %s=%d: must be >= %d", n.name, n.val, n.min)
		}
	}
	if cfg.webhookMaxBackoff < cfg.webhookInitialBackoff {
		return fmt.Errorf(
			"invalid flags: webhook-max-backoff=%s must be >= webhook-initial-backoff=%s",
			cfg.webhookMaxBackoff, cfg.webhookInitialBackoff)
	}
	if math.IsNaN(cfg.kubeAPIQPS) || math.IsInf(cfg.kubeAPIQPS, 0) || cfg.kubeAPIQPS <= 0 || cfg.kubeAPIBurst <= 0 {
		return fmt.Errorf("invalid flags: kube-api-qps and kube-api-burst must be finite and > 0")
	}
	for _, ns := range splitList(cfg.eventBridgeAllowedNamespaces) {
		if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
			return fmt.Errorf(
				"invalid flag event-bridge-allowed-namespaces entry %q: %s", ns, strings.Join(errs, "; "))
		}
	}
	return nil
}

func validateFailoverAndTaintFlags(cfg managerConfig) error {
	taintFlags := []struct {
		name string
		raw  string
	}{
		{"unhealthy-taint-key", cfg.unhealthyTaintKey},
		{"suspected-taint-key", cfg.suspectedTaintKey},
		{"standby-taint-key", cfg.standbyTaintKey},
		{"reserved-taint-key", cfg.reservedTaintKey},
	}
	seenTaints := make(map[string]string, len(taintFlags))
	for _, tf := range taintFlags {
		val := strings.TrimSpace(tf.raw)
		if val == "" {
			return fmt.Errorf("invalid flag %s: must not be empty", tf.name)
		}
		if val != tf.raw {
			return fmt.Errorf("invalid flag %s=%q: must not have leading or trailing whitespace", tf.name, tf.raw)
		}
		if errs := validation.IsQualifiedName(val); len(errs) > 0 {
			return fmt.Errorf("invalid flag %s=%q: %s", tf.name, val, strings.Join(errs, "; "))
		}
		if prevFlag, dup := seenTaints[val]; dup {
			return fmt.Errorf("invalid flags: %s and %s must be distinct (got %q)", prevFlag, tf.name, val)
		}
		seenTaints[val] = tf.name
	}
	if cfg.failoverStandbyTargetPerTopo < 0 || cfg.failoverStandbyTargetPerTopo > 100 {
		return fmt.Errorf("invalid flag failover-standby-target-per-topology=%d: must be between 0 and 100",
			cfg.failoverStandbyTargetPerTopo)
	}
	if cfg.enableFailoverWebhook {
		if cfg.failoverWebhookPort <= 0 || cfg.failoverWebhookPort > 65535 {
			return fmt.Errorf("invalid flag failover-webhook-port=%d: must be between 1 and 65535",
				cfg.failoverWebhookPort)
		}
		if strings.TrimSpace(cfg.failoverWebhookCertDir) == "" {
			return fmt.Errorf("invalid flag failover-webhook-cert-dir: must not be empty when enable-failover-webhook=true")
		}
	}
	return nil
}

func validateDiagnosticFlags(cfg managerConfig) error {
	if cfg.diagnosticStartTimeoutSeconds < 0 || cfg.diagnosticStartTimeoutSeconds > 86400 {
		return fmt.Errorf(
			"invalid flag diagnostic-start-timeout-seconds=%d: must be between 0 and 86400",
			cfg.diagnosticStartTimeoutSeconds)
	}
	if cfg.diagnosticImagePullGraceSeconds < 0 || cfg.diagnosticImagePullGraceSeconds > 3600 {
		return fmt.Errorf(
			"invalid flag diagnostic-image-pull-grace-seconds=%d: must be between 0 and 3600",
			cfg.diagnosticImagePullGraceSeconds)
	}
	if cfg.diagnosticTimeoutSeconds < 0 || cfg.diagnosticTimeoutSeconds > 86400 {
		return fmt.Errorf(
			"invalid flag diagnostic-timeout-seconds=%d: must be between 0 and 86400",
			cfg.diagnosticTimeoutSeconds)
	}
	if math.IsNaN(cfg.minMetricValue) || math.IsInf(cfg.minMetricValue, 0) {
		return fmt.Errorf("invalid flag min-metric-value: must be finite")
	}
	if ns := strings.TrimSpace(cfg.diagnosticNamespace); ns == "" {
		return fmt.Errorf("invalid flag diagnostic-namespace: must not be empty")
	} else if ns != cfg.diagnosticNamespace {
		return fmt.Errorf(
			"invalid flag diagnostic-namespace=%q: must not have leading or trailing whitespace",
			cfg.diagnosticNamespace)
	} else if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
		return fmt.Errorf("invalid flag diagnostic-namespace=%q: %s", ns, strings.Join(errs, "; "))
	}
	if accel := strings.TrimSpace(cfg.diagnosticAcceleratorResource); accel != "" {
		if errs := validation.IsQualifiedName(accel); len(errs) > 0 {
			return fmt.Errorf("invalid flag diagnostic-accelerator-resource=%q: %s", accel, strings.Join(errs, "; "))
		}
		if !strings.Contains(accel, "/") {
			return fmt.Errorf(
				"invalid flag diagnostic-accelerator-resource=%q: must be an extended resource containing '/'",
				accel)
		}
	}
	if cfg.diagnosticMetricOperator != "" &&
		cfg.diagnosticMetricOperator != nodehealth.MetricOperatorGTE &&
		cfg.diagnosticMetricOperator != nodehealth.MetricOperatorLTE {
		return fmt.Errorf(
			"invalid flag diagnostic-metric-operator=%q: must be gte or lte", cfg.diagnosticMetricOperator)
	}
	for _, qf := range []struct {
		name string
		val  string
	}{
		{"diagnostic-cpu-limit", cfg.diagnosticCPULimit},
		{"diagnostic-memory-limit", cfg.diagnosticMemoryLimit},
		{"diagnostic-max-cpu-limit", cfg.diagnosticMaxCPULimit},
		{"diagnostic-max-memory-limit", cfg.diagnosticMaxMemoryLimit},
		{"diagnostic-max-tmp-size-limit", cfg.diagnosticMaxTmpSizeLimit},
		{"diagnostic-max-shm-size", cfg.diagnosticMaxShmSize},
		{"diagnostic-shm-size", cfg.diagnosticShmSize},
	} {
		if err := validateOptionalQuantity(qf.name, qf.val); err != nil {
			return err
		}
	}
	for _, pair := range []struct {
		defaultFlag string
		defaultVal  string
		ceilingFlag string
		ceilingVal  string
	}{
		{"diagnostic-cpu-limit", cfg.diagnosticCPULimit, "diagnostic-max-cpu-limit", cfg.diagnosticMaxCPULimit},
		{"diagnostic-memory-limit", cfg.diagnosticMemoryLimit, "diagnostic-max-memory-limit", cfg.diagnosticMaxMemoryLimit},
		{"diagnostic-shm-size", cfg.diagnosticShmSize, "diagnostic-max-shm-size", cfg.diagnosticMaxShmSize},
	} {
		if err := validateQuantityWithinCeiling(
			pair.defaultFlag, pair.defaultVal, pair.ceilingFlag, pair.ceilingVal,
		); err != nil {
			return err
		}
	}
	if cfg.diagnosticRunAsUser < 0 {
		return fmt.Errorf("invalid flag diagnostic-run-as-user=%d: must be >= 0", cfg.diagnosticRunAsUser)
	}
	if rc := strings.TrimSpace(cfg.diagnosticRuntimeClassName); rc != "" {
		if errs := validation.IsDNS1123Subdomain(rc); len(errs) > 0 {
			return fmt.Errorf(
				"invalid flag diagnostic-runtime-class-name=%q: %s", rc, strings.Join(errs, "; "))
		}
	}
	return nil
}

func validateOptionalQuantity(flagName, raw string) error {
	v := strings.TrimSpace(raw)
	if v == "" || v == "0" {
		return nil
	}
	q, err := resource.ParseQuantity(v)
	if err != nil {
		return fmt.Errorf("invalid flag %s=%q: %w", flagName, raw, err)
	}
	if q.Sign() < 0 {
		return fmt.Errorf("invalid flag %s=%q: must be non-negative", flagName, raw)
	}
	return nil
}

func validateQuantityWithinCeiling(defaultFlag, defaultRaw, ceilingFlag, ceilingRaw string) error {
	defStr := strings.TrimSpace(defaultRaw)
	ceilStr := strings.TrimSpace(ceilingRaw)
	if defStr == "" || defStr == "0" || ceilStr == "" || ceilStr == "0" {
		return nil
	}
	defQty, err := resource.ParseQuantity(defStr)
	if err != nil || defQty.Sign() <= 0 {
		return nil
	}
	ceilQty, err := resource.ParseQuantity(ceilStr)
	if err != nil || ceilQty.Sign() <= 0 {
		return nil
	}
	if defQty.Cmp(ceilQty) > 0 {
		return fmt.Errorf("invalid flags: %s=%s exceeds %s=%s", defaultFlag, defStr, ceilingFlag, ceilStr)
	}
	return nil
}

func splitList(v string) []string {
	out := []string{}
	for part := range strings.SplitSeq(v, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
