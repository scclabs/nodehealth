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
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/nodehealth/api/v1alpha1"
	"github.com/scclabs/nodehealth/internal/metrics"
	"github.com/scclabs/nodehealth/internal/nodehealth"
	"github.com/scclabs/nodehealth/internal/notify"
	"github.com/scclabs/nodehealth/internal/version"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(nhv1alpha1.AddToScheme(scheme))
}

type managerConfig struct {
	showVersion                    bool
	metricsAddr                    string
	secureMetrics                  bool
	metricsCertDir                 string
	metricsCertName                string
	metricsCertKey                 string
	enableHTTP2                    bool
	probeAddr                      string
	enableLeaderElection           bool
	leaderElectionID               string
	shardSelectorStr               string
	unhealthyConditions            string
	unhealthyTaintKey              string
	suspectedTaintKey              string
	poolSelectorStr                string
	maxUnhealthyPercent            int
	maxUnhealthyMin                int
	autoClearHealthy               bool
	enableAutoVerify               bool
	allowControlPlane              bool
	dryRun                         bool
	reportTTL                      time.Duration
	conditionHoldDuration          time.Duration
	diagnosticCooldown             time.Duration
	flappingWindow                 time.Duration
	maxDiagnosticsPerWindow        int
	minDistinctTasks               int
	aggregationWindow              time.Duration
	diagnosticNamespace            string
	diagnosticImage                string
	diagnosticCommand              string
	diagnosticGPUCount             int
	diagnosticAcceleratorResource  string
	diagnosticRuntimeClassName     string
	allowedDiagnosticImagePrefixes string
	diagnosticTimeoutSeconds       int64
	diagnosticCPULimit             string
	diagnosticMemoryLimit          string
	diagnosticMaxCPULimit          string
	diagnosticMaxMemoryLimit       string
	diagnosticMaxTmpSizeLimit      string
	diagnosticMaxShmSize           string
	diagnosticShmSize              string
	diagnosticExtraResources       string
	diagnosticAllowIPCLock         bool
	diagnosticHostNetwork          bool
	diagnosticRunAsNonRoot         bool
	diagnosticRunAsUser            int64
	diagnosticImagePullSecrets     string
	diagnosticMetricOperator       string
	extraTolerationKeys            string
	minMetricValue                 float64
	clusterName                    string
	enableDrain                    bool
	maxConcurrentDrains            int
	drainTimeout                   time.Duration
	drainSkipNamespaces            string
	webhookURL                     string
	webhookAllowHTTP               bool
	webhookAllowPrivateIPs         bool
	webhookSecretFile              string
	webhookAuthHeaderFile          string
	webhookEvents                  string
	webhookTimeout                 time.Duration
	maxConcurrentReconciles        int
	kubeAPIQPS                     float64
	kubeAPIBurst                   int
}

type parsedConfig struct {
	condRules            []nodehealth.ConditionRule
	poolSel              labels.Selector
	shardSel             labels.Selector
	extraRes             corev1.ResourceList
	diagCmd              []string
	allowedImagePrefixes []string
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
	fs.StringVar(&cfg.unhealthyConditions, "unhealthy-conditions", "GPUXidError=True,RDMALinkDown=True,GPUHealthy=False",
		"Comma-separated deterministic NodeConditions that trigger permanent quarantine.")
	fs.StringVar(&cfg.unhealthyTaintKey, "unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey,
		"NoSchedule taint key applied to confirmed unhealthy nodes.")
	fs.StringVar(&cfg.suspectedTaintKey, "suspected-taint-key", nodehealth.DefaultSuspectedTaintKey,
		"NoSchedule taint key applied while a suspected node undergoes diagnostic verification.")
	fs.StringVar(&cfg.poolSelectorStr, "pool-selector", "",
		"Optional label selector restricting the node pool (e.g. 'node-role.kubernetes.io/gpu=true').")
	fs.IntVar(&cfg.maxUnhealthyPercent, "max-unhealthy-percent", 5,
		"Maximum percentage of pool nodes that may be automatically quarantined at once (1-100).")
	fs.IntVar(&cfg.maxUnhealthyMin, "max-unhealthy-min", 1,
		"Minimum number of quarantined nodes allowed even in small pools.")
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
	fs.Int64Var(&cfg.diagnosticTimeoutSeconds, "diagnostic-timeout-seconds", 300,
		"ActiveDeadlineSeconds for diagnostic benchmark Jobs.")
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
	fs.StringVar(&cfg.drainSkipNamespaces, "drain-skip-namespaces", "kube-system,nodehealth-system",
		"Comma-separated namespaces skipped during safe drain.")
	fs.StringVar(&cfg.webhookURL, "webhook-url", "",
		"Optional webhook endpoint URL for asynchronous quarantine and drain notifications.")
	fs.BoolVar(&cfg.webhookAllowHTTP, "webhook-allow-http", false,
		"Allow plain HTTP webhook URLs (HTTPS is required by default).")
	fs.BoolVar(&cfg.webhookAllowPrivateIPs, "webhook-allow-private-ips", false,
		"Allow webhook connections to loopback and private (RFC1918/ULA) IP addresses.")
	fs.StringVar(&cfg.webhookSecretFile, "webhook-secret-file", "",
		"Optional file path containing the HMAC-SHA256 secret for webhook signing.")
	fs.StringVar(&cfg.webhookAuthHeaderFile, "webhook-auth-header-file", "",
		"Optional file path containing the Authorization HTTP header value for webhook requests.")
	fs.StringVar(&cfg.webhookEvents, "webhook-events", "",
		"Comma-separated event names to deliver via webhook "+
			"(defaults to quarantine/budget/diagnostic/drain/recovery/flapping events).")
	fs.DurationVar(&cfg.webhookTimeout, "webhook-timeout", notify.DefaultTimeout,
		"HTTP timeout for webhook delivery requests.")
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
	if cfg.maxUnhealthyPercent < 0 || cfg.maxUnhealthyPercent > 100 {
		return parsedConfig{}, fmt.Errorf(
			"invalid flag max-unhealthy-percent=%d: must be between 0 and 100", cfg.maxUnhealthyPercent)
	}
	if cfg.maxUnhealthyMin < 0 {
		return parsedConfig{}, fmt.Errorf(
			"invalid flag max-unhealthy-min=%d: must be >= 0", cfg.maxUnhealthyMin)
	}
	if cfg.kubeAPIQPS <= 0 || cfg.kubeAPIBurst <= 0 {
		return parsedConfig{}, fmt.Errorf("invalid flags: kube-api-qps and kube-api-burst must be > 0")
	}
	if cfg.diagnosticMetricOperator != "" &&
		cfg.diagnosticMetricOperator != nodehealth.MetricOperatorGTE &&
		cfg.diagnosticMetricOperator != nodehealth.MetricOperatorLTE {
		return parsedConfig{}, fmt.Errorf(
			"invalid flag diagnostic-metric-operator=%q: must be gte or lte", cfg.diagnosticMetricOperator)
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

	extraRes, err := nodehealth.ParseResourceMap(splitList(cfg.diagnosticExtraResources))
	if err != nil {
		return parsedConfig{}, fmt.Errorf("invalid flag diagnostic-extra-resources: %w", err)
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
			return parsedConfig{}, err
		}
	}
	if cfg.diagnosticRunAsUser < 0 {
		return parsedConfig{}, fmt.Errorf("invalid flag diagnostic-run-as-user=%d: must be >= 0", cfg.diagnosticRunAsUser)
	}
	if rc := strings.TrimSpace(cfg.diagnosticRuntimeClassName); rc != "" {
		if errs := validation.IsDNS1123Subdomain(rc); len(errs) > 0 {
			return parsedConfig{}, fmt.Errorf(
				"invalid flag diagnostic-runtime-class-name=%q: %s", rc, strings.Join(errs, "; "))
		}
	}

	allowedPrefixes := splitList(cfg.allowedDiagnosticImagePrefixes)
	diagImage := strings.TrimSpace(cfg.diagnosticImage)
	if len(allowedPrefixes) > 0 && diagImage != "" && !matchesAllowedPrefix(diagImage, allowedPrefixes) {
		return parsedConfig{}, fmt.Errorf(
			"invalid flag diagnostic-image=%q: does not match any allowed-diagnostic-image-prefixes", diagImage)
	}

	var diagCmd []string
	if strings.TrimSpace(cfg.diagnosticCommand) != "" {
		diagCmd = []string{cfg.diagnosticCommand}
	}

	return parsedConfig{
		condRules:            condRules,
		poolSel:              poolSel,
		shardSel:             shardSel,
		extraRes:             extraRes,
		diagCmd:              diagCmd,
		allowedImagePrefixes: allowedPrefixes,
	}, nil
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

func matchesAllowedPrefix(image string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if prefix != "" && strings.HasPrefix(image, prefix) {
			return true
		}
	}
	return false
}

func buildNotifier(cfg managerConfig) (notify.Notifier, *notify.WebhookNotifier) {
	if strings.TrimSpace(cfg.webhookURL) == "" {
		return notify.NoopNotifier{}, nil
	}
	webhookNotifier, err := notify.NewWebhookNotifier(notify.WebhookConfig{
		URL:             strings.TrimSpace(cfg.webhookURL),
		AllowHTTP:       cfg.webhookAllowHTTP,
		AllowPrivateIPs: cfg.webhookAllowPrivateIPs,
		SecretFile:      strings.TrimSpace(cfg.webhookSecretFile),
		AuthHeaderFile:  strings.TrimSpace(cfg.webhookAuthHeaderFile),
		Events:          splitList(cfg.webhookEvents),
		Timeout:         cfg.webhookTimeout,
		ClusterName:     strings.TrimSpace(cfg.clusterName),
		OnSent: func(ev, result string) {
			metrics.WebhookEventsTotal.WithLabelValues(ev, result).Inc()
		},
		OnDropped: func(ev string) {
			metrics.WebhookDroppedTotal.WithLabelValues(ev).Inc()
		},
	})
	if err != nil {
		setupLog.Error(err, "Invalid webhook configuration", "flag", "webhook-url")
		os.Exit(1)
	}
	return webhookNotifier, webhookNotifier
}

func buildManagerOptions(cfg managerConfig, shardSel labels.Selector) ctrl.Options {
	var tlsOpts []func(*tls.Config)
	if !cfg.enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}
	metricsOpts := metricsserver.Options{
		BindAddress:   cfg.metricsAddr,
		SecureServing: cfg.secureMetrics,
		CertDir:       strings.TrimSpace(cfg.metricsCertDir),
		CertName:      strings.TrimSpace(cfg.metricsCertName),
		KeyName:       strings.TrimSpace(cfg.metricsCertKey),
		TLSOpts:       tlsOpts,
	}
	if cfg.secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	diagSelector := labels.SelectorFromSet(labels.Set{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
	})
	leaderElectionID := strings.TrimSpace(cfg.leaderElectionID)
	if leaderElectionID == "" {
		leaderElectionID = "nodehealth.scclabs.dev"
	}

	nodeCacheCfg := cache.ByObject{
		Transform: nodehealth.TransformNodeForCache,
	}
	if shardSel != nil {
		nodeCacheCfg.Label = shardSel
	}

	return ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsOpts,
		HealthProbeBindAddress:        cfg.probeAddr,
		LeaderElection:                cfg.enableLeaderElection,
		LeaderElectionID:              leaderElectionID,
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: nodeCacheCfg,
				&corev1.Pod{}: {
					Namespaces: map[string]cache.Config{cfg.diagnosticNamespace: {}},
					Label:      diagSelector,
					Transform:  nodehealth.TransformPodForCache,
				},
				&batchv1.Job{}: {
					Namespaces: map[string]cache.Config{cfg.diagnosticNamespace: {}},
					Label:      diagSelector,
				},
			},
		},
	}
}

func registerTrackerHandlers(
	mgr ctrl.Manager,
	policyStore *nodehealth.PolicyStore,
	reportTracker *nodehealth.ReportTracker,
) {
	if nodeInformer, err := mgr.GetCache().GetInformer(context.Background(), &corev1.Node{}); err != nil {
		setupLog.Error(err, "Failed to register Node informer handler")
		os.Exit(1)
	} else if _, err := nodeInformer.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
		setupLog.Error(err, "Failed to attach PolicyStore to Node informer")
		os.Exit(1)
	}
	if polInformer, err := mgr.GetCache().GetInformer(context.Background(), &nhv1alpha1.NodeHealthPolicy{}); err != nil {
		setupLog.Error(err, "Failed to register NodeHealthPolicy informer handler")
		os.Exit(1)
	} else if _, err := polInformer.AddEventHandler(policyStore); err != nil {
		setupLog.Error(err, "Failed to attach PolicyStore to NodeHealthPolicy informer")
		os.Exit(1)
	}
	if repInformer, err := mgr.GetCache().GetInformer(context.Background(), &nhv1alpha1.NodeReport{}); err != nil {
		setupLog.Error(err, "Failed to register NodeReport informer handler")
		os.Exit(1)
	} else if _, err := repInformer.AddEventHandler(reportTracker); err != nil {
		setupLog.Error(err, "Failed to attach ReportTracker to NodeReport informer")
		os.Exit(1)
	}
}

func setupControllers(
	mgr ctrl.Manager,
	cfg managerConfig,
	policyStore *nodehealth.PolicyStore,
	notifier notify.Notifier,
	podLogReader nodehealth.PodLogReader,
) {
	if err := (&nodehealth.NodeConditionReconciler{
		Client:                  mgr.GetClient(),
		Policies:                policyStore,
		UnhealthyTaintKey:       cfg.unhealthyTaintKey,
		AllowControlPlane:       cfg.allowControlPlane,
		DryRun:                  cfg.dryRun,
		EnableAutoVerify:        cfg.enableAutoVerify,
		Notifier:                notifier,
		MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-conditions")
		os.Exit(1)
	}

	if err := (&nodehealth.NodeReportReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		LogReader:               podLogReader,
		Policies:                policyStore,
		UnhealthyTaintKey:       cfg.unhealthyTaintKey,
		SuspectedTaintKey:       cfg.suspectedTaintKey,
		AllowControlPlane:       cfg.allowControlPlane,
		DiagnosticNamespace:     cfg.diagnosticNamespace,
		ExtraTolerationKeys:     splitList(cfg.extraTolerationKeys),
		DryRun:                  cfg.dryRun,
		ReportTTL:               cfg.reportTTL,
		Notifier:                notifier,
		MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-reports")
		os.Exit(1)
	}

	if err := (&nodehealth.NodeHealthPolicyReconciler{
		Client:   mgr.GetClient(),
		Policies: policyStore,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-policies")
		os.Exit(1)
	}

	if cfg.enableDrain {
		if err := (&nodehealth.NodeDrainReconciler{
			Client:                  mgr.GetClient(),
			PodReader:               mgr.GetAPIReader(),
			Policies:                policyStore,
			UnhealthyTaintKey:       cfg.unhealthyTaintKey,
			AllowControlPlane:       cfg.allowControlPlane,
			MaxConcurrentDrains:     cfg.maxConcurrentDrains,
			DrainTimeout:            cfg.drainTimeout,
			SkipNamespaces:          splitList(cfg.drainSkipNamespaces),
			Notifier:                notifier,
			MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-drain")
			os.Exit(1)
		}
	}
}

type cacheSyncRunnable struct {
	cache  cache.Cache
	synced *atomic.Bool
}

func (r cacheSyncRunnable) Start(ctx context.Context) error {
	if r.cache.WaitForCacheSync(ctx) {
		r.synced.Store(true)
	}
	<-ctx.Done()
	return nil
}

func (r cacheSyncRunnable) NeedLeaderElection() bool { return false }

func registerCacheReadyProbe(mgr ctrl.Manager) error {
	var cacheSynced atomic.Bool
	if err := mgr.Add(cacheSyncRunnable{cache: mgr.GetCache(), synced: &cacheSynced}); err != nil {
		return err
	}
	return mgr.AddReadyzCheck("readyz", func(_ *http.Request) error {
		if !cacheSynced.Load() {
			return errors.New("informer cache not yet synced")
		}
		return nil
	})
}

func main() {
	cfg := parseFlags()
	if cfg.showVersion {
		fmt.Println(version.String())
		return
	}
	parsed, err := validateAndParseConfig(cfg)
	if err != nil {
		setupLog.Error(err, "Invalid manager configuration")
		os.Exit(1)
	}
	notifier, webhookNotifier := buildNotifier(cfg)

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(cfg.kubeAPIQPS)
	restCfg.Burst = cfg.kubeAPIBurst

	mgr, err := ctrl.NewManager(restCfg, buildManagerOptions(cfg, parsed.shardSel))
	if err != nil {
		setupLog.Error(err, "Failed to start nodehealth manager")
		os.Exit(1)
	}

	if webhookNotifier != nil {
		if err := mgr.Add(webhookNotifier); err != nil {
			setupLog.Error(err, "Failed to register webhook notifier runnable")
			os.Exit(1)
		}
	}

	poolTracker := nodehealth.NewPoolTracker(parsed.poolSel, cfg.unhealthyTaintKey, cfg.suspectedTaintKey)
	poolTracker.SetBudgetParams(cfg.maxUnhealthyPercent, cfg.maxUnhealthyMin)
	budget := nodehealth.QuarantineBudget{
		MaxUnhealthyPercent: cfg.maxUnhealthyPercent,
		MinAllowed:          cfg.maxUnhealthyMin,
		PoolSelector:        parsed.poolSel,
		UnhealthyTaintKey:   cfg.unhealthyTaintKey,
		SuspectedTaintKey:   cfg.suspectedTaintKey,
		Tracker:             poolTracker,
	}
	accelResource := strings.TrimSpace(cfg.diagnosticAcceleratorResource)
	if accelResource == "" {
		accelResource = nodehealth.DefaultAcceleratorResource
	}
	var diagRunAsUser *int64
	if cfg.diagnosticRunAsUser > 0 {
		uid := cfg.diagnosticRunAsUser
		diagRunAsUser = &uid
	}
	defaultPolicy := nodehealth.ResolvedPolicy{
		UnhealthyConditions:     parsed.condRules,
		ConditionHoldDuration:   cfg.conditionHoldDuration,
		AutoClearHealthy:        cfg.autoClearHealthy,
		DrainEnabled:            cfg.enableDrain,
		DrainTimeout:            cfg.drainTimeout,
		DrainSkipNamespaces:     splitList(cfg.drainSkipNamespaces),
		Budget:                  budget,
		MinDistinctTasks:        cfg.minDistinctTasks,
		AggregationWindow:       cfg.aggregationWindow,
		DiagnosticCooldown:      cfg.diagnosticCooldown,
		FlappingWindow:          cfg.flappingWindow,
		MaxDiagnosticsPerWindow: cfg.maxDiagnosticsPerWindow,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:               cfg.diagnosticImage,
			Command:             parsed.diagCmd,
			GPUCount:            int32(cfg.diagnosticGPUCount),
			AcceleratorResource: accelResource,
			RuntimeClassName:    strings.TrimSpace(cfg.diagnosticRuntimeClassName),
			CPULimit:            cfg.diagnosticCPULimit,
			MemoryLimit:         cfg.diagnosticMemoryLimit,
			TmpSizeLimit:        nodehealth.DefaultTmpSizeLimit,
			ShmSize:             cfg.diagnosticShmSize,
			ExtraResources:      parsed.extraRes,
			AllowIPCLock:        cfg.diagnosticAllowIPCLock,
			HostNetwork:         cfg.diagnosticHostNetwork,
			RunAsNonRoot:        cfg.diagnosticRunAsNonRoot,
			RunAsUser:           diagRunAsUser,
			ImagePullSecrets:    splitList(cfg.diagnosticImagePullSecrets),
			TimeoutSeconds:      cfg.diagnosticTimeoutSeconds,
			MinMetricValue:      cfg.minMetricValue,
			MetricOperator:      cfg.diagnosticMetricOperator,
		},
	}
	policyStore := nodehealth.NewPolicyStore(defaultPolicy, poolTracker)
	policyStore.SetSecurityConfig(nodehealth.PolicySecurityConfig{
		AllowHostNetwork:     cfg.diagnosticHostNetwork,
		AllowIPCLock:         cfg.diagnosticAllowIPCLock,
		EnableDrain:          cfg.enableDrain,
		RequireRunAsNonRoot:  cfg.diagnosticRunAsNonRoot,
		MaxCPULimit:          strings.TrimSpace(cfg.diagnosticMaxCPULimit),
		MaxMemoryLimit:       strings.TrimSpace(cfg.diagnosticMaxMemoryLimit),
		MaxTmpSizeLimit:      strings.TrimSpace(cfg.diagnosticMaxTmpSizeLimit),
		MaxShmSize:           strings.TrimSpace(cfg.diagnosticMaxShmSize),
		AllowedImagePrefixes: parsed.allowedImagePrefixes,
	})
	reportTracker := nodehealth.NewReportTracker()

	registerTrackerHandlers(mgr, policyStore, reportTracker)
	metrics.Register(policyStore, reportTracker)

	kubeCfg := rest.CopyConfig(mgr.GetConfig())
	kubeCfg.ContentType = runtime.ContentTypeProtobuf
	kubeClient, err := kubernetes.NewForConfig(kubeCfg)
	if err != nil {
		setupLog.Error(err, "Failed to create kubernetes clientset")
		os.Exit(1)
	}
	podLogReader := func(ctx context.Context, namespace, podName, container string) (string, error) {
		raw, err := kubeClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
			Container:  container,
			TailLines:  new(int64(200)),
			LimitBytes: new(int64(64 * 1024)),
		}).DoRaw(ctx)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}

	setupControllers(mgr, cfg, policyStore, notifier, podLogReader)

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := registerCacheReadyProbe(mgr); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting nodehealth manager",
		"version", version.Version,
		"commit", version.Commit,
		"unhealthyConditions", cfg.unhealthyConditions,
		"maxUnhealthyPercent", cfg.maxUnhealthyPercent,
		"minDistinctTasks", cfg.minDistinctTasks,
		"dryRun", cfg.dryRun,
		"enableDrain", cfg.enableDrain,
		"enableAutoVerify", cfg.enableAutoVerify)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run nodehealth manager")
		os.Exit(1)
	}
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
