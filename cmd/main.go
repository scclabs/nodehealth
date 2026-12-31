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
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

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

func buildNotifier(cfg managerConfig, whFormat notify.Format) (notify.Notifier, *notify.WebhookNotifier) {
	rawURL := strings.TrimSpace(cfg.webhookURL)
	rawURLFile := strings.TrimSpace(cfg.webhookURLFile)
	if rawURL == "" && rawURLFile == "" {
		return notify.NoopNotifier{}, nil
	}
	webhookNotifier, err := notify.NewWebhookNotifier(notify.WebhookConfig{
		URL:                     rawURL,
		URLFile:                 rawURLFile,
		Format:                  whFormat,
		AllowHTTP:               cfg.webhookAllowHTTP,
		AllowPrivateIPs:         cfg.webhookAllowPrivateIPs,
		AllowProxy:              cfg.webhookAllowProxy,
		SecretFile:              strings.TrimSpace(cfg.webhookSecretFile),
		AuthHeaderFile:          strings.TrimSpace(cfg.webhookAuthHeaderFile),
		Events:                  splitList(cfg.webhookEvents),
		Timeout:                 cfg.webhookTimeout,
		ClusterName:             strings.TrimSpace(cfg.clusterName),
		MaxAttempts:             cfg.webhookMaxAttempts,
		InitialBackoff:          cfg.webhookInitialBackoff,
		MaxBackoff:              cfg.webhookMaxBackoff,
		CircuitFailureThreshold: cfg.webhookCircuitFailureThreshold,
		CircuitCooldown:         cfg.webhookCircuitCooldown,
		QueueSize:               cfg.webhookQueueSize,
		OnSent: func(ev, result string) {
			metrics.WebhookEventsTotal.WithLabelValues(ev, result).Inc()
		},
		OnDropped: func(ev string) {
			metrics.WebhookDroppedTotal.WithLabelValues(ev).Inc()
		},
	})
	if err != nil {
		flagName := "webhook-url"
		if rawURLFile != "" {
			flagName = "webhook-url-file"
		}
		setupLog.Error(err, "Invalid webhook configuration", "flag", flagName)
		os.Exit(1)
	}
	return webhookNotifier, webhookNotifier
}

const defaultGracefulShutdownTimeout = 25 * time.Second

func buildManagerOptions(cfg managerConfig, shardSel labels.Selector, shard nodehealth.ShardConfig) ctrl.Options {
	tlsOpts := []func(*tls.Config){
		func(c *tls.Config) {
			c.MinVersion = tls.VersionTLS12
		},
	}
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

	var webhookServer webhook.Server
	if cfg.enableFailoverWebhook {
		webhookOpts := webhook.Options{
			Port:    cfg.failoverWebhookPort,
			TLSOpts: tlsOpts,
		}
		if dir := strings.TrimSpace(cfg.failoverWebhookCertDir); dir != "" {
			webhookOpts.CertDir = dir
			webhookOpts.CertName = strings.TrimSpace(cfg.failoverWebhookCertName)
			webhookOpts.KeyName = strings.TrimSpace(cfg.failoverWebhookKeyName)
		}
		webhookServer = webhook.NewServer(webhookOpts)
	}

	diagSelector := labels.SelectorFromSet(labels.Set{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
	})
	leaderElectionID := strings.TrimSpace(cfg.leaderElectionID)
	if leaderElectionID == "" {
		leaderElectionID = "nodehealth.scclabs.dev"
	}
	if cfg.shardCount > 1 {
		leaderElectionID = fmt.Sprintf("%s-shard-%d", leaderElectionID, cfg.shardID)
	}

	nodeCacheCfg := cache.ByObject{
		Transform: nodehealth.NewShardAwareNodeTransform(shard),
	}
	if shardSel != nil {
		nodeCacheCfg.Label = shardSel
	}

	podCacheCfg := cache.ByObject{
		Namespaces: map[string]cache.Config{cfg.diagnosticNamespace: {}},
		Label:      diagSelector,
		Transform:  nodehealth.TransformPodForCache,
	}
	if cfg.enableFailover {
		podCacheCfg = cache.ByObject{
			Transform: nodehealth.NewShardAwareFailoverPodTransform(
				cfg.diagnosticNamespace,
				shard,
				splitList(cfg.failoverStableOwnerLabels),
				splitList(cfg.failoverTargetResources),
			),
		}
	}

	byObject := map[client.Object]cache.ByObject{
		&corev1.Node{}: nodeCacheCfg,
		&nhv1alpha1.NodeReport{}: {
			Transform: nodehealth.NewShardAwareReportTransform(shard),
		},
		&corev1.Pod{}: podCacheCfg,
		&batchv1.Job{}: {
			Namespaces: map[string]cache.Config{cfg.diagnosticNamespace: {}},
			Label:      diagSelector,
		},
	}
	if cfg.enableEventBridge {
		byObject[&eventsv1.Event{}] = cache.ByObject{
			Field:     fields.OneTermEqualSelector("reason", nodehealth.SuspectedNodeFaultEventReason),
			Transform: nodehealth.NewShardAwareEventTransform(shard),
		}
	}

	return ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsOpts,
		WebhookServer:                 webhookServer,
		HealthProbeBindAddress:        cfg.probeAddr,
		LeaderElection:                cfg.enableLeaderElection,
		LeaderElectionID:              leaderElectionID,
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       new(defaultGracefulShutdownTimeout),
		Cache: cache.Options{
			DefaultTransform: nodehealth.TransformStripHeavyMetadata,
			ByObject:         byObject,
		},
	}
}

func registerTrackerHandlers(
	mgr ctrl.Manager,
	policyStore *nodehealth.PolicyStore,
	reportTracker *nodehealth.ReportTracker,
	victimTracker *nodehealth.NodeVictimTracker,
	failoverNodeIndex *nodehealth.FailoverNodeIndex,
) {
	if nodeInformer, err := mgr.GetCache().GetInformer(context.Background(), &corev1.Node{}); err != nil {
		setupLog.Error(err, "Failed to register Node informer handler")
		os.Exit(1)
	} else {
		if si, ok := nodeInformer.(toolscache.SharedInformer); ok {
			policyStore.SetNodeStore(si.GetStore())
		}
		if _, err := nodeInformer.AddEventHandler(policyStore.NodeEventHandler()); err != nil {
			setupLog.Error(err, "Failed to attach PolicyStore to Node informer")
			os.Exit(1)
		}
		if failoverNodeIndex != nil {
			if _, err := nodeInformer.AddEventHandler(failoverNodeIndex); err != nil {
				setupLog.Error(err, "Failed to attach FailoverNodeIndex to Node informer")
				os.Exit(1)
			}
		}
		if victimTracker != nil {
			if _, err := nodeInformer.AddEventHandler(victimTracker.NodeDeleteHandler()); err != nil {
				setupLog.Error(err, "Failed to attach NodeVictimTracker delete handler to Node informer")
				os.Exit(1)
			}
		}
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
	if victimTracker != nil {
		if podInformer, err := mgr.GetCache().GetInformer(context.Background(), &corev1.Pod{}); err != nil {
			setupLog.Error(err, "Failed to register Pod informer handler for failover victim tracker")
			os.Exit(1)
		} else if _, err := podInformer.AddEventHandler(victimTracker); err != nil {
			setupLog.Error(err, "Failed to attach NodeVictimTracker to Pod informer")
			os.Exit(1)
		}
	}
}

func setupControllers(
	mgr ctrl.Manager,
	cfg managerConfig,
	parsed parsedConfig,
	policyStore *nodehealth.PolicyStore,
	notifier notify.Notifier,
	podLogReader nodehealth.PodLogReader,
	victimTracker *nodehealth.NodeVictimTracker,
	failoverNodeIndex *nodehealth.FailoverNodeIndex,
) (metrics.DrainStatsProvider, metrics.RemediationStatsProvider) {
	shard := parsed.shard
	stableOwnerLabels := splitList(cfg.failoverStableOwnerLabels)
	targetResources := splitList(cfg.failoverTargetResources)
	domainTracker := nodehealth.NewDomainCorrelationTracker()

	var standbyRefill nodehealth.StandbyRefillChecker
	var goldenPeerPool nodehealth.GoldenPeerLeaseManager
	if cfg.enableFailover {
		failoverRec := &nodehealth.StandbyFailoverReconciler{
			Client:                     mgr.GetClient(),
			Policies:                   policyStore,
			VictimTracker:              victimTracker,
			NodeIndex:                  failoverNodeIndex,
			Shard:                      shard,
			Notifier:                   notifier,
			UnhealthyTaintKey:          cfg.unhealthyTaintKey,
			SuspectedTaintKey:          cfg.suspectedTaintKey,
			StandbyTaintKey:            cfg.standbyTaintKey,
			ReservedTaintKey:           cfg.reservedTaintKey,
			ReservationTTL:             cfg.failoverReservationTTL,
			VictimRetentionWindow:      cfg.failoverVictimRetention,
			TargetResources:            targetResources,
			StableOwnerLabelKeys:       stableOwnerLabels,
			MatchNodeLabels:            splitList(cfg.failoverMatchNodeLabels),
			TopologyMatchLabels:        splitList(cfg.failoverTopologyLabels),
			AllowCrossTopologyFallback: cfg.failoverAllowCrossTopology,
			MinWorkloadPriority:        parsed.failoverMinWorkloadPriority,
			AllowControlPlane:          cfg.allowControlPlane,
			DryRun:                     cfg.dryRun,
			MaxConcurrentReconciles:    cfg.maxConcurrentReconciles,
		}
		if err := failoverRec.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-failover")
			os.Exit(1)
		}
		standbyRefill = failoverRec
		goldenPeerPool = failoverNodeIndex
	}

	if cfg.enableFailoverWebhook {
		defaulter := &nodehealth.FailoverPodDefaulter{
			ReservedTaintKey:     cfg.reservedTaintKey,
			TargetResources:      targetResources,
			StableOwnerLabelKeys: stableOwnerLabels,
		}
		mgr.GetWebhookServer().Register(
			nodehealth.FailoverWebhookPath,
			nodehealth.NewFailoverPodWebhook(mgr.GetScheme(), defaulter),
		)
		mgr.GetWebhookServer().Register(
			nodehealth.FailoverTemplateWebhookPath,
			nodehealth.NewFailoverTemplateWebhook(defaulter),
		)
	}

	if err := (&nodehealth.NodeConditionReconciler{
		Client:                  mgr.GetClient(),
		Policies:                policyStore,
		Shard:                   shard,
		UnhealthyTaintKey:       cfg.unhealthyTaintKey,
		SuspectedTaintKey:       cfg.suspectedTaintKey,
		AllowControlPlane:       cfg.allowControlPlane,
		DryRun:                  cfg.dryRun,
		EnableAutoVerify:        cfg.enableAutoVerify,
		Notifier:                notifier,
		VictimTracker:           victimTracker,
		DomainTracker:           domainTracker,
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
		Shard:                   shard,
		UnhealthyTaintKey:       cfg.unhealthyTaintKey,
		SuspectedTaintKey:       cfg.suspectedTaintKey,
		StandbyTaintKey:         cfg.standbyTaintKey,
		AllowControlPlane:       cfg.allowControlPlane,
		DiagnosticNamespace:     cfg.diagnosticNamespace,
		ExtraTolerationKeys:     splitList(cfg.extraTolerationKeys),
		StableOwnerLabelKeys:    stableOwnerLabels,
		EnableFailover:          cfg.enableFailover,
		VictimTracker:           victimTracker,
		StandbyRefill:           standbyRefill,
		DomainTracker:           domainTracker,
		GoldenPeerPool:          goldenPeerPool,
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
		Shard:    shard,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-policies")
		os.Exit(1)
	}

	if cfg.enableEventBridge {
		if err := (&nodehealth.EventBridgeReconciler{
			Client:                  mgr.GetClient(),
			Policies:                policyStore,
			Shard:                   shard,
			UnhealthyTaintKey:       cfg.unhealthyTaintKey,
			SuspectedTaintKey:       cfg.suspectedTaintKey,
			AllowControlPlane:       cfg.allowControlPlane,
			AllowedControllers:      splitList(cfg.eventBridgeAllowedControllers),
			AllowedKinds:            splitList(cfg.eventBridgeAllowedKinds),
			AllowedNamespaces:       splitList(cfg.eventBridgeAllowedNamespaces),
			MaxEventAge:             cfg.eventBridgeMaxAge,
			MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
			UseNodeIndex:            true,
			EnableFailover:          cfg.enableFailover,
			VictimTracker:           victimTracker,
			StableOwnerLabelKeys:    stableOwnerLabels,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-event-bridge")
			os.Exit(1)
		}
	}

	var drainStats metrics.DrainStatsProvider
	if cfg.enableDrain {
		drainRec := &nodehealth.NodeDrainReconciler{
			Client:                  mgr.GetClient(),
			PodReader:               mgr.GetAPIReader(),
			Policies:                policyStore,
			Shard:                   shard,
			UnhealthyTaintKey:       cfg.unhealthyTaintKey,
			AllowControlPlane:       cfg.allowControlPlane,
			MaxConcurrentDrains:     cfg.maxConcurrentDrains,
			DrainTimeout:            cfg.drainTimeout,
			PreDrainGracePeriod:     cfg.drainPreGracePeriod,
			SkipNamespaces:          splitList(cfg.drainSkipNamespaces),
			DryRun:                  cfg.dryRun,
			Notifier:                notifier,
			MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
		}
		if err := drainRec.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-drain")
			os.Exit(1)
		}
		drainStats = drainRec
	}

	var remStats metrics.RemediationStatsProvider
	if cfg.enableRemediation {
		remRec := &nodehealth.NodeRemediationReconciler{
			Client:                  mgr.GetClient(),
			APIReader:               mgr.GetAPIReader(),
			Policies:                policyStore,
			Shard:                   shard,
			UnhealthyTaintKey:       cfg.unhealthyTaintKey,
			AllowControlPlane:       cfg.allowControlPlane,
			DryRun:                  cfg.dryRun,
			Notifier:                notifier,
			MaxConcurrentReconciles: cfg.maxConcurrentReconciles,
		}
		if err := remRec.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-remediation")
			os.Exit(1)
		}
		remStats = remRec
	}
	return drainStats, remStats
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
	notifier, webhookNotifier := buildNotifier(cfg, parsed.webhookFormat)

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(cfg.kubeAPIQPS)
	restCfg.Burst = cfg.kubeAPIBurst

	mgr, err := ctrl.NewManager(restCfg, buildManagerOptions(cfg, parsed.shardSel, parsed.shard))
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
	poolTracker.SetSuspectedBudgetParams(cfg.maxSuspectedPercent, cfg.maxSuspectedMin)
	var maxSuspectedPct *int
	if cfg.maxSuspectedPercent >= 0 {
		v := cfg.maxSuspectedPercent
		maxSuspectedPct = &v
	}
	budget := nodehealth.QuarantineBudget{
		MaxUnhealthyPercent: cfg.maxUnhealthyPercent,
		MinAllowed:          cfg.maxUnhealthyMin,
		MaxSuspectedPercent: maxSuspectedPct,
		MaxSuspectedMin:     cfg.maxSuspectedMin,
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
	defaultTmpSizeLimit := nodehealth.DefaultTmpSizeLimit
	if maxTmp := strings.TrimSpace(cfg.diagnosticMaxTmpSizeLimit); maxTmp != "" && maxTmp != "0" {
		if maxQty, err := resource.ParseQuantity(maxTmp); err == nil && maxQty.Sign() > 0 {
			if defQty, err := resource.ParseQuantity(defaultTmpSizeLimit); err == nil && maxQty.Cmp(defQty) < 0 {
				defaultTmpSizeLimit = maxTmp
			}
		}
	}
	defaultPolicy := nodehealth.ResolvedPolicy{
		UnhealthyConditions:         parsed.condRules,
		ConditionHoldDuration:       cfg.conditionHoldDuration,
		AutoClearHealthy:            cfg.autoClearHealthy,
		DrainEnabled:                cfg.enableDrain,
		DrainTimeout:                cfg.drainTimeout,
		DrainPreGracePeriod:         cfg.drainPreGracePeriod,
		DrainSkipNamespaces:         splitList(cfg.drainSkipNamespaces),
		Budget:                      budget,
		MinDistinctTasks:            cfg.minDistinctTasks,
		AggregationWindow:           cfg.aggregationWindow,
		RequireDistinctNamespaces:   cfg.requireDistinctNamespaces,
		TrustedSources:              splitList(cfg.trustedReportSources),
		DiagnosticCooldown:          cfg.diagnosticCooldown,
		FlappingWindow:              cfg.flappingWindow,
		MaxDiagnosticsPerWindow:     cfg.maxDiagnosticsPerWindow,
		StandbyTargetPerTopology:    cfg.failoverStandbyTargetPerTopo,
		FailoverMinWorkloadPriority: parsed.failoverMinWorkloadPriority,
		DefaultProfile: nodehealth.DiagnosticProfileConfig{
			Image:                 cfg.diagnosticImage,
			Command:               parsed.diagCmd,
			GPUCount:              int32(cfg.diagnosticGPUCount),
			AcceleratorResource:   accelResource,
			RuntimeClassName:      strings.TrimSpace(cfg.diagnosticRuntimeClassName),
			CPULimit:              cfg.diagnosticCPULimit,
			MemoryLimit:           cfg.diagnosticMemoryLimit,
			TmpSizeLimit:          defaultTmpSizeLimit,
			ShmSize:               cfg.diagnosticShmSize,
			ExtraResources:        parsed.extraRes,
			AllowIPCLock:          cfg.diagnosticAllowIPCLock,
			HostNetwork:           cfg.diagnosticHostNetwork,
			RunAsNonRoot:          cfg.diagnosticRunAsNonRoot,
			RunAsUser:             diagRunAsUser,
			ImagePullSecrets:      splitList(cfg.diagnosticImagePullSecrets),
			StartTimeoutSeconds:   cfg.diagnosticStartTimeoutSeconds,
			ImagePullGraceSeconds: cfg.diagnosticImagePullGraceSeconds,
			TimeoutSeconds:        cfg.diagnosticTimeoutSeconds,
			MinMetricValue:        cfg.minMetricValue,
			MetricOperator:        cfg.diagnosticMetricOperator,
		},
	}
	policyStore := nodehealth.NewPolicyStore(defaultPolicy, poolTracker)
	policyStore.SetShard(parsed.shard)
	policyStore.SetSecurityConfig(nodehealth.PolicySecurityConfig{
		AllowHostNetwork:        cfg.diagnosticHostNetwork,
		AllowIPCLock:            cfg.diagnosticAllowIPCLock,
		EnableDrain:             cfg.enableDrain,
		EnableRemediation:       cfg.enableRemediation,
		RequireRunAsNonRoot:     cfg.diagnosticRunAsNonRoot,
		MaxCPULimit:             strings.TrimSpace(cfg.diagnosticMaxCPULimit),
		MaxMemoryLimit:          strings.TrimSpace(cfg.diagnosticMaxMemoryLimit),
		MaxTmpSizeLimit:         strings.TrimSpace(cfg.diagnosticMaxTmpSizeLimit),
		MaxShmSize:              strings.TrimSpace(cfg.diagnosticMaxShmSize),
		AllowedImagePrefixes:    parsed.allowedImagePrefixes,
		AllowedHostPathPrefixes: parsed.allowedHostPathPrefixes,
	})
	reportTracker := nodehealth.NewReportTracker()
	reportTracker.SetShard(parsed.shard)

	var victimTracker *nodehealth.NodeVictimTracker
	var failoverNodeIndex *nodehealth.FailoverNodeIndex
	if cfg.enableFailover {
		victimTracker = nodehealth.NewNodeVictimTracker(
			splitList(cfg.failoverTargetResources),
			splitList(cfg.failoverStableOwnerLabels),
			cfg.failoverVictimRetention,
		)
		victimTracker.SetShard(parsed.shard)
		failoverNodeIndex = nodehealth.NewFailoverNodeIndex(
			cfg.unhealthyTaintKey,
			cfg.suspectedTaintKey,
			cfg.standbyTaintKey,
			cfg.reservedTaintKey,
			splitList(cfg.failoverMatchNodeLabels),
			splitList(cfg.failoverTopologyLabels),
		)
		failoverNodeIndex.SetShard(parsed.shard)
	}

	registerTrackerHandlers(mgr, policyStore, reportTracker, victimTracker, failoverNodeIndex)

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

	drainStats, remStats := setupControllers(
		mgr, cfg, parsed, policyStore, notifier, podLogReader, victimTracker, failoverNodeIndex,
	)
	var metricOpts []metrics.CollectorOption
	if drainStats != nil {
		metricOpts = append(metricOpts, metrics.WithDrainStats(drainStats))
	}
	if remStats != nil {
		metricOpts = append(metricOpts, metrics.WithRemediationStats(remStats))
	}
	if webhookNotifier != nil {
		metricOpts = append(metricOpts, metrics.WithWebhookStats(webhookNotifier))
	}
	if failoverNodeIndex != nil {
		metricOpts = append(metricOpts, metrics.WithFailoverStats(failoverNodeIndex))
	}
	metrics.Register(policyStore, reportTracker, metricOpts...)

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := registerCacheReadyProbe(mgr); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}
	if cfg.enableFailoverWebhook {
		if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
			setupLog.Error(err, "Failed to set up failover webhook ready check")
			os.Exit(1)
		}
	}

	setupLog.Info("Starting nodehealth manager",
		"version", version.Version,
		"commit", version.Commit,
		"shardID", parsed.shard.ID,
		"shardCount", parsed.shard.Count,
		"unhealthyConditions", cfg.unhealthyConditions,
		"maxUnhealthyPercent", cfg.maxUnhealthyPercent,
		"maxSuspectedPercent", cfg.maxSuspectedPercent,
		"maxSuspectedMin", cfg.maxSuspectedMin,
		"minDistinctTasks", cfg.minDistinctTasks,
		"requireDistinctNamespaces", cfg.requireDistinctNamespaces,
		"dryRun", cfg.dryRun,
		"enableDrain", cfg.enableDrain,
		"enableRemediation", cfg.enableRemediation,
		"enableAutoVerify", cfg.enableAutoVerify,
		"enableEventBridge", cfg.enableEventBridge,
		"enableFailover", cfg.enableFailover,
		"enableFailoverWebhook", cfg.enableFailoverWebhook)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run nodehealth manager")
		os.Exit(1)
	}
}
